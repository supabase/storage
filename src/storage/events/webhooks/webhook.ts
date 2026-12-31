import { getTenantWebhook } from '@internal/database'
import { drainResponseBody } from '@internal/http'
import { logger } from '@internal/monitoring'
import type { BasePayload, StorageJob } from '@internal/queue'
import type { SubscribeOptions } from '@internal/queue/manager'
import { QueueHandler } from '@internal/queue/manager'
import { Agent, Dispatcher1Wrapper } from 'undici'
import { getConfig } from '../../../config'
import { storageEvent } from '../base'
import { type LifecyclePayload, type LifecycleWebhook, logLifecycleEvent } from './lifecycle-log'
import {
  matchesTenantWebhookFilter,
  normalizeStorageEventType,
  signStandardWebhook,
  toStandardWebhookEnvelope,
  toStandardWebhookId,
} from './standard-webhook'

export { type LifecyclePayload, type LifecycleWebhook, logLifecycleEvent }

const {
  region,
  webhooksEnabled,
  webhookQueuePullInterval,
  webhookMaxConnections,
  webhookQueueMaxFreeSockets,
  pgQueueConcurrentTasksPerQueue,
} = getConfig()

const WEBHOOK_TIMEOUT_MS = 4000
// headersTimeout/bodyTimeout only start counting after connect finishes, but the AbortSignal
// below starts at fetch time and covers connect too — so it needs its own budget on top of
// WEBHOOK_TIMEOUT_MS, or it always wins the race and the dispatcher timeouts can never fire.
const WEBHOOK_CONNECT_TIMEOUT_MS = 2000
const WEBHOOK_TOTAL_TIMEOUT_MS = WEBHOOK_TIMEOUT_MS + WEBHOOK_CONNECT_TIMEOUT_MS
// How long the send of a webhook to the queue alone may take before it falls back to running
// in-process. Short, so a hung send cannot use up the time the caller's `signal` leaves for that.
export const WEBHOOK_SEND_TIMEOUT_MS = 3_000
const webhookKeepAliveTimeoutMs = Math.max(webhookQueueMaxFreeSockets, 1) * 1000

export interface WebhookEvent extends BasePayload {
  event: {
    $version: string
    type: string
    region: string
    payload: object & {
      reqId?: string
      sbReqId?: string
      bucketId: string
      name: string
      version?: string | null
      uploadType?: string
      owner?: string | null
      metadata?: Record<string, unknown> | null
    }
    applyTime: number
  }
  sentAt?: string
}

interface WebhookClient {
  post(url: string, body: string, headers?: Record<string, string>): Promise<void>
}

const agent = new Agent({
  allowH2: false,
  connections: webhookMaxConnections,
  // `undici` cannot cap idle socket count like `agentkeepalive.maxFreeSockets`,
  // so use the old knob to make idle sockets expire sooner when a small free pool is desired.
  keepAliveTimeout: webhookKeepAliveTimeoutMs,
  keepAliveMaxTimeout: webhookKeepAliveTimeoutMs,
  headersTimeout: WEBHOOK_TIMEOUT_MS,
  bodyTimeout: WEBHOOK_TIMEOUT_MS,
})
const dispatcher = new Dispatcher1Wrapper(agent)

async function assertOkResponse(response: Response) {
  if (response.ok) {
    return
  }

  throw new Error(`Request failed with status code ${response.status}`)
}

function normalizeWebhookError(error: unknown) {
  if (error instanceof DOMException && error.name === 'TimeoutError') {
    return new Error(`timeout of ${WEBHOOK_TOTAL_TIMEOUT_MS}ms exceeded`)
  }

  if (error instanceof Error) {
    return error
  }

  return new Error(String(error))
}

const client: WebhookClient = {
  async post(url, body, headers = {}) {
    const requestInit: RequestInit & { dispatcher: typeof dispatcher } = {
      method: 'POST',
      body,
      headers: new Headers({
        'content-type': 'application/json',
        ...headers,
      }),
      dispatcher,
      signal: AbortSignal.timeout(WEBHOOK_TOTAL_TIMEOUT_MS),
    }

    const response = await fetch(url, requestInit)

    try {
      await assertOkResponse(response)
    } finally {
      await drainResponseBody(response)
    }
  },
}

export class Webhook extends storageEvent<WebhookEvent>({
  type: 'Webhook',
  // v1 `Webhook.shouldSend`: gated on the WRAPPED event's type, optionally object-scoped —
  // never on the bare "Webhook" name.
  disableKeys: (data) => [
    `Webhook:${data.event.type}`,
    `Webhook:${data.event.type}:${data.event.payload.bucketId}/${data.event.payload.name}`,
  ],
}) {}

export class WebhookHandler extends QueueHandler(Webhook) {
  override readonly options: SubscribeOptions = {
    prefetch: pgQueueConcurrentTasksPerQueue * 2,
    parallelism: pgQueueConcurrentTasksPerQueue,
    pollIdleIntervalMs: webhookQueuePullInterval || 700,
    consumeTimeout: 10_000,
  }

  protected getClient() {
    return client
  }

  async handle(ctx: StorageJob<WebhookEvent>): Promise<void> {
    const { id, data } = ctx.message

    const payload = data.event.payload
    const path = `${data.tenant.ref}/${payload.bucketId}/${payload.name}`
    const {
      webhookURL: globalWebhookURL,
      webhookApiKey: globalWebhookApiKey,
      webhookSigningSecret: globalWebhookSigningSecret,
    } = getConfig()
    const tenantWebhook = await getTenantWebhook(data.tenant.ref)
    const normalizedType = normalizeStorageEventType(data.event.type)
    const deliverTenantWebhook =
      tenantWebhook !== undefined &&
      matchesTenantWebhookFilter(
        tenantWebhook,
        data.event.type,
        normalizedType,
        payload.bucketId,
        payload.name
      )

    if (!globalWebhookURL && !deliverTenantWebhook) {
      logger.debug('skipping webhook, no webhook target matched')
      return
    }

    const sentAt = new Date()
    const webhookId = toStandardWebhookId(id)
    const timestampSeconds = Math.floor(sentAt.getTime() / 1000).toString()
    const deliveries: Array<{ targetUrl: string; body: string; headers: Record<string, string> }> =
      []

    if (globalWebhookURL) {
      const legacyBody = JSON.stringify({
        type: 'Webhook',
        event: data.event,
        sentAt,
        tenant: data.tenant,
      })
      const headers: Record<string, string> = {
        ...(globalWebhookApiKey ? { authorization: `Bearer ${globalWebhookApiKey}` } : {}),
        ...(globalWebhookSigningSecret
          ? signStandardWebhook(globalWebhookSigningSecret, webhookId, timestampSeconds, legacyBody)
          : {}),
      }
      deliveries.push({ targetUrl: globalWebhookURL, body: legacyBody, headers })
    }

    if (deliverTenantWebhook && payload.bucketId && payload.name) {
      const tenantBody = JSON.stringify(
        toStandardWebhookEnvelope(webhookId, sentAt, data.tenant.ref, {
          type: data.event.type,
          applyTime: data.event.applyTime,
          payload: {
            bucketId: payload.bucketId,
            name: payload.name,
            version: payload.version,
            uploadType: payload.uploadType,
            owner: payload.owner,
            metadata: payload.metadata,
          },
        })
      )
      const headers: Record<string, string> = tenantWebhook.secret
        ? { ...signStandardWebhook(tenantWebhook.secret, webhookId, timestampSeconds, tenantBody) }
        : {
            'webhook-id': webhookId,
            'webhook-timestamp': timestampSeconds,
          }
      deliveries.push({ targetUrl: tenantWebhook.url, body: tenantBody, headers })
    }

    for (const delivery of deliveries) {
      try {
        await this.getClient().post(delivery.targetUrl, delivery.body, delivery.headers)
      } catch (e) {
        const error = normalizeWebhookError(e)
        const cause = error?.cause ? ` (${String(error.cause)})` : ''

        logger.error(
          {
            error: error.message + cause,
            jobId: id,
            type: 'event',
            event: data.event.type,
            payload: JSON.stringify(data.event.payload),
            objectPath: path,
            resources: [path],
            tenantId: data.tenant.ref,
            project: data.tenant.ref,
            reqId: data.event.payload.reqId,
            sbReqId: data.event.payload.sbReqId,
          },
          `[Lifecycle]: ${data.event.type} ${path} - FAILED`
        )
        throw new Error(
          `Failed to send webhook for event ${data.event.type} to ${delivery.targetUrl}: ${error.message}`
        )
      }
    }
  }
}

const toWebhookEvent = ({ eventType, version, payload, applyTime }: LifecycleWebhook) => ({
  event: { type: eventType, region, $version: version, applyTime, payload },
  tenant: payload.tenant,
})

function logSendFailure(
  error: unknown,
  { eventType, version, payload, applyTime }: LifecycleWebhook
) {
  logger.error(
    {
      error,
      sbReqId: payload.sbReqId,
      event: {
        type: eventType,
        $version: version,
        applyTime,
        payload: JSON.stringify(payload),
      },
      tenant: payload.tenant,
    },
    `error sending webhook: ${eventType}`
  )
}

/**
 * Wrap any lifecycle payload into the webhooks queue (v1 `BaseEvent.sendWebhook`): errors
 * are logged, never thrown — the business flow is not blocked by webhook delivery.
 * `applyTime` is the ordering timestamp for the consuming side (the commit time).
 */
export async function sendWebhook(
  eventType: string,
  version: string,
  payload: LifecyclePayload,
  applyTime: number
): Promise<void> {
  if (!webhooksEnabled) {
    return
  }
  const webhook: LifecycleWebhook = { eventType, version, payload, applyTime }
  try {
    await Webhook.send(toWebhookEvent(webhook), { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS })
  } catch (e) {
    logSendFailure(e, webhook)
  }
}

/**
 * {@link sendWebhook} for many events at once, as a bulk delete produces: one send to the
 * queue in place of one per object. Resolves once the queue has taken all of them. Like the
 * single form it never throws (failures are logged).
 *
 * `signal` bounds the send and, when the queue fails, the in-process fallback behind it, so a
 * caller can keep neither past a deadline of its own. Events still waiting when it aborts are
 * dropped. The send alone is also bounded by `WEBHOOK_SEND_TIMEOUT_MS`, so a hung queue falls
 * back instead of using up `signal`.
 */
export async function sendWebhookBatch(
  webhooks: readonly LifecycleWebhook[],
  options?: { readonly signal?: AbortSignal }
): Promise<void> {
  if (webhooks.length === 0 || !webhooksEnabled) return
  try {
    const events = webhooks.map(toWebhookEvent)
    await Webhook.batchSend(events, {
      ...(options?.signal !== undefined ? { signal: options.signal } : {}),
      sendTimeout: WEBHOOK_SEND_TIMEOUT_MS,
    })
  } catch (e) {
    // The queue reports one error for the send as a whole.
    for (const webhook of webhooks) logSendFailure(e, webhook)
  }
}
