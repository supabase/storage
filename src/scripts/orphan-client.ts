import { NdJsonTransform } from '@internal/streams/ndjson'
import path from 'path'
import { createInterface } from 'readline/promises'
import { Readable } from 'stream'
import type { ReadableStream as NodeReadableStream } from 'stream/web'
import { OrphanStreamEvent, writeStreamToJsonArray } from './orphan-client-stream'

const DEFAULT_DELETE_LIMIT = 1000000

const USAGE = `Usage:

  # writes orphaned objects found for each bucket to a JSON file. Nothing is changed or deleted.
  npm run orphan -- list

  # PERMANENTLY deletes orphaned S3 objects. This cannot be undone.
  npm run orphan -- delete

Environment variables are read from the shell, and from a .env.orphans file in the
project root if one exists (shell values take precedence).

Required environment variables:
  ADMIN_URL      Base URL of the storage admin API
  ADMIN_API_KEY  Admin API key, or a key scoped to just the orphan-objects endpoints
  TENANT_ID      Tenant ID that owns the bucket(s)
  BUCKET_ID      Bucket ID to scan, or a comma-separated list of bucket IDs

Optional environment variables:
  DELETE_LIMIT   Stop "delete" after roughly this many orphans per bucket (default: ${DEFAULT_DELETE_LIMIT})
  ORPHAN_BEFORE  ISO timestamp cutoff; only consider objects older than this (default: 1 hour ago)
`

type OrphanAction = 'list' | 'delete'

interface OrphanClientConfig {
  adminUrl: string
  adminApiKey: string
  tenantId: string

  // bucket id to search, can handle multiple comma delimited buckets (aaa,bbb,ccc)
  bucketId: string

  // limits the number of delete operations to avoid overwhelming our queue
  deleteLimit: number

  // optional cutoff override for orphan list/delete requests
  before?: string
}

interface FetchOrphanStreamOptions {
  action: OrphanAction
  adminApiKey?: string
  adminUrl: string
  before?: string
  bucketId: string
  tenantId: string
}

interface WriteListOrphanStreamOptions {
  requestStream: Readable
  cancel: () => void
  filePath: string
}

interface WriteDeleteOrphanStreamOptions {
  requestStream: Readable
  cancel: () => void
  deleteLimit: number
  filePath: string
}

const FILE_PATH = (operation: string, tenantId: string, bucketId: string) =>
  `../../orphan-reports/${operation}-${tenantId}-${bucketId}-${Date.now()}-orphan-objects.json`

export function parseConfig(env: NodeJS.ProcessEnv): OrphanClientConfig | string {
  const { ADMIN_URL, ADMIN_API_KEY, TENANT_ID, BUCKET_ID, DELETE_LIMIT, ORPHAN_BEFORE } = env
  const rawDeleteLimit = DELETE_LIMIT?.trim() || String(DEFAULT_DELETE_LIMIT)
  const deleteLimit = Number.parseInt(rawDeleteLimit, 10)

  if (!ADMIN_URL) return 'Please provide an admin URL'
  if (!ADMIN_API_KEY) return 'Please provide an admin API key'
  if (!TENANT_ID) return 'Please provide a tenant ID'
  if (!BUCKET_ID) return 'Please provide a bucket ID'
  if (!/^\d+$/.test(rawDeleteLimit) || !Number.isSafeInteger(deleteLimit) || deleteLimit <= 0) {
    return 'Please provide a valid positive integer for DELETE_LIMIT'
  }

  return {
    adminUrl: ADMIN_URL,
    adminApiKey: ADMIN_API_KEY,
    tenantId: TENANT_ID,
    bucketId: BUCKET_ID,
    deleteLimit,
    before: ORPHAN_BEFORE,
  }
}

export function resolveAdminUrl(
  baseUrl: string,
  requestPath: string,
  query?: Record<string, string | undefined>
): URL {
  const url = new URL(`${baseUrl.replace(/\/+$/, '')}/${requestPath.replace(/^\/+/, '')}`)

  for (const [key, value] of Object.entries(query ?? {})) {
    if (value !== undefined) {
      url.searchParams.set(key, value)
    }
  }

  return url
}

async function assertStreamResponse(response: Response, context: string) {
  if (!response.ok) {
    const body = await response.text()
    const details = body ? `: ${body}` : ''

    throw new Error(`${context} failed with ${response.status} ${response.statusText}${details}`)
  }

  if (!response.body) {
    throw new Error(`${context} returned an empty response body`)
  }
}

export async function fetchOrphanStream(options: FetchOrphanStreamOptions) {
  const requestPath = `/tenants/${options.tenantId}/buckets/${options.bucketId}/orphan-objects`
  const url = resolveAdminUrl(
    options.adminUrl,
    requestPath,
    options.action === 'list' ? { before: options.before } : undefined
  )
  const headers = new Headers()

  if (options.adminApiKey) {
    headers.set('ApiKey', options.adminApiKey)
  }

  const requestBody =
    options.action === 'delete'
      ? JSON.stringify({
          deleteS3Keys: true,
          before: options.before,
        })
      : undefined

  if (requestBody) {
    headers.set('Content-Type', 'application/json')
  }

  const controller = new AbortController()
  const response = await fetch(url, {
    method: options.action === 'list' ? 'GET' : 'DELETE',
    headers,
    body: requestBody,
    signal: controller.signal,
  })

  await assertStreamResponse(response, `${options.action.toUpperCase()} ${url}`)

  const stream = Readable.fromWeb(response.body as unknown as NodeReadableStream<Uint8Array>)
  let completed = false

  stream.once('end', () => {
    completed = true
  })

  stream.once('close', () => {
    if (!completed && !controller.signal.aborted) {
      controller.abort()
    }
  })

  return {
    stream,
    cancel: () => {
      if (!stream.destroyed) {
        stream.destroy()
      }

      if (!controller.signal.aborted) {
        controller.abort()
      }
    },
  }
}

export async function writeListOrphanStream(options: WriteListOrphanStreamOptions) {
  let cancelled = false
  const cancelRequest = () => {
    if (!cancelled) {
      cancelled = true
      options.cancel()
    }
  }

  const transformStream = new NdJsonTransform()
  options.requestStream.on('error', (err: Error) => {
    transformStream.emit('error', err)
  })

  const jsonStream = options.requestStream.pipe(transformStream)

  let itemCount = 0
  const countedStream = Readable.from(
    (async function* () {
      for await (const chunk of jsonStream as AsyncIterable<OrphanStreamEvent>) {
        if (chunk.event === 'data' && chunk.value && Array.isArray(chunk.value)) {
          itemCount += chunk.value.length
        }

        yield chunk
      }
    })(),
    { objectMode: true }
  )

  try {
    await writeStreamToJsonArray(countedStream, options.filePath)
  } finally {
    cancelRequest()
  }

  return { itemCount }
}

export async function writeDeleteOrphanStream(options: WriteDeleteOrphanStreamOptions) {
  let cancelled = false
  const cancelRequest = () => {
    if (!cancelled) {
      cancelled = true
      options.cancel()
    }
  }

  const transformStream = new NdJsonTransform()
  let deleteLimitReached = false

  options.requestStream.on('error', (err: Error) => {
    if (deleteLimitReached) {
      return
    }

    transformStream.emit('error', err)
  })

  const jsonStream = options.requestStream.pipe(transformStream)

  let itemCount = 0
  const limitedStream = Readable.from(
    (async function* () {
      for await (const chunk of jsonStream as AsyncIterable<OrphanStreamEvent>) {
        yield chunk

        if (chunk.event === 'data' && chunk.value && Array.isArray(chunk.value)) {
          itemCount += chunk.value.length

          if (itemCount >= options.deleteLimit) {
            deleteLimitReached = true
            console.log(
              `Delete limit of ${options.deleteLimit} reached. Stopping after this batch. Ensure these operations complete before queuing additional jobs.`
            )
            cancelRequest()
            return
          }
        }
      }
    })(),
    { objectMode: true }
  )

  try {
    await writeStreamToJsonArray(limitedStream, options.filePath)
  } finally {
    cancelRequest()
  }

  return { itemCount, deleteLimitReached }
}

async function promptYesNo(question: string): Promise<boolean> {
  const rl = createInterface({ input: process.stdin, output: process.stdout })

  try {
    // rl.question() never settles if the input closes (e.g. Ctrl+D) before an answer is
    // typed, so race it against the interface's close event and treat that as a "no".
    const answer = await new Promise<string>((resolve) => {
      rl.once('close', () => resolve(''))
      rl.question(question).then(resolve)
    })
    return answer.trim().toLowerCase() === 'y'
  } finally {
    rl.close()
  }
}

function confirmPermanentDeletion(buckets: string[]) {
  console.log(' ')
  console.log(`WARNING: this will PERMANENTLY delete orphaned objects in: ${buckets.join(', ')}`)
  console.log('This action cannot be undone.')
  return promptYesNo('Type "y" to continue, anything else to abort: ')
}

function failCli(message: string) {
  process.exitCode = 1
  console.error(message)
  console.error(' ')
  console.error(USAGE)
  return false
}

interface BucketSummary {
  bucketId: string
  filePath: string
  itemCount: number
  deleteLimitReached?: boolean
}

function printSummary(action: OrphanAction, summaries: BucketSummary[]) {
  const verb = action === 'list' ? 'found' : 'deleted'
  const total = summaries.reduce((sum, summary) => sum + summary.itemCount, 0)

  console.log(' ')
  console.log('Summary:')
  for (const summary of summaries) {
    const limitNote = summary.deleteLimitReached
      ? ' (delete limit reached, more orphans may remain)'
      : ''
    console.log(
      `  ${summary.bucketId}: ${summary.itemCount} orphan object(s) ${verb} -> ${summary.filePath}${limitNote}`
    )
  }
  console.log(`  Total: ${total} orphan object(s) ${verb} across ${summaries.length} bucket(s)`)
}

export async function main(
  env: NodeJS.ProcessEnv = process.env,
  argv: string[] = process.argv,
  confirmDeletion: (buckets: string[]) => Promise<boolean> = confirmPermanentDeletion
): Promise<boolean> {
  const action = argv[2]

  if (action === 'help' || action === '--help' || action === '-h') {
    console.log(USAGE)
    return true
  }

  if (action !== 'list' && action !== 'delete') {
    return failCli('Please provide an action: list or delete')
  }

  const config = parseConfig(env)
  if (typeof config === 'string') {
    return failCli(config)
  }

  const buckets = config.bucketId
    .split(',')
    .map((bucketId) => bucketId.trim())
    .filter(Boolean)

  if (action === 'delete') {
    const confirmed = await confirmDeletion(buckets)
    if (!confirmed) {
      process.exitCode = 1
      console.error('Aborted: deletion was not confirmed.')
      return false
    }
  }

  const summaries: BucketSummary[] = []

  for (const bucket of buckets) {
    console.log(' ')
    console.log(`${action} items in bucket ${bucket}...`)
    if (action === 'list') {
      summaries.push(await listOrphans(config, bucket))
    } else {
      summaries.push(await deleteS3Orphans(config, bucket))
    }
  }

  printSummary(action, summaries)

  return true
}

/**
 * List Orphan objects in a bucket
 * @param tenantId
 * @param bucketId
 */
async function listOrphans(config: OrphanClientConfig, bucketId: string): Promise<BucketSummary> {
  const { stream: requestStream, cancel } = await fetchOrphanStream({
    action: 'list',
    adminApiKey: config.adminApiKey,
    adminUrl: config.adminUrl,
    before: config.before,
    bucketId,
    tenantId: config.tenantId,
  })

  const filePath = path.resolve(__dirname, FILE_PATH('list', config.tenantId, bucketId))
  const { itemCount } = await writeListOrphanStream({ requestStream, cancel, filePath })

  return { bucketId, filePath, itemCount }
}

/**
 * Deletes S3 orphan objects in a bucket
 * @param tenantId
 * @param bucketId
 */
async function deleteS3Orphans(
  config: OrphanClientConfig,
  bucketId: string
): Promise<BucketSummary> {
  const { stream: requestStream, cancel } = await fetchOrphanStream({
    action: 'delete',
    adminApiKey: config.adminApiKey,
    adminUrl: config.adminUrl,
    before: config.before,
    bucketId,
    tenantId: config.tenantId,
  })

  const filePath = path.resolve(__dirname, FILE_PATH('delete', config.tenantId, bucketId))
  const { itemCount, deleteLimitReached } = await writeDeleteOrphanStream({
    requestStream,
    cancel,
    deleteLimit: config.deleteLimit,
    filePath,
  })

  return { bucketId, filePath, itemCount, deleteLimitReached }
}

if (typeof require !== 'undefined' && typeof module !== 'undefined' && require.main === module) {
  void main()
    .then((ok) => {
      if (ok) {
        console.log('Done')
      }
    })
    .catch((e) => {
      process.exitCode = 1
      console.error('Error:', e)
    })
}
