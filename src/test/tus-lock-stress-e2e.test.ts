import { AsyncLocalStorage } from 'node:async_hooks'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import { appendFileSync } from 'node:fs'
import { type ClientRequest, request as httpRequest } from 'node:http'
import { createConnection, createServer, type Server as NetServer, type Socket } from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'
import { TENANT_METASTORE_SCHEMA, TENANT_TUS_LOCKS_TABLE } from '@internal/metastore/collections'
import { logger } from '@internal/monitoring'
import { Client } from 'pg'
import { getConfig, parseTusLockType } from '../config'
import { mulberry32 } from './utils/random'
import {
  createTestLockTable,
  lockTestEndpoint,
  serviceLockTableOnPostgres,
  type TestLockTable,
} from './utils/tus-lock'

/**
 * Knobs. Every run takes the same seed, so that two runs of one commit ask for the same
 * things. TUS_LOCK_STRESS_SEED names another one, or says `random` for a seed of the run's
 * own, which the name of the suite then shows. A seed fixes what each client chooses for
 * the answers it gets. Timing is real, so the answers can still differ between two runs.
 * TUS_LOCK_STRESS_SECONDS is how long clients keep starting uploads in each scenario,
 * TUS_LOCK_STRESS_CLIENTS how many run side by side.
 */
const DEFAULT_SEED = 1104
const SEED =
  process.env.TUS_LOCK_STRESS_SEED === 'random'
    ? Math.floor(Math.random() * 2 ** 31)
    : Number(process.env.TUS_LOCK_STRESS_SEED) || DEFAULT_SEED
const ACTIVE_MS = (Number(process.env.TUS_LOCK_STRESS_SECONDS) || 6) * 1000
const CLIENTS = Number(process.env.TUS_LOCK_STRESS_CLIENTS) || 8
/** A file that gets one line of JSON per scenario: what the clients did and what they got. */
const REPORT_FILE = process.env.TUS_LOCK_STRESS_REPORT
/** Runs only the scenarios whose name contains this text. */
const ONLY_SCENARIO = process.env.TUS_LOCK_STRESS_SCENARIO

/** The lock protocol at a fifth of its production pace, with the same proportions. */
const LOCK_TIMINGS = {
  tusLockTickMs: 200,
  tusLockSelfFenceMs: 600,
  tusLockTakeoverAfterMs: 4000,
  tusLockAcquireTimeoutMs: 6000,
}

const REQUEST_TIMEOUT_MS = 20_000
const TUS_HEADERS = { 'tus-resumable': '1.0.0' }

type LockType = string
type Action = 'patch' | 'duel' | 'abort' | 'stall' | 'stale' | 'head'

/** What clients do next while the scenario is active, by weight. */
const ACTIONS: readonly (readonly [Action, number])[] = [
  ['patch', 45],
  ['duel', 20],
  ['abort', 15],
  ['head', 10],
  ['stale', 5],
  ['stall', 5],
]

interface Scenario {
  name: string
  /** `TUS_LOCK_TYPE` of each instance of the fleet. */
  fleet: LockType[]
  /** Whether the store of the metastore lock is stalled and cut while uploads run. */
  faults: boolean
}

/**
 * The fleets a deployment goes through: one driver everywhere, and the two halves of each
 * rolling deploy of a cutover, where instances of neighbouring configurations serve the
 * same uploads.
 */
const SCENARIOS: Scenario[] = [
  { name: 'a fleet on dynamodb', fleet: ['dynamodb', 'dynamodb', 'dynamodb'], faults: true },
  {
    name: 'a fleet on postgres-v2',
    fleet: ['postgres-v2', 'postgres-v2', 'postgres-v2'],
    faults: true,
  },
  {
    name: 'a rolling deploy from postgres to postgres+dynamodb',
    fleet: ['postgres', 'postgres+dynamodb'],
    faults: false,
  },
  {
    name: 'a rolling deploy from postgres+dynamodb to dynamodb',
    fleet: ['postgres+dynamodb', 'dynamodb'],
    faults: false,
  },
  {
    name: 'a rolling deploy from postgres to postgres+postgres-v2',
    fleet: ['postgres', 'postgres+postgres-v2'],
    faults: false,
  },
  {
    name: 'a rolling deploy from postgres+postgres-v2 to postgres-v2',
    fleet: ['postgres+postgres-v2', 'postgres-v2'],
    faults: false,
  },
]

/**
 * The whole service under random load: several instances on one lock table, an S3 backend,
 * and clients that send, abort, stall and race the requests of resumable uploads. Whatever
 * they do, an upload has one writer at a time, its offset never moves back, and the object
 * it becomes holds exactly the bytes that were sent.
 */
describe(`TUS uploads under random load (seed ${SEED})`, () => {
  let cleanup: (() => Promise<unknown>)[] = []

  afterEach(async () => {
    for (const step of cleanup.reverse()) {
      await step().catch(() => {})
    }
    cleanup = []
    vi.resetModules()
  })

  async function startFleet(fleet: LockType[], withFaults: boolean) {
    const drivers = new Set(fleet.flatMap((lockType) => lockType.split('+')))
    const writes = new WriteTracker()
    const tables: TestLockTable[] = []
    const faults: StoreFault[] = []
    const lockConfig: Record<string, unknown> = {}

    if (drivers.has('dynamodb')) {
      const table = await createTestLockTable('dynamodb')
      const proxy = await FaultProxy.start(new URL(lockTestEndpoint))
      tables.push(table)
      faults.push(proxy)
      cleanup.push(
        () => table.drop(),
        () => proxy.close()
      )
      Object.assign(lockConfig, {
        tusLockDynamoTable: table.tableName,
        tusLockDynamoEndpoint: proxy.url,
        tusLockDynamoRegion: 'us-east-1',
        tusLockDynamoAccessKeyId: 'test',
        tusLockDynamoSecretAccessKey: 'test',
      })
    }
    if (drivers.has('postgres-v2')) {
      const table = await serviceLockTableOnPostgres()
      const stall = await PostgresLockStall.start()
      tables.push(table)
      faults.push(stall)
      cleanup.push(
        () => table.drop(),
        () => stall.close()
      )
    }

    const instances: Instance[] = []
    for (const lockType of fleet) {
      const instance = await startInstance(lockType, lockConfig, writes)
      instances.push(instance)
      cleanup.push(() => instance.close())
    }

    return { instances, writes, tables, faults: withFaults ? faults : [] }
  }

  it.each(SCENARIOS.filter(({ name }) => !ONLY_SCENARIO || name.includes(ONLY_SCENARIO)))(
    'keeps one writer per upload and every byte in place on $name',
    async ({ fleet, faults }) => {
      const env = await startFleet(fleet, faults)
      const run = new StressRun(env.instances, SEED, env.writes)
      await run.createBucket()

      const activeUntil = performance.now() + ACTIVE_MS
      const chaos = injectFaults(env.faults, mulberry32(SEED ^ 0x5eed), activeUntil)
      await Promise.all([run.clients(CLIENTS, activeUntil), chaos])

      // Records whose release failed while the store was cut stay until someone asks for
      // the same upload. Asking once more for each takes them over and lets them go.
      const lockRecords = async () => {
        const counts = await Promise.all(env.tables.map((table) => table.recordCount()))
        return counts.reduce((sum, count) => sum + count, 0)
      }
      await sleep(500)
      if (env.faults.length > 0 && (await lockRecords()) > 0) {
        await run.askForEveryUpload()
      }
      await vi.waitFor(async () => expect(await lockRecords()).toBe(0), { timeout: 10_000 })

      const lockEvents = tally(env.instances.flatMap((instance) => instance.lockEvents))
      report({
        scenario: fleet.join(' | '),
        seed: SEED,
        uploads: run.finished,
        megabytes: Math.round(run.bytes / 1024 / 1024),
        violations: run.violations.length,
        overlaps: env.writes.overlaps.length,
        lostParts: run.lostParts,
        faults: (await chaos).join(' '),
        actions: tally(run.actions),
        answers: tally(run.answers),
        lockEvents,
      })

      expect({ seed: SEED, violations: run.violations }).toEqual({ seed: SEED, violations: [] })
      expect({ seed: SEED, overlaps: env.writes.overlaps }).toEqual({ seed: SEED, overlaps: [] })
      expect(run.finished).toBeGreaterThan(0)
      // No lock was taken over while its request could still write.
      expect(lockEvents.overrun ?? 0).toBe(0)
    },
    ACTIVE_MS + 150_000
  )

  /**
   * The harness itself: it must see two writers where the locks allow them. A fleet that
   * jumps from one driver to another shares no lock between its two halves, which is the
   * reason a cutover goes through the step that takes both.
   */
  it('sees two writers on one upload when the instances of a fleet share no lock', async () => {
    const env = await startFleet(['postgres', 'dynamodb'], false)
    const run = new StressRun(env.instances, SEED, env.writes, ['duel'])
    await run.createBucket()

    const until = performance.now() + 20_000
    while (env.writes.overlaps.length === 0 && performance.now() < until) {
      await run.upload().catch(() => {})
    }

    expect(env.writes.overlaps.length).toBeGreaterThan(0)
  }, 120_000)
})

/** One upload as its client knows it. */
interface Upload {
  name: string
  body: Buffer
  /** Path of the upload resource, the same on every instance. */
  path: string
  /** The offset the server last confirmed. */
  acked: number
  /** The furthest byte any request of this upload has put on the wire. */
  sent: number
  /** What the client did and was told, for the report of a violation. */
  trail: string[]
}

/** The clients of one scenario, and what they saw. */
class StressRun {
  readonly violations: string[] = []
  /** Uploads whose pending part was lost to a failed write: see `wentBack`. */
  readonly lostParts: string[] = []
  readonly actions: string[] = []
  readonly answers: string[] = []
  finished = 0
  bytes = 0

  private readonly uploads: Upload[] = []
  private readonly bucket = `tus-stress-${randomUUID()}`
  private authorization = ''
  /** Set once the scenario stops starting uploads: the ones underway are only completed. */
  private finishing = false
  /**
   * The generator of the client that is running. Each client draws from its own: with one
   * for all of them, which client gets the next number would depend on whose reply came
   * first, and a seed would not bring the same choices back.
   */
  private readonly ofClient = new AsyncLocalStorage<() => number>()
  /** For what runs outside a client. */
  private readonly ofRun: () => number

  constructor(
    private readonly instances: Instance[],
    private readonly seed: number,
    private readonly writes: WriteTracker,
    private readonly only?: Action[]
  ) {
    this.ofRun = mulberry32(seed)
  }

  private random(): number {
    return (this.ofClient.getStore() ?? this.ofRun)()
  }

  async createBucket() {
    this.authorization = `Bearer ${await getConfig().serviceKeyAsync}`
    const created = await fetch(`${this.instances[0].baseUrl}/bucket`, {
      method: 'POST',
      headers: { authorization: this.authorization, 'content-type': 'application/json' },
      body: JSON.stringify({ name: this.bucket }),
    })
    expect(created.status).toBe(200)
  }

  /** `count` clients, each sending one upload after another until `activeUntil`. */
  async clients(count: number, activeUntil: number) {
    const client = async () => {
      while (performance.now() < activeUntil) {
        await this.upload().catch((error) => {
          this.violations.push(`upload failed: ${error instanceof Error ? error.message : error}`)
        })
      }
    }
    const clients = Array.from({ length: count }, (_, index) =>
      this.ofClient.run(mulberry32(this.seed + index + 1), client)
    )
    await sleep(Math.max(0, activeUntil - performance.now()))
    this.finishing = true
    await Promise.all(clients)
  }

  /** One upload from creation to the object it becomes. */
  async upload() {
    const upload = await this.create()
    this.uploads.push(upload)

    for (let step = 0; upload.acked < upload.body.length; step++) {
      if (step > 500) {
        throw new Error(`${upload.name} did not complete in 500 steps`)
      }
      const action = this.nextAction()
      this.actions.push(action)
      upload.trail.push(`[${action}]`)
      await this[action](upload)
    }

    await this.verify(upload)
    this.finished++
    this.bytes += upload.body.length
  }

  /** A HEAD for every upload of the run, through whichever instance. */
  async askForEveryUpload() {
    await Promise.all(this.uploads.map((upload) => this.request(upload, { method: 'HEAD' })))
  }

  private nextAction(): Action {
    if (this.finishing) {
      return 'patch'
    }
    const actions = ACTIONS.filter(([action]) => !this.only || this.only.includes(action))
    let roll = this.random() * actions.reduce((sum, [, weight]) => sum + weight, 0)
    for (const [action, weight] of actions) {
      roll -= weight
      if (roll < 0) {
        return action
      }
    }
    return 'patch'
  }

  private async create(): Promise<Upload> {
    const name = `object-${randomUUID()}.bin`
    const body = randomBytes(this.size())
    const metadata = Object.entries({
      bucketName: this.bucket,
      objectName: name,
      contentType: 'application/octet-stream',
    })
      .map(([key, value]) => `${key} ${Buffer.from(value).toString('base64')}`)
      .join(',')

    for (let attempt = 0; attempt < 20; attempt++) {
      const response = await this.fetch(`${this.instance().baseUrl}${getConfig().tusPath}`, {
        method: 'POST',
        headers: {
          'upload-length': String(body.length),
          'upload-metadata': metadata,
          'x-upsert': 'true',
        },
      })
      const location = response?.headers.get('location')
      if (response?.status === 201 && location) {
        return { name, body, path: new URL(location).pathname, acked: 0, sent: 0, trail: [] }
      }
      await this.pause()
    }
    throw new Error(`${name} could not be created`)
  }

  /** Mostly small bodies, some that span several requests, a few that span two S3 parts. */
  private size(): number {
    const roll = this.random()
    if (roll < 0.6) return this.between(8 * 1024, 256 * 1024)
    if (roll < 0.93) return this.between(256 * 1024, 1536 * 1024)
    return this.between(5.2 * 1024 * 1024, 7 * 1024 * 1024)
  }

  // Actions

  /** Sends the next piece of the body. */
  private async patch(upload: Upload) {
    const chunk = this.nextChunk(upload)
    const response = await this.send(upload, this.instance(), upload.acked, chunk)

    if (response?.status === 204) {
      this.accept(upload, response, chunk.length)
    } else {
      await this.pause()
      await this.sync(upload)
    }
  }

  /**
   * Two requests for the same offset on two instances. At most one may move the upload.
   * The other is refused, or is asked to finish before it wrote anything.
   */
  private async duel(upload: Upload) {
    const remaining = upload.body.length - upload.acked
    if (remaining < 2 || this.instances.length < 2) {
      return this.patch(upload)
    }

    const [first, second] = this.twoInstances()
    const long = this.nextChunk(upload, 2)
    const short = long.subarray(0, this.between(1, long.length - 1))
    const offset = upload.acked
    const responses = await Promise.all([
      this.send(upload, first, offset, long),
      this.send(upload, second, offset, short),
    ])

    const moved = responses.flatMap((response) => {
      const reached = Number(response?.headers.get('upload-offset'))
      return response?.status === 204 && reached > offset ? [reached] : []
    })
    if (moved.length > 1) {
      this.violation(upload, `two requests were accepted at offset ${offset}`)
    }

    await this.sync(upload)
    if (moved.length === 1 && upload.acked !== moved[0]) {
      this.violation(
        upload,
        `offset is ${upload.acked} after the one request accepted at ${offset} reached ${moved[0]}`
      )
    }
  }

  /** A request that dies after part of its body. */
  private async abort(upload: Upload) {
    const pending = this.open(upload, this.instance())
    if (!pending) {
      return this.patch(upload)
    }
    await sleep(this.between(0, 150))
    pending.request.destroy()
    await pending.answered
    await this.sync(upload)
  }

  /**
   * A request that goes quiet after part of its body, and a second client that asks where
   * the upload stands. The server has to take the upload away from the quiet request.
   */
  private async stall(upload: Upload) {
    const pending = this.open(upload, this.instance())
    if (!pending) {
      return this.patch(upload)
    }
    await sleep(this.between(100, 400))
    await this.sync(upload)
    pending.request.destroy()
    await pending.answered
    await this.sync(upload)
  }

  /** A request for an offset the upload is not at. It must never be accepted. */
  private async stale(upload: Upload) {
    const offset = upload.acked + (upload.acked > 0 && this.random() < 0.5 ? -1 : 1)
    const chunk = upload.body.subarray(offset, offset + this.between(1, 4096))
    if (chunk.length === 0) {
      return this.patch(upload)
    }

    const response = await this.send(upload, this.instance(), offset, chunk, false)
    if (response?.status === 204) {
      this.violation(upload, `accepted offset ${offset} while at ${upload.acked}`)
    }
    await this.sync(upload)
  }

  private head(upload: Upload) {
    return this.sync(upload)
  }

  // Requests

  /** Asks for the offset until the server gives it, and checks that it makes sense. */
  private async sync(upload: Upload) {
    for (let attempt = 0; attempt < 100; attempt++) {
      const response = await this.request(upload, { method: 'HEAD' })
      const offset = Number(response?.headers.get('upload-offset') ?? Number.NaN)
      if (response?.status === 200 && Number.isSafeInteger(offset)) {
        if (offset < upload.acked) {
          this.wentBack(upload, offset)
        }
        if (offset > upload.sent) {
          this.violation(upload, `offset ${offset} is past the ${upload.sent} sent`)
        }
        upload.acked = offset
        return
      }
      await this.pause()
    }
    throw new Error(`${upload.name}: no offset from the server after 100 attempts`)
  }

  /** A whole PATCH. `counts` is false for a request that is not meant to move the upload. */
  private send(upload: Upload, instance: Instance, offset: number, chunk: Buffer, counts = true) {
    if (counts) {
      upload.sent = Math.max(upload.sent, offset + chunk.length)
    }
    return this.request(
      upload,
      {
        method: 'PATCH',
        headers: {
          'upload-offset': String(offset),
          'content-type': 'application/offset+octet-stream',
        },
        body: chunk as Buffer<ArrayBuffer>,
      },
      instance
    )
  }

  /** A PATCH that announces a piece of the body and sends only the start of it. */
  private open(upload: Upload, instance: Instance) {
    const chunk = this.nextChunk(upload, 2)
    if (chunk.length < 2) {
      return undefined
    }
    const start = chunk.subarray(0, this.between(1, chunk.length - 1))
    upload.sent = Math.max(upload.sent, upload.acked + start.length)

    const request: ClientRequest = httpRequest(`${instance.baseUrl}${upload.path}`, {
      method: 'PATCH',
      headers: {
        ...TUS_HEADERS,
        authorization: this.authorization,
        'upload-offset': String(upload.acked),
        'content-type': 'application/offset+octet-stream',
        'content-length': String(chunk.length),
      },
    })
    const sending = `PATCH@${this.instances.indexOf(instance)} ${upload.acked}+${start.length} of ${chunk.length}`
    const answered = new Promise<void>((resolve) => {
      request.on('response', (response) => {
        this.answers.push(`PATCH(partial) ${response.statusCode}`)
        upload.trail.push(
          `${sending} → ${response.statusCode} ${response.headers['upload-offset'] ?? ''}`
        )
        response.resume()
      })
      request.on('error', () => {})
      request.on('close', () => {
        upload.trail.push(`${sending} closed`)
        resolve()
      })
    })
    request.write(start)
    return { request, answered }
  }

  private async request(upload: Upload, init: RequestInit, instance = this.instance()) {
    const response = await this.fetch(`${instance.baseUrl}${upload.path}`, init)
    this.answers.push(`${init.method} ${response?.status ?? 'failed'}`)
    const at = new Headers(init.headers).get('upload-offset')
    const size = init.body ? `+${(init.body as Buffer).length}` : ''
    upload.trail.push(
      `${init.method}@${this.instances.indexOf(instance)}${at === null ? '' : ` ${at}${size}`} ` +
        `→ ${response?.status ?? 'failed'} ${response?.headers.get('upload-offset') ?? ''}`.trimEnd()
    )
    return response
  }

  /**
   * The offset moved back. The store allows one case, which no lock can prevent: a request
   * that resumes an upload takes the pending part off S3 before it sends it again with
   * the new bytes, so a write that fails in between loses the part (a client that is gone
   * before the server starts on its request fails that way). The bytes are sent again and
   * the object is still checked. Any other step back is a violation.
   */
  private wentBack(upload: Upload, offset: number) {
    const lastWrite = this.writes.history(upload.name).at(-1)
    if (lastWrite?.includes('failed')) {
      this.lostParts.push(`${upload.name}: ${upload.acked} to ${offset} after ${lastWrite}`)
    } else {
      this.violation(upload, `offset went back from ${upload.acked} to ${offset}`)
    }
  }

  /** Records a broken invariant with the last steps of the upload and its writes. */
  private violation(upload: Upload, what: string) {
    this.violations.push(
      `${upload.name}: ${what}; client: ${upload.trail.slice(-12).join(', ')}; ` +
        `writes: ${this.writes.history(upload.name).slice(-8).join(', ')}`
    )
  }

  /** A request that gives `undefined` instead of throwing when it gets no answer. */
  private async fetch(url: string, init: RequestInit) {
    try {
      const response = await fetch(url, {
        ...init,
        headers: { ...TUS_HEADERS, authorization: this.authorization, ...init.headers },
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      })
      if (init.method !== 'GET') {
        await response.arrayBuffer()
      }
      return response
    } catch (error) {
      if (error instanceof Error && error.name === 'TimeoutError') {
        this.violations.push(`${init.method} ${new URL(url).pathname} got no answer in time`)
      }
      return undefined
    }
  }

  private accept(upload: Upload, response: Response, sent: number) {
    const offset = Number(response.headers.get('upload-offset'))
    if (offset !== upload.acked + sent) {
      this.violation(upload, `${sent} bytes accepted at ${upload.acked}, offset is now ${offset}`)
    }
    upload.acked = offset
  }

  /** The object must be there, with the bytes that were sent and nothing else. */
  private async verify(upload: Upload) {
    const url = `${this.instance().baseUrl}/object/${this.bucket}/${upload.name}`

    for (let attempt = 0; attempt < 10; attempt++) {
      const response = await this.fetch(url, { method: 'GET' })
      if (response?.status === 200) {
        const stored = Buffer.from(await response.arrayBuffer())
        if (!stored.equals(upload.body)) {
          this.violation(
            upload,
            `object differs from what was sent (${stored.length} bytes, ${digest(stored)}, ` +
              `sent ${upload.body.length}, ${digest(upload.body)}, ` +
              `first difference at ${firstDifference(stored, upload.body)})`
          )
        }
        return
      }
      await response?.arrayBuffer().catch(() => {})

      // The request that sent the last byte may have died before it made the object:
      // an empty request at the end of the upload makes it.
      this.actions.push('finalize')
      await this.send(upload, this.instance(), upload.body.length, Buffer.alloc(0))
      await this.pause()
    }
    this.violation(upload, 'complete, but there is no object')
  }

  // Choices

  /** The next piece of the body: at least `atLeast` bytes where that many are left. */
  private nextChunk(upload: Upload, atLeast = 1): Buffer {
    const remaining = upload.body.length - upload.acked
    const length = Math.max(
      Math.min(atLeast, remaining),
      Math.round(remaining * (0.15 + this.random() * 0.85))
    )
    return upload.body.subarray(upload.acked, upload.acked + length)
  }

  private instance(): Instance {
    return this.instances[Math.floor(this.random() * this.instances.length)]
  }

  private twoInstances(): [Instance, Instance] {
    const first = Math.floor(this.random() * this.instances.length)
    const step = 1 + Math.floor(this.random() * (this.instances.length - 1))
    return [this.instances[first], this.instances[(first + step) % this.instances.length]]
  }

  private between(min: number, max: number): number {
    return Math.floor(min + this.random() * (max - min + 1))
  }

  private pause() {
    return sleep(this.between(20, 200))
  }
}

/** One storage-api instance of the fleet. */
interface Instance {
  baseUrl: string
  /** The `event` of every lock metric this instance recorded. */
  lockEvents: string[]
  close(): Promise<void>
}

/**
 * Starts the service on a module graph of its own, as a separate process would have: its
 * own configuration, pools, pub/sub connection and lockers.
 */
async function startInstance(
  lockType: LockType,
  lockConfig: Record<string, unknown>,
  writes: WriteTracker
): Promise<Instance> {
  vi.resetModules()
  const configModule = await import('../config')
  configModule.setEnvPaths(['.env.test', '.env'])
  configModule.getConfig({ reload: true })
  configModule.mergeConfig({
    storageBackendType: 's3',
    // The smallest part S3 takes, so that the larger uploads span two of them.
    tusPartSize: 5,
    tusLockDrivers: parseTusLockType(lockType),
    ...LOCK_TIMINGS,
    ...lockConfig,
  })

  const [
    { startSyncQueueForTesting },
    { buildHandlers, storageQueues },
    { PgTenantConnection, PubSub },
    { closeMetastores },
    metrics,
    tus,
  ] = await Promise.all([
    import('../internal/queue'),
    import('../storage/events'),
    import('../internal/database'),
    import('../internal/metastore/instance'),
    import('../internal/monitoring/metrics'),
    import('../storage/protocols/tus'),
  ])
  await startSyncQueueForTesting({ queues: storageQueues, handlers: buildHandlers() })
  // Instances on the advisory lock ask each other to let go of an upload over pub/sub.
  await PubSub.start()

  const lockEvents: string[] = []
  vi.spyOn(metrics.tusLockEvents, 'add').mockImplementation((_value, attributes) => {
    if (typeof attributes?.event === 'string') {
      lockEvents.push(attributes.event)
    }
  })
  writes.watch(tus.S3Store, lockType)

  const { default: build } = await import('../app')
  const server = build({ loggerInstance: logger })
  const baseUrl = await server.listen({ host: '127.0.0.1', port: 0 })

  return {
    baseUrl,
    lockEvents,
    close: async () => {
      server.server.closeAllConnections()
      await server.close()
      // What the process closes at shutdown, after its servers. Every instance has tenant
      // pools of its own, which nothing else could reach once the next one is loaded.
      await closeMetastores()
      await PgTenantConnection.stop()
      await PubSub.close()
    },
  }
}

/**
 * Sees every write of the TUS store, on every instance, and records the uploads that had
 * two of them underway at once. A write runs under the lock of its upload, from before
 * the first byte goes to S3 until the last call has settled.
 */
class WriteTracker {
  readonly overlaps: string[] = []
  private readonly writing = new Map<string, number>()
  private readonly outcomes = new Map<string, string[]>()

  watch(store: { prototype: { write(...args: never[]): Promise<number> } }, instance: string) {
    const tracker = this
    const write = store.prototype.write as (...args: unknown[]) => Promise<number>

    store.prototype.write = async function (this: unknown, ...args: unknown[]) {
      const id = String(args[1])
      const writers = (tracker.writing.get(id) ?? 0) + 1
      tracker.writing.set(id, writers)
      if (writers > 1) {
        tracker.overlaps.push(id)
      }
      const outcomes = tracker.outcomes.get(id) ?? []
      tracker.outcomes.set(id, outcomes)
      try {
        const offset = await write.apply(this, args)
        outcomes.push(`${instance} ${args[2]} → ${offset}`)
        return offset
      } catch (error) {
        outcomes.push(
          `${instance} ${args[2]} failed (${error instanceof Error ? error.message : error})`
        )
        throw error
      } finally {
        tracker.writing.set(id, (tracker.writing.get(id) ?? 1) - 1)
      }
    } as typeof store.prototype.write
  }

  /** How the writes of the upload of an object ended, in the order they ended. */
  history(objectName: string): string[] {
    for (const [id, outcomes] of this.outcomes) {
      if (id.includes(objectName)) {
        return outcomes
      }
    }
    return []
  }
}

/** A way to make the store of the locks misbehave. */
interface StoreFault {
  /** Nothing gets an answer for this long. */
  stall(ms: number): Promise<void>
  /** Every open connection is cut. */
  drop(): void | Promise<void>
}

/**
 * Stalls and cuts the lock store at random until `until`: mostly for less than the lock
 * tolerates, sometimes for long enough that holders give up, now and then for longer than
 * a call waits for its answer. Returns what it did.
 */
async function injectFaults(faults: StoreFault[], random: () => number, until: number) {
  const done: string[] = []
  const between = (min: number, max: number) => Math.floor(min + random() * (max - min))

  while (faults.length > 0 && performance.now() < until) {
    await sleep(between(500, 2000))
    const fault = faults[between(0, faults.length)]
    const roll = random()

    if (roll < 0.15) {
      await fault.drop()
      done.push('drop')
      continue
    }
    const ms =
      roll < 0.5 ? between(150, 450) : roll < 0.88 ? between(700, 1300) : between(2200, 2800)
    done.push(`stall:${ms}`)
    await fault.stall(ms)
  }
  return done
}

/** A TCP relay in front of DynamoDB that can hold everything back for a while, or hang up. */
class FaultProxy implements StoreFault {
  private readonly sockets = new Set<Socket>()
  private held: (() => void)[] | undefined

  private constructor(
    private readonly server: NetServer,
    readonly url: string
  ) {}

  static async start(target: URL): Promise<FaultProxy> {
    const server = createServer()
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const address = server.address()
    if (!address || typeof address === 'string') {
      throw new Error('missing proxy listener')
    }

    const proxy = new FaultProxy(server, `http://127.0.0.1:${address.port}`)
    server.on('connection', (client) => {
      const upstream = createConnection(Number(target.port), target.hostname)
      proxy.relay(client, upstream)
      proxy.relay(upstream, client)
    })
    return proxy
  }

  async stall(ms: number) {
    this.held = []
    await sleep(ms)
    const held = this.held
    this.held = undefined
    for (const forward of held) {
      forward()
    }
  }

  drop() {
    for (const socket of this.sockets) {
      socket.destroy()
    }
  }

  async close() {
    this.drop()
    await new Promise<void>((resolve) => this.server.close(() => resolve()))
  }

  private relay(from: Socket, to: Socket) {
    this.sockets.add(from)
    from.on('data', (chunk) => {
      const forward = () => {
        if (!to.destroyed) {
          to.write(chunk)
        }
      }
      if (this.held) {
        this.held.push(forward)
      } else {
        forward()
      }
    })
    from.on('error', () => {})
    from.on('close', () => {
      this.sockets.delete(from)
      to.destroy()
    })
  }
}

/**
 * Makes every call on the Postgres lock table wait, by holding the table locked, and cuts
 * the connections of the calls that wait. Other tables are left alone: only the lock
 * store is slow or gone, not the database.
 */
class PostgresLockStall implements StoreFault {
  private constructor(
    private readonly client: Client,
    private readonly table: string
  ) {}

  static async start(): Promise<PostgresLockStall> {
    const client = new Client({ connectionString: getConfig().databaseURL })
    await client.connect()
    return new PostgresLockStall(client, `"${TENANT_METASTORE_SCHEMA}"."${TENANT_TUS_LOCKS_TABLE}"`)
  }

  async stall(ms: number) {
    await this.holdingTheTable(() => sleep(ms))
  }

  /** Lets calls queue up behind the locked table, then ends the connection of each one. */
  async drop() {
    await this.holdingTheTable(async () => {
      await sleep(100)
      await this.client.query(
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
          WHERE pid <> pg_backend_pid() AND datname = current_database()
            AND state = 'active' AND wait_event_type = 'Lock' AND query ILIKE $1`,
        [`%${TENANT_TUS_LOCKS_TABLE}%`]
      )
    })
  }

  close() {
    return this.client.end()
  }

  private async holdingTheTable(fn: () => Promise<unknown>) {
    await this.client.query('BEGIN')
    try {
      await this.client.query(`LOCK TABLE ${this.table} IN ACCESS EXCLUSIVE MODE`)
      await fn()
    } finally {
      await this.client.query('ROLLBACK')
    }
  }
}

function report(summary: Record<string, unknown>) {
  if (REPORT_FILE) {
    appendFileSync(REPORT_FILE, `${JSON.stringify(summary)}\n`)
  }
}

function tally(values: string[]): Record<string, number> {
  const counts: Record<string, number> = {}
  for (const value of values.sort()) {
    counts[value] = (counts[value] ?? 0) + 1
  }
  return counts
}

function digest(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex').slice(0, 12)
}

function firstDifference(a: Buffer, b: Buffer): number {
  const length = Math.min(a.length, b.length)
  for (let i = 0; i < length; i++) {
    if (a[i] !== b[i]) {
      return i
    }
  }
  return length
}
