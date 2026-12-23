import { randomBytes, randomUUID } from 'node:crypto'
import {
  type ClientRequest,
  createServer,
  type IncomingMessage,
  request,
  type ServerResponse,
} from 'node:http'
import { createAgent } from '@internal/http'
import { logger } from '@internal/monitoring'
import { type TusLockEvent, tusLockEvents } from '@internal/monitoring/metrics'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import type { MetadataValue } from '@tus/s3-store'
import { MemoryKvStore, Server, Upload } from '@tus/server'
import Fastify, { type FastifyInstance } from 'fastify'
import * as tus from 'tus-js-client'
import { getConfig, parseTusLockType } from '../config'
import type { MultiPartRequest } from '../http/routes/tus/lifecycle'
import { MetastoreLock, MetastoreLocker } from '../storage/protocols/tus/lockers/metastore-locker'
import { S3Store } from '../storage/protocols/tus/s3-store'
import { UploadId } from '../storage/protocols/tus/upload-id'
import {
  createTestLockTable,
  lockTestEndpoint,
  serviceLockTableOnPostgres,
  type TestLockTable,
} from './utils/tus-lock'

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

/**
 * The real TUS server and S3 store on the metastore lock, against an S3 that accepts a part
 * and then stays silent until the test lets it answer. This is the case the lock exists
 * for: a request that was told to stop while one of its writes is still in flight.
 */
describe.each(['dynamodb', 'postgres'] as const)(
  'TUS upload on the %s lock with a pending S3 part',
  (backend) => {
    const T = {
      tickMs: 150,
      selfFenceMs: 450,
      takeoverAfterMs: 1200,
      acquireTimeoutMs: 8000,
      pollMs: 50,
      callTimeoutMs: 500,
      releaseRetryDelayMs: 20,
    } as const
    const partSize = 5 * 1024 * 1024

    let table: TestLockTable
    let routes: typeof import('../http/routes/tus')
    let app: FastifyInstance
    let patch: ClientRequest | undefined
    let events: TusLockEvent[] = []
    let cleanup: (() => Promise<void>)[] = []

    const count = (event: TusLockEvent) => events.filter((e) => e === event).length

    beforeAll(async () => {
      table = await createTestLockTable(backend)
      getConfig({ reload: true })
      routes = await import('../http/routes/tus')
    })

    afterAll(async () => {
      await table?.drop()
    })

    beforeEach(() => {
      events = []
      cleanup = []
      vi.spyOn(tusLockEvents, 'add').mockImplementation((_value, attributes) => {
        events.push(attributes?.event as TusLockEvent)
      })
      app = Fastify()
      app.addContentTypeParser('application/offset+octet-stream', (_req, _body, done) => done(null))
    })

    afterEach(async () => {
      patch?.destroy()
      for (const step of cleanup.reverse()) {
        await step()
      }
      app.server.closeAllConnections()
      await app.close()
    })

    /** An S3 that takes every part and answers it only when told to. */
    async function startSilentS3() {
      const pendingParts: ServerResponse[] = []
      const partReceived = vi.fn()
      const s3 = createServer((req, res) => {
        const url = new URL(req.url ?? '/', 'http://localhost')
        if (req.method === 'PUT' && url.searchParams.has('partNumber')) {
          req.resume()
          req.on('end', () => {
            pendingParts.push(res)
            partReceived()
          })
        } else if (req.method === 'PUT') {
          // The buffered tail of an aborted request.
          req.resume()
          req.on('end', () => {
            res.writeHead(200, { ETag: '"tail"' })
            res.end()
          })
        } else if (req.method === 'GET' && url.searchParams.has('uploadId')) {
          res.end('<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>')
        } else {
          res.writeHead(404)
          res.end('<Error><Code>NoSuchKey</Code></Error>')
        }
      })
      await new Promise<void>((resolve) => s3.listen(0, '127.0.0.1', resolve))
      cleanup.push(async () => {
        s3.closeAllConnections()
        await new Promise<void>((resolve) => s3.close(() => resolve()))
      })

      const address = s3.address()
      if (!address || typeof address === 'string') {
        throw new Error('missing S3 listener')
      }

      return {
        endpoint: `http://127.0.0.1:${address.port}`,
        partReceived,
        pendingParts,
        answerParts: () => {
          for (const res of pendingParts.splice(0)) {
            res.writeHead(200, { ETag: '"part"' })
            res.end()
          }
        },
      }
    }

    /** A PATCH of four parts that sends a bit more than one and then stalls. */
    async function startStalledUpload() {
      const s3 = await startSilentS3()
      const agent = createAgent('tus_metastore_lock_test', { maxSockets: 4 })
      const handler = new NodeHttpHandler({ ...agent, socketTimeout: 30_000 })
      cleanup.push(async () => handler.destroy())

      const cache = new MemoryKvStore<MetadataValue>()
      const store = new S3Store({
        partSize,
        cache,
        maxConcurrentPartUploads: 1,
        useTags: false,
        s3ClientConfig: {
          bucket: 'lock-test',
          region: 'us-east-1',
          endpoint: s3.endpoint,
          forcePathStyle: true,
          credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
          maxAttempts: 1,
          requestHandler: handler,
        },
      })
      let write: Promise<number> | undefined
      const originalWrite = store.write.bind(store)
      vi.spyOn(store, 'write').mockImplementation((...args) => {
        write = originalWrite(...args)
        return write
      })
      cleanup.push(async () => {
        s3.answerParts()
        await write?.catch(() => {})
      })

      const id = new UploadId({
        tenant: 'tenant-e2e',
        bucket: randomUUID(),
        objectName: 'pending-part',
        version: randomUUID(),
      }).toString()
      await cache.set(id, {
        'upload-id': 'pending-upload',
        'tus-version': '1.0.0',
        file: new Upload({ id, size: partSize * 4, offset: 0 }),
      })

      // Two instances: the one serving the stalled PATCH and the one serving the retry.
      const holder = table.link()
      const holderLink = holder.link
      const holderLocker = new MetastoreLocker({ ...T, locks: holder.locks })
      const waiterLocker = new MetastoreLocker({ ...T, locks: table.link().locks })
      cleanup.push(async () => {
        await Promise.all([holderLocker.close(), waiterLocker.close()])
      })

      const tusServer = new Server({
        path: '/upload',
        datastore: store,
        getFileIdFromRequest: () => id,
        lockDrainTimeout: 200,
        locker: (rawReq) => {
          const req = rawReq.runtime?.node?.req as MultiPartRequest
          // As the TUS routes hand a request to its lock.
          return holderLocker.forRequest({
            tenantId: req.upload.tenantId,
            abort: (reason) => {
              req.executionError ??= reason
              req.destroy(reason)
            },
          })
        },
      })

      const incoming = Promise.withResolvers<IncomingMessage>()
      app.patch('/upload/file', async (req, res) => {
        ;(req.raw as MultiPartRequest).upload = {
          tenantId: 'tenant-e2e',
        } as MultiPartRequest['upload']
        incoming.resolve(req.raw)
        await routes.handleTusRequestWithIdleTimeout(tusServer, req, res)
      })
      const baseUrl = await app.listen({ port: 0, host: '127.0.0.1' })

      patch = request(`${baseUrl}/upload/file`, {
        method: 'PATCH',
        headers: {
          'Tus-Resumable': '1.0.0',
          'Upload-Offset': '0',
          'Content-Type': 'application/offset+octet-stream',
          'Content-Length': String(partSize * 4),
          Connection: 'close',
        },
      })
      patch.on('error', () => {})
      patch.write(Buffer.alloc(partSize + 1024))

      await vi.waitFor(() => expect(s3.partReceived).toHaveBeenCalledOnce(), { timeout: 5000 })

      const lockKey = (waiterLocker.newLock(id) as MetastoreLock).key
      const holderOwner = (await table.record(lockKey))?.row.owner
      expect(holderOwner).toBeDefined()

      return {
        s3,
        id,
        lockKey,
        holderOwner,
        holderLink,
        waiterLocker,
        raw: (await incoming.promise) as MultiPartRequest,
        isWriting: () => s3.pendingParts.length > 0,
      }
    }

    it('hands the lock over only after the pending part has settled', async () => {
      const upload = await startStalledUpload()

      // The client retries on another instance while its first PATCH is still open.
      const retry = upload.waiterLocker.newLock(upload.id) as MetastoreLock
      let acquiredAt = 0
      const waiting = retry
        .lock(new AbortController().signal, () => {})
        .then(() => {
          acquiredAt = performance.now()
        })

      // Well past takeoverAfterMs: the PATCH was asked to finish and then aborted by the
      // server, but S3 has not answered its part, so it still holds the lock and says so.
      await sleep(T.takeoverAfterMs + 500)
      const record = await table.record(upload.lockKey)
      expect(acquiredAt).toBe(0)
      expect(upload.isWriting()).toBe(true)
      expect(record?.row.owner).toBe(upload.holderOwner)
      expect(record?.row.releaseRequestedAt).toBeDefined()
      // Every answer is a write of the record.
      expect(upload.holderLink.calls.write).toBeGreaterThanOrEqual(5)

      const settledAt = performance.now()
      upload.s3.answerParts()
      await waiting

      expect(acquiredAt).toBeGreaterThanOrEqual(settledAt)
      expect((await table.record(upload.lockKey))?.row.owner).toBe(retry.owner)
      expect(count('kick_received')).toBe(1)
      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)
      expect(count('self_abort')).toBe(0)

      await retry.unlock()
      expect(await table.recordCount()).toBe(0)
    }, 20_000)

    it('destroys the request when the lock cannot be verified and still releases after the part', async () => {
      const upload = await startStalledUpload()

      upload.holderLink.mode = 'down'
      await vi.waitFor(() => expect(upload.raw.destroyed).toBe(true), { timeout: 2000 })
      expect(upload.raw.executionError).toMatchObject({
        message: 'TUS upload lock could not be verified',
        httpStatusCode: 503,
      })
      expect(count('self_abort')).toBe(1)

      // The request is gone, its part is not: the lock stays where it is.
      const retry = upload.waiterLocker.newLock(upload.id) as MetastoreLock
      let acquired = false
      const waiting = retry
        .lock(new AbortController().signal, () => {})
        .then(() => {
          acquired = true
        })
      upload.holderLink.mode = 'ok'

      await sleep(T.takeoverAfterMs + 500)
      expect(acquired).toBe(false)
      expect(upload.isWriting()).toBe(true)
      expect((await table.record(upload.lockKey))?.row.owner).toBe(upload.holderOwner)

      upload.s3.answerParts()
      await waiting

      expect(count('takeover')).toBe(0)
      expect(count('overrun')).toBe(0)

      await retry.unlock()
      expect(await table.recordCount()).toBe(0)
    }, 20_000)

    it('is taken over once the instance holding it is gone for good', async () => {
      const upload = await startStalledUpload()

      // Killed instance: nothing answers on its behalf any more.
      upload.holderLink.mode = 'down'

      const retry = upload.waiterLocker.newLock(upload.id) as MetastoreLock
      const startedAt = performance.now()
      await retry.lock(new AbortController().signal, () => {})
      const waited = performance.now() - startedAt

      expect(waited).toBeGreaterThanOrEqual(T.takeoverAfterMs)
      expect(waited).toBeLessThan(T.takeoverAfterMs + 1000)
      expect((await table.record(upload.lockKey))?.row.owner).toBe(retry.owner)
      expect(count('takeover')).toBe(1)

      await retry.unlock()
    }, 20_000)
  }
)

/**
 * The whole service, S3 backend and all, on each metastore lock driver: alone, and next to
 * the advisory lock as during a cutover.
 */
describe.each([
  { lockType: 'dynamodb', onPostgres: false },
  { lockType: 'postgres+dynamodb', onPostgres: false },
  { lockType: 'postgres-v2', onPostgres: true },
  { lockType: 'postgres+postgres-v2', onPostgres: true },
])('TUS resumable uploads with TUS_LOCK_TYPE=$lockType', ({ lockType, onPostgres }) => {
  let table: TestLockTable
  let server: FastifyInstance
  let baseUrl: string
  let tusEndpoint: string
  let authorization: string
  let bucketName: string
  const openRequests: ClientRequest[] = []

  beforeAll(async () => {
    table = onPostgres ? await serviceLockTableOnPostgres() : await createTestLockTable()

    vi.resetModules()
    const configModule = await import('../config')
    configModule.setEnvPaths(['.env.test', '.env'])
    configModule.getConfig({ reload: true })
    configModule.mergeConfig({
      storageBackendType: 's3',
      tusLockDrivers: parseTusLockType(lockType),
      tusLockDynamoTable: table.tableName,
      tusLockDynamoEndpoint: lockTestEndpoint,
      tusLockDynamoRegion: 'us-east-1',
      tusLockDynamoAccessKeyId: 'test',
      tusLockDynamoSecretAccessKey: 'test',
      // The table exists: this only proves that asking again at startup is harmless.
      tusLockDynamoCreateTable: true,
      tusLockTickMs: 200,
      tusLockSelfFenceMs: 600,
      tusLockTakeoverAfterMs: 7000,
      tusLockAcquireTimeoutMs: 9000,
    })

    const [{ startSyncQueueForTesting }, { buildHandlers, storageQueues }] = await Promise.all([
      import('../internal/queue'),
      import('../storage/events'),
    ])
    await startSyncQueueForTesting({ queues: storageQueues, handlers: buildHandlers() })

    const appModule = await import('../app')
    server = appModule.default({ loggerInstance: logger })
    baseUrl = await server.listen({ host: '127.0.0.1', port: 0 })

    const config = configModule.getConfig()
    tusEndpoint = `${baseUrl}${config.tusPath}`
    authorization = `Bearer ${await config.serviceKeyAsync}`
  })

  afterAll(async () => {
    await server?.close()
    // The service keeps its metastores until the process shuts down.
    const { closeMetastores } = await import('../internal/metastore/instance')
    await closeMetastores()
    vi.resetModules()
    await table?.drop()
  })

  beforeEach(async () => {
    bucketName = `tus-lock-${randomUUID()}`
    const created = await fetch(`${baseUrl}/bucket`, {
      method: 'POST',
      headers: { authorization, 'content-type': 'application/json' },
      body: JSON.stringify({ name: bucketName }),
    })
    expect(created.status).toBe(200)
  })

  afterEach(() => {
    for (const req of openRequests.splice(0)) {
      req.destroy()
    }
  })

  const metadata = (objectName: string) =>
    Object.entries({ bucketName, objectName, contentType: 'application/octet-stream' })
      .map(([key, value]) => `${key} ${Buffer.from(value).toString('base64')}`)
      .join(',')

  async function download(objectName: string) {
    const response = await fetch(`${baseUrl}/object/${bucketName}/${objectName}`, {
      headers: { authorization },
    })
    expect(response.status).toBe(200)
    return Buffer.from(await response.arrayBuffer())
  }

  it('uploads an object in many small requests and leaves no lock behind', async () => {
    const objectName = `chunked-${randomUUID()}.bin`
    const body = randomBytes(300 * 1024)

    const result = await new Promise<tus.HttpResponse>((resolve, reject) => {
      new tus.Upload(body, {
        endpoint: tusEndpoint,
        chunkSize: 64 * 1024,
        onShouldRetry: () => false,
        uploadDataDuringCreation: false,
        headers: { authorization, 'x-upsert': 'true' },
        metadata: { bucketName, objectName, contentType: 'application/octet-stream' },
        onError: reject,
        onSuccess: ({ lastResponse }) => resolve(lastResponse),
      }).start()
    })

    expect(result.getStatus()).toBe(204)
    expect(await download(objectName)).toEqual(body)
    await vi.waitFor(async () => expect(await table.recordCount()).toBe(0))
  }, 30_000)

  it('lets a retry in once the stalled request has flushed, then resumes from its offset', async () => {
    const objectName = `resumed-${randomUUID()}.bin`
    const body = randomBytes(512 * 1024)
    const firstHalf = body.subarray(0, body.length / 2)
    const tusHeaders = { authorization, 'tus-resumable': '1.0.0' }

    const created = await fetch(tusEndpoint, {
      method: 'POST',
      headers: {
        ...tusHeaders,
        'upload-length': String(body.length),
        'upload-metadata': metadata(objectName),
      },
    })
    expect(created.status).toBe(201)
    const location = created.headers.get('location')
    if (!location) {
      throw new Error('missing upload location')
    }

    // A PATCH that announces the whole body, sends half of it and then goes quiet.
    const url = new URL(location)
    const stalled = request({
      hostname: url.hostname,
      port: url.port,
      path: url.pathname,
      method: 'PATCH',
      headers: {
        ...tusHeaders,
        'upload-offset': '0',
        'content-type': 'application/offset+octet-stream',
        'content-length': String(body.length),
      },
    })
    openRequests.push(stalled)
    stalled.on('error', () => {})
    stalled.write(firstHalf)
    await vi.waitFor(async () => expect(await table.recordCount()).toBe(1), { timeout: 5000 })

    // The client gives up on it and asks where the upload stands.
    const startedAt = performance.now()
    const head = await fetch(location, { method: 'HEAD', headers: tusHeaders })
    const waited = performance.now() - startedAt

    // Answered after the stalled request was drained (3 s server drain timeout) and long
    // before a takeover: the lock was released, not taken.
    expect(head.status).toBe(200)
    expect(head.headers.get('upload-offset')).toBe(String(firstHalf.length))
    expect(waited).toBeGreaterThan(2500)
    expect(waited).toBeLessThan(6500)

    // Nothing of the old request lands after the lock moved.
    await sleep(500)
    const again = await fetch(location, { method: 'HEAD', headers: tusHeaders })
    expect(again.headers.get('upload-offset')).toBe(String(firstHalf.length))

    const resumed = await fetch(location, {
      method: 'PATCH',
      headers: {
        ...tusHeaders,
        'upload-offset': String(firstHalf.length),
        'content-type': 'application/offset+octet-stream',
      },
      body: body.subarray(firstHalf.length),
    })
    expect(resumed.status).toBe(204)
    expect(resumed.headers.get('upload-offset')).toBe(String(body.length))

    expect(await download(objectName)).toEqual(body)
    await vi.waitFor(async () => expect(await table.recordCount()).toBe(0))
  }, 30_000)

  it('serves concurrent uploads of different objects without contention', async () => {
    const uploads = Array.from({ length: 5 }, () => ({
      objectName: `parallel-${randomUUID()}.bin`,
      body: randomBytes(48 * 1024),
    }))

    const statuses = await Promise.all(
      uploads.map(
        ({ objectName, body }) =>
          new Promise<number>((resolve, reject) => {
            new tus.Upload(body, {
              endpoint: tusEndpoint,
              chunkSize: 16 * 1024,
              onShouldRetry: () => false,
              uploadDataDuringCreation: false,
              headers: { authorization, 'x-upsert': 'true' },
              metadata: { bucketName, objectName, contentType: 'application/octet-stream' },
              onError: reject,
              onSuccess: ({ lastResponse }) => resolve(lastResponse.getStatus()),
            }).start()
          })
      )
    )

    expect(statuses).toEqual([204, 204, 204, 204, 204])
    for (const { objectName, body } of uploads) {
      expect(await download(objectName)).toEqual(body)
    }
    await vi.waitFor(async () => expect(await table.recordCount()).toBe(0))
  }, 30_000)
})
