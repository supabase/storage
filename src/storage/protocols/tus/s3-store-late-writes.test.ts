import { createHash } from 'node:crypto'
import fsp from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { PassThrough, Readable } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { S3Store as UpstreamS3Store } from '@tus/s3-store'
import { ERRORS, Upload } from '@tus/server'
import { S3Store } from './s3-store'

// Sizes are scaled down: parts are 16 bytes, and a chunk under 8 bytes is an incomplete part.
const PART = 16
const MIN_PART = 8
const BUCKET = 'test-bucket'
const ID = 'tenant/bucket/object/version'
const PART_KEY = `${ID}.part`
const STAMP = 'tus-offset'

type Call = { op: string; key?: string; partNumber?: number; size?: number }
type Stored = { body: Buffer; metadata?: Record<string, string>; etag: string }
type Hold = { match: (call: Call) => boolean; reached: () => void; gate: Promise<void> }

function s3Error(name: string, status: number) {
  return Object.assign(new Error(name), { name, Code: name, $metadata: { httpStatusCode: status } })
}

function stored(body: Buffer, metadata?: Record<string, string>): Stored {
  return { body, metadata, etag: `"${createHash('md5').update(body).digest('hex')}"` }
}

async function toBuffer(body: unknown): Promise<Buffer> {
  if (Buffer.isBuffer(body)) return body
  if (typeof body === 'string') return Buffer.from(body)
  return buffer(body as Readable)
}

// S3 as the store sees it: objects, multipart uploads, and no way to refuse a late write.
// A held call has delivered its body but is applied only when the test releases it, which
// is what a write still in flight looks like to everyone else.
class FakeS3 {
  readonly objects = new Map<string, Stored>()
  readonly uploads = new Map<string, Map<number, Stored>>()
  readonly calls: Call[] = []
  // Every incomplete part ever written, for replaying one late.
  readonly incompleteParts: Stored[] = []
  // Runs when a call arrives, before it is applied.
  onCall: (call: Call) => Promise<void> | void = () => {}

  private readonly holds: Hold[] = []
  private created = 0

  hold(match: (call: Call) => boolean) {
    const reached = Promise.withResolvers<void>()
    const gate = Promise.withResolvers<void>()
    this.holds.push({ match, reached: reached.resolve, gate: gate.promise })
    return { reached: reached.promise, release: gate.resolve }
  }

  // Runs fn once, when the first matching call arrives.
  beforeNext(match: (call: Call) => boolean, fn: () => Promise<void> | void) {
    const previous = this.onCall
    let done = false
    this.onCall = async (call) => {
      await previous(call)
      if (!done && match(call)) {
        done = true
        await fn()
      }
    }
  }

  parts(uploadId = this.uploadId()) {
    const parts = this.uploads.get(uploadId)
    if (!parts) throw s3Error('NoSuchUpload', 404)
    return parts
  }

  uploadId() {
    return [...this.uploads.keys()][0]
  }

  count(op: string) {
    return this.calls.filter((call) => call.op === op).length
  }

  attach(store: { getClient(): object }) {
    const client = store.getClient()
    const spyOn = vi.spyOn as (target: object, method: string) => ReturnType<typeof vi.fn>
    const on = (op: string, handler: (input: never) => Promise<unknown>) =>
      spyOn(client, op).mockImplementation(handler as never)

    on('createMultipartUpload', async (input: { Key: string }) => {
      await this.arrive({ op: 'createMultipartUpload', key: input.Key })
      const uploadId = `multipart-${++this.created}`
      this.uploads.set(uploadId, new Map())
      return { Key: input.Key, UploadId: uploadId, $metadata: {} }
    })

    on(
      'putObject',
      async (input: { Key: string; Body: unknown; Metadata?: Record<string, string> }) => {
        const object = stored(await toBuffer(input.Body), input.Metadata)
        await this.arrive({ op: 'putObject', key: input.Key })
        this.objects.set(input.Key, object)
        if (input.Key === PART_KEY) this.incompleteParts.push(object)
        return { ETag: object.etag, $metadata: {} }
      }
    )

    on('getObject', async (input: { Key: string }) => {
      await this.arrive({ op: 'getObject', key: input.Key })
      const object = this.objects.get(input.Key)
      if (!object) throw s3Error('NoSuchKey', 404)
      const body = Object.assign(Readable.from([object.body]), {
        transformToString: async () => object.body.toString(),
      })
      return {
        Body: body,
        Metadata: object.metadata,
        ContentLength: object.body.length,
        $metadata: {},
      }
    })

    on('headObject', async (input: { Key: string }) => {
      await this.arrive({ op: 'headObject', key: input.Key })
      const object = this.objects.get(input.Key)
      if (!object) throw s3Error('NotFound', 404)
      return { ContentLength: object.body.length, Metadata: object.metadata, $metadata: {} }
    })

    on('deleteObject', async (input: { Key: string }) => {
      await this.arrive({ op: 'deleteObject', key: input.Key })
      this.objects.delete(input.Key)
      return { $metadata: {} }
    })

    on('deleteObjects', async (input: { Delete: { Objects: { Key: string }[] } }) => {
      await this.arrive({ op: 'deleteObjects' })
      for (const { Key } of input.Delete.Objects) this.objects.delete(Key)
      return { $metadata: {} }
    })

    on('listParts', async (input: { UploadId: string }) => {
      await this.arrive({ op: 'listParts' })
      const parts = [...this.parts(input.UploadId)]
        .sort(([a], [b]) => a - b)
        .map(([PartNumber, part]) => ({ PartNumber, ETag: part.etag, Size: part.body.length }))
      return { Parts: parts, $metadata: {} }
    })

    on('uploadPart', async (input: { UploadId: string; PartNumber: number; Body: unknown }) => {
      const part = stored(await toBuffer(input.Body))
      await this.arrive({
        op: 'uploadPart',
        partNumber: input.PartNumber,
        size: part.body.length,
      })
      this.parts(input.UploadId).set(input.PartNumber, part)
      return { ETag: part.etag, $metadata: {} }
    })

    on(
      'completeMultipartUpload',
      async (input: {
        Key: string
        UploadId: string
        MultipartUpload: { Parts: { PartNumber: number; ETag: string }[] }
      }) => {
        await this.arrive({ op: 'completeMultipartUpload', key: input.Key })
        const parts = this.parts(input.UploadId)
        const bodies = input.MultipartUpload.Parts.map(({ PartNumber, ETag }) => {
          const part = parts.get(PartNumber)
          if (!part || part.etag !== ETag) throw s3Error('InvalidPart', 400)
          return part.body
        })
        this.objects.set(input.Key, stored(Buffer.concat(bodies)))
        this.uploads.delete(input.UploadId)
        return { Location: input.Key, $metadata: {} }
      }
    )

    on('abortMultipartUpload', async (input: { UploadId: string }) => {
      await this.arrive({ op: 'abortMultipartUpload' })
      this.parts(input.UploadId)
      this.uploads.delete(input.UploadId)
      return { $metadata: {} }
    })
  }

  private async arrive(call: Call) {
    this.calls.push(call)
    await this.onCall(call)
    const index = this.holds.findIndex((hold) => hold.match(call))
    if (index >= 0) {
      const [hold] = this.holds.splice(index, 1)
      hold.reached()
      await hold.gate
    }
  }
}

class TestStore extends S3Store {
  getClient() {
    return this.client
  }

  takePartPermit() {
    return this.chunkSemaphore.acquire()
  }
}

const isIncompletePartPut = (call: Call) => call.op === 'putObject' && call.key === PART_KEY
const isPartUpload = (partNumber: number) => (call: Call) =>
  call.op === 'uploadPart' && call.partNumber === partNumber && call.size !== 0
const isEmptyPartUpload = (partNumber: number) => (call: Call) =>
  call.op === 'uploadPart' && call.partNumber === partNumber && call.size === 0

// One instance of the API. Instances share S3 and nothing else.
function instance(
  s3: FakeS3,
  partSize = PART,
  maxConcurrentPartUploads?: number,
  keepIncompletePart = true
) {
  const store = new TestStore({
    partSize,
    minPartSize: MIN_PART,
    maxConcurrentPartUploads,
    keepIncompletePart,
    s3ClientConfig: {
      bucket: BUCKET,
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    },
  })
  s3.attach(store)
  return store
}

// An instance of a version without the stamp: it counts any incomplete part.
class OldStore extends UpstreamS3Store {
  getClient() {
    return this.client
  }
}

function oldInstance(s3: FakeS3) {
  const store = new OldStore({
    partSize: PART,
    minPartSize: MIN_PART,
    s3ClientConfig: {
      bucket: BUCKET,
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
    },
  })
  s3.attach(store)
  return store as unknown as TestStore
}

// A request body that fails after these bytes, like a client that went away.
function dyingBody(bytes: Buffer) {
  return Readable.from(
    (async function* () {
      if (bytes.length > 0) yield bytes
      throw new Error('aborted')
    })()
  )
}

function content(size: number, seed = 1) {
  const random = prng(seed)
  return Buffer.from(Array.from({ length: size }, () => Math.floor(random() * 256)))
}

function prng(seed: number) {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = Math.imul(state ^ (state >>> 15), 1 | state)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const isConflict = (error: unknown) => (error as { status_code?: number })?.status_code === 409

// A TUS client and the server's PATCH handler in one: the handler reads the upload, answers
// 409 unless the client's offset matches, then writes. Like tus-js-client, the client
// answers a 409 by reading the offset again.
class Client {
  offset = 0
  conflicts = 0

  constructor(private readonly data: Buffer) {}

  async head(store: TestStore) {
    this.offset = (await store.getUpload(ID)).offset
    return this.offset
  }

  async patch(store: TestStore, bytes: number) {
    const upload = await store.getUpload(ID)
    if (upload.offset !== this.offset) throw ERRORS.INVALID_OFFSET
    const body = this.data.subarray(this.offset, this.offset + bytes)
    this.offset = await store.write(Readable.from([body]), ID, this.offset)
    return this.offset
  }

  async send(store: TestStore, bytes: number) {
    try {
      return await this.patch(store, bytes)
    } catch (error) {
      if (!isConflict(error)) throw error
      this.conflicts++
      await this.head(store)
      return this.patch(store, bytes)
    }
  }

  async finish(store: TestStore, bytes = PART) {
    while (this.offset < this.data.length) await this.send(store, bytes)
  }
}

// The request that loses the lock: it wrote from `from` and its body ended after `bytes`,
// leaving an incomplete part whose PutObject is still in flight.
async function requestWithLateIncompletePart(
  s3: FakeS3,
  store: TestStore,
  data: Buffer,
  from: number,
  bytes: number
) {
  const put = s3.hold(isIncompletePartPut)
  const write = store.write(Readable.from([data.subarray(from, from + bytes)]), ID, from)
  await put.reached
  return {
    async land() {
      put.release()
      await write
    },
  }
}

// The parts before the first missing or empty one: how many, and where they end.
function partsInOrder(s3: FakeS3) {
  const parts = s3.parts()
  let count = 0
  let end = 0
  while (parts.get(count + 1)?.body.length) {
    end += (parts.get(++count) as Stored).body.length
  }
  return { count, end }
}

describe('TUS S3 store with late writes', () => {
  let directory: string
  let s3: FakeS3
  let a: TestStore
  let b: TestStore
  let data: Buffer
  let client: Client

  async function start(size: number, seed = 1) {
    data = content(size, seed)
    client = new Client(data)
    await a.create(new Upload({ id: ID, size, offset: 0 }))
  }

  const object = () => s3.objects.get(ID)?.body
  const incompletePart = () => s3.objects.get(PART_KEY)
  // The incomplete part of a finished upload is removed after the write returned.
  const incompletePartRemoved = () =>
    vi.waitFor(() => expect(incompletePart()).toBeUndefined(), { interval: 1 })
  // Part numbers with their sizes, e.g. { 1: 16, 3: 16 }.
  const partSizes = () =>
    Object.fromEntries([...s3.parts()].map(([number, part]) => [number, part.body.length]))

  // The upload of this part fails once the part after it is stored. Parts of one request
  // upload at the same time, so this is how a request leaves a part number missing.
  function failPart(partNumber: number, onceStored = [partNumber + 1]) {
    const uploadId = s3.uploadId()
    s3.beforeNext(isPartUpload(partNumber), async () => {
      await vi.waitFor(
        () => {
          for (const later of onceStored) {
            expect(s3.parts(uploadId).get(later)?.body.length).toBeGreaterThan(0)
          }
        },
        { interval: 1 }
      )
      throw s3Error('RequestTimeout', 400)
    })
  }

  beforeEach(async () => {
    directory = await fsp.mkdtemp(path.join(os.tmpdir(), 'tus-late-writes-test-'))
    vi.spyOn(os, 'tmpdir').mockReturnValue(directory)
    s3 = new FakeS3()
    a = instance(s3)
    b = instance(s3)
  })

  afterEach(async () => {
    // No write may leave a chunk or a downloaded incomplete part behind.
    await vi.waitFor(async () => expect(await fsp.readdir(directory)).toEqual([]), {
      interval: 2,
    })
    vi.restoreAllMocks()
    await fsp.rm(directory, { recursive: true, force: true })
  })

  describe('offset stamp', () => {
    it('stamps the incomplete part with the offset of its first byte', async () => {
      await start(100)

      await expect(client.patch(a, PART + 5)).resolves.toBe(21)

      expect(incompletePart()).toMatchObject({
        body: data.subarray(16, 21),
        metadata: { [STAMP]: '16' },
      })
    })

    it('stamps from the end of the parts, whatever their sizes', async () => {
      await start(100)

      await client.patch(a, 5)
      expect(incompletePart()?.metadata).toEqual({ [STAMP]: '0' })
      // 5 + 6 bytes are enough for a part of 11 bytes. The incomplete part stays in S3,
      // and its stamp keeps it from counting.
      await client.patch(a, 6)
      expect(incompletePart()?.metadata).toEqual({ [STAMP]: '0' })
      await expect(client.head(a)).resolves.toBe(11)
      await client.patch(a, 3)

      expect(incompletePart()).toMatchObject({
        body: data.subarray(11, 14),
        metadata: { [STAMP]: '11' },
      })
    })

    it('counts an incomplete part that starts where the parts end', async () => {
      await start(100)
      await client.patch(a, PART + 5)

      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 21, size: 100 })
    })

    it.each([
      ['an earlier offset', '0'],
      ['a later offset', '32'],
      ['an offset inside the last part', '15'],
      ['a stamp that is not a number', 'sixteen'],
      ['an empty stamp', ''],
      ['a stamp with spaces', ' 16'],
    ])('does not count an incomplete part stamped with %s', async (_name, stamp) => {
      await start(100)
      await client.patch(a, PART)
      s3.objects.set(PART_KEY, stored(data.subarray(16, 21), { [STAMP]: stamp }))

      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 16 })
    })

    it('counts an incomplete part without a stamp, as written before the stamp existed', async () => {
      await start(100)
      await client.patch(a, PART)
      s3.objects.set(PART_KEY, stored(data.subarray(16, 21)))

      await expect(client.head(b)).resolves.toBe(21)
      await client.finish(b)

      expect(object()).toEqual(data)
    })

    it('prepends an incomplete part that starts where the parts end, and replaces it', async () => {
      await start(100)
      await client.patch(a, PART + 5)

      await expect(client.patch(b, PART)).resolves.toBe(37)

      expect(s3.parts().get(2)?.body).toEqual(data.subarray(16, 32))
      expect(incompletePart()).toMatchObject({
        body: data.subarray(32, 37),
        metadata: { [STAMP]: '32' },
      })
    })

    it('leaves a stale incomplete part in S3 and does not prepend it', async () => {
      await start(100)
      await client.patch(a, PART)
      const stale = stored(data.subarray(0, 5), { [STAMP]: '0' })
      s3.objects.set(PART_KEY, stale)

      await expect(client.patch(b, PART)).resolves.toBe(32)

      expect(incompletePart()).toBe(stale)
      expect(s3.parts().get(2)?.body).toEqual(data.subarray(16, 32))
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 32 })
    })

    it('removes no incomplete part while the upload is open', async () => {
      await start(100)
      // An incomplete part, a write that ends on a part, and two more incomplete parts.
      await client.patch(a, PART + 5)
      await client.patch(b, PART - 5)
      await client.patch(a, PART + 3)
      await client.patch(b, 2)

      expect(s3.count('deleteObject')).toBe(0)
      await expect(client.head(a)).resolves.toBe(3 * PART + 5)
    })

    it('removes the incomplete part once the upload is complete', async () => {
      await start(100)
      await client.patch(a, PART + 5)

      await client.finish(b)

      expect(object()).toEqual(data)
      await incompletePartRemoved()
    })

    it('does not wait for the incomplete part to be removed', async () => {
      await start(100)
      await client.patch(a, PART + 5)
      const removal = s3.hold((call) => call.op === 'deleteObject')

      await client.finish(b)

      expect(object()).toEqual(data)
      await removal.reached
      expect(incompletePart()).toBeDefined()
      removal.release()
      await incompletePartRemoved()
    })

    it('completes the upload when the incomplete part cannot be removed', async () => {
      await start(100)
      await client.patch(a, PART + 5)
      vi.spyOn(b.getClient(), 'deleteObject').mockRejectedValue(new Error('S3 unavailable'))

      await client.finish(b)

      expect(object()).toEqual(data)
    })

    it('reports an upload without a metadata object as not found', async () => {
      await start(100)
      s3.objects.delete(`${ID}.info`)

      await expect(b.getUpload(ID)).rejects.toMatchObject({ status_code: 404 })
    })

    it('does not report the upload as not found when its metadata cannot be read', async () => {
      await start(100)
      s3.beforeNext(
        (call) => call.op === 'getObject' && call.key === `${ID}.info`,
        () => {
          throw s3Error('ServiceUnavailable', 503)
        }
      )

      await expect(b.getUpload(ID)).rejects.toMatchObject({ name: 'ServiceUnavailable' })
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 0, size: 100 })
    })

    it('does not stamp the upload metadata object', async () => {
      await start(100)

      expect(s3.objects.get(`${ID}.info`)?.metadata).not.toHaveProperty(STAMP)
    })
  })

  describe('offset check on write', () => {
    it('refuses a write whose offset is ahead of the upload, and writes nothing', async () => {
      await start(100)
      await client.patch(a, PART)
      const before = s3.calls.length

      await expect(b.write(Readable.from([data.subarray(21, 37)]), ID, 21)).rejects.toMatchObject({
        status_code: 409,
      })

      const made = s3.calls.slice(before).map((call) => call.op)
      expect(made).not.toContain('uploadPart')
      expect(made).not.toContain('putObject')
      expect(made).not.toContain('deleteObject')
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 16 })
    })

    it('refuses a write whose offset is behind the upload, and keeps the incomplete part', async () => {
      await start(100)
      await client.patch(a, PART + 5)

      await expect(b.write(Readable.from([data.subarray(16, 32)]), ID, 16)).rejects.toMatchObject({
        status_code: 409,
      })

      expect(incompletePart()?.body).toEqual(data.subarray(16, 21))
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 21 })
    })

    it('refuses a write without touching parts out of order or a stale incomplete part', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      const stale = stored(data.subarray(0, 5), { [STAMP]: '0' })
      s3.objects.set(PART_KEY, stale)
      const before = s3.calls.length

      // The offset of a client that counted part 3.
      await expect(
        b.write(Readable.from([data.subarray(2 * PART, 3 * PART)]), ID, 2 * PART)
      ).rejects.toMatchObject({ status_code: 409 })

      const made = s3.calls.slice(before).map((call) => call.op)
      expect(made).not.toContain('uploadPart')
      expect(made).not.toContain('putObject')
      expect(made).not.toContain('deleteObject')
      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      expect(incompletePart()).toBe(stale)
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: PART })
    })

    it('accepts the first write of an upload', async () => {
      await start(100)

      await expect(b.write(Readable.from([data.subarray(0, PART)]), ID, 0)).resolves.toBe(16)
    })
  })

  describe('an incomplete part that lands after its request lost the lock', () => {
    // Parts 1 and 2 hold the first 32 bytes. Request A then writes 5 more, which go to the
    // incomplete part, and loses the lock while that PutObject is in flight.
    const P = 2 * PART
    const TAIL = 5

    async function lateRequest() {
      await start(100)
      await client.patch(a, P)
      return requestWithLateIncompletePart(s3, a, data, P, TAIL)
    }

    it('is ignored once another request wrote parts (the reported corruption)', async () => {
      const late = await lateRequest()

      // B gets the lock. A's incomplete part has not landed, so the client resends from P.
      await expect(client.head(b)).resolves.toBe(P)
      await expect(client.patch(b, 2 * PART)).resolves.toBe(P + 2 * PART)

      await late.land()
      expect(incompletePart()).toMatchObject({
        body: data.subarray(P, P + TAIL),
        metadata: { [STAMP]: String(P) },
      })

      // Without the stamp the offset is P + 2 * PART + TAIL, and the bytes for
      // [P, P + TAIL) end up at P + 2 * PART.
      await expect(client.head(b)).resolves.toBe(P + 2 * PART)
      await client.finish(b)

      expect(client.conflicts).toBe(0)
      expect(object()).toEqual(data)
      await incompletePartRemoved()
    })

    it('is ignored when every later request goes through another instance', async () => {
      const late = await lateRequest()
      const c = instance(s3)

      await client.head(b)
      await client.patch(b, 2 * PART)
      await late.land()
      await client.finish(c)

      expect(object()).toEqual(data)
    })

    it('costs a resend when it overwrites the incomplete part of a later request', async () => {
      const late = await lateRequest()

      await client.head(b)
      await expect(client.patch(b, 2 * PART + 3)).resolves.toBe(P + 2 * PART + 3)
      await late.land()

      // The newer incomplete part is gone, so the upload ends where the parts end.
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: P + 2 * PART })
      await client.finish(b)

      expect(client.conflicts).toBe(1)
      expect(object()).toEqual(data)
    })

    it('counts when it lands before another request wrote anything', async () => {
      const late = await lateRequest()
      await late.land()

      await expect(client.head(b)).resolves.toBe(P + TAIL)
      await client.finish(b)

      expect(client.conflicts).toBe(0)
      expect(object()).toEqual(data)
    })

    it('fails the next write when it lands between the offset check and the write', async () => {
      const late = await lateRequest()
      await client.head(b)
      s3.beforeNext(
        (call) => call.op === 'getObject' && call.key === PART_KEY,
        () => late.land()
      )

      await expect(client.patch(b, PART)).rejects.toMatchObject({ status_code: 409 })
      expect(s3.parts().size).toBe(2)

      await client.head(b)
      expect(client.offset).toBe(P + TAIL)
      await client.finish(b)

      expect(object()).toEqual(data)
    })

    it('is ignored when it lands while another request uploads its first part', async () => {
      const late = await lateRequest()
      await client.head(b)
      const firstPart = s3.hold(isPartUpload(3))
      const patch = client.patch(b, 2 * PART)
      await firstPart.reached

      await late.land()
      firstPart.release()

      await expect(patch).resolves.toBe(P + 2 * PART)
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: P + 2 * PART })
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('is replaced when it lands while another request sends its own incomplete part again', async () => {
      const late = await lateRequest()
      await client.head(b)
      await client.patch(b, 2 * PART + 3)
      // The next request has downloaded its incomplete part and is about to store part 5,
      // which holds its bytes.
      s3.beforeNext(isPartUpload(5), () => late.land())

      await expect(client.patch(b, PART)).resolves.toBe(P + 3 * PART + 3)
      await client.finish(b)

      expect(client.conflicts).toBe(0)
      expect(object()).toEqual(data)
    })

    it('is replaced when it lands before another request writes an incomplete part', async () => {
      const late = await lateRequest()
      await client.head(b)
      s3.beforeNext(isPartUpload(3), () => late.land())

      await expect(client.patch(b, PART + 3)).resolves.toBe(P + PART + 3)

      expect(incompletePart()?.metadata).toEqual({ [STAMP]: String(P + PART) })
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('does not change the object when it lands during the last request', async () => {
      const late = await lateRequest()
      await client.head(b)
      s3.beforeNext(
        (call) => call.op === 'completeMultipartUpload',
        () => late.land()
      )

      await client.finish(b, data.length)

      expect(object()).toEqual(data)
    })

    it('does not change the object when it lands after the upload completed', async () => {
      const late = await lateRequest()
      await client.head(b)
      await client.finish(b)
      await late.land()

      expect(object()).toEqual(data)
      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: data.length })
    })

    it('is ignored when it lands twice', async () => {
      const late = await lateRequest()
      await client.head(b)
      await client.patch(b, PART)
      await late.land()
      const landed = incompletePart() as Stored

      await client.patch(b, PART)
      s3.objects.set(PART_KEY, landed)
      await client.finish(b)

      expect(client.conflicts).toBe(0)
      expect(object()).toEqual(data)
    })

    it('is ignored when the request that wrote it had resumed from an incomplete part', async () => {
      await start(100)
      await client.patch(a, PART + 3)
      // A prepends the 3 bytes, uploads a part of 16, and leaves 2 bytes for a new incomplete part.
      const late = await requestWithLateIncompletePart(s3, a, data, PART + 3, PART - 1)
      expect(s3.parts().size).toBe(2)

      // B sees parts ending at 32, and A's first incomplete part is already deleted.
      await expect(client.head(b)).resolves.toBe(2 * PART)
      await client.patch(b, PART)
      await late.land()

      await expect(b.getUpload(ID)).resolves.toMatchObject({ offset: 3 * PART })
      await client.finish(b)
      expect(object()).toEqual(data)
    })
  })

  describe('completion with the parts the write knows', () => {
    it('completes without listing the parts again', async () => {
      await start(3 * PART)
      await client.patch(a, PART)
      const before = s3.count('listParts')
      const complete = vi.spyOn(b.getClient(), 'completeMultipartUpload')

      await b.write(Readable.from([data.subarray(PART)]), ID, PART)

      expect(s3.count('listParts') - before).toBe(1)
      expect(complete.mock.calls[0][0]).toMatchObject({
        MultipartUpload: {
          Parts: [1, 2, 3].map((PartNumber) => ({
            PartNumber,
            ETag: stored(data.subarray((PartNumber - 1) * PART, PartNumber * PART)).etag,
          })),
        },
      })
      expect(object()).toEqual(data)
    })

    it('completes an upload whose last request adds no part', async () => {
      await start(0)

      await expect(client.patch(b, 0)).resolves.toBe(0)

      expect(object()).toEqual(Buffer.alloc(0))
    })

    it.each([
      ['a part listed when the request started', 1],
      ['a part the request uploaded', 3],
    ])(
      'refuses to complete after a late write replaced %s, and removes the upload',
      async (_name, partNumber) => {
        await start(4 * PART)
        await client.patch(a, 2 * PART)
        const uploadId = s3.uploadId()
        // A shorter part, as an interrupted request leaves when it had buffered less. It lands
        // while the last part is on its way, once the part it replaces is there.
        s3.beforeNext(isPartUpload(4), async () => {
          await vi.waitFor(() => expect(s3.parts(uploadId).size).toBe(3), { interval: 1 })
          s3.parts(uploadId).set(partNumber, stored(data.subarray(0, PART - 4)))
        })

        await expect(client.patch(b, 2 * PART)).rejects.toMatchObject({ name: 'InvalidPart' })

        expect(object()).toBeUndefined()
        expect(s3.uploads.size).toBe(0)
        expect(s3.objects.size).toBe(0)
        // The client is told to start again instead of resuming a damaged upload.
        await expect(b.getUpload(ID)).rejects.toMatchObject({ status_code: 404 })
      }
    )

    it('cannot be resumed when the multipart upload of a damaged upload cannot be aborted', async () => {
      await start(4 * PART)
      await client.patch(a, 2 * PART)
      const uploadId = s3.uploadId()
      s3.beforeNext(isPartUpload(4), async () => {
        await vi.waitFor(() => expect(s3.parts(uploadId).size).toBe(3), { interval: 1 })
        s3.parts(uploadId).set(3, stored(data.subarray(0, PART - 4)))
      })
      vi.spyOn(b.getClient(), 'abortMultipartUpload').mockRejectedValue(
        s3Error('ServiceUnavailable', 503)
      )

      await expect(client.patch(b, 2 * PART)).rejects.toMatchObject({ name: 'InvalidPart' })

      // The parts are still in S3, and the offset they add up to is behind the client.
      expect(s3.uploads.size).toBe(1)
      expect(s3.objects.size).toBe(0)
      // A request reads the metadata from S3: the API keeps none between requests.
      const next = instance(s3)
      await expect(next.getUpload(ID)).rejects.toMatchObject({ status_code: 404 })
      await expect(
        next.write(Readable.from([data.subarray(3 * PART - 4)]), ID, 3 * PART - 4)
      ).rejects.toMatchObject({ name: 'NoSuchKey' })
      expect(object()).toBeUndefined()
    })

    it('removes the metadata of a damaged upload first, and its incomplete part too', async () => {
      await start(4 * PART)
      // Two parts and an incomplete part of 5 bytes, which stays in S3 while the upload is open.
      await client.patch(a, 2 * PART + 5)
      const uploadId = s3.uploadId()
      s3.beforeNext(isPartUpload(4), async () => {
        await vi.waitFor(() => expect(s3.parts(uploadId).size).toBe(3), { interval: 1 })
        s3.parts(uploadId).set(3, stored(data.subarray(0, PART - 4)))
      })

      await expect(client.patch(b, 2 * PART - 5)).rejects.toMatchObject({ name: 'InvalidPart' })

      const removal = s3.calls
        .filter((call) => call.op === 'deleteObject' || call.op === 'abortMultipartUpload')
        .map((call) => call.key ?? call.op)
      expect(removal).toEqual([`${ID}.info`, 'abortMultipartUpload', PART_KEY])
      expect(s3.uploads.size).toBe(0)
      expect(s3.objects.size).toBe(0)
    })

    it('aborts the multipart upload of a damaged upload whose metadata cannot be removed', async () => {
      await start(4 * PART)
      await client.patch(a, 2 * PART)
      const uploadId = s3.uploadId()
      s3.beforeNext(isPartUpload(4), async () => {
        await vi.waitFor(() => expect(s3.parts(uploadId).size).toBe(3), { interval: 1 })
        s3.parts(uploadId).set(3, stored(data.subarray(0, PART - 4)))
      })
      s3.beforeNext(
        (call) => call.op === 'deleteObject' && call.key === `${ID}.info`,
        () => {
          throw s3Error('ServiceUnavailable', 503)
        }
      )

      await expect(client.patch(b, 2 * PART)).rejects.toMatchObject({ name: 'InvalidPart' })

      expect(s3.uploads.size).toBe(0)
      expect(object()).toBeUndefined()
    })

    it('leaves out a part that a late write added past the end', async () => {
      await start(4 * PART)
      await client.patch(a, 2 * PART)
      const uploadId = s3.uploadId()
      s3.beforeNext(isPartUpload(4), () => {
        s3.parts(uploadId).set(9, stored(data.subarray(0, PART)))
      })

      await client.patch(b, 2 * PART)

      expect(object()).toEqual(data)
    })

    it('keeps the upload when completion fails for another reason', async () => {
      await start(2 * PART)
      await client.patch(a, PART)
      vi.spyOn(b.getClient(), 'completeMultipartUpload').mockRejectedValueOnce(
        s3Error('InternalError', 500)
      )

      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      expect(s3.uploads.size).toBe(1)
      expect(s3.objects.has(`${ID}.info`)).toBe(true)
    })

    it('still accepts a completion whose response was lost', async () => {
      await start(2 * PART)
      await client.patch(a, PART)
      const complete = b.getClient().completeMultipartUpload.bind(b.getClient())
      vi.spyOn(b.getClient(), 'completeMultipartUpload').mockImplementationOnce((async (
        input: never
      ) => {
        await complete(input)
        throw s3Error('NoSuchUpload', 404)
      }) as never)

      await expect(client.patch(b, PART)).resolves.toBe(2 * PART)

      expect(object()).toEqual(data)
      expect(s3.objects.has(`${ID}.info`)).toBe(true)
    })
  })

  describe('a part that fails while a later part of the same request is stored', () => {
    it('reports the offset up to the missing part', async () => {
      await start(4 * PART)
      failPart(2)

      await expect(client.patch(a, 3 * PART)).rejects.toMatchObject({ name: 'RequestTimeout' })

      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      // Adding up every part says 2 * PART, which skips the bytes of part 2.
      await expect(client.head(b)).resolves.toBe(PART)
    })

    it('resumes from the missing part and stores the bytes sent', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))

      await client.finish(b)

      expect(object()).toEqual(data)
    })

    it('empties the parts after the missing one before it writes', async () => {
      await start(6 * PART)
      await client.patch(a, PART)
      failPart(2, [3, 4])
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART, 4: PART })
      const calls = s3.calls.length

      await expect(client.patch(b, PART)).resolves.toBe(2 * PART)

      expect(partSizes()).toEqual({ 1: PART, 2: PART, 3: 0, 4: 0 })
      const uploads = s3.calls.slice(calls).filter((call) => call.op === 'uploadPart')
      expect(uploads.map((call) => call.partNumber)).toEqual([3, 4, 2])
      await expect(client.head(b)).resolves.toBe(2 * PART)
    })

    it('does not count the parts after the missing one when it is written with another size', async () => {
      await start(6 * PART)
      await client.patch(a, PART)
      failPart(2, [3, 4])
      await client.patch(a, 3 * PART).catch(() => client.head(b))

      // Part 2 now is 12 bytes. Parts 3 and 4 were written for a part 2 of 16 bytes, so
      // counting them would skip 4 bytes.
      await expect(client.patch(b, PART - 4)).resolves.toBe(2 * PART - 4)

      await expect(client.head(b)).resolves.toBe(2 * PART - 4)
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('leaves the upload as it is when a part cannot be emptied', async () => {
      await start(4 * PART)
      failPart(2, [3, 4])
      await client.patch(a, 4 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART, 4: PART })
      s3.beforeNext(isEmptyPartUpload(4), () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      // Part 2 is not written while part 4 could still follow it.
      expect(partSizes()).toEqual({ 1: PART, 3: 0, 4: PART })
      await expect(client.head(b)).resolves.toBe(PART)
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('empties one part at a time', async () => {
      await start(6 * PART)
      failPart(2, [3, 4, 5, 6])
      await client.patch(a, 6 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART, 4: PART, 5: PART, 6: PART })
      let inFlight = 0
      let peak = 0
      s3.onCall = async (call) => {
        if (call.op !== 'uploadPart') return
        peak = Math.max(peak, ++inFlight)
        await new Promise((resolve) => setImmediate(resolve))
        inFlight--
      }

      await expect(client.patch(b, PART)).resolves.toBe(2 * PART)

      expect(peak).toBe(1)
      expect(partSizes()).toEqual({ 1: PART, 2: PART, 3: 0, 4: 0, 5: 0, 6: 0 })
    })

    it('empties the parts in a request that stores no part', async () => {
      await start(100)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART })

      // 5 bytes: an incomplete part, and no part.
      await expect(client.patch(b, 5)).resolves.toBe(PART + 5)

      expect(partSizes()).toEqual({ 1: PART, 3: 0 })
      await expect(client.head(a)).resolves.toBe(PART + 5)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('empties no further part once one cannot be emptied', async () => {
      await start(5 * PART)
      failPart(2, [3, 4, 5])
      await client.patch(a, 5 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART, 4: PART, 5: PART })
      const limited = instance(s3, PART, 1)
      s3.beforeNext(isEmptyPartUpload(3), () => {
        throw s3Error('InternalError', 500)
      })
      const calls = s3.calls.length

      await expect(client.patch(limited, PART)).rejects.toMatchObject({ name: 'InternalError' })

      const uploads = s3.calls.slice(calls).filter((call) => call.op === 'uploadPart')
      expect(uploads.map((call) => call.partNumber)).toEqual([3])
      expect(partSizes()).toEqual({ 1: PART, 3: PART, 4: PART, 5: PART })
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('takes no part upload permit to empty the parts', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      // Every permit is taken by other uploads, and none is given back.
      const limited = instance(s3, PART, 1)
      const permit = await limited.takePartPermit()
      // The client goes away before its first byte: the server ends the body.
      const body = new PassThrough()
      body.end()

      await expect(limited.write(body, ID, PART)).resolves.toBe(PART)

      expect(partSizes()).toEqual({ 1: PART, 3: 0 })
      await permit.release()
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('keeps the incomplete part when a part cannot be emptied', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      const part = stored(data.subarray(PART, PART + 5), { [STAMP]: String(PART) })
      s3.objects.set(PART_KEY, part)
      await expect(client.head(b)).resolves.toBe(PART + 5)
      s3.beforeNext(isEmptyPartUpload(3), () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      // The copy of the incomplete part on disk is removed, see afterEach.
      expect(incompletePart()).toBe(part)
      await expect(client.head(b)).resolves.toBe(PART + 5)
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('writes an emptied part again when the upload reaches its number', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      await client.patch(b, PART)
      expect(partSizes()).toEqual({ 1: PART, 2: PART, 3: 0 })

      await expect(client.patch(b, PART)).resolves.toBe(3 * PART)

      expect(partSizes()).toEqual({ 1: PART, 2: PART, 3: PART })
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('counts nothing when the first part is the missing one', async () => {
      await start(3 * PART)
      failPart(1)

      await expect(client.patch(a, 2 * PART)).rejects.toMatchObject({ name: 'RequestTimeout' })

      expect(partSizes()).toEqual({ 2: PART })
      await expect(client.head(b)).resolves.toBe(0)
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('stores no incomplete part once a part of the request failed', async () => {
      await start(100)
      await client.patch(a, PART)
      failPart(2)

      await expect(client.patch(a, 2 * PART + 4)).rejects.toMatchObject({ name: 'RequestTimeout' })

      expect(s3.calls.some(isIncompletePartPut)).toBe(false)
      await expect(client.head(b)).resolves.toBe(PART)
      await client.finish(b)
      expect(object()).toEqual(data)
    })

    it('ignores an incomplete part stamped after the missing part', async () => {
      await start(100)
      await client.patch(a, PART)
      failPart(2)
      await expect(client.patch(a, 2 * PART + 4)).rejects.toMatchObject({ name: 'RequestTimeout' })
      // As a late write, or a request from before incomplete parts waited for the parts.
      s3.objects.set(PART_KEY, stored(data.subarray(3 * PART, 3 * PART + 4), { [STAMP]: '48' }))

      await expect(client.head(b)).resolves.toBe(PART)
      await client.finish(b)

      expect(object()).toEqual(data)
      await incompletePartRemoved()
    })

    it('leaves out an emptied part that the resumed upload does not reach', async () => {
      await start(3 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      // An instance with larger parts sends the rest as one part, number 2.
      const larger = instance(s3, 2 * PART)
      const complete = vi.spyOn(larger.getClient(), 'completeMultipartUpload')

      await expect(client.patch(larger, 2 * PART)).resolves.toBe(3 * PART)

      expect(complete.mock.calls[0][0]).toMatchObject({
        MultipartUpload: { Parts: [{ PartNumber: 1 }, { PartNumber: 2 }] },
      })
      expect(complete.mock.calls[0][0].MultipartUpload?.Parts).toHaveLength(2)
      expect(object()).toEqual(data)
    })

    it('counts the missing part once it lands late, and refuses a write from before it', async () => {
      await start(4 * PART)
      failPart(2)
      await client.patch(a, 3 * PART).catch(() => client.head(b))
      expect(client.offset).toBe(PART)
      // The request gave up on part 2, but S3 stores it after all. Parts 2 and 3 come from
      // the same request, so part 3 follows it at the right position.
      s3.parts().set(2, stored(data.subarray(PART, 2 * PART)))
      const uploads = s3.count('uploadPart')

      await expect(
        b.write(Readable.from([data.subarray(PART, 2 * PART)]), ID, PART)
      ).rejects.toMatchObject({ status_code: 409 })
      expect(s3.count('uploadPart')).toBe(uploads)

      await client.finish(b)
      expect(client.conflicts).toBe(1)
      expect(object()).toEqual(data)
    })

    it('uploads no empty part when no part is missing', async () => {
      await start(5 * PART)

      await client.patch(a, 3 * PART)
      await client.patch(b, PART)

      expect(partSizes()).toEqual({ 1: PART, 2: PART, 3: PART, 4: PART })
      expect(s3.count('uploadPart')).toBe(4)
    })

    it('completes an empty upload whose first completion failed', async () => {
      await start(0)
      vi.spyOn(a.getClient(), 'completeMultipartUpload').mockRejectedValueOnce(
        s3Error('InternalError', 500)
      )
      await expect(client.patch(a, 0)).rejects.toMatchObject({ name: 'InternalError' })
      expect(partSizes()).toEqual({ 1: 0 })

      await expect(client.patch(b, 0)).resolves.toBe(0)

      expect(object()).toEqual(Buffer.alloc(0))
    })
  })

  // A request that resumes an upload reads the incomplete part and sends it again in front
  // of its own bytes. Until those are stored, the incomplete part in S3 is the only copy
  // of bytes the client was already told are safe.
  describe('a write that fails after it read the incomplete part', () => {
    beforeEach(async () => {
      await start(100)
      // One part, and an incomplete part of 5 bytes: offset 21.
      await client.patch(a, PART + 5)
    })

    it('keeps the offset when the request body fails before its first byte', async () => {
      await expect(b.write(dyingBody(Buffer.alloc(0)), ID, 21)).rejects.toThrow('aborted')

      await expect(client.head(a)).resolves.toBe(21)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('keeps the offset when the request body fails after some bytes', async () => {
      await expect(b.write(dyingBody(data.subarray(21, 23)), ID, 21)).rejects.toThrow('aborted')

      await expect(client.head(a)).resolves.toBe(21)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('keeps the offset when the new incomplete part cannot be stored', async () => {
      s3.beforeNext(isIncompletePartPut, () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(b, 2)).rejects.toMatchObject({ name: 'InternalError' })

      await expect(client.head(a)).resolves.toBe(21)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('does not count its bytes twice when the part is stored and the rest is not', async () => {
      s3.beforeNext(isIncompletePartPut, () => {
        throw s3Error('InternalError', 500)
      })

      // 5 + 16 bytes: part 2 takes 16, and the 5 left over cannot be stored.
      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      expect(incompletePart()?.metadata).toEqual({ [STAMP]: String(PART) })
      await expect(client.head(a)).resolves.toBe(2 * PART)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('does not count its bytes twice when the write ends on the part that holds them', async () => {
      // 5 + 11 bytes: exactly part 2, and nothing replaces the incomplete part.
      await expect(client.patch(b, PART - 5)).resolves.toBe(2 * PART)

      expect(incompletePart()?.metadata).toEqual({ [STAMP]: String(PART) })
      await expect(client.head(a)).resolves.toBe(2 * PART)
      await client.finish(a)
      expect(object()).toEqual(data)
      await incompletePartRemoved()
    })

    it('stores no new incomplete part when a part before it fails', async () => {
      s3.beforeNext(isPartUpload(2), () => {
        throw s3Error('InternalError', 500)
      })

      // 5 + 14 bytes: part 2 fails, and the 3 left over must not replace the 5 in S3.
      await expect(client.patch(b, PART - 2)).rejects.toMatchObject({ name: 'InternalError' })

      expect(incompletePart()).toMatchObject({ body: data.subarray(16, 21) })
      await expect(client.head(a)).resolves.toBe(21)
    })

    it('removes an incomplete part without a stamp before it writes, as before', async () => {
      s3.objects.set(PART_KEY, stored(data.subarray(16, 21)))
      s3.beforeNext(isPartUpload(2), () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      const removed = s3.calls.findIndex((call) => call.op === 'deleteObject')
      expect(removed).toBeGreaterThanOrEqual(0)
      expect(removed).toBeLessThan(s3.calls.findIndex(isPartUpload(2)))
      await expect(client.head(a)).resolves.toBe(PART)
    })

    it('keeps the offset when its part fails while the part after it is stored', async () => {
      failPart(2)

      // 5 + 30 bytes: parts 2 and 3, and 3 bytes that must not replace the 5 in S3.
      await expect(client.patch(b, 2 * PART - 2)).rejects.toMatchObject({ name: 'RequestTimeout' })

      expect(partSizes()).toEqual({ 1: PART, 3: PART })
      await expect(client.head(a)).resolves.toBe(21)
      await client.finish(a)
      expect(object()).toEqual(data)
    })

    it('keeps the offset when the part that takes its bytes cannot be stored', async () => {
      s3.beforeNext(isPartUpload(2), () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(b, PART)).rejects.toMatchObject({ name: 'InternalError' })

      await expect(client.head(a)).resolves.toBe(21)
      await client.finish(a)
      expect(object()).toEqual(data)
    })
  })

  // S3 applies a call when it arrives, which can be after the request that made it lost the
  // upload lock and another request wrote. A delete by key then removes whatever is there.
  describe('a request that lost the lock while its last part was in flight', () => {
    it('does not remove the incomplete part of the request that follows', async () => {
      await start(100)
      await client.patch(a, PART + 5)
      // 5 + 11 bytes: exactly part 2, still in flight when the lock is lost.
      const part = s3.hold(isPartUpload(2))
      const late = a.write(Readable.from([data.subarray(21, 32)]), ID, 21)
      await part.reached

      // The next request does not see part 2 and resumes from the same incomplete part.
      await expect(client.patch(b, PART)).resolves.toBe(37)
      part.release()
      await late

      expect(incompletePart()).toMatchObject({
        body: data.subarray(32, 37),
        metadata: { [STAMP]: '32' },
      })
      await expect(client.head(a)).resolves.toBe(37)
      await client.finish(a)
      expect(object()).toEqual(data)
    })
  })

  describe('an upload written by the version before the stamp', () => {
    it('does not count an incomplete part without a stamp when parts follow a missing one', async () => {
      await start(100)
      await client.patch(a, PART)
      // Part 2 failed while part 3 and the bytes after it were stored.
      s3.parts().set(3, stored(data.subarray(32, 48)))
      s3.objects.set(PART_KEY, stored(data.subarray(48, 53)))

      await expect(client.head(b)).resolves.toBe(PART)
      await client.finish(b)
      expect(object()).toEqual(data)
      expect(incompletePart()).toBeUndefined()
    })

    it('does not count it either once the parts after the missing one are emptied', async () => {
      await start(100)
      await client.patch(a, PART)
      s3.parts().set(3, stored(data.subarray(32, 48)))
      s3.objects.set(PART_KEY, stored(data.subarray(48, 53)))
      // Part 3 is emptied, and then the incomplete part cannot be removed.
      vi.spyOn(b.getClient(), 'deleteObject').mockRejectedValueOnce(new Error('S3 unavailable'))
      await expect(client.patch(b, PART)).rejects.toThrow('S3 unavailable')
      expect(partSizes()).toEqual({ 1: PART, 3: 0 })
      expect(incompletePart()).toBeDefined()

      // The empty part 3 still says that parts followed a missing one. Without it the
      // incomplete part would count after part 1, with the bytes that followed part 3.
      await expect(client.head(a)).resolves.toBe(PART)
      await client.finish(a)
      expect(object()).toEqual(data)
    })
  })

  // During a rolling deploy, and after a rollback, a version without the stamp reads the
  // same uploads. It counts any incomplete part, so none may be left next to a part that
  // holds its bytes. Instances therefore start with keepIncompletePart off.
  describe('while a version without the stamp reads the uploads', () => {
    let c: TestStore
    let old: TestStore

    beforeEach(async () => {
      c = instance(s3, PART, undefined, false)
      old = oldInstance(s3)
      await start(100)
      // One part, and an incomplete part of 5 bytes: offset 21.
      await client.patch(c, PART + 5)
    })

    it('removes the incomplete part before it writes', async () => {
      await expect(client.patch(c, PART)).resolves.toBe(37)

      const removed = s3.calls.findIndex((call) => call.op === 'deleteObject')
      expect(removed).toBeGreaterThanOrEqual(0)
      expect(removed).toBeLessThan(s3.calls.findIndex(isPartUpload(2)))
      expect(incompletePart()).toMatchObject({
        body: data.subarray(32, 37),
        metadata: { [STAMP]: '32' },
      })
    })

    it('leaves no incomplete part next to the part that holds its bytes', async () => {
      s3.beforeNext(isIncompletePartPut, () => {
        throw s3Error('InternalError', 500)
      })

      // 5 + 16 bytes: part 2 takes 16, and the 5 left over cannot be stored.
      await expect(client.patch(c, PART)).rejects.toMatchObject({ name: 'InternalError' })

      expect(incompletePart()).toBeUndefined()
      // With the incomplete part kept, the old instance reads 37 and completes the object
      // with its bytes a second time.
      await expect(client.head(old)).resolves.toBe(2 * PART)
      await client.finish(old)
      expect(object()).toEqual(data)
    })

    it('removes a stale incomplete part before it writes', async () => {
      s3.objects.set(PART_KEY, stored(data.subarray(0, 5), { [STAMP]: '0' }))
      await expect(client.head(c)).resolves.toBe(PART)

      await expect(client.patch(c, PART)).resolves.toBe(2 * PART)

      expect(incompletePart()).toBeUndefined()
      await expect(client.head(old)).resolves.toBe(2 * PART)
    })

    it('writes nothing when the incomplete part cannot be removed', async () => {
      vi.spyOn(c.getClient(), 'deleteObject').mockRejectedValue(new Error('S3 unavailable'))

      await expect(client.patch(c, PART)).rejects.toThrow('S3 unavailable')

      expect(partSizes()).toEqual({ 1: PART })
      await expect(client.head(old)).resolves.toBe(21)
    })

    it('keeps the incomplete part when a part cannot be emptied', async () => {
      // Part 3 is stored after a missing part 2.
      s3.parts().set(3, stored(data.subarray(37, 53)))
      await expect(client.head(c)).resolves.toBe(21)
      s3.beforeNext(isEmptyPartUpload(3), () => {
        throw s3Error('InternalError', 500)
      })

      await expect(client.patch(c, PART)).rejects.toMatchObject({ name: 'InternalError' })

      expect(s3.count('deleteObject')).toBe(0)
      await expect(client.head(c)).resolves.toBe(21)
    })

    it('goes back to the end of the parts when the request body fails, as upstream does', async () => {
      await expect(c.write(dyingBody(data.subarray(21, 23)), ID, 21)).rejects.toThrow('aborted')

      await expect(client.head(old)).resolves.toBe(PART)
      await client.finish(c)
      expect(object()).toEqual(data)
    })

    it('completes an upload that old and new instances write in turns', async () => {
      await client.patch(old, PART)
      await client.patch(c, PART + 2)
      await client.patch(old, 3)
      await client.finish(c, PART - 3)

      expect(client.conflicts).toBe(0)
      expect(object()).toEqual(data)
    })
  })

  // Requests of random sizes through random instances. In some of them a part fails after
  // the part that follows it is stored, in others the incomplete part they end on cannot be
  // stored. Whatever the order, the offset never goes back and the object must be the bytes
  // the client sent.
  describe('random schedules with failing parts', () => {
    it.each(Array.from({ length: 200 }, (_, index) => index + 1))('seed %i', async (seed) => {
      const random = prng(seed)
      const pick = (max: number) => Math.floor(random() * max)
      const stores = [a, b, instance(s3)]
      await start(60 + pick(340), seed)

      for (let requests = 0; client.offset < data.length; requests++) {
        expect(requests).toBeLessThan(2000)
        const bytes = Math.min(1 + pick(5 * PART), data.length - client.offset)
        const store = stores[pick(stores.length)]

        // What the write uploads: the incomplete part, then the body, cut into parts.
        const inOrder = partsInOrder(s3)
        const total = client.offset - inOrder.end + bytes
        const rest = total % PART
        const isLast = client.offset + bytes === data.length
        const partUploads =
          Math.floor(total / PART) + (rest >= MIN_PART || (isLast && rest > 0) ? 1 : 0)
        const endsOnIncompletePart = rest > 0 && rest < MIN_PART && !isLast
        const failing = partUploads >= 2 && random() < 0.4
        const failingIncompletePart = !failing && endsOnIncompletePart && random() < 0.3
        if (failing) {
          failPart(inOrder.count + 1 + pick(partUploads - 1))
        }
        if (failingIncompletePart) {
          s3.beforeNext(isIncompletePartPut, () => {
            throw s3Error('RequestTimeout', 400)
          })
        }

        const acknowledged = client.offset
        await client.patch(store, bytes).catch(async (error) => {
          if (!(failing || failingIncompletePart) || error?.name !== 'RequestTimeout') throw error
          seen.failures++
          // A request that fails never costs bytes the client was told are stored.
          expect(await client.head(stores[pick(stores.length)])).toBeGreaterThanOrEqual(
            acknowledged
          )
        })
      }

      expect(object()).toEqual(data)
    })

    const seen = { failures: 0 }

    afterAll(() => {
      expect(seen.failures).toBeGreaterThan(200)
    })
  })

  // Requests of random sizes through random instances, while incomplete parts written
  // earlier land again at random moments. Whatever the order, the object must be the
  // bytes the client sent.
  describe('random schedules', () => {
    it.each(Array.from({ length: 300 }, (_, index) => index + 1))('seed %i', async (seed) => {
      const random = prng(seed)
      const pick = (max: number) => Math.floor(random() * max)
      const stores = [a, b, instance(s3)]
      await start(40 + pick(160), seed)

      let late = 0
      const landLate = () => {
        if (s3.incompleteParts.length === 0 || random() > 0.15) return
        s3.objects.set(PART_KEY, s3.incompleteParts[pick(s3.incompleteParts.length)])
        late++
      }
      s3.onCall = landLate

      for (let requests = 0; client.offset < data.length; requests++) {
        expect(requests).toBeLessThan(2000)
        landLate()
        await client.send(stores[pick(stores.length)], 1 + pick(3 * PART)).catch((error) => {
          // A second late write can land between the client's HEAD and its retry.
          if (!isConflict(error)) throw error
          return client.head(stores[pick(stores.length)])
        })
      }

      expect(object()).toEqual(data)
      seen.late += late
      seen.conflicts += client.conflicts
    })

    const seen = { late: 0, conflicts: 0 }

    afterAll(() => {
      // The schedules must have exercised what they are for.
      expect(seen.late).toBeGreaterThan(1000)
      expect(seen.conflicts).toBeGreaterThan(50)
    })
  })
})
