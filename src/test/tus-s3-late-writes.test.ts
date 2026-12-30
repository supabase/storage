import { randomBytes, randomUUID } from 'node:crypto'
import { Readable } from 'node:stream'
import { buffer } from 'node:stream/consumers'
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3'
import { Upload } from '@tus/server'
import { getConfig } from '../config'
import { S3Store } from '../storage/protocols/tus/s3-store'
import { checkBucketExists } from './utils/storage'

const MiB = 1024 * 1024
// S3 accepts no part under 5 MiB except the last one.
const PART = 6 * MiB
const STAMP = 'tus-offset'

class TestStore extends S3Store {
  getClient() {
    return this.client
  }

  // Fails the upload of one part once the given later parts of the same request are stored.
  failPart(partNumber: number, onceStored: number[]) {
    const uploadPart = this.client.uploadPart.bind(this.client)
    const waiting = new Map(onceStored.map((later) => [later, Promise.withResolvers<void>()]))
    vi.spyOn(this.client, 'uploadPart').mockImplementation((async (input: {
      PartNumber: number
      Body: Readable
    }) => {
      if (input.PartNumber === partNumber) {
        await Promise.all([...waiting.values()].map((later) => later.promise))
        throw Object.assign(new Error('socket hang up'), { name: 'TimeoutError' })
      }
      const output = await uploadPart(input as never)
      waiting.get(input.PartNumber)?.resolve()
      return output
    }) as never)
  }

  // Delays the next incomplete part: the request is sent only when land() is called.
  holdIncompletePart(id: string) {
    const put = this.client.putObject.bind(this.client)
    const reached = Promise.withResolvers<void>()
    const gate = Promise.withResolvers<void>()
    const sent = Promise.withResolvers<void>()
    vi.spyOn(this.client, 'putObject').mockImplementation((async (input: { Key: string }) => {
      if (input.Key !== `${id}.part`) return put(input as never)
      reached.resolve()
      await gate.promise
      try {
        return await put(input as never)
      } finally {
        sent.resolve()
      }
    }) as never)
    return {
      reached: reached.promise,
      async land() {
        gate.resolve()
        await sent.promise
      },
    }
  }
}

// The store as two instances of the API would run it, against the S3 backend of the tests.
describe('TUS S3 store with late writes on the S3 backend', () => {
  const { storageS3Bucket, storageS3Region, storageS3Endpoint, storageS3ForcePathStyle } =
    getConfig()
  const ids: string[] = []
  let a: TestStore
  let b: TestStore
  let id: string
  let data: Buffer

  function instance(partSize = PART, keepIncompletePart = true) {
    return new TestStore({
      partSize,
      keepIncompletePart,
      expirationPeriodInMilliseconds: 60_000,
      useTags: false,
      s3ClientConfig: {
        bucket: storageS3Bucket,
        region: storageS3Region,
        endpoint: storageS3Endpoint,
        forcePathStyle: storageS3ForcePathStyle,
      },
    })
  }

  async function start(size: number) {
    id = `tus-late-writes-test/${randomUUID()}`
    ids.push(id)
    data = randomBytes(size)
    await a.create(new Upload({ id, size, offset: 0 }))
  }

  // One PATCH as the handler runs it: read the offset, then write from it.
  async function patch(store: TestStore, bytes: number) {
    const { offset } = await store.getUpload(id)
    return store.write(Readable.from([data.subarray(offset, offset + bytes)]), id, offset)
  }

  async function object() {
    const { Body } = await a.getClient().getObject({ Bucket: storageS3Bucket, Key: id })
    return buffer(Body as Readable)
  }

  beforeAll(async () => {
    a = instance()
    b = instance()
    const client = a.getClient() as unknown as S3Client
    if (!(await checkBucketExists(client, storageS3Bucket))) {
      await client.send(new CreateBucketCommand({ Bucket: storageS3Bucket }))
    }
  })

  afterAll(async () => {
    for (const id of ids) {
      await a.remove(id).catch(() => {})
      await a.removeFinishedUpload(id).catch(() => {})
    }
    a.getClient().destroy()
    b.getClient().destroy()
  })

  it('reads the stamp back from HeadObject and GetObject', async () => {
    await start(3 * PART)

    await expect(patch(a, PART + MiB)).resolves.toBe(PART + MiB)

    const key = { Bucket: storageS3Bucket, Key: `${id}.part` }
    const head = await b.getClient().headObject(key)
    expect(head.ContentLength).toBe(MiB)
    expect(head.Metadata).toEqual({ [STAMP]: String(PART) })
    const get = await b.getClient().getObject(key)
    expect(get.Metadata).toEqual({ [STAMP]: String(PART) })
    expect(await buffer(get.Body as Readable)).toEqual(data.subarray(PART, PART + MiB))
    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: PART + MiB })
  })

  it('ignores an incomplete part that lands after another request wrote parts', async () => {
    await start(3 * PART + 2 * MiB)
    await patch(a, PART)

    // A writes 1 MiB more and loses the lock while its PutObject is in flight.
    const late = a.holdIncompletePart(id)
    const lateWrite = a.write(Readable.from([data.subarray(PART, PART + MiB)]), id, PART)
    await late.reached

    // B gets the lock: the client resends from the end of the parts.
    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: PART })
    await expect(patch(b, 2 * PART)).resolves.toBe(3 * PART)

    await late.land()
    await expect(lateWrite).resolves.toBe(PART + MiB)

    // Without the stamp the offset is 3 * PART + MiB.
    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: 3 * PART })
    const head = await b.getClient().headObject({ Bucket: storageS3Bucket, Key: `${id}.part` })
    expect(head).toMatchObject({ ContentLength: MiB, Metadata: { [STAMP]: String(PART) } })
    await expect(patch(b, 2 * MiB)).resolves.toBe(data.length)

    expect((await object()).equals(data)).toBe(true)
    await expect(
      b.getClient().headObject({ Bucket: storageS3Bucket, Key: `${id}.part` })
    ).rejects.toMatchObject({ name: 'NotFound' })
  }, 60_000)

  it('counts an incomplete part that lands before another request wrote anything', async () => {
    await start(2 * PART)
    await patch(a, PART)
    const late = a.holdIncompletePart(id)
    const lateWrite = a.write(Readable.from([data.subarray(PART, PART + MiB)]), id, PART)
    await late.reached
    await late.land()
    await lateWrite

    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: PART + MiB })
    await expect(patch(b, PART)).resolves.toBe(data.length)

    expect((await object()).equals(data)).toBe(true)
  }, 60_000)

  it('refuses to complete after a late write replaced a part, and removes the upload', async () => {
    await start(2 * PART + 5 * MiB)
    await patch(a, PART)
    const { 'upload-id': uploadId } = await (
      a as unknown as { getMetadata(id: string): Promise<{ 'upload-id': string }> }
    ).getMetadata(id)

    // A shorter part 1 lands while B is about to complete.
    const complete = b.getClient().completeMultipartUpload.bind(b.getClient())
    vi.spyOn(b.getClient(), 'completeMultipartUpload').mockImplementation((async (input: never) => {
      await a.getClient().uploadPart({
        Bucket: storageS3Bucket,
        Key: id,
        UploadId: uploadId,
        PartNumber: 1,
        Body: data.subarray(0, 5 * MiB),
      })
      return complete(input)
    }) as never)

    await expect(patch(b, PART + 5 * MiB)).rejects.toMatchObject({ name: 'InvalidPart' })

    await expect(
      b.getClient().headObject({ Bucket: storageS3Bucket, Key: id })
    ).rejects.toMatchObject({ name: 'NotFound' })
    await expect(
      b.getClient().listParts({ Bucket: storageS3Bucket, Key: id, UploadId: uploadId })
    ).rejects.toMatchObject({ name: 'NoSuchUpload' })
    await expect(b.getUpload(id)).rejects.toMatchObject({ status_code: 404 })
  }, 60_000)

  it('leaves out a part that a late write added past the end', async () => {
    await start(2 * PART + 5 * MiB)
    await patch(a, PART)
    const { 'upload-id': uploadId } = await (
      a as unknown as { getMetadata(id: string): Promise<{ 'upload-id': string }> }
    ).getMetadata(id)

    const complete = b.getClient().completeMultipartUpload.bind(b.getClient())
    vi.spyOn(b.getClient(), 'completeMultipartUpload').mockImplementation((async (input: never) => {
      await a.getClient().uploadPart({
        Bucket: storageS3Bucket,
        Key: id,
        UploadId: uploadId,
        PartNumber: 9,
        Body: data.subarray(0, 5 * MiB),
      })
      return complete(input)
    }) as never)

    await expect(patch(b, PART + 5 * MiB)).resolves.toBe(data.length)

    expect((await object()).equals(data)).toBe(true)
  }, 60_000)

  it('resumes from a part that failed while later parts of the same request were stored', async () => {
    await start(4 * PART)
    a.failPart(2, [3, 4])
    await expect(patch(a, 4 * PART)).rejects.toMatchObject({ name: 'TimeoutError' })
    const { 'upload-id': uploadId } = await (
      a as unknown as { getMetadata(id: string): Promise<{ 'upload-id': string }> }
    ).getMetadata(id)
    const sizes = async () => {
      const { Parts = [] } = await b
        .getClient()
        .listParts({ Bucket: storageS3Bucket, Key: id, UploadId: uploadId })
      return Object.fromEntries(Parts.map((part) => [part.PartNumber, part.Size]))
    }
    expect(await sizes()).toEqual({ 1: PART, 3: PART, 4: PART })

    // Adding up every part says 3 * PART, which skips the bytes of part 2.
    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: PART })

    // A write from that offset is refused before it empties anything.
    await expect(
      b.write(Readable.from([data.subarray(3 * PART)]), id, 3 * PART)
    ).rejects.toMatchObject({ status_code: 409 })
    expect(await sizes()).toEqual({ 1: PART, 3: PART, 4: PART })

    // The client sends 5 MiB, so part 2 is shorter than the one that failed. Parts 3 and 4
    // were written for a part 2 of 6 MiB and are emptied first.
    await expect(patch(b, 5 * MiB)).resolves.toBe(PART + 5 * MiB)
    expect(await sizes()).toEqual({ 1: PART, 2: 5 * MiB, 3: 0, 4: 0 })
    await expect(b.getUpload(id)).resolves.toMatchObject({ offset: PART + 5 * MiB })

    // An instance with larger parts sends the rest as part 3. Part 4 stays empty and
    // S3 leaves it out.
    const larger = instance(16 * MiB)
    try {
      await expect(patch(larger, data.length)).resolves.toBe(data.length)
    } finally {
      larger.getClient().destroy()
    }

    expect((await object()).equals(data)).toBe(true)
  }, 60_000)

  it('keeps the incomplete part when a request that resumes from it fails', async () => {
    await start(3 * PART)
    await expect(patch(a, PART + MiB)).resolves.toBe(PART + MiB)
    // A request body that fails after 1 MiB, like a client that went away.
    const body = Readable.from(
      (async function* () {
        yield data.subarray(PART + MiB, PART + 2 * MiB)
        throw new Error('aborted')
      })()
    )

    await expect(b.write(body, id, PART + MiB)).rejects.toThrow('aborted')

    // Deleting it before the write is what upstream does, and the offset would be PART.
    await expect(a.getUpload(id)).resolves.toMatchObject({ offset: PART + MiB })
    await expect(patch(a, data.length)).resolves.toBe(data.length)
    expect((await object()).equals(data)).toBe(true)
  }, 60_000)

  it('removes the incomplete part before the write when it is not kept', async () => {
    const c = instance(PART, false)
    await start(3 * PART)
    await expect(patch(c, PART + MiB)).resolves.toBe(PART + MiB)
    const body = Readable.from(
      (async function* () {
        yield data.subarray(PART + MiB, PART + 2 * MiB)
        throw new Error('aborted')
      })()
    )

    await expect(c.write(body, id, PART + MiB)).rejects.toThrow('aborted')

    // What a version without the stamp reads: no incomplete part next to the parts.
    await expect(
      c.getClient().headObject({ Bucket: storageS3Bucket, Key: `${id}.part` })
    ).rejects.toMatchObject({ name: 'NotFound' })
    await expect(c.getUpload(id)).resolves.toMatchObject({ offset: PART })
    await expect(patch(c, data.length)).resolves.toBe(data.length)
    expect((await object()).equals(data)).toBe(true)
  }, 60_000)

  it('removes the incomplete part only once the upload is complete', async () => {
    await start(3 * PART)
    await expect(patch(a, PART + MiB)).resolves.toBe(PART + MiB)
    const key = { Bucket: storageS3Bucket, Key: `${id}.part` }

    // 1 MiB from the incomplete part and 5 MiB from the request: exactly part 2.
    await expect(patch(b, PART - MiB)).resolves.toBe(2 * PART)

    // It stays in S3, and its stamp keeps it from counting.
    await expect(b.getClient().headObject(key)).resolves.toMatchObject({
      Metadata: { [STAMP]: String(PART) },
    })
    await expect(a.getUpload(id)).resolves.toMatchObject({ offset: 2 * PART })
    await expect(patch(a, data.length)).resolves.toBe(data.length)
    expect((await object()).equals(data)).toBe(true)
    await expect(b.getClient().headObject(key)).rejects.toMatchObject({ name: 'NotFound' })
  }, 60_000)
})
