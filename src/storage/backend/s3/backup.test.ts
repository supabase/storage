import { Readable } from 'node:stream'
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CopyObjectCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  type S3Client,
  UploadPartCopyCommand,
} from '@aws-sdk/client-s3'
import { logSchema } from '@internal/monitoring'
import { type Mock, vi } from 'vitest'
import { ObjectBackup } from './backup'

const GB = 1024 * 1024 * 1024
const expires = new Date('2030-01-01T00:00:00.000Z')
const source = {
  sourceBucket: 'source-bucket',
  sourceKey: 'tenant/photos/café 100%+a?b#c.png/v1',
}
const destination = {
  destinationBucket: 'dest-bucket',
  destinationKey: '__internal/tenant/photos/café 100%+a?b#c.png/v1',
}
const copySource = encodeURIComponent(`/${source.sourceBucket}/${source.sourceKey}`)
const upload = {
  Bucket: destination.destinationBucket,
  Key: destination.destinationKey,
  UploadId: 'upload-1',
}

describe('ObjectBackup', () => {
  let send: Mock
  let copyPart: Mock<(partNumber: number) => Promise<unknown>>
  let complete: Mock<() => Promise<unknown>>
  let abort: Mock<() => Promise<unknown>>
  let sourceBody: Readable

  const backup = (size: number) =>
    new ObjectBackup({ send } as unknown as S3Client, { ...source, ...destination, size }).backup()

  const sent = <T>(type: new (...args: never[]) => T): T[] =>
    send.mock.calls
      .map(([command]) => command)
      .filter((command): command is T => command instanceof type)

  beforeEach(() => {
    sourceBody = Readable.from(['x'])
    copyPart = vi.fn(async (partNumber) => ({ CopyPartResult: { ETag: `"part-${partNumber}"` } }))
    complete = vi.fn(async () => ({}))
    abort = vi.fn(async () => ({}))
    send = vi.fn(async (command) => {
      if (command instanceof GetObjectCommand) {
        return {
          Body: sourceBody,
          CacheControl: 'max-age=3600',
          ContentDisposition: 'attachment; filename="a.png"',
          ContentEncoding: 'gzip',
          ContentLanguage: 'en-US',
          ContentType: 'image/png',
          Expires: expires,
          Metadata: { author: 'jane' },
        }
      }
      if (command instanceof CreateMultipartUploadCommand) return { UploadId: 'upload-1' }
      if (command instanceof UploadPartCopyCommand) return copyPart(command.input.PartNumber ?? 0)
      if (command instanceof CompleteMultipartUploadCommand) return complete()
      if (command instanceof AbortMultipartUploadCommand) return abort()
      return {}
    })
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('uses a single copy up to 5 GB', async () => {
    await backup(5 * GB)

    expect(send).toHaveBeenCalledTimes(1)
    expect(sent(CopyObjectCommand).map((c) => c.input)).toEqual([
      {
        Bucket: destination.destinationBucket,
        Key: destination.destinationKey,
        CopySource: copySource,
      },
    ])
  })

  it('keeps the headers and user metadata of the source in a multipart copy', async () => {
    await backup(5 * GB + 1)

    expect(sent(GetObjectCommand)[0].input).toEqual({
      Bucket: source.sourceBucket,
      Key: source.sourceKey,
      Range: 'bytes=0-0',
    })
    expect(sourceBody.destroyed).toBe(true)
    expect(sent(CreateMultipartUploadCommand)[0].input).toEqual({
      Bucket: destination.destinationBucket,
      Key: destination.destinationKey,
      CacheControl: 'max-age=3600',
      ContentDisposition: 'attachment; filename="a.png"',
      ContentEncoding: 'gzip',
      ContentLanguage: 'en-US',
      ContentType: 'image/png',
      Expires: expires,
      Metadata: { author: 'jane' },
    })
    expect(sent(UploadPartCopyCommand).map((c) => c.input)).toEqual([
      {
        ...upload,
        PartNumber: 1,
        CopySource: copySource,
        CopySourceRange: `bytes=0-${5 * GB - 1}`,
      },
      {
        ...upload,
        PartNumber: 2,
        CopySource: copySource,
        CopySourceRange: `bytes=${5 * GB}-${5 * GB}`,
      },
    ])
    expect(sent(CompleteMultipartUploadCommand)[0].input).toEqual({
      ...upload,
      MultipartUpload: {
        Parts: [
          { ETag: '"part-1"', PartNumber: 1 },
          { ETag: '"part-2"', PartNumber: 2 },
        ],
      },
    })
    expect(abort).not.toHaveBeenCalled()
  })

  it('cancels a web ReadableStream body returned by the header read', async () => {
    const cancel = vi.fn()
    send.mockResolvedValueOnce({ Body: new ReadableStream<Uint8Array>({ cancel }) })

    await backup(5 * GB + 1)

    expect(cancel).toHaveBeenCalledTimes(1)
  })

  it('sorts completed parts by part number when parts finish out of order', async () => {
    const part1 = Promise.withResolvers<unknown>()
    const part2Returned = Promise.withResolvers<void>()
    copyPart.mockImplementation(async (partNumber) => {
      if (partNumber === 1) return part1.promise
      part2Returned.resolve()
      return { CopyPartResult: { ETag: `"part-${partNumber}"` } }
    })

    const running = backup(6 * GB)
    await part2Returned.promise
    await new Promise((resolve) => setImmediate(resolve))
    part1.resolve({ CopyPartResult: { ETag: '"part-1"' } })
    await running

    expect(sent(CompleteMultipartUploadCommand)[0].input.MultipartUpload?.Parts).toEqual([
      { ETag: '"part-1"', PartNumber: 1 },
      { ETag: '"part-2"', PartNumber: 2 },
    ])
  })

  it('reports a missing source without starting an upload', async () => {
    const missing = Object.assign(new Error('missing'), {
      name: 'NoSuchKey',
      $metadata: { httpStatusCode: 404 },
    })
    send.mockRejectedValueOnce(missing)

    await expect(backup(6 * GB)).rejects.toBe(missing)

    expect(sent(CreateMultipartUploadCommand)).toHaveLength(0)
  })

  it('aborts when a part copy returns no ETag', async () => {
    copyPart.mockImplementation(async (partNumber) =>
      partNumber === 2 ? { CopyPartResult: {} } : { CopyPartResult: { ETag: '"part-1"' } }
    )

    await expect(backup(6 * GB)).rejects.toThrow('Failed to copy part 2. No ETag returned.')

    expect(sent(CompleteMultipartUploadCommand)).toHaveLength(0)
    expect(sent(AbortMultipartUploadCommand).map((c) => c.input)).toEqual([upload])
  })

  it('aborts the multipart upload when completion fails', async () => {
    const failure = new Error('complete failed')
    complete.mockRejectedValue(failure)

    await expect(backup(6 * GB)).rejects.toBe(failure)

    expect(sent(AbortMultipartUploadCommand).map((c) => c.input)).toEqual([upload])
  })

  it('aborts only after the parts in flight have settled, and starts no new ones', async () => {
    const failure = new Error('part 1 failed')
    const inFlight = Promise.withResolvers<unknown>()
    copyPart.mockImplementation((partNumber) =>
      partNumber === 1 ? Promise.reject(failure) : inFlight.promise
    )

    // 7 parts, 5 of them at a time
    const result = expect(backup(35 * GB)).rejects.toBe(failure)
    await vi.waitFor(() => expect(copyPart).toHaveBeenCalledTimes(5))
    await new Promise((resolve) => setImmediate(resolve))
    expect(abort).not.toHaveBeenCalled()

    inFlight.resolve({ CopyPartResult: { ETag: '"part"' } })
    await result

    expect(copyPart).toHaveBeenCalledTimes(5)
    expect(sent(AbortMultipartUploadCommand).map((c) => c.input)).toEqual([upload])
    expect(sent(CompleteMultipartUploadCommand)).toHaveLength(0)
  })

  it('reports the copy error and logs context when the abort fails too', async () => {
    const failure = new Error('part failed')
    const abortFailure = new Error('abort failed')
    const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    copyPart.mockRejectedValue(failure)
    abort.mockRejectedValue(abortFailure)

    await expect(backup(6 * GB)).rejects.toBe(failure)

    expect(logError).toHaveBeenCalledExactlyOnceWith(
      expect.anything(),
      '[ObjectBackup] Failed to abort the multipart upload',
      {
        type: 's3',
        error: abortFailure,
        metadata: JSON.stringify({
          destinationBucket: destination.destinationBucket,
          uploadId: 'upload-1',
        }),
      }
    )
  })

  it('skips the abort error log when the multipart upload is already gone', async () => {
    const failure = new Error('complete response lost')
    const missingUpload = Object.assign(new Error('NoSuchUpload'), {
      name: 'NoSuchUpload',
      $metadata: { httpStatusCode: 404 },
    })
    const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    complete.mockRejectedValue(failure)
    abort.mockRejectedValue(missingUpload)

    await expect(backup(6 * GB)).rejects.toBe(failure)

    expect(abort).toHaveBeenCalledTimes(1)
    expect(logError).not.toHaveBeenCalled()
  })
})
