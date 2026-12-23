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
import { Readable } from 'stream'
import { type Mock, vi } from 'vitest'
import { ObjectBackup } from './backup'

const GB = 1024 * 1024 * 1024
const source = { sourceBucket: 'bucket', sourceKey: 'tenant/photos/a.png/v1' }
const destination = {
  destinationBucket: 'bucket',
  destinationKey: '__internal/tenant/photos/a.png/v1',
}

describe('ObjectBackup', () => {
  let send: Mock
  let copyPart: Mock<(partNumber: number) => Promise<unknown>>
  let abort: Mock<() => Promise<unknown>>
  let sourceBody: Readable

  const backup = (size: number) =>
    new ObjectBackup({ send } as unknown as S3Client, { ...source, ...destination, size }).backup()

  // biome-ignore lint/suspicious/noExplicitAny: any command class
  const sent = (type: new (...args: any[]) => any) =>
    send.mock.calls.map(([command]) => command).filter((command) => command instanceof type)

  beforeEach(() => {
    sourceBody = Readable.from(['x'])
    copyPart = vi.fn(async (partNumber) => ({ CopyPartResult: { ETag: `"part-${partNumber}"` } }))
    abort = vi.fn(async () => ({}))
    send = vi.fn(async (command) => {
      if (command instanceof GetObjectCommand) {
        return {
          Body: sourceBody,
          CacheControl: 'max-age=3600',
          ContentEncoding: 'gzip',
          ContentType: 'image/png',
          Metadata: { author: 'jane' },
        }
      }
      if (command instanceof CreateMultipartUploadCommand) return { UploadId: 'upload-1' }
      if (command instanceof UploadPartCopyCommand) return copyPart(command.input.PartNumber ?? 0)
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
    expect(sent(CopyObjectCommand)).toHaveLength(1)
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
      ContentEncoding: 'gzip',
      ContentType: 'image/png',
      Metadata: { author: 'jane' },
    })
    expect(sent(UploadPartCopyCommand).map(({ input }) => input.CopySourceRange)).toEqual([
      `bytes=0-${5 * GB - 1}`,
      `bytes=${5 * GB}-${5 * GB}`,
    ])
    expect(sent(CompleteMultipartUploadCommand)[0].input.MultipartUpload.Parts).toEqual([
      { ETag: '"part-1"', PartNumber: 1 },
      { ETag: '"part-2"', PartNumber: 2 },
    ])
    expect(abort).not.toHaveBeenCalled()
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
    expect(abort).toHaveBeenCalledTimes(1)
    expect(sent(CompleteMultipartUploadCommand)).toHaveLength(0)
  })

  it('reports the copy error when the abort fails too', async () => {
    const failure = new Error('part failed')
    const abortFailure = new Error('abort failed')
    const logError = vi.spyOn(logSchema, 'error').mockImplementation(() => undefined)
    copyPart.mockRejectedValue(failure)
    abort.mockRejectedValue(abortFailure)

    await expect(backup(6 * GB)).rejects.toBe(failure)

    expect(logError).toHaveBeenCalledExactlyOnceWith(
      expect.anything(),
      '[ObjectBackup] Failed to abort the multipart upload',
      expect.objectContaining({ error: abortFailure })
    )
  })
})
