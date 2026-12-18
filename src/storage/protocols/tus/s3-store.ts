import fs from 'node:fs'
import fsp from 'node:fs/promises'
import os from 'node:os'
import { finished, PassThrough, type Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import type { Part } from '@aws-sdk/client-s3'
import { logger } from '@internal/monitoring'
import { type MetadataValue, type Options, S3Store as TusS3Store } from '@tus/s3-store'
import { ERRORS as TUS_ERRORS, TUS_RESUMABLE, Upload } from '@tus/server'
import { PartUploadSemaphore } from './part-upload-semaphore'
import { TusChunkSplitter } from './splitter-workaround'

export class S3Store extends TusS3Store {
  protected readonly chunkSemaphore: PartUploadSemaphore

  constructor(options: Options) {
    super(options)
    this.chunkSemaphore = new PartUploadSemaphore(options.maxConcurrentPartUploads ?? 60)
    this.client.middlewareStack.remove('loggerMiddleware')
  }

  // Same as upstream getUpload(), except that parts after a missing one do not count, and
  // the incomplete part only counts when it starts where the parts end. See partsInOrder
  // and INCOMPLETE_PART_OFFSET.
  override async getUpload(id: string): Promise<Upload> {
    // Another PATCH can declare the length between onIncomingRequest and the locked read.
    const cached = await this.cache.get(id)
    if (cached && cached.file.size === undefined) {
      await this.clearCache(id)
    }

    let metadata: MetadataValue
    try {
      metadata = await this.getMetadata(id)
    } catch {
      throw TUS_ERRORS.FILE_NOT_FOUND
    }

    let partsEnd: number
    try {
      partsEnd = sizeOfParts(partsInOrder(await this.retrieveParts(id)))
    } catch (error) {
      if (!isS3Error(error, MISSING_UPLOAD_CODES)) {
        throw error
      }
      // Assume a missing multipart upload is complete for compatibility.
      return new Upload({
        ...metadata.file,
        offset: metadata.file.size as number,
        size: metadata.file.size,
        metadata: metadata.file.metadata,
        storage: metadata.file.storage,
      })
    }

    return new Upload({
      ...metadata.file,
      offset: partsEnd + (await this.incompletePartSizeAt(id, partsEnd)),
      size: metadata.file.size,
      storage: metadata.file.storage,
    })
  }

  // Temporary workaround for @tus/s3-store 2.0.9 (unchanged in 2.1.0).
  // Upstream builds `new MultiStream([incompletePart, src])` only after the initial S3 calls.
  // If src fails during those calls (e.g. the StreamLimiter rejects an oversized body),
  // MultiStream subscribes too late and waits on the dead stream forever: the splitter keeps
  // an open chunk FileHandle and a part permit, and once the request is gone GC closes the
  // handle, which Node 26 raises as a fatal ERR_INVALID_STATE uncaught exception.
  //
  // On upgrade, preserve recovery for lost CompleteMultipartUpload responses and best-effort tagging.
  override async write(src: Readable, id: string, offset: number): Promise<number> {
    const metadata = await this.getMetadata(id)
    const listed = await this.retrieveParts(id)
    const parts = partsInOrder(listed)
    const partsEnd = sizeOfParts(parts)
    const found = { stale: false }
    const incompletePart = await this.downloadIncompletePart(id, partsEnd, found)
    const requestedOffset = offset

    // The offset was checked against an earlier read. If a late write changed the upload
    // since, the body would land at the wrong position: let the client read the offset again.
    // Nothing is written or removed before this check, so a refused write changes nothing.
    if (partsEnd + (incompletePart?.size ?? 0) !== requestedOffset) {
      if (incompletePart) {
        fsp.rm(incompletePart.path, { force: true }).catch(() => {})
      }
      throw TUS_ERRORS.INVALID_OFFSET
    }

    try {
      await this.emptyPartsOutOfOrder(metadata, listed.slice(parts.length))
    } catch (error) {
      if (incompletePart) {
        fsp.rm(incompletePart.path, { force: true }).catch(() => {})
      }
      throw error
    }

    if (found.stale) {
      await this.deleteIncompletePart(id).catch((error) => {
        logger.warn({ err: error, uploadId: id }, 'Failed to remove a stale TUS incomplete part')
      })
    }

    if (incompletePart) {
      // A stamped incomplete part stays in S3 while its bytes are sent again. Until they
      // are stored it is the only copy of bytes the client was told are safe, so a write
      // that fails must leave it there. It cannot be counted twice: once a part holds its
      // bytes, the parts end past its stamp and it no longer counts.
      //
      // One written before the stamp existed would be counted next to that part, so it is
      // removed first, as upstream does.
      if (!incompletePart.stamped) {
        try {
          await this.deleteIncompletePart(id)
        } catch (error) {
          fsp.rm(incompletePart.path).catch(() => {})
          throw error
        }
      }
      offset = requestedOffset - incompletePart.size
      src = concatStreams(incompletePart.createReader({ cleanUpOnEnd: true }), src)
    }

    const uploaded: Part[] = []
    // Numbering continues after the parts in order.
    const bytesUploaded = await this.uploadParts(metadata, src, parts.length + 1, offset, uploaded)

    // The write ended on a part, so no new incomplete part replaced the one it resumed
    // from. The stamp already keeps that one from counting.
    if (incompletePart?.stamped && bytesUploaded === sizeOfParts(uploaded)) {
      await this.deleteIncompletePart(id).catch((error) => {
        logger.warn({ err: error, uploadId: id }, 'Failed to remove a stale TUS incomplete part')
      })
    }
    // The incomplete part was already counted in the requested offset.
    const newOffset = requestedOffset + bytesUploaded - (incompletePart?.size ?? 0)

    if (metadata.file.size === newOffset) {
      try {
        // Complete with the parts this write listed and uploaded, not with a new listing:
        // S3 then refuses a part that a late write replaced, and leaves out one it added
        // or one that was emptied and never written again.
        await this.finishMultipartUpload(metadata, [...parts, ...uploaded])
      } catch (error) {
        // S3 may have completed this upload even if its response was lost.
        const completed = await this.hasFinishedUpload(id).catch(() => false)
        if (!completed) {
          if (isS3Error(error, INVALID_PART_CODES)) {
            await this.removeDamagedUpload(id, error)
          }
          throw error
        }
      }
      await this.completeMetadata(metadata.file).catch((error) => {
        logger.warn({ err: error, uploadId: id }, 'Failed to mark TUS S3 metadata as completed')
      })
      await this.clearCache(id)
    }

    return newOffset
  }

  // Parts stored after a missing one hold the bytes for positions that depended on the size
  // of the missing part. Once that number is written again they would follow it and count,
  // whatever the size of the new part. S3 cannot delete a part, so they are replaced by
  // empty ones before anything else is written, and partsInOrder stops at an empty part.
  //
  // write() holds no part permit here, so each empty part takes one like any other part.
  // Once one fails, the ones that did not start are skipped, and the ones in flight are
  // awaited: an empty part that lands after the upload lock is released would replace a
  // part the next request stored.
  private async emptyPartsOutOfOrder(metadata: MetadataValue, parts: Part[]): Promise<void> {
    const stored = parts.filter((part) => part.Size)
    if (stored.length === 0) {
      return
    }
    logger.warn(
      { uploadId: metadata.file.id, parts: stored.map((part) => part.PartNumber) },
      'A TUS S3 upload has parts after a missing part and they are emptied'
    )
    const failed = new AbortController()
    const emptied = await Promise.allSettled(
      stored.map(async (part) => {
        const permit = await this.chunkSemaphore.acquire(failed.signal)
        try {
          failed.signal.throwIfAborted()
          await this.uploadPart(metadata, Buffer.alloc(0), part.PartNumber as number)
        } catch (error) {
          failed.abort(error)
          throw error
        } finally {
          permit.release().catch(() => {})
        }
      })
    )
    const failure = emptied.find((result) => result.status === 'rejected')
    if (failure) {
      throw failure.reason
    }
  }

  // The parts no longer are the ones this upload wrote, so no later request can complete it
  // with the right content. Removing it makes the client start again instead.
  private async removeDamagedUpload(id: string, cause: unknown): Promise<void> {
    logger.warn(
      { err: cause, uploadId: id },
      'A TUS S3 upload had a part changed by another writer and is removed'
    )
    await this.remove(id).catch((error) => {
      logger.warn({ err: error, uploadId: id }, 'Failed to remove a damaged TUS S3 upload')
    })
  }

  private async incompletePartSizeAt(id: string, partsEnd: number): Promise<number> {
    try {
      const head = await this.client.headObject({
        Bucket: this.bucket,
        Key: this.partKey(id, true),
      })
      return startsAt(head.Metadata, partsEnd) ? (head.ContentLength ?? 0) : 0
    } catch (error) {
      if (isS3Error(error, NOT_FOUND_CODES)) {
        return 0
      }
      throw error
    }
  }

  // Same as upstream downloadIncompletePart(), except that an incomplete part that does not
  // start at partsEnd is reported as stale instead of returned. It is left in S3: write()
  // removes it once the offset is checked. The stamp is read from the response that carries
  // the body, so the two cannot belong to different writes.
  protected override async downloadIncompletePart(
    id: string,
    partsEnd?: number,
    found: { stale: boolean } = { stale: false }
  ) {
    let object: { Body?: unknown; Metadata?: Record<string, string> }
    try {
      object = await this.client.getObject({ Bucket: this.bucket, Key: this.partKey(id, true) })
    } catch (error) {
      if (isS3Error(error, NOT_FOUND_CODES)) {
        return undefined
      }
      throw error
    }

    const body = object.Body as Readable | undefined
    if (!body) {
      return undefined
    }

    if (partsEnd !== undefined && !startsAt(object.Metadata, partsEnd)) {
      body.destroy()
      found.stale = true
      return undefined
    }
    const stamped = object.Metadata?.[INCOMPLETE_PART_OFFSET] !== undefined

    const filePath = await this.uniqueTmpFileName('tus-s3-incomplete-part-')
    try {
      await pipeline(body, fs.createWriteStream(filePath))
      const { size } = await fsp.stat(filePath)
      return {
        size,
        stamped,
        path: filePath,
        createReader: (options: { cleanUpOnEnd: boolean }) => {
          const reader = fs.createReadStream(filePath)
          if (options.cleanUpOnEnd) {
            reader.on('end', () => fs.unlink(filePath, () => {}))
            reader.on('error', (error) => {
              reader.destroy(error)
              fs.unlink(filePath, () => {})
            })
          }
          return reader
        },
      }
    } catch (error) {
      fsp.rm(filePath, { force: true }).catch(() => {})
      throw error
    }
  }

  // Same as upstream uploadIncompletePart(), plus the stamp.
  protected override async uploadIncompletePart(
    id: string,
    readStream: fs.ReadStream | Readable,
    offset?: number
  ): Promise<string> {
    const data = await this.client.putObject({
      Bucket: this.bucket,
      Key: this.partKey(id, true),
      Body: readStream,
      Tagging: this.useCompleteTag('false'),
      Metadata: offset === undefined ? undefined : { [INCOMPLETE_PART_OFFSET]: String(offset) },
    })
    return data.ETag as string
  }

  // Temporary workaround for @tus/s3-store 2.0.9 and @tus/utils 0.7.2.
  // Remove this override, TusChunkSplitter, and PartUploadSemaphore after
  // upgrading to compatible upstream versions that fix interrupted uploads.
  protected override async uploadParts(
    metadata: MetadataValue,
    readStream: Readable,
    currentPartNumber: number,
    offset: number,
    // Filled with the parts this call uploads, in part number order.
    uploaded: Part[] = []
  ): Promise<number> {
    const size = metadata.file.size
    const uploads: Promise<void>[] = []
    let pendingChunkPath: string | null = null
    let bytesUploaded = 0
    let permit: Awaited<ReturnType<PartUploadSemaphore['acquire']>> | undefined
    const stopped = new AbortController()
    const splitter = new TusChunkSplitter({
      chunkSize: this.calcOptimalPartSize(size),
      directory: os.tmpdir(),
    })
      .on('close', () => stopped.abort(new Error('TUS chunk splitter was destroyed')))
      .on('beforeChunkStarted', async () => {
        permit = await this.chunkSemaphore.acquire(stopped.signal)
      })
      .on('chunkStarted', (filepath) => {
        pendingChunkPath = filepath
      })
      .on('chunkFinished', ({ path, size: partSize }) => {
        pendingChunkPath = null
        const acquiredPermit = permit
        permit = undefined
        const partNumber = currentPartNumber++
        const chunkOffset = offset
        offset += partSize
        const isFinalPart = size === offset
        const isPart = partSize >= this.minPartSize || isFinalPart
        const part: Part = { PartNumber: partNumber, Size: partSize }
        // The part uploads of this request started before this chunk.
        const earlier = isPart ? [] : uploads.slice()
        if (isPart) {
          uploaded.push(part)
        }

        // biome-ignore lint/suspicious/noAsyncPromiseExecutor: matches upstream uploadParts
        const upload = new Promise<void>(async (resolve, reject) => {
          let readable: fs.ReadStream | undefined
          try {
            readable = fs.createReadStream(path)
            readable.on('error', reject)
            if (isPart) {
              part.ETag = await this.uploadPart(metadata, readable, partNumber)
            } else {
              // The incomplete part is the last chunk, and it replaces the one this
              // request resumed from. It is stored only once every part before it is, so
              // that the upload still has the bytes it had if one of them fails.
              await Promise.all(earlier)
              await this.uploadIncompletePart(metadata.file.id, readable, chunkOffset)
            }
            bytesUploaded += partSize
            resolve()
          } catch (error) {
            splitter.destroy(error as Error)
            reject(error)
          } finally {
            readable?.destroy()
            fsp.rm(path).catch(() => {})
            acquiredPermit?.release().catch(() => {})
          }
        })
        // The upload may reject before pipeline settles and the array is awaited.
        upload.catch(() => {})
        uploads.push(upload)
      })
      .on('chunkError', () => {
        permit?.release().catch(() => {})
      })

    try {
      await pipeline(readStream, splitter)
    } catch (error) {
      if (pendingChunkPath !== null) {
        await fsp.rm(pendingChunkPath, { force: true }).catch((error) => {
          logger.debug({ err: error, path: pendingChunkPath }, 'Failed to remove TUS chunk')
        })
      }
      uploads.push(Promise.reject(error))
    } finally {
      await Promise.allSettled(uploads)
      await Promise.all(uploads)
    }

    return bytesUploaded
  }

  // The object only exists once write() completed the multipart upload.
  async hasFinishedUpload(id: string): Promise<boolean> {
    try {
      await this.client.headObject({ Bucket: this.bucket, Key: id })
      return true
    } catch (error) {
      if (
        (error as { $metadata?: { httpStatusCode?: number } })?.$metadata?.httpStatusCode === 404
      ) {
        return false
      }
      throw error
    }
  }

  // Upstream remove() aborts the multipart upload first. After completion, NoSuchUpload
  // makes it throw FILE_NOT_FOUND before deleting any keys.
  async removeFinishedUpload(id: string): Promise<void> {
    try {
      const { Errors } = await this.client.deleteObjects({
        Bucket: this.bucket,
        Delete: {
          Objects: [{ Key: id }, { Key: this.infoKey(id) }, { Key: this.partKey(id, true) }],
          Quiet: true,
        },
      })
      const failures = Errors?.filter((error) => error.Code !== 'NoSuchKey')
      if (failures?.length) {
        const keys = failures.map((error) => `${error.Key} ${error.Code}`).join(', ')
        throw new Error(`Failed to delete TUS upload keys ${keys}`)
      }
    } finally {
      await this.clearCache(id)
    }
  }

  async create(upload: Upload): Promise<Upload> {
    if (!upload.metadata?.contentEncoding) {
      return super.create(upload)
    }

    // Upstream's create() forwards ContentType and CacheControl but omits ContentEncoding.
    upload.creation_date = new Date().toISOString()

    const result = await this.client.createMultipartUpload({
      Bucket: this.bucket,
      Key: upload.id,
      Metadata: { 'tus-version': TUS_RESUMABLE },
      ContentType: upload.metadata.contentType || undefined,
      CacheControl: upload.metadata.cacheControl || undefined,
      ContentEncoding: upload.metadata.contentEncoding,
    })

    upload.storage = { type: 's3', path: result.Key as string, bucket: this.bucket }
    await this.saveMetadata(upload, result.UploadId as string)
    return upload
  }
}

// S3 cannot refuse a write that arrives late, e.g. from a request that lost the upload lock
// while its PutObject was still in flight. The incomplete part therefore records the offset
// of its first byte, and counts only while that is where the parts end. A late one then
// either holds the right bytes for its position or is ignored, instead of being appended
// after parts another request wrote in the meantime.
const INCOMPLETE_PART_OFFSET = 'tus-offset'

function startsAt(metadata: Record<string, string> | undefined, partsEnd: number): boolean {
  const offset = metadata?.[INCOMPLETE_PART_OFFSET]
  // Incomplete parts written before the stamp existed have none and count as they did.
  return offset === undefined || offset === String(partsEnd)
}

// Parts of one request upload at the same time, so one can fail while a later one is stored.
// The upload then has parts 1 and 3 and no part 2, and S3 would complete it that way. Only
// the parts before the first missing number hold consecutive bytes of the upload: the offset
// counts those and the next write continues after them. An empty part counts as missing,
// see emptyPartsOutOfOrder. `parts` is sorted by part number.
function partsInOrder(parts: Part[]): Part[] {
  const missing = parts.findIndex((part, index) => part.PartNumber !== index + 1 || !part.Size)
  return missing === -1 ? parts : parts.slice(0, missing)
}

function sizeOfParts(parts: Part[]): number {
  return parts.reduce((size, part) => size + (part.Size ?? 0), 0)
}

const NOT_FOUND_CODES = new Set(['NotFound', 'NoSuchKey', 'NoSuchUpload'])
// Excludes `NotFound`, which the AWS SDK also assigns to any 404 without an S3 error code.
const MISSING_UPLOAD_CODES = new Set(['NoSuchKey', 'NoSuchUpload'])
const INVALID_PART_CODES = new Set(['InvalidPart'])

function isS3Error(error: unknown, codes: Set<string>): boolean {
  if (typeof error !== 'object' || error === null) {
    return false
  }
  const { name, Code } = error as { name?: unknown; Code?: unknown }
  return (
    (typeof name === 'string' && codes.has(name)) || (typeof Code === 'string' && codes.has(Code))
  )
}

// Unlike MultiStream, finished() and pipeline() also report a tail that already errored or
// closed before they were attached, so a dead request stream fails the write instead of
// stalling it. Any error destroys the output and both inputs with it, as MultiStream does.
function concatStreams(head: Readable, tail: Readable): Readable {
  const out = new PassThrough()
  const fail = (error: Error) => {
    out.destroy(error)
    head.destroy(error)
    tail.destroy(error)
  }
  // Watch the tail from the start: if the request fails while the head is still streaming
  // (e.g. its chunk waits for a part permit), the write and upload lock are released now.
  finished(tail, (error) => error && fail(error))
  pipeline(head, out, { end: false })
    .then(() => pipeline(tail, out))
    .catch(fail)
  return out
}
