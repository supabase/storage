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

export type S3StoreOptions = Options & {
  // Keeps a stamped incomplete part in S3 while a request sends its bytes again, instead
  // of deleting it before the write. A version without the stamp counts any incomplete
  // part, so this is turned on only once no such version reads the uploads anymore.
  keepIncompletePart?: boolean
}

export class S3Store extends TusS3Store {
  protected readonly chunkSemaphore: PartUploadSemaphore
  private readonly keepIncompletePart: boolean

  constructor(options: S3StoreOptions) {
    super(options)
    this.keepIncompletePart = options.keepIncompletePart ?? false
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
    } catch (error) {
      // Any other failure says nothing about the upload: answering 404 to it would make the
      // client give up an upload that is still there.
      if (isS3Error(error, NOT_FOUND_CODES)) {
        throw TUS_ERRORS.FILE_NOT_FOUND
      }
      throw error
    }

    let resume: ResumePoint
    try {
      resume = resumePoint(await this.retrieveParts(id))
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
      offset: resume.partsEnd + (await this.incompletePartSizeAt(id, resume)),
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
    const resume = resumePoint(listed)
    const { parts, partsEnd } = resume
    const found: IncompletePartFound = {}
    const incompletePart = await this.downloadIncompletePart(id, resume, found)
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

    // With keepIncompletePart, a stamped incomplete part stays in S3 while the upload is
    // open. Until its bytes are stored again it is the only copy of bytes the client was
    // told are safe, so a write that fails must leave it there. After that the stamp keeps
    // it from counting: the parts end past it. It is only ever replaced by the next one,
    // never deleted, because a delete that S3 applies late would remove the incomplete part
    // of the request that follows.
    const kept = found.stamped === true && this.keepIncompletePart

    try {
      await this.emptyPartsOutOfOrder(metadata, listed.slice(parts.length))
      // Any other incomplete part is removed before anything is written, as upstream does.
      // One without a stamp cannot be told from a valid one once the parts change. And a
      // version without the stamp would count a stamped one next to the part that holds
      // its bytes.
      if (found.stamped !== undefined && !kept) {
        await this.deleteIncompletePart(id)
      }
    } catch (error) {
      if (incompletePart) {
        fsp.rm(incompletePart.path, { force: true }).catch(() => {})
      }
      throw error
    }

    if (incompletePart) {
      offset = requestedOffset - incompletePart.size
      src = concatStreams(incompletePart.createReader({ cleanUpOnEnd: true }), src)
    }

    const uploaded: Part[] = []
    // Numbering continues after the parts in order.
    const bytesUploaded = await this.uploadParts(metadata, src, parts.length + 1, offset, uploaded)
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
            await this.removeDamagedUpload(metadata, error)
          }
          throw error
        }
      }
      // Nothing reads the incomplete part of a finished upload, whoever wrote it, so the
      // response does not wait for it to be removed.
      if (kept) {
        this.deleteIncompletePart(id).catch((error) => {
          logger.warn({ err: error, uploadId: id }, 'Failed to remove a TUS incomplete part')
        })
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
  // The parts are emptied one at a time and without a part permit. An empty part holds no
  // bytes, and the body is not read yet: a request whose client is gone must not wait for
  // a permit here while it holds the upload lock.
  private async emptyPartsOutOfOrder(metadata: MetadataValue, parts: Part[]): Promise<void> {
    const stored = parts.filter((part) => part.Size)
    if (stored.length === 0) {
      return
    }
    logger.warn(
      { uploadId: metadata.file.id, parts: stored.map((part) => part.PartNumber) },
      'A TUS S3 upload has parts after a missing part and they are emptied'
    )
    for (const part of stored) {
      await this.uploadPart(metadata, Buffer.alloc(0), part.PartNumber as number)
    }
  }

  // The parts no longer are the ones this upload wrote, so no later request can complete it
  // with the right content. Removing it makes the client start again instead.
  //
  // The metadata object goes first. It is the only record of the multipart upload id, so
  // once it is gone no request can resume or complete the upload, even when the multipart
  // upload cannot be aborted. Each step runs whether or not the one before it failed.
  private async removeDamagedUpload(metadata: MetadataValue, cause: unknown): Promise<void> {
    const id = metadata.file.id
    logger.warn(
      { err: cause, uploadId: id },
      'A TUS S3 upload had a part changed by another writer and is removed'
    )
    const steps = [
      () => this.client.deleteObject({ Bucket: this.bucket, Key: this.infoKey(id) }),
      () =>
        this.client.abortMultipartUpload({
          Bucket: this.bucket,
          Key: id,
          UploadId: metadata['upload-id'],
        }),
      () => this.deleteIncompletePart(id),
    ]
    for (const step of steps) {
      await step().catch((error) => {
        logger.warn({ err: error, uploadId: id }, 'Failed to remove a damaged TUS S3 upload')
      })
    }
    await this.clearCache(id)
  }

  private async incompletePartSizeAt(id: string, resume: ResumePoint): Promise<number> {
    try {
      const head = await this.client.headObject({
        Bucket: this.bucket,
        Key: this.partKey(id, true),
      })
      return startsAt(head.Metadata, resume) ? (head.ContentLength ?? 0) : 0
    } catch (error) {
      if (isS3Error(error, NOT_FOUND_CODES)) {
        return 0
      }
      throw error
    }
  }

  // Same as upstream downloadIncompletePart(), except that an incomplete part that does not
  // start where the parts end is not returned. `found` says whether one is in S3 at all, and
  // whether it has a stamp. The stamp is read from the response that carries the body, so
  // the two cannot belong to different writes.
  protected override async downloadIncompletePart(
    id: string,
    resume?: ResumePoint,
    found: IncompletePartFound = {}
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

    found.stamped = object.Metadata?.[INCOMPLETE_PART_OFFSET] !== undefined
    if (resume && !startsAt(object.Metadata, resume)) {
      body.destroy()
      return undefined
    }

    const filePath = await this.uniqueTmpFileName('tus-s3-incomplete-part-')
    try {
      await pipeline(body, fs.createWriteStream(filePath))
      const { size } = await fsp.stat(filePath)
      return {
        size,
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

// What write() found under the incomplete part key. `stamped` is unset when nothing is there.
type IncompletePartFound = { stamped?: boolean }

// Where the next write continues: after the parts in order. `partsAfter` says that more
// parts are listed after a missing or an empty one.
type ResumePoint = { parts: Part[]; partsEnd: number; partsAfter: boolean }

function resumePoint(listed: Part[]): ResumePoint {
  const parts = partsInOrder(listed)
  return { parts, partsEnd: sizeOfParts(parts), partsAfter: listed.length > parts.length }
}

function startsAt(metadata: Record<string, string> | undefined, resume: ResumePoint): boolean {
  const offset = metadata?.[INCOMPLETE_PART_OFFSET]
  if (offset === undefined) {
    // Written before the stamp existed. It holds the bytes after the last part its request
    // stored, so it starts where the parts end only when no part is listed after them.
    return !resume.partsAfter
  }
  return offset === String(resume.partsEnd)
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
