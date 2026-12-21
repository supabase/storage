import type { Stats } from 'node:fs'
import fs from 'node:fs'
import * as fsp from 'node:fs/promises'
import { createConcurrencyLimiter } from '@internal/concurrency'
import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { ensureFile, pathExists, removePath } from '@internal/fs'
import { matchesETag, toSeconds } from '@internal/http/conditional'
import { createHash, randomUUID } from 'crypto'
import * as xattr from 'fs-xattr'
import path from 'path'
import stream from 'stream'
import { promisify } from 'util'
import { getConfig } from '../../config'
import { parseRangeHeader } from '../range'
import {
  AbortMultipartUploadOptions,
  BrowserCacheHeaders,
  CopyObjectOptions,
  DeleteObjectDetailedResult,
  HeadObjectOptions,
  ObjectMetadata,
  ObjectResponse,
  StorageBackendAdapter,
  UploadPart,
  withOptionalVersion,
} from './adapter'
import { resolveSecureFilesystemPath } from './secure-path'

const pipeline = promisify(stream.pipeline)
const FILE_DELETE_CONCURRENCY = 4
// A unique checksum can cost a separate xattr block per file on ext4.
const MD5_CACHE_MIN_BYTES = 64 * 1024

interface FileMetadata {
  cacheControl?: string
  contentDisposition?: string
  contentEncoding?: string
  contentLanguage?: string
  contentType?: string
}

function isMissingXattrError(error: unknown): boolean {
  const code = (error as NodeJS.ErrnoException | undefined)?.code
  return code === 'ENODATA' || code === 'ENOATTR'
}

// file metadata attribute keys on different platforms
const METADATA_ATTR_KEYS = {
  darwin: {
    'cache-control': 'com.apple.metadata.supabase.cache-control',
    'content-disposition': 'com.apple.metadata.supabase.content-disposition',
    'content-encoding': 'com.apple.metadata.supabase.content-encoding',
    'content-language': 'com.apple.metadata.supabase.content-language',
    'content-type': 'com.apple.metadata.supabase.content-type',
    etag: 'com.apple.metadata.supabase.etag',
    md5: 'com.apple.metadata.supabase.md5',
  },
  linux: {
    'cache-control': 'user.supabase.cache-control',
    'content-disposition': 'user.supabase.content-disposition',
    'content-encoding': 'user.supabase.content-encoding',
    'content-language': 'user.supabase.content-language',
    'content-type': 'user.supabase.content-type',
    etag: 'user.supabase.etag',
    md5: 'user.supabase.md5',
  },
}

/**
 * FileBackend
 * Interacts with the file system with this FileBackend adapter
 */
export class FileBackend implements StorageBackendAdapter {
  client = null
  filePath: string
  etagAlgorithm: 'mtime' | 'md5'

  constructor() {
    const { storageFilePath, storageFileEtagAlgorithm } = getConfig()
    if (!storageFilePath) {
      throw new Error('FILE_STORAGE_BACKEND_PATH env variable not set')
    }
    this.filePath = path.isAbsolute(storageFilePath)
      ? storageFilePath
      : path.resolve(__dirname, '..', '..', '..', storageFilePath)
    this.etagAlgorithm = storageFileEtagAlgorithm
  }

  async list(
    bucket: string,
    options?: {
      prefix?: string
      delimiter?: string
      nextToken?: string
      startAfter?: string
    }
  ): Promise<{ keys: { name: string; size: number }[]; nextToken?: string }> {
    return Promise.resolve({ keys: [] })
  }

  /**
   * Gets an object body and metadata
   * @param bucketName
   * @param key
   * @param version
   * @param headers
   */
  async getObject(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    headers?: BrowserCacheHeaders
  ): Promise<ObjectResponse> {
    // 'Range: bytes=#######-######
    const file = this.resolveSecurePath(withOptionalVersion(`${bucketName}/${key}`, version))
    const data = await this.statObjectFile(file)
    const eTag = await this.etag(file, data)
    const fileSize = data.size
    const { cacheControl, contentDisposition, contentEncoding, contentLanguage, mimetype } =
      await this.getFileMetadata(file)
    const lastModified = data.mtime

    // RFC 9110 13.1.4: If-Unmodified-Since is ignored when If-Match is present.
    const preconditionFailed =
      headers?.ifMatch !== undefined
        ? !matchesETag(headers.ifMatch, eTag, { comparison: 'strong' })
        : headers?.ifUnmodifiedSince !== undefined &&
          toSeconds(lastModified) > toSeconds(new Date(headers.ifUnmodifiedSince))

    if (preconditionFailed) {
      throw StorageBackendError.withStatusCode(412, {
        error: 'PreconditionFailed',
        code: ErrorCode.PreconditionFailed,
        httpStatusCode: 412,
        message: 'PreconditionFailed',
      })
    }

    // RFC 9110 13.1.3: If-Modified-Since is ignored when If-None-Match is present.
    const notModified =
      (headers?.ifNoneMatch && matchesETag(headers.ifNoneMatch, eTag)) ||
      (headers?.ifNoneMatch === undefined &&
        headers?.ifModifiedSince &&
        toSeconds(lastModified) <= toSeconds(new Date(headers.ifModifiedSince)))

    if (notModified) {
      return {
        metadata: {
          cacheControl,
          contentDisposition,
          contentEncoding,
          contentLanguage,
          mimetype,
          lastModified,
          httpStatusCode: 304,
          size: data.size,
          eTag,
          contentLength: 0,
        },
        body: undefined,
        httpStatusCode: 304,
      }
    }

    if (headers?.range) {
      const range = parseRangeHeader(headers.range, fileSize)
      const body = fs.createReadStream(file, { start: range.fromByte, end: range.toByte })

      return {
        metadata: {
          cacheControl,
          contentDisposition,
          contentEncoding,
          contentLanguage,
          mimetype,
          lastModified,
          contentRange: `bytes ${range.fromByte}-${range.toByte}/${fileSize}`,
          httpStatusCode: 206,
          size: range.size,
          eTag,
          contentLength: range.size,
        },
        httpStatusCode: 206,
        body,
      }
    } else {
      const body = fs.createReadStream(file)
      return {
        metadata: {
          cacheControl,
          contentDisposition,
          contentEncoding,
          contentLanguage,
          mimetype,
          lastModified,
          httpStatusCode: 200,
          size: data.size,
          eTag,
          contentLength: fileSize,
        },
        body,
        httpStatusCode: 200,
      }
    }
  }

  /**
   * Uploads and store an object
   * @param bucketName
   * @param key
   * @param version
   * @param body
   * @param contentType
   * @param cacheControl
   */
  async uploadObject(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    body: NodeJS.ReadableStream,
    contentType: string,
    cacheControl: string,
    signal?: AbortSignal,
    contentLength?: number,
    contentEncoding?: string,
    contentDisposition?: string,
    contentLanguage?: string
  ): Promise<ObjectMetadata> {
    if (signal?.aborted) {
      throw ERRORS.Aborted('Upload was aborted')
    }

    const file = this.resolveSecurePath(withOptionalVersion(`${bucketName}/${key}`, version))
    try {
      return await writeObjectAtomically(file, async (stagedFile) => {
        await pipeline(body, fs.createWriteStream(stagedFile), { signal })

        await this.setFileMetadata(stagedFile, {
          contentType: contentType || 'application/octet-stream',
          cacheControl: cacheControl || 'no-cache',
          contentDisposition,
          contentEncoding,
          contentLanguage,
        })
        return this.headFile(stagedFile)
      })
    } catch (err: unknown) {
      if (err instanceof Error && err.name === 'AbortError') {
        throw ERRORS.AbortedTerminate('Upload was aborted', err)
      }
      if (err instanceof StorageBackendError) {
        throw err
      }
      throw StorageBackendError.fromError(err)
    }
  }

  /**
   * Deletes an object from the file system
   * @param bucket
   * @param key
   * @param version
   */
  async deleteObject(
    bucket: string,
    key: string,
    version: string | null | undefined
  ): Promise<void> {
    try {
      const file = this.resolveSecurePath(withOptionalVersion(`${bucket}/${key}`, version))
      await this.removeObjectFile(file)

      // Clean up empty parent directories
      await this.cleanupEmptyDirectories(path.dirname(file))
    } catch (e) {
      if (e instanceof Error && 'code' in e && e.code === 'ENOENT') {
        return
      }
      throw e
    }
  }

  /**
   * Copies an existing object to the given location
   * @param bucket
   * @param source
   * @param version
   * @param destination
   * @param destinationVersion
   * @param metadata
   */
  async copyObject(
    bucket: string,
    source: string,
    version: string | null | undefined,
    destination: string,
    destinationVersion: string | null | undefined,
    metadata?: {
      cacheControl?: string
      contentDisposition?: string
      contentEncoding?: string
      contentLanguage?: string
      contentType?: string
      mimetype?: string
    },
    conditions?: {
      ifMatch?: string
      ifNoneMatch?: string
      ifModifiedSince?: Date
      ifUnmodifiedSince?: Date
    },
    options?: CopyObjectOptions
  ): Promise<Pick<ObjectMetadata, 'httpStatusCode' | 'eTag' | 'lastModified'>> {
    const srcFile = this.resolveSecurePath(withOptionalVersion(`${bucket}/${source}`, version))
    const destFile = this.resolveSecurePath(
      withOptionalVersion(`${bucket}/${destination}`, destinationVersion)
    )

    // The S3 handler always passes a conditions object. Avoid reading the source
    // for an MD5 on a cache miss unless an ETag precondition needs it.
    if (conditions && Object.values(conditions).some((value) => value !== undefined)) {
      const srcStat = await fsp.stat(srcFile)
      const eTag =
        conditions.ifMatch !== undefined || conditions.ifNoneMatch !== undefined
          ? await this.etag(srcFile, srcStat)
          : ''
      assertCopySourcePreconditions(conditions, eTag, srcStat.mtime)
    }

    return writeObjectAtomically(destFile, async (stagedFile) => {
      await fsp.copyFile(srcFile, stagedFile)

      // Moves call backend copy without metadata, so preserve the source metadata.
      const copyMetadata = options?.copyMetadata ?? !metadata
      const destinationMetadata = copyMetadata
        ? await this.getStoredFileMetadata(srcFile)
        : {
            cacheControl: metadata?.cacheControl,
            contentDisposition: metadata?.contentDisposition,
            contentEncoding: metadata?.contentEncoding,
            contentLanguage: metadata?.contentLanguage,
            contentType: metadata?.contentType ?? metadata?.mimetype,
          }
      await this.setFileMetadata(stagedFile, destinationMetadata)

      const stats = await fsp.stat(stagedFile)
      return {
        httpStatusCode: 200,
        lastModified: stats.mtime,
        eTag: await this.etag(stagedFile, stats),
      }
    })
  }

  /**
   * Deletes multiple objects
   * @param bucket
   * @param prefixes
   */
  async deleteObjects(bucket: string, prefixes: string[]): Promise<void> {
    for (const prefix of prefixes) this.resolveSecurePath(`${bucket}/${prefix}`)
    const results = await this.deleteObjectPaths(bucket, prefixes)
    const failure = results.find((result) => result.status === 'rejected')
    if (failure?.status === 'rejected') throw failure.reason
  }

  async deleteObjectsDetailed(
    bucket: string,
    keys: string[],
    options?: { signal?: AbortSignal }
  ): Promise<DeleteObjectDetailedResult[]> {
    const results = await this.deleteObjectPaths(bucket, keys, options?.signal)
    return results.map((result, index): DeleteObjectDetailedResult => {
      if (result.status === 'fulfilled') {
        return { key: keys[index], outcome: 'DELETED' }
      }
      const code = (result.reason as NodeJS.ErrnoException | undefined)?.code
      return {
        key: keys[index],
        outcome: code === 'EACCES' || code === 'EPERM' || code === 'EROFS' ? 'FAILED' : 'UNKNOWN',
        error: {
          code,
          message: result.reason instanceof Error ? result.reason.message : String(result.reason),
        },
      }
    })
  }

  // Remove the exact object file or an empty directory at that key, preserving any children.
  private async removeObjectFile(file: string, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) throw ERRORS.Aborted('Deletion was aborted', signal.reason)

    try {
      // rm() can recurse if a directory appears after its initial type check.
      await fsp.unlink(file)
    } catch (e) {
      const code = (e as NodeJS.ErrnoException).code
      if (code === 'ENOENT' || code === 'ENOTDIR' || code === 'ENAMETOOLONG') return

      // macOS and Windows also use EPERM for directories. Confirm the type so
      // actual permission failures on files retain their original error.
      if (code === 'EPERM') {
        let stats: Stats
        try {
          stats = await fsp.lstat(file)
        } catch (statError) {
          const statCode = (statError as NodeJS.ErrnoException).code
          if (statCode === 'ENOENT' || statCode === 'ENOTDIR') return
          throw e
        }
        if (!stats.isDirectory()) throw e
      } else if (code !== 'EISDIR') {
        throw e
      }

      if (signal?.aborted) throw ERRORS.Aborted('Deletion was aborted', signal.reason)
      await this.cleanupEmptyDirectories(file, signal)
    }
  }

  // A directory at an object key holds no object bytes.
  private async statObjectFile(file: string) {
    const data = await fsp.stat(file)
    if (!data.isFile()) {
      throw Object.assign(new Error(`ENOENT: no such file or directory, stat '${file}'`), {
        code: 'ENOENT',
        syscall: 'stat',
        path: file,
      })
    }
    return data
  }

  private async deleteObjectPaths(bucket: string, keys: string[], signal?: AbortSignal) {
    const deleteKey = async (key: string) => {
      const file = this.resolveSecurePath(`${bucket}/${key}`)
      await this.removeObjectFile(file, signal)
      return file
    }
    let results: PromiseSettledResult<string>[]
    if (!signal) {
      results = await Promise.allSettled(keys.map(deleteKey))
    } else {
      const limit = createConcurrencyLimiter(FILE_DELETE_CONCURRENCY)
      results = await Promise.allSettled(keys.map((key) => limit(() => deleteKey(key))))
    }

    const parentDirs = new Set<string>()
    for (const result of results) {
      if (result.status === 'fulfilled') parentDirs.add(path.dirname(result.value))
    }

    // Clean up empty directories
    for (const dir of parentDirs) {
      try {
        await this.cleanupEmptyDirectories(dir, signal)
      } catch {
        // Ignore cleanup errors to not affect the main deletion operation
      }
    }

    return results
  }

  /**
   * Returns metadata information of a specific object
   * @param bucket
   * @param key
   * @param version
   */
  async headObject(
    bucket: string,
    key: string,
    version: string | null | undefined,
    options?: HeadObjectOptions
  ): Promise<ObjectMetadata> {
    const file = this.resolveSecurePath(withOptionalVersion(`${bucket}/${key}`, version))
    const signal = options?.signal
    if (!signal) {
      return this.headFile(file)
    }

    let onAbort: (() => void) | undefined
    const aborted = new Promise<never>((_, reject) => {
      onAbort = () => reject(signal.reason)
      signal.addEventListener('abort', onAbort, { once: true })
    })

    try {
      return await Promise.race([this.headFile(file, signal), aborted])
    } finally {
      signal.removeEventListener('abort', onAbort as () => void)
    }
  }

  private async headFile(file: string, signal?: AbortSignal): Promise<ObjectMetadata> {
    signal?.throwIfAborted()
    const data = await this.statObjectFile(file)
    const { cacheControl, contentDisposition, contentEncoding, contentLanguage, mimetype } =
      await this.getFileMetadata(file)
    const lastModified = data.mtime
    const eTag = await this.etag(file, data, signal)

    return {
      httpStatusCode: 200,
      size: data.size,
      cacheControl,
      contentDisposition,
      contentEncoding,
      contentLanguage,
      mimetype,
      eTag,
      lastModified,
      contentLength: data.size,
    }
  }

  async createMultiPartUpload(
    bucketName: string,
    key: string,
    version: string | null | undefined,
    contentType: string,
    cacheControl: string,
    metadata?: Record<string, string>,
    contentEncoding?: string,
    contentDisposition?: string,
    contentLanguage?: string
  ): Promise<string | undefined> {
    const uploadId = randomUUID()
    const multipartFile = this.multipartFilePath(
      uploadId,
      bucketName,
      key,
      version,
      'metadata.json'
    )
    await ensureFile(multipartFile)
    await fsp.writeFile(
      multipartFile,
      JSON.stringify({
        contentType,
        cacheControl,
        contentEncoding,
        contentDisposition,
        contentLanguage,
      })
    )

    return uploadId
  }

  async uploadPart(
    bucketName: string,
    key: string,
    version: string,
    uploadId: string,
    partNumber: number,
    body: stream.Readable,
    _length?: number,
    signal?: AbortSignal
  ): Promise<{ ETag?: string }> {
    if (signal?.aborted) {
      throw ERRORS.AbortedTerminate('Upload was aborted')
    }

    const partPath = this.multipartFilePath(
      uploadId,
      bucketName,
      key,
      version,
      `part-${partNumber}`
    )

    const { etag } = await this.writePart(partPath, body, false, signal)

    return { ETag: etag }
  }

  private async writePart(
    partPath: string,
    body: stream.Readable,
    includeLastModified = false,
    signal?: AbortSignal
  ) {
    const stagedFile = path.join(path.dirname(partPath), `.${randomUUID()}.tmp`)

    try {
      await pipeline(body, fs.createWriteStream(stagedFile), { signal })

      const etag = await this.computeMd5(stagedFile, signal)

      const platform = process.platform === 'darwin' ? 'darwin' : 'linux'
      await this.setMetadataAttr(stagedFile, METADATA_ATTR_KEYS[platform]['etag'], etag)
      const lastModified = includeLastModified ? (await fsp.lstat(stagedFile)).mtime : undefined
      if (signal?.aborted) {
        throw ERRORS.AbortedTerminate('Upload was aborted')
      }
      await fsp.rename(stagedFile, partPath)

      return { etag, lastModified }
    } catch (err) {
      await fsp.unlink(stagedFile).catch(() => {})
      if (err instanceof Error && err.name === 'AbortError') {
        throw ERRORS.AbortedTerminate('Upload was aborted', err)
      }
      throw err
    }
  }

  async completeMultipartUpload(
    bucketName: string,
    key: string,
    uploadId: string,
    version: string,
    parts: UploadPart[]
  ): Promise<
    Omit<UploadPart, 'PartNumber'> & {
      location?: string
      bucket?: string
      version: string
    }
  > {
    const orderedParts = [...parts].sort((a, b) => (a.PartNumber ?? 0) - (b.PartNumber ?? 0))
    const partsByEtags = orderedParts.map(async (part) => {
      const partFilePath = this.multipartFilePath(
        uploadId,
        bucketName,
        key,
        version,
        `part-${part.PartNumber}`
      )
      const partExists = await pathExists(partFilePath)

      if (partExists) {
        const platform = process.platform === 'darwin' ? 'darwin' : 'linux'
        const etag = await this.getMetadataAttr(partFilePath, METADATA_ATTR_KEYS[platform]['etag'])
        if (etag && (part.ETag === etag || part.ETag === `"${etag}"`)) {
          return partFilePath
        }
        throw ERRORS.InvalidChecksum(`Invalid ETag for part ${part.PartNumber}`)
      }

      throw ERRORS.MissingPart(part.PartNumber || 0, uploadId)
    })

    const finalParts = await Promise.all(partsByEtags)

    const multipartStream = this.mergePartStreams(finalParts)
    const metadataContent = await fsp.readFile(
      this.multipartFilePath(uploadId, bucketName, key, version, 'metadata.json'),
      'utf-8'
    )

    const metadata = JSON.parse(metadataContent)
    // Write each versioned completion to a fresh physical version so concurrent
    // completions cannot overwrite or delete each other's assembled bytes.
    const assembledVersion = version ? randomUUID() : version

    const uploaded = await this.uploadObject(
      bucketName,
      key,
      assembledVersion,
      multipartStream,
      metadata.contentType,
      metadata.cacheControl,
      undefined,
      undefined,
      metadata.contentEncoding,
      metadata.contentDisposition,
      metadata.contentLanguage
    )

    removePath(this.resolveMultipartFolder(uploadId)).catch(() => {
      // no-op
    })

    return {
      version: assembledVersion,
      ETag: uploaded.eTag,
      bucket: bucketName,
      location: `${bucketName}/${key}`,
    }
  }

  async abortMultipartUpload(
    bucketName: string,
    key: string,
    uploadId: string,
    version?: string | null,
    options?: AbortMultipartUploadOptions
  ): Promise<void> {
    const multiPartFolder = this.resolveMultipartFolder(uploadId)
    if (options?.signal?.aborted) {
      throw ERRORS.Aborted('Multipart abort cancelled', options.signal.reason)
    }

    await removePath(multiPartFolder)

    // Clean up empty parent directories
    try {
      await this.cleanupEmptyDirectories(path.dirname(multiPartFolder), options?.signal)
    } catch {
      // Ignore cleanup errors
    }
  }

  async uploadPartCopy(
    storageS3Bucket: string,
    key: string,
    version: string,
    UploadId: string,
    PartNumber: number,
    sourceKey: string,
    sourceVersion?: string | null,
    rangeBytes?: { fromByte: number; toByte: number }
  ): Promise<{ eTag?: string; lastModified?: Date }> {
    const partFilePath = this.multipartFilePath(
      UploadId,
      storageS3Bucket,
      key,
      version,
      `part-${PartNumber}`
    )
    const sourceFilePath = this.resolveSecurePath(
      `${storageS3Bucket}/${withOptionalVersion(sourceKey, sourceVersion)}`
    )

    const readStreamOptions = rangeBytes
      ? { start: rangeBytes.fromByte, end: rangeBytes.toByte }
      : {}
    const partStream = fs.createReadStream(sourceFilePath, readStreamOptions)

    const { etag, lastModified } = await this.writePart(partFilePath, partStream, true)

    return {
      eTag: etag,
      lastModified,
    }
  }

  private mergePartStreams(partPaths: string[]): stream.Readable {
    return stream.Readable.from(this.iteratePartChunks(partPaths))
  }

  private async *iteratePartChunks(partPaths: string[]): AsyncGenerator<Buffer> {
    for (const partPath of partPaths) {
      const partStream = fs.createReadStream(partPath)
      for await (const chunk of partStream) {
        yield chunk as Buffer
      }
    }
  }

  private async cachedMd5(file: string, stats: Stats, signal?: AbortSignal): Promise<string> {
    if (stats.size < MD5_CACHE_MIN_BYTES) {
      return this.computeMd5(file, signal)
    }

    const platform = process.platform === 'darwin' ? 'darwin' : 'linux'
    const attribute = METADATA_ATTR_KEYS[platform].md5
    const fingerprint = md5Fingerprint(stats)
    const cached = await this.getMetadataAttr(file, attribute).catch(() => undefined)
    const prefix = `${fingerprint}:`
    if (cached?.startsWith(prefix)) {
      const checksum = cached.slice(prefix.length)
      if (/^[0-9a-f]{32}$/.test(checksum)) return checksum
    }

    const checksum = await this.computeMd5(file, signal)
    try {
      // Avoid overwriting a replacement's cache if the path changed while hashing.
      if (md5Fingerprint(await fsp.stat(file)) === fingerprint) {
        await this.setMetadataAttr(file, attribute, prefix + checksum)
      }
    } catch {
      // Cache writes are optional, including on read-only filesystems.
    }
    return checksum
  }

  private async computeMd5(filePath: string, signal?: AbortSignal): Promise<string> {
    const hash = createHash('md5')
    const readStream = fs.createReadStream(filePath, { signal })

    for await (const chunk of readStream) {
      hash.update(chunk)
    }

    return hash.digest('hex')
  }

  /**
   * Returns a private url that can only be accessed internally by the system
   * @param bucket
   * @param key
   * @param version
   */
  async privateAssetUrl(
    bucket: string,
    key: string,
    version: string | null | undefined
  ): Promise<string> {
    return 'local:///' + this.resolveSecurePath(withOptionalVersion(`${bucket}/${key}`, version))
  }

  async setFileMetadata(
    file: string,
    {
      contentType,
      cacheControl,
      contentDisposition,
      contentEncoding,
      contentLanguage,
    }: FileMetadata
  ) {
    const platform = process.platform === 'darwin' ? 'darwin' : 'linux'
    await Promise.all([
      this.setOrRemoveMetadataAttr(
        file,
        METADATA_ATTR_KEYS[platform]['cache-control'],
        cacheControl
      ),
      this.setOrRemoveMetadataAttr(file, METADATA_ATTR_KEYS[platform]['content-type'], contentType),
      this.setOrRemoveMetadataAttr(
        file,
        METADATA_ATTR_KEYS[platform]['content-disposition'],
        contentDisposition
      ),
      this.setOrRemoveMetadataAttr(
        file,
        METADATA_ATTR_KEYS[platform]['content-encoding'],
        contentEncoding
      ),
      this.setOrRemoveMetadataAttr(
        file,
        METADATA_ATTR_KEYS[platform]['content-language'],
        contentLanguage
      ),
    ])
  }

  close() {
    // no-op
  }

  protected async getFileMetadata(file: string) {
    const { cacheControl, contentDisposition, contentEncoding, contentLanguage, contentType } =
      await this.getStoredFileMetadata(file)
    return {
      cacheControl: cacheControl || 'no-cache',
      contentDisposition,
      contentEncoding,
      contentLanguage,
      mimetype: contentType || 'application/octet-stream',
    }
  }

  protected async getStoredFileMetadata(file: string): Promise<FileMetadata> {
    const platform = process.platform === 'darwin' ? 'darwin' : 'linux'
    const [cacheControl, contentDisposition, contentEncoding, contentLanguage, contentType] =
      await Promise.all([
        this.getMetadataAttr(file, METADATA_ATTR_KEYS[platform]['cache-control']),
        this.getMetadataAttr(file, METADATA_ATTR_KEYS[platform]['content-disposition']),
        this.getMetadataAttr(file, METADATA_ATTR_KEYS[platform]['content-encoding']),
        this.getMetadataAttr(file, METADATA_ATTR_KEYS[platform]['content-language']),
        this.getMetadataAttr(file, METADATA_ATTR_KEYS[platform]['content-type']),
      ])

    return { cacheControl, contentDisposition, contentEncoding, contentLanguage, contentType }
  }

  protected async getMetadataAttr(file: string, attribute: string): Promise<string | undefined> {
    try {
      // fs-xattr's async path leaks about 0.5 kB per call (fs-xattr#47, reported
      // for this backend in #1349). The sync path does not leak and the reads
      // are small, so it is used until an upstream release ships the fix.
      const value = xattr.getAttributeSync(file, attribute)
      return value?.toString() ?? undefined
    } catch (error) {
      if (isMissingXattrError(error)) {
        return undefined
      }
      throw error
    }
  }

  protected async setMetadataAttr(file: string, attribute: string, value: string): Promise<void> {
    // see getMetadataAttr: sync xattr calls until fs-xattr ships a fixed release
    xattr.setAttributeSync(file, attribute, value)
  }

  protected async setOrRemoveMetadataAttr(
    file: string,
    attribute: string,
    value: string | undefined
  ): Promise<void> {
    if (value !== undefined) {
      await this.setMetadataAttr(file, attribute, value)
      return
    }

    try {
      xattr.removeAttributeSync(file, attribute)
    } catch (error) {
      if (!isMissingXattrError(error)) {
        throw error
      }
    }
  }

  /**
   * Recursively removes empty directories up to the storage root
   * @param dirPath The directory path to start cleanup from
   */
  protected async cleanupEmptyDirectories(dirPath: string, signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return

    try {
      const relativePath = path.relative(this.filePath, dirPath)
      const isOutsideStorageRoot =
        relativePath === '..' ||
        relativePath.startsWith(`..${path.sep}`) ||
        path.isAbsolute(relativePath)

      // Do not remove the storage root or directories outside it.
      if (relativePath === '' || isOutsideStorageRoot) {
        return
      }

      try {
        // Atomically removes an empty directory and fails if a concurrent upload repopulated it.
        await fsp.rmdir(dirPath)
      } catch (error) {
        // If another cleanup removed this directory, its parents may still need cleanup.
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
          return
        }
      }

      // Recursively check the parent after this directory was removed or was already absent.
      const parentDir = path.dirname(dirPath)
      await this.cleanupEmptyDirectories(parentDir, signal)
    } catch {
      // Ignore errors during cleanup to not affect main operations
      // Could be permission issues, concurrent access, directory not empty due to race conditions, etc.
      // Optional: Log for debugging purposes (uncomment if needed)
      // console.debug('Directory cleanup failed:', dirPath, e.message)
    }
  }

  private multipartFilePath(
    uploadId: string,
    bucket: string,
    key: string,
    version: string | null | undefined,
    fileName: string
  ): string {
    // Preserve dot segments until resolveSecureFilesystemPath validates them.
    return resolveSecureFilesystemPath(
      this.resolveMultipartFolder(uploadId),
      `${bucket}/${withOptionalVersion(key, version)}/${fileName}`
    )
  }

  private resolveMultipartFolder(uploadId: string): string {
    if (!uploadId || /[\\/]/.test(uploadId)) {
      throw new StorageBackendError({
        code: ErrorCode.InvalidKey,
        resource: uploadId,
        httpStatusCode: 400,
        message: 'Invalid upload ID: expected a single non-empty path segment',
      })
    }
    return resolveSecureFilesystemPath(path.join(this.filePath, 'multiparts'), uploadId)
  }

  /**
   * Securely resolves a path within the storage directory, preventing path traversal attacks
   * @param relativePath The relative path to resolve
   * @throws {StorageBackendError} If the resolved path escapes the storage directory
   */
  private resolveSecurePath(relativePath: string): string {
    return resolveSecureFilesystemPath(this.filePath, relativePath)
  }

  private async etag(file: string, stats: Stats, signal?: AbortSignal): Promise<string> {
    if (this.etagAlgorithm === 'md5') {
      const checksum = await this.cachedMd5(file, stats, signal)
      return `"${checksum}"`
    } else if (this.etagAlgorithm === 'mtime') {
      return `"${stats.mtimeMs.toString(16)}-${stats.size.toString(16)}"`
    }
    throw new Error('FILE_STORAGE_ETAG_ALGORITHM env variable must be either "mtime" or "md5"')
  }
}

// Publish bytes and metadata together on a fresh inode. An old reader writing its
// checksum after the rename will still have the previous inode in its fingerprint.
async function writeObjectAtomically<T>(file: string, write: (stagedFile: string) => Promise<T>) {
  const stagedFile = path.join(path.dirname(file), `.${randomUUID()}.tmp`)
  try {
    await ensureFile(stagedFile)
    const result = await write(stagedFile)
    await fsp.rename(stagedFile, file)
    return result
  } catch (error) {
    await fsp.unlink(stagedFile).catch(() => {})
    throw error
  }
}

// External in-place edits that preserve both size and mtime leave this fingerprint unchanged.
function md5Fingerprint(stats: Stats) {
  return `${stats.ino.toString(16)}-${stats.mtimeMs.toString(16)}-${stats.size.toString(16)}`
}

/**
 * Evaluates the x-amz-copy-source-if-* preconditions the way S3 CopyObject does,
 * so the file backend rejects a copy with 412 in the same cases as the S3 backend:
 * if-match takes precedence over if-unmodified-since, and if-none-match takes
 * precedence over if-modified-since. Invalid dates are ignored (RFC 9110 13.1).
 */
function assertCopySourcePreconditions(
  conditions: {
    ifMatch?: string
    ifNoneMatch?: string
    ifModifiedSince?: Date
    ifUnmodifiedSince?: Date
  },
  eTag: string,
  lastModified: Date
) {
  let failed = false

  if (conditions.ifMatch !== undefined) {
    failed = !matchesETag(conditions.ifMatch, eTag, { comparison: 'strong' })
  } else if (conditions.ifUnmodifiedSince) {
    failed = toSeconds(lastModified) > toSeconds(conditions.ifUnmodifiedSince)
  }

  if (!failed && conditions.ifNoneMatch !== undefined) {
    failed = matchesETag(conditions.ifNoneMatch, eTag)
  } else if (!failed && conditions.ifModifiedSince) {
    failed = toSeconds(lastModified) <= toSeconds(conditions.ifModifiedSince)
  }

  if (failed) {
    throw StorageBackendError.withStatusCode(412, {
      error: 'PreconditionFailed',
      code: ErrorCode.PreconditionFailed,
      httpStatusCode: 412,
      message: 'PreconditionFailed',
    })
  }
}
