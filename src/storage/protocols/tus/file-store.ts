import { randomUUID } from 'node:crypto'
import fs from 'node:fs'
import fsp from 'node:fs/promises'
import type http from 'node:http'
import path from 'node:path'
import stream from 'node:stream'
import { ErrorCode, StorageBackendError } from '@internal/errors'
import { ensureFile } from '@internal/fs'
import { FileBackend, resolveSecureFilesystemPath } from '@storage/backend'
import { Configstore, FileConfigstore, FileStore as TusFileStore } from '@tus/file-store'
import { Upload } from '@tus/server'
import { ERRORS as TUS_ERRORS } from '@tus/utils'

const DELETE_EXPIRED_CONCURRENCY = 32

type StoredFile = Upload & { completed?: boolean; cleanupPending?: boolean }

// onIncomingRequest can read the JSON before acquiring the upload lock.
class AtomicFileConfigstore extends FileConfigstore {
  override async set(id: string, file: Upload): Promise<void> {
    const target = resolveSecureFilesystemPath(this.directory, `${id}.json`)
    const staged = path.join(path.dirname(target), `.${randomUUID()}.tmp`)
    try {
      await fsp.writeFile(staged, JSON.stringify(file), { flag: 'wx' })
      await fsp.rename(staged, target)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
        await fsp.unlink(staged).catch(() => {})
      }
      throw error
    }
  }
}

export type FileStoreOptions = {
  directory: string
  configstore?: Configstore
  expirationPeriodInMilliseconds?: number
}

export class FileStore extends TusFileStore {
  protected fileAdapter: FileBackend

  constructor(protected readonly options: FileStoreOptions) {
    super({
      ...options,
      configstore: options.configstore ?? new AtomicFileConfigstore(options.directory),
    })
    this.fileAdapter = new FileBackend()
  }

  read(fileId: string) {
    return fs.createReadStream(this.resolveUploadPath(fileId))
  }

  async create(file: StoredFile): Promise<Upload> {
    const filePath = this.resolveUploadPath(file.id)
    await ensureFile(filePath)

    await this.fileAdapter.setFileMetadata(filePath, {
      cacheControl: file.metadata?.cacheControl || '',
      contentEncoding: file.metadata?.contentEncoding ?? undefined,
      contentType: file.metadata?.contentType || '',
    })
    file.completed = false
    await this.configstore.set(file.id, file)

    file.storage = { type: 'file', path: filePath }
    return file
  }

  async remove(fileId: string): Promise<void> {
    const filePath = this.resolveUploadPath(fileId)

    try {
      await fsp.unlink(filePath)
    } catch (error) {
      if (!this.isErrnoException(error) || error.code !== 'ENOENT') {
        throw error
      }

      await this.deleteConfigstoreEntryBestEffort(fileId)
      throw TUS_ERRORS.FILE_NOT_FOUND
    }

    await this.configstore.delete(fileId)
  }

  // FileConfigstore.get returns undefined on read errors, so only an explicit false permits a 404.
  async hasFinishedUpload(fileId: string): Promise<boolean> {
    const file: StoredFile | undefined = await this.configstore.get(fileId)
    return file?.completed !== false
  }

  async markCleanupPending(fileId: string): Promise<void> {
    this.validateUploadId(fileId)
    const file: StoredFile | undefined = await this.configstore.get(fileId)
    // Path resolution collapses duplicate slashes, so an alias ID reads another upload's JSON.
    if (!file || file.id !== fileId || file.cleanupPending) {
      return
    }
    file.cleanupPending = true
    await this.configstore.set(fileId, file)
  }

  async isCleanupPending(fileId: string): Promise<boolean> {
    this.validateUploadId(fileId)
    const file: StoredFile | undefined = await this.configstore.get(fileId)
    return file?.id === fileId && file.cleanupPending === true
  }

  async removeFinishedUpload(fileId: string): Promise<void> {
    try {
      await this.remove(fileId)
    } catch (error) {
      if (error !== TUS_ERRORS.FILE_NOT_FOUND) {
        throw error
      }
    }
  }

  async write(
    readable: http.IncomingMessage | stream.Readable,
    fileId: string,
    offset: number
  ): Promise<number> {
    const filePath = this.resolveUploadPath(fileId)
    const file = await this.getStoredFile(fileId)
    const writable = fs.createWriteStream(filePath, {
      flags: 'r+',
      start: offset,
    })

    try {
      await stream.promises.pipeline(readable, writable)
    } catch {
      throw TUS_ERRORS.FILE_WRITE_ERROR
    }

    const newOffset = offset + writable.bytesWritten
    if (file.size === newOffset && file.completed === false) {
      file.completed = true
      try {
        await this.configstore.set(fileId, file)
      } catch (error) {
        // An empty PATCH can replay a file an older replica committed without updating the flag.
        if (writable.bytesWritten > 0) {
          await this.removeFinishedUpload(fileId).catch(() => {})
        }
        throw error
      }
    }
    return newOffset
  }

  private async getStoredFile(id: string): Promise<StoredFile> {
    const file = await this.configstore.get(id)
    if (!file) {
      throw TUS_ERRORS.FILE_NOT_FOUND
    }
    return file
  }

  async getUpload(id: string): Promise<Upload & { wasCompleted: boolean }> {
    const filePath = this.resolveUploadPath(id)
    const file = await this.getStoredFile(id)

    try {
      const stats = await fsp.stat(filePath)

      if (stats.isDirectory()) {
        throw TUS_ERRORS.FILE_NOT_FOUND
      }

      const upload = new Upload({
        id,
        size: file.size,
        offset: stats.size,
        metadata: file.metadata,
        creation_date: file.creation_date,
        storage: { type: 'file', path: filePath },
      })
      // PatchHandler passes this pre-write snapshot to onUploadFinish after unlocking.
      // For older uploads without a marker, preserve the previous full-offset check.
      return Object.assign(upload, { wasCompleted: file.completed ?? stats.size === file.size })
    } catch (error) {
      if (this.isErrnoException(error) && error.code === 'ENOENT') {
        throw TUS_ERRORS.FILE_NO_LONGER_EXISTS
      }

      throw error
    }
  }

  async declareUploadLength(id: string, uploadLength: number) {
    this.validateUploadId(id)

    const file = await this.getStoredFile(id)
    file.size = uploadLength
    file.completed = false
    await this.configstore.set(id, file)
  }

  async deleteExpired(): Promise<number> {
    const now = new Date()
    const expiredUploadIds: string[] = []

    if (!this.configstore.list) {
      throw TUS_ERRORS.UNSUPPORTED_EXPIRATION_EXTENSION
    }

    const uploadKeys = await this.configstore.list()

    for (const fileId of uploadKeys) {
      let filePath: string

      try {
        filePath = this.resolveUploadPath(fileId)
      } catch (error) {
        if (this.isInvalidUploadIdError(error)) {
          continue
        }

        throw error
      }

      try {
        const info = await this.configstore.get(fileId)

        if (info && 'creation_date' in info && this.getExpiration() > 0 && info.creation_date) {
          const creation = new Date(info.creation_date)
          const expires = new Date(creation.getTime() + this.getExpiration())

          if (now > expires) {
            try {
              const stats = await fsp.stat(filePath)

              if (!stats.isDirectory() && (info.size === undefined || info.size !== stats.size)) {
                expiredUploadIds.push(fileId)
              }
            } catch (error) {
              if (this.isErrnoException(error) && error.code === 'ENOENT') {
                await this.deleteConfigstoreEntryBestEffort(fileId)
                continue
              }

              throw error
            }
          }
        }
      } catch (error) {
        if (error !== TUS_ERRORS.FILE_NO_LONGER_EXISTS) {
          throw error
        }
      }
    }

    let nextUploadIndex = 0
    const workers = Array.from(
      { length: Math.min(DELETE_EXPIRED_CONCURRENCY, expiredUploadIds.length) },
      async () => {
        while (nextUploadIndex < expiredUploadIds.length) {
          const uploadId = expiredUploadIds[nextUploadIndex++]
          try {
            await this.remove(uploadId)
          } catch (error) {
            if (error !== TUS_ERRORS.FILE_NOT_FOUND) {
              throw error
            }
          }
        }
      }
    )

    await Promise.all(workers)
    return expiredUploadIds.length
  }

  private resolveUploadPath(fileId: string): string {
    return resolveSecureFilesystemPath(this.options.directory, fileId)
  }

  private validateUploadId(fileId: string): void {
    this.resolveUploadPath(fileId)
  }

  private isInvalidUploadIdError(error: unknown): boolean {
    return error instanceof StorageBackendError && error.code === ErrorCode.InvalidKey
  }

  private isErrnoException(error: unknown): error is NodeJS.ErrnoException {
    return error instanceof Error && 'code' in error
  }

  private async deleteConfigstoreEntryBestEffort(fileId: string): Promise<void> {
    try {
      await this.configstore.delete(fileId)
    } catch {
      // best-effort orphan cleanup; later attempts can retry if metadata removal fails
    }
  }
}
