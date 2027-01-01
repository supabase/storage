import { createHash } from 'node:crypto'
import { getEventListeners } from 'node:events'
import fs from 'node:fs'
import * as fsp from 'node:fs/promises'
import { finished } from 'node:stream/promises'
import { ErrorCode } from '@internal/errors/codes'
import { removePath } from '@internal/fs'
import * as xattr from 'fs-xattr'
import os from 'os'
import path from 'path'
import { Readable } from 'stream'
import { text } from 'stream/consumers'
import { type Mock, vi } from 'vitest'
import { getConfig } from '../../config'
import { type BrowserCacheHeaders, withOptionalVersion } from './adapter'
import { FileBackend } from './file'

vi.mock('node:fs/promises', async (importOriginal) => ({
  ...(await importOriginal<typeof fsp>()),
}))

vi.mock('fs-xattr', () => ({
  setAttributeSync: vi.fn(() => undefined),
  getAttributeSync: vi.fn(() => undefined),
  removeAttributeSync: vi.fn(() => undefined),
}))

afterEach(() => {
  vi.resetAllMocks()
})

function useFileBackend(prefix = 'storage-file-backend-') {
  const ctx = {} as { tmpDir: string; backend: FileBackend }

  beforeEach(async () => {
    ctx.tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), prefix))
    vi.stubEnv('STORAGE_FILE_BACKEND_PATH', ctx.tmpDir)
    getConfig({ reload: true })
    ctx.backend = new FileBackend()
  })

  afterEach(async () => {
    vi.unstubAllEnvs()
    getConfig({ reload: true })
    await removePath(ctx.tmpDir)
  })

  return Object.assign(ctx, {
    objectPath: (bucket: string, key: string, version: string) =>
      path.join(ctx.tmpDir, withOptionalVersion(`${bucket}/${key}`, version)),
    upload: (
      bucket: string,
      key: string,
      version: string,
      body: string,
      contentType = 'text/plain',
      cacheControl = 'no-cache'
    ) =>
      ctx.backend.uploadObject(
        bucket,
        key,
        version,
        Readable.from(body),
        contentType,
        cacheControl
      ),
  })
}

function useLinuxPlatform() {
  const platform = Object.getOwnPropertyDescriptor(process, 'platform') as PropertyDescriptor

  beforeEach(() => {
    Object.defineProperty(process, 'platform', { value: 'linux', configurable: true })
  })

  afterEach(() => {
    Object.defineProperty(process, 'platform', platform)
  })
}

function mockXattrs(values: Record<string, string>) {
  ;(xattr.getAttributeSync as unknown as Mock).mockImplementation(
    (_file: string, attribute: string) =>
      attribute in values ? Buffer.from(values[attribute]) : undefined
  )
}

describe('FileBackend xattr metadata', () => {
  const ctx = useFileBackend()
  useLinuxPlatform()
  let uploadId: string

  beforeEach(async () => {
    uploadId = (await ctx.backend.createMultiPartUpload(
      'bucket',
      'key',
      'v1',
      'text/plain',
      'no-cache',
      undefined,
      'gzip'
    )) as string
  })

  it('uses a distinct linux xattr key for etag', async () => {
    await ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, Readable.from('hello'))

    expect(xattr.setAttributeSync).toHaveBeenCalledWith(
      expect.any(String),
      'user.supabase.etag',
      expect.any(String)
    )
  })

  it('keeps the previous part intact when a re-upload fails', async () => {
    const partDir = path.join(
      ctx.tmpDir,
      'multiparts',
      uploadId,
      'bucket',
      withOptionalVersion('key', 'v1')
    )
    const partPath = path.join(partDir, 'part-1')

    await ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, Readable.from('hello'))
    await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('hello')

    const failing = Readable.from(
      (async function* () {
        yield 'par'
        throw new Error('aborted')
      })()
    )
    await expect(
      ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, failing)
    ).rejects.toThrow('aborted')

    await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('hello')
    expect((await fsp.readdir(partDir)).filter((name) => name.endsWith('.tmp'))).toEqual([])
  })

  it('keeps the previous part on failed copies and publishes a successful retry', async () => {
    const partDir = path.join(
      ctx.tmpDir,
      'multiparts',
      uploadId,
      'bucket',
      withOptionalVersion('key', 'v1')
    )
    const partPath = path.join(partDir, 'part-1')

    await ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, Readable.from('hello'))

    await expect(
      ctx.backend.uploadPartCopy('bucket', 'key', 'v1', uploadId, 1, 'missing.txt', 'v1')
    ).rejects.toMatchObject({ code: 'ENOENT' })

    await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('hello')
    expect((await fsp.readdir(partDir)).filter((name) => name.endsWith('.tmp'))).toEqual([])

    const sourcePath = ctx.objectPath('bucket', 'source', 'v1')
    await fsp.mkdir(path.dirname(sourcePath), { recursive: true })
    await fsp.writeFile(sourcePath, 'copied')
    vi.spyOn(fsp, 'lstat').mockRejectedValueOnce(
      Object.assign(new Error('stat failed'), { code: 'EIO' })
    )

    await expect(
      ctx.backend.uploadPartCopy('bucket', 'key', 'v1', uploadId, 1, 'source', 'v1')
    ).rejects.toThrow('stat failed')
    await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('hello')
    expect((await fsp.readdir(partDir)).filter((name) => name.endsWith('.tmp'))).toEqual([])

    const result = await ctx.backend.uploadPartCopy(
      'bucket',
      'key',
      'v1',
      uploadId,
      1,
      'source',
      'v1'
    )
    await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('copied')
    expect(result.eTag).toBeTruthy()
    expect(result.lastModified).toEqual((await fsp.lstat(partPath)).mtime)
  })

  it('reads linux etag xattr during multipart completion', async () => {
    const partDir = path.join(
      ctx.tmpDir,
      'multiparts',
      uploadId,
      'bucket',
      withOptionalVersion('key', 'v1')
    )
    const partPath = path.join(partDir, 'part-1')
    await fsp.mkdir(partDir, { recursive: true })
    await fsp.writeFile(partPath, 'hello')

    mockXattrs({ 'user.supabase.etag': 'part-etag' })

    vi.spyOn(ctx.backend, 'uploadObject').mockImplementation(
      async (_bucket, _key, _version, body) => {
        await new Promise<void>((resolve, reject) => {
          body.on('error', reject)
          body.on('end', resolve)
          body.resume()
        })
        return {
          httpStatusCode: 200,
          size: 5,
          cacheControl: 'no-cache',
          mimetype: 'text/plain',
          eTag: '"final"',
          lastModified: new Date(),
          contentLength: 5,
        }
      }
    )

    const completed = await ctx.backend.completeMultipartUpload('bucket', 'key', uploadId, 'v1', [
      { PartNumber: 1, ETag: 'part-etag' },
    ])
    expect(completed).toMatchObject({ ETag: '"final"' })
    expect(completed.version).toBeTruthy()
    expect(completed.version).not.toBe('v1')

    expect(xattr.getAttributeSync).toHaveBeenCalledWith(expect.any(String), 'user.supabase.etag')
    expect(ctx.backend.uploadObject).toHaveBeenCalledWith(
      'bucket',
      'key',
      completed.version,
      expect.anything(),
      'text/plain',
      'no-cache',
      undefined,
      undefined,
      'gzip'
    )
  })

  it('accepts the quoted ETag from a CompleteMultipartUpload body', async () => {
    await ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, Readable.from('hello'))
    mockXattrs({ 'user.supabase.etag': 'd41d8cd98f00b204e9800998ecf8427e' })

    const completed = await ctx.backend.completeMultipartUpload('bucket', 'key', uploadId, 'v1', [
      { PartNumber: 1, ETag: '"d41d8cd98f00b204e9800998ecf8427e"' },
    ])
    expect(completed.version).toBeTruthy()
    expect(completed.version).not.toBe('v1')
  })

  it.each([
    ['a mismatched quoted ETag', '"00000000000000000000000000000000"'],
    ['a matching weak ETag', 'W/"d41d8cd98f00b204e9800998ecf8427e"'],
  ])('rejects %s', async (_name, providedETag) => {
    await ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, Readable.from('hello'))
    mockXattrs({ 'user.supabase.etag': 'd41d8cd98f00b204e9800998ecf8427e' })

    await expect(
      ctx.backend.completeMultipartUpload('bucket', 'key', uploadId, 'v1', [
        { PartNumber: 1, ETag: providedETag },
      ])
    ).rejects.toMatchObject({ code: 'InvalidChecksum' })
  })
})

describe('FileBackend multipart completion', () => {
  const ctx = useFileBackend()
  useLinuxPlatform()
  const part1 = { PartNumber: 1, ETag: 'part-etag' }
  const part2 = { PartNumber: 2, ETag: 'part-etag' }

  beforeEach(() => {
    mockXattrs({ 'user.supabase.etag': 'part-etag' })
  })

  async function createUpload(version: string, ...bodies: string[]) {
    const { backend } = ctx
    const uploadId = (await backend.createMultiPartUpload(
      'bucket',
      'object.txt',
      version,
      'text/plain',
      'no-cache'
    )) as string
    for (const [index, body] of bodies.entries()) {
      await backend.uploadPart(
        'bucket',
        'object.txt',
        version,
        uploadId,
        index + 1,
        Readable.from(body)
      )
    }
    const complete = (parts = [part1]) =>
      backend.completeMultipartUpload('bucket', 'object.txt', uploadId, version, parts)
    const read = async (assembledVersion: string) => {
      const object = await backend.getObject('bucket', 'object.txt', assembledVersion)
      return text(object.body as Readable)
    }
    return { complete, read }
  }

  it('assembles parts in part-number order when completion lists them out of order', async () => {
    const { complete, read } = await createUpload('v1', 'one', 'two')
    const completed = await complete([part2, part1])
    await expect(read(completed.version)).resolves.toBe('onetwo')
  })

  it('writes concurrent completions to distinct versions so deleting one preserves the other', async () => {
    const { complete, read } = await createUpload('v1', '12345', '67890')
    const bothWritten = Promise.withResolvers<void>()
    let written = 0
    const uploadObject = ctx.backend.uploadObject.bind(ctx.backend)
    vi.spyOn(ctx.backend, 'uploadObject').mockImplementation(async (...args) => {
      const result = await uploadObject(...args)
      // Both streams must finish reading before either completion removes the parts.
      if (++written === 2) bothWritten.resolve()
      await bothWritten.promise
      return result
    })

    const [oversized, valid] = await Promise.all([complete([part1, part2]), complete([part1])])
    expect(oversized.version).not.toBe(valid.version)
    expect(oversized.version).not.toBe('v1')
    expect(valid.version).not.toBe('v1')

    await ctx.backend.deleteObject('bucket', 'object.txt', oversized.version)
    await expect(read(valid.version)).resolves.toBe('12345')
  })

  it('keeps an empty version unchanged when completing unversioned uploads', async () => {
    const { complete, read } = await createUpload('', 'data')
    const completed = await complete()
    expect(completed.version).toBe('')
    await expect(read('')).resolves.toBe('data')
  })
})

describe('FileBackend traversal protection', () => {
  const ctx = useFileBackend()
  let escapePrefix: string

  beforeEach(() => {
    escapePrefix = `storage-traversal-${Date.now()}-${Math.random().toString(36).slice(2)}`
  })

  afterEach(async () => {
    await removePath(path.join('/tmp', escapePrefix))
  })

  const traversalKey = (name: string) => `${'../'.repeat(20)}tmp/${escapePrefix}/${name}`

  it('rejects traversal key in multipart create with InvalidKey', async () => {
    await expect(
      ctx.backend.createMultiPartUpload(
        'bucket',
        traversalKey('multipart-escape.txt'),
        'v1',
        'text/plain',
        'no-cache'
      )
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })
  })

  it.each(['a/../b', './a'])(
    'rejects dot-segment key %j in multipart create with InvalidKey',
    async (badKey) => {
      await expect(
        ctx.backend.createMultiPartUpload('bucket', badKey, 'v1', 'text/plain', 'no-cache')
      ).rejects.toMatchObject({
        code: 'InvalidKey',
      })
    }
  )

  it('rejects traversal key in multipart upload-part with InvalidKey', async () => {
    await expect(
      ctx.backend.uploadPart(
        'bucket',
        traversalKey('multipart-escape.txt'),
        'v1',
        'upload-id',
        1,
        Readable.from('escape-part')
      )
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })
  })

  it('rejects a multi-segment upload ID before opening a part file', async () => {
    const createWriteStream = vi.spyOn(fs, 'createWriteStream')

    await expect(
      ctx.backend.uploadPart('bucket', 'key', 'v1', 'nested/upload', 1, Readable.from('data'))
    ).rejects.toMatchObject({ code: ErrorCode.InvalidKey })

    expect(createWriteStream).not.toHaveBeenCalled()
  })

  it('rejects traversal key in object operations with InvalidKey', async () => {
    const { backend } = ctx
    const key = traversalKey('object-escape.txt')

    await expect(
      backend.uploadObject('bucket', key, 'v1', Readable.from('escape'), 'text/plain', 'no-cache')
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(backend.headObject('bucket', key, 'v1')).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(backend.getObject('bucket', key, 'v1')).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(backend.deleteObject('bucket', key, 'v1')).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(backend.privateAssetUrl('bucket', key, 'v1')).rejects.toMatchObject({
      code: 'InvalidKey',
    })
  })

  it('rejects traversal key in copy/delete list operations with InvalidKey', async () => {
    const key = traversalKey('copy-escape.txt')

    await ctx.upload('bucket', 'safe-source.txt', 'v1', 'safe-source')

    await expect(
      ctx.backend.copyObject('bucket', 'safe-source.txt', 'v1', key, 'v2', {})
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(ctx.backend.deleteObjects('bucket', [key])).rejects.toMatchObject({
      code: 'InvalidKey',
    })
  })

  it('rejects traversal key in multipart auxiliary operations with InvalidKey', async () => {
    const traversalDestKey = traversalKey('multipart-dest-escape.txt')
    const traversalSourceKey = traversalKey('multipart-source-escape.txt')

    await expect(
      ctx.backend.abortMultipartUpload('bucket', 'key', traversalDestKey)
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(
      ctx.backend.uploadPartCopy(
        'bucket',
        traversalDestKey,
        'v1',
        'upload-id',
        1,
        'safe-source.txt',
        'v1'
      )
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })

    await expect(
      ctx.backend.uploadPartCopy(
        'bucket',
        'safe-dest.txt',
        'v1',
        'upload-id',
        1,
        traversalSourceKey,
        'v1'
      )
    ).rejects.toMatchObject({
      code: 'InvalidKey',
    })
  })
})

describe('FileBackend bulk deletion outcomes', () => {
  const ctx = useFileBackend('storage-file-delete-')

  beforeEach(async () => {
    await fsp.mkdir(path.join(ctx.tmpDir, 'bucket', 'folder'), { recursive: true })
    await fsp.writeFile(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'), 'data')
  })

  async function createDeletionBatch() {
    const keys = ['folder/object', ...Array.from({ length: 5 }, (_, i) => `folder/object-${i}`)]
    await Promise.all(
      keys.slice(1).map((key) => fsp.writeFile(path.join(ctx.tmpDir, 'bucket', key), 'data'))
    )
    return keys
  }

  it('leaves files and directories untouched when the caller signal is already aborted', async () => {
    const controller = new AbortController()
    controller.abort()
    const unlink = vi.spyOn(fsp, 'unlink')
    const rmdir = vi.spyOn(fsp, 'rmdir')
    const keys = ['folder/object', ...Array.from({ length: 5 }, (_, i) => `folder/missing-${i}`)]

    await expect(
      ctx.backend.deleteObjectsDetailed('bucket', keys, { signal: controller.signal })
    ).resolves.toEqual(
      keys.map((key) => ({
        key,
        outcome: 'UNKNOWN',
        error: { code: ErrorCode.Aborted, message: 'Deletion was aborted' },
      }))
    )
    expect(unlink).not.toHaveBeenCalled()
    expect(rmdir).not.toHaveBeenCalled()
    await expect(
      fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'), 'utf8')
    ).resolves.toBe('data')
  })

  it('starts every deletion before the first settles when no signal is given', async () => {
    const keys = await createDeletionBatch()
    const unlink = fsp.unlink
    const gate = Promise.withResolvers<void>()
    const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementation(async (file) => {
      await gate.promise
      return unlink(file)
    })

    const deleting = ctx.backend.deleteObjects('bucket', keys)
    try {
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(unlinkSpy).toHaveBeenCalledTimes(keys.length)
    } finally {
      gate.resolve()
      await deleting
    }

    await expect(deleting).resolves.toBeUndefined()
  })

  it('bounds concurrent deletions with a live signal and preserves per-key outcomes', async () => {
    const keys = await createDeletionBatch()
    const controller = new AbortController()
    const gate = Promise.withResolvers<void>()
    const unlink = fsp.unlink
    const failedFile = path.join(ctx.tmpDir, 'bucket', keys[1])
    let active = 0
    let maxActive = 0
    const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementation(async (file) => {
      active++
      maxActive = Math.max(maxActive, active)
      try {
        await gate.promise
        if (file === failedFile) throw Object.assign(new Error('denied'), { code: 'EACCES' })
        return await unlink(file)
      } finally {
        active--
      }
    })

    const deleting = ctx.backend.deleteObjectsDetailed('bucket', keys, {
      signal: controller.signal,
    })
    try {
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(unlinkSpy).toHaveBeenCalledTimes(4)
    } finally {
      gate.resolve()
      await deleting
    }

    expect(maxActive).toBe(4)
    expect(unlinkSpy).toHaveBeenCalledTimes(keys.length)
    await expect(deleting).resolves.toEqual(
      keys.map((key, index) =>
        index === 1
          ? { key, outcome: 'FAILED', error: { code: 'EACCES', message: 'denied' } }
          : { key, outcome: 'DELETED' }
      )
    )
    await expect(fsp.readdir(path.join(ctx.tmpDir, 'bucket', 'folder'))).resolves.toEqual([
      path.basename(failedFile),
    ])
  })

  it('stops starting deletions after cancellation and preserves completed outcomes', async () => {
    const secondFile = path.join(ctx.tmpDir, 'bucket', 'folder', 'second')
    await fsp.writeFile(secondFile, 'keep')
    const controller = new AbortController()
    const unlink = fsp.unlink
    const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementationOnce((file) => {
      controller.abort(new Error('cancel remaining deletions'))
      return unlink(file)
    })

    await expect(
      ctx.backend.deleteObjectsDetailed('bucket', ['folder/object', 'folder/second'], {
        signal: controller.signal,
      })
    ).resolves.toEqual([
      { key: 'folder/object', outcome: 'DELETED' },
      {
        key: 'folder/second',
        outcome: 'UNKNOWN',
        error: { code: ErrorCode.Aborted, message: 'Deletion was aborted' },
      },
    ])
    expect(unlinkSpy).toHaveBeenCalledOnce()
    await expect(fsp.readFile(secondFile, 'utf8')).resolves.toBe('keep')
  })

  it('stops queued deletions when cancelled while concurrent deletions are pending', async () => {
    const keys = await createDeletionBatch()
    const controller = new AbortController()
    const gate = Promise.withResolvers<void>()
    const unlink = fsp.unlink
    const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementation(async (file) => {
      await gate.promise
      return unlink(file)
    })
    const rmdir = vi.spyOn(fsp, 'rmdir')

    const deleting = ctx.backend.deleteObjectsDetailed('bucket', keys, {
      signal: controller.signal,
    })
    const settled = vi.fn()
    const completion = deleting.then(settled)
    try {
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(unlinkSpy).toHaveBeenCalledTimes(4)
      controller.abort()
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(settled).not.toHaveBeenCalled()
    } finally {
      gate.resolve()
      await completion
    }

    await expect(deleting).resolves.toEqual(
      keys.map((key, index) =>
        index < 4
          ? { key, outcome: 'DELETED' }
          : {
              key,
              outcome: 'UNKNOWN',
              error: { code: ErrorCode.Aborted, message: 'Deletion was aborted' },
            }
      )
    )
    expect(unlinkSpy).toHaveBeenCalledTimes(4)
    expect(rmdir).not.toHaveBeenCalled()
    for (const key of keys.slice(4)) {
      await expect(fsp.readFile(path.join(ctx.tmpDir, 'bucket', key), 'utf8')).resolves.toBe('data')
    }
  })

  it('does not report an empty directory key deleted when cancelled before cleanup', async () => {
    const dir = path.join(ctx.tmpDir, 'bucket', 'emptydir')
    await fsp.mkdir(dir)
    const controller = new AbortController()
    const unlink = fsp.unlink
    vi.spyOn(fsp, 'unlink').mockImplementationOnce((file) => {
      controller.abort()
      return unlink(file)
    })

    await expect(
      ctx.backend.deleteObjectsDetailed('bucket', ['emptydir'], { signal: controller.signal })
    ).resolves.toEqual([
      {
        key: 'emptydir',
        outcome: 'UNKNOWN',
        error: { code: ErrorCode.Aborted, message: 'Deletion was aborted' },
      },
    ])
    expect((await fsp.stat(dir)).isDirectory()).toBe(true)
  })

  it('waits for an in-flight deletion after cancellation and skips directory cleanup', async () => {
    const controller = new AbortController()
    const pending = Promise.withResolvers<void>()
    const unlink = fsp.unlink
    const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementationOnce(async (file) => {
      await pending.promise
      return unlink(file)
    })
    const rmdir = vi.spyOn(fsp, 'rmdir')
    const settled = vi.fn()
    const deleting = ctx.backend.deleteObjectsDetailed('bucket', ['folder/object'], {
      signal: controller.signal,
    })
    const completion = deleting.then(settled)
    try {
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(unlinkSpy).toHaveBeenCalledOnce()
      controller.abort()
      await new Promise<void>((resolve) => setImmediate(resolve))
      expect(settled).not.toHaveBeenCalled()
    } finally {
      pending.resolve()
      await completion
    }

    await expect(deleting).resolves.toEqual([{ key: 'folder/object', outcome: 'DELETED' }])
    expect(rmdir).not.toHaveBeenCalled()
    await expect(fsp.readdir(path.join(ctx.tmpDir, 'bucket', 'folder'))).resolves.toEqual([])
  })

  it('confirms deleted and absent keys while cleaning empty parents', async () => {
    await expect(
      ctx.backend.deleteObjectsDetailed('bucket', ['folder/missing', 'folder/object'])
    ).resolves.toEqual([
      { key: 'folder/missing', outcome: 'DELETED' },
      { key: 'folder/object', outcome: 'DELETED' },
    ])
    await expect(fsp.access(path.join(ctx.tmpDir, 'bucket'))).rejects.toMatchObject({
      code: 'ENOENT',
    })
    await expect(fsp.access(ctx.tmpDir)).resolves.toBeUndefined()
    await expect(ctx.backend.deleteObjects('bucket', ['folder/object'])).resolves.toBeUndefined()
  })

  const canLockDirectories = process.platform !== 'win32' && process.getuid?.() !== 0

  async function lockedObject() {
    const lockedDir = path.join(ctx.tmpDir, 'bucket', 'locked')
    const lockedFile = path.join(lockedDir, 'object')
    await fsp.mkdir(lockedDir, { recursive: true })
    await fsp.writeFile(lockedFile, 'protected')
    await fsp.chmod(lockedDir, 0o500)
    return { lockedDir, lockedFile }
  }

  it('treats a file ancestor as an absent key', async () => {
    await fsp.writeFile(path.join(ctx.tmpDir, 'bucket', 'blocked'), 'not a directory')

    await expect(
      ctx.backend.deleteObjectsDetailed('bucket', ['blocked/child', 'folder/object'])
    ).resolves.toEqual([
      { key: 'blocked/child', outcome: 'DELETED' },
      { key: 'folder/object', outcome: 'DELETED' },
    ])
    await expect(fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'blocked'), 'utf8')).resolves.toBe(
      'not a directory'
    )
  })

  it('deletes the valid keys when another key is invalid', async () => {
    const results = await ctx.backend.deleteObjectsDetailed('bucket', [
      'folder/../object',
      'folder/object',
    ])

    expect(results).toEqual([
      {
        key: 'folder/../object',
        outcome: 'UNKNOWN',
        error: {
          code: 'InvalidKey',
          message: 'Invalid key: bucket/folder/../object contains dot path segment',
        },
      },
      { key: 'folder/object', outcome: 'DELETED' },
    ])
    await expect(fsp.access(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'))).rejects.toThrow()
  })

  it('rejects deleteObjects before deleting anything when a key is invalid', async () => {
    await expect(
      ctx.backend.deleteObjects('bucket', ['folder/../object', 'folder/object'])
    ).rejects.toThrow()
    await expect(
      fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'), 'utf8')
    ).resolves.toBe('data')
  })

  it.each([
    { code: 'EACCES', outcome: 'FAILED' },
    { code: 'EPERM', outcome: 'FAILED' },
    { code: 'EROFS', outcome: 'FAILED' },
    { code: 'EIO', outcome: 'UNKNOWN' },
  ])('maps a regular file unlink $code to $outcome', async ({ code, outcome }) => {
    vi.spyOn(fsp, 'unlink').mockRejectedValueOnce(Object.assign(new Error(code), { code }))

    await expect(ctx.backend.deleteObjectsDetailed('bucket', ['folder/object'])).resolves.toEqual([
      { key: 'folder/object', outcome, error: { code, message: code } },
    ])
  })

  it.skipIf(!canLockDirectories)(
    'reports filesystem failures without hiding successful deletions',
    async () => {
      const { lockedDir } = await lockedObject()
      try {
        await expect(
          ctx.backend.deleteObjectsDetailed('bucket', ['locked/object', 'folder/object'])
        ).resolves.toEqual([
          {
            key: 'locked/object',
            outcome: 'FAILED',
            error: { code: 'EACCES', message: expect.any(String) },
          },
          { key: 'folder/object', outcome: 'DELETED' },
        ])
        await expect(fsp.access(path.join(ctx.tmpDir, 'bucket', 'folder'))).rejects.toMatchObject({
          code: 'ENOENT',
        })
      } finally {
        await fsp.chmod(lockedDir, 0o700)
      }
    }
  )

  it.skipIf(!canLockDirectories)(
    'rethrows the original filesystem error from the existing wrapper',
    async () => {
      const { lockedDir, lockedFile } = await lockedObject()
      try {
        await expect(
          ctx.backend.deleteObjects('bucket', ['folder/object', 'locked/object'])
        ).rejects.toMatchObject({
          code: 'EACCES',
          errno: expect.any(Number),
          syscall: expect.any(String),
          path: lockedFile,
        })
        await expect(fsp.access(path.join(ctx.tmpDir, 'bucket', 'folder'))).rejects.toMatchObject({
          code: 'ENOENT',
        })
      } finally {
        await fsp.chmod(lockedDir, 0o700)
      }
    }
  )

  it('does not delete versions stored under a NULL-version key directory', async () => {
    const version = path.join(ctx.tmpDir, 'bucket', 'key', 'v1')
    await fsp.mkdir(path.dirname(version), { recursive: true })
    await fsp.writeFile(version, 'version bytes')

    await expect(ctx.backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
      { key: 'key', outcome: 'DELETED' },
    ])
    await expect(ctx.backend.deleteObjects('bucket', ['key'])).resolves.toBeUndefined()
    await expect(ctx.backend.deleteObject('bucket', 'key', null)).resolves.toBeUndefined()
    await expect(fsp.readFile(version, 'utf8')).resolves.toBe('version bytes')
  })

  it.each(['single', 'bulk', 'detailed'] as const)(
    'allows uploading to an empty directory key after %s deletion',
    async (method) => {
      const target = path.join(ctx.tmpDir, 'bucket', 'key')
      await fsp.mkdir(target)

      if (method === 'single') {
        await ctx.backend.deleteObject('bucket', 'key', null)
      } else if (method === 'bulk') {
        await ctx.backend.deleteObjects('bucket', ['key'])
      } else {
        await expect(ctx.backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
          { key: 'key', outcome: 'DELETED' },
        ])
      }

      await ctx.backend.uploadObject(
        'bucket',
        'key',
        null,
        Readable.from('new object'),
        'text/plain',
        'no-cache'
      )
      await expect(fsp.readFile(target, 'utf8')).resolves.toBe('new object')
    }
  )

  it.each(['EISDIR', 'EPERM'])(
    'preserves a version created before empty directory cleanup after %s',
    async (code) => {
      const target = path.join(ctx.tmpDir, 'bucket', 'key')
      await fsp.mkdir(target)
      vi.spyOn(fsp, 'unlink').mockRejectedValueOnce(Object.assign(new Error(code), { code }))
      const rmdir = fsp.rmdir
      let uploaded = false
      vi.spyOn(fsp, 'rmdir').mockImplementation(async (file) => {
        if (String(file) === target && !uploaded) {
          uploaded = true
          await ctx.upload('bucket', 'key', 'v1', 'new version')
        }
        return rmdir(file)
      })

      await expect(ctx.backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
        { key: 'key', outcome: 'DELETED' },
      ])
      expect(uploaded).toBe(true)
      await expect(fsp.readFile(ctx.objectPath('bucket', 'key', 'v1'), 'utf8')).resolves.toBe(
        'new version'
      )
    }
  )

  it('preserves a file replacing an empty directory before cleanup', async () => {
    const target = path.join(ctx.tmpDir, 'bucket', 'key')
    await fsp.mkdir(target)
    const rmdir = fsp.rmdir
    let replaced = false
    vi.spyOn(fsp, 'rmdir').mockImplementation(async (file) => {
      if (String(file) === target && !replaced) {
        replaced = true
        await rmdir(file)
        await fsp.writeFile(target, 'replacement')
      }
      return rmdir(file)
    })

    await expect(ctx.backend.deleteObject('bucket', 'key', null)).resolves.toBeUndefined()
    expect(replaced).toBe(true)
    await expect(fsp.readFile(target, 'utf8')).resolves.toBe('replacement')
  })

  it.each(['single', 'bulk', 'detailed'] as const)(
    'preserves a version uploaded during %s deletion of an absent key',
    async (method) => {
      const target = path.join(ctx.tmpDir, 'bucket', 'key')
      const lstat = fs.lstat
      const unlink = fsp.unlink
      let uploaded = false
      const upload = async (file: fs.PathLike) => {
        if (String(file) !== target || uploaded) return
        uploaded = true
        await ctx.upload('bucket', 'key', 'v1', 'new version')
      }

      const statSpy = vi.spyOn(fs, 'lstat').mockImplementation(((
        file: fs.PathLike,
        callback: (error: NodeJS.ErrnoException | null, stats: fs.Stats) => void
      ) => {
        lstat(file, (error, stats) => {
          upload(file).then(
            () => callback(error, stats),
            (uploadError) => callback(uploadError, stats)
          )
        })
      }) as typeof fs.lstat)
      const unlinkSpy = vi.spyOn(fsp, 'unlink').mockImplementation(async (file) => {
        await upload(file)
        return unlink(file)
      })

      try {
        if (method === 'single') {
          await ctx.backend.deleteObject('bucket', 'key', null)
        } else if (method === 'bulk') {
          await ctx.backend.deleteObjects('bucket', ['key'])
        } else {
          await expect(ctx.backend.deleteObjectsDetailed('bucket', ['key'])).resolves.toEqual([
            { key: 'key', outcome: 'DELETED' },
          ])
        }
        expect(uploaded).toBe(true)
        await expect(fsp.readFile(ctx.objectPath('bucket', 'key', 'v1'), 'utf8')).resolves.toBe(
          'new version'
        )
      } finally {
        statSpy.mockRestore()
        unlinkSpy.mockRestore()
      }
    }
  )

  it('only treats EPERM as absent when the target is a directory', async () => {
    const version = path.join(ctx.tmpDir, 'bucket', 'key', 'v1')
    await fsp.mkdir(path.dirname(version), { recursive: true })
    await fsp.writeFile(version, 'version bytes')
    const error = Object.assign(new Error('operation not permitted'), { code: 'EPERM' })
    vi.spyOn(fsp, 'unlink').mockRejectedValue(error)

    await expect(ctx.backend.deleteObject('bucket', 'key', null)).resolves.toBeUndefined()
    await expect(ctx.backend.deleteObject('bucket', 'folder/object', null)).rejects.toBe(error)
    await expect(fsp.readFile(version, 'utf8')).resolves.toBe('version bytes')
    await expect(
      fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'), 'utf8')
    ).resolves.toBe('data')
  })

  it.each(['ENOENT', 'ENOTDIR'])(
    'confirms deletion when the EPERM directory check encounters %s',
    async (code) => {
      const parent = path.join(ctx.tmpDir, 'bucket', 'parent')
      const target = path.join(parent, 'key')
      await fsp.mkdir(target, { recursive: true })
      const error = Object.assign(new Error('operation not permitted'), { code: 'EPERM' })
      vi.spyOn(fsp, 'unlink').mockImplementationOnce(async () => {
        await fsp.rmdir(target)
        if (code === 'ENOTDIR') {
          await fsp.rmdir(parent)
          await fsp.writeFile(parent, 'replacement')
        }
        throw error
      })
      const statSpy = vi.spyOn(fsp, 'lstat')

      await expect(ctx.backend.deleteObjectsDetailed('bucket', ['parent/key'])).resolves.toEqual([
        { key: 'parent/key', outcome: 'DELETED' },
      ])
      expect(statSpy).toHaveBeenCalledWith(target)
      if (code === 'ENOTDIR') {
        await expect(fsp.readFile(parent, 'utf8')).resolves.toBe('replacement')
      }
    }
  )

  it('preserves the original EPERM when the directory check fails for another reason', async () => {
    const error = Object.assign(new Error('operation not permitted'), { code: 'EPERM' })
    vi.spyOn(fsp, 'unlink').mockRejectedValueOnce(error)
    vi.spyOn(fsp, 'lstat').mockRejectedValueOnce(
      Object.assign(new Error('permission denied'), { code: 'EACCES' })
    )

    await expect(ctx.backend.deleteObject('bucket', 'folder/object', null)).rejects.toBe(error)
    await expect(
      fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'folder', 'object'), 'utf8')
    ).resolves.toBe('data')
  })

  it('treats a directory at a NULL-version key as missing on read', async () => {
    const version = path.join(ctx.tmpDir, 'bucket', 'key', 'v1')
    await fsp.mkdir(path.dirname(version), { recursive: true })
    await fsp.writeFile(version, 'version bytes')

    await expect(ctx.backend.headObject('bucket', 'key', null)).rejects.toMatchObject({
      code: 'ENOENT',
    })
    await expect(ctx.backend.getObject('bucket', 'key', null)).rejects.toMatchObject({
      code: 'ENOENT',
    })
  })

  it('treats a path the filesystem cannot name as absent', async () => {
    const key = `${'s'.repeat(300)}.info`
    await expect(ctx.backend.deleteObjectsDetailed('bucket', [key])).resolves.toEqual([
      { key, outcome: 'DELETED' },
    ])
  })

  it('returns an empty result without removing directories', async () => {
    await expect(ctx.backend.deleteObjectsDetailed('bucket', [])).resolves.toEqual([])
    await expect(ctx.backend.deleteObjects('bucket', [])).resolves.toBeUndefined()
    await expect(fsp.access(path.join(ctx.tmpDir, 'bucket', 'folder'))).resolves.toBeUndefined()
  })
})

describe('FileBackend empty directory cleanup', () => {
  const ctx = useFileBackend()
  let siblingDirectory: string | undefined

  class TestFileBackend extends FileBackend {
    async cleanup(dirPath: string) {
      await this.cleanupEmptyDirectories(dirPath)
    }
  }

  afterEach(async () => {
    if (siblingDirectory) {
      await removePath(siblingDirectory)
    }
  })

  it('preserves a directory repopulated by an upload', async () => {
    const backend = new TestFileBackend()
    const objectDirectory = path.join(ctx.tmpDir, 'bucket', 'object.jpg')
    const version = 'new-version'
    await fsp.mkdir(objectDirectory, { recursive: true })
    await fsp.writeFile(path.join(objectDirectory, version), 'new upload')

    await backend.cleanup(objectDirectory)

    await expect(fsp.readFile(path.join(objectDirectory, version), 'utf8')).resolves.toBe(
      'new upload'
    )
  })

  it('uploads when a concurrent cleanup removes the new parent directories', async () => {
    const mkdir = fsp.mkdir
    let removed = false
    vi.spyOn(fsp, 'mkdir').mockImplementation((async (dir, options) => {
      const created = await mkdir(dir, options)
      if (!removed) {
        removed = true
        await new TestFileBackend().cleanup(path.dirname(ctx.objectPath('bucket', 'key', 'v1')))
      }
      return created
    }) as typeof fsp.mkdir)

    await ctx.upload('bucket', 'key', 'v1', 'body')

    expect(removed).toBe(true)
    await expect(fsp.readFile(ctx.objectPath('bucket', 'key', 'v1'), 'utf8')).resolves.toBe('body')
  })

  it('initiates a multipart upload when abort cleanup removes a parent during mkdir', async () => {
    const oldUploadId = (await ctx.backend.createMultiPartUpload(
      'bucket',
      'old-key',
      'v1',
      'text/plain',
      'no-cache'
    )) as string
    const multipartRoot = path.join(ctx.tmpDir, 'multiparts')
    const mkdir = fsp.mkdir
    let aborted = false
    vi.spyOn(fsp, 'mkdir').mockImplementation((async (dir, options) => {
      if (!aborted) {
        aborted = true
        // Recursive mkdir saw the shared parent as EEXIST, then its stat lost the race.
        await ctx.backend.abortMultipartUpload('bucket', 'old-key', oldUploadId, 'v1')
        throw Object.assign(new Error('ENOTDIR'), { code: 'ENOTDIR' })
      }
      return mkdir(dir, options)
    }) as typeof fsp.mkdir)

    const uploadId = (await ctx.backend.createMultiPartUpload(
      'bucket',
      'new-key',
      'v2',
      'text/plain',
      'max-age=60',
      undefined,
      'gzip'
    )) as string

    expect(aborted).toBe(true)
    const metadataPath = path.join(
      multipartRoot,
      uploadId,
      'bucket',
      withOptionalVersion('new-key', 'v2'),
      'metadata.json'
    )
    expect(JSON.parse(await fsp.readFile(metadataPath, 'utf8'))).toEqual({
      contentType: 'text/plain',
      cacheControl: 'max-age=60',
      contentEncoding: 'gzip',
    })
  })

  it('uploads when a delete of the same path runs mid-write', async () => {
    let deleted = false
    const body = Readable.from(
      (async function* () {
        yield 'first '
        await ctx.backend.deleteObject('bucket', 'key', undefined)
        deleted = true
        yield 'second'
      })()
    )

    await ctx.backend.uploadObject('bucket', 'key', undefined, body, 'text/plain', 'no-cache')

    expect(deleted).toBe(true)
    await expect(fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'key'), 'utf8')).resolves.toBe(
      'first second'
    )
  })

  it('keeps the existing object and removes the staged file when an overwrite fails', async () => {
    const controller = new AbortController()
    await ctx.backend.uploadObject(
      'bucket',
      'key',
      undefined,
      Readable.from('old'),
      'text/plain',
      'no-cache'
    )
    const body = Readable.from(
      (async function* () {
        yield 'partial'
        throw new Error('client aborted')
      })()
    )

    await expect(
      ctx.backend.uploadObject(
        'bucket',
        'key',
        undefined,
        body,
        'text/plain',
        'no-cache',
        controller.signal
      )
    ).rejects.toThrow('client aborted')

    await expect(fsp.readFile(path.join(ctx.tmpDir, 'bucket', 'key'), 'utf8')).resolves.toBe('old')
    await expect(fsp.readdir(path.join(ctx.tmpDir, 'bucket'))).resolves.toEqual(['key'])
    expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
  })

  it('uploads a key whose last segment is near the filename length limit', async () => {
    const key = 'k'.repeat(250)

    await ctx.backend.uploadObject(
      'bucket',
      key,
      undefined,
      Readable.from('body'),
      'text/plain',
      'no-cache'
    )

    await expect(fsp.readFile(path.join(ctx.tmpDir, 'bucket', key), 'utf8')).resolves.toBe('body')
  })

  it('removes empty directories recursively up to the storage root', async () => {
    const backend = new TestFileBackend()
    const bucketDirectory = path.join(ctx.tmpDir, 'bucket')
    const objectDirectory = path.join(bucketDirectory, 'nested', 'object.jpg')
    await fsp.mkdir(objectDirectory, { recursive: true })

    await backend.cleanup(objectDirectory)

    await expect(fsp.access(bucketDirectory)).rejects.toMatchObject({ code: 'ENOENT' })
    await expect(fsp.access(ctx.tmpDir)).resolves.toBeUndefined()
  })

  it('continues cleaning parents when the target directory is already absent', async () => {
    const backend = new TestFileBackend()
    const bucketDirectory = path.join(ctx.tmpDir, 'bucket')
    const objectDirectory = path.join(bucketDirectory, 'nested', 'object.jpg')
    await fsp.mkdir(path.dirname(objectDirectory), { recursive: true })

    await backend.cleanup(objectDirectory)

    await expect(fsp.access(bucketDirectory)).rejects.toMatchObject({ code: 'ENOENT' })
    await expect(fsp.access(ctx.tmpDir)).resolves.toBeUndefined()
  })

  it('does not clean a sibling directory that shares the storage-root prefix', async () => {
    const backend = new TestFileBackend()
    siblingDirectory = `${ctx.tmpDir}-sibling`
    await fsp.mkdir(siblingDirectory)

    await backend.cleanup(siblingDirectory)

    await expect(fsp.access(siblingDirectory)).resolves.toBeUndefined()
  })
})

describe('FileBackend copy metadata options', () => {
  const ctx = useFileBackend()
  useLinuxPlatform()

  const copy = (
    destination: string,
    metadata: Parameters<FileBackend['copyObject']>[5],
    copyMetadata: boolean
  ) =>
    ctx.backend.copyObject(
      'bucket',
      'source.txt',
      'v1',
      destination,
      undefined,
      metadata,
      undefined,
      { copyMetadata }
    )

  beforeEach(async () => {
    mockXattrs({
      'user.supabase.cache-control': 'max-age=60',
      'user.supabase.content-type': 'text/plain',
    })

    await ctx.upload('bucket', 'source.txt', 'v1', 'source-body', 'text/plain', 'max-age=60')
    vi.clearAllMocks()
  })

  it('preserves source metadata when copyMetadata is true', async () => {
    const setMetadataSpy = vi.spyOn(ctx.backend, 'setFileMetadata')
    mockXattrs({
      'user.supabase.cache-control': 'max-age=60',
      'user.supabase.content-type': 'text/plain',
      'user.supabase.content-encoding': 'gzip',
    })

    await copy(
      'copy-preserve.txt',
      {
        cacheControl: 'max-age=999',
        mimetype: 'image/gif',
      },
      true
    )

    expect(setMetadataSpy).toHaveBeenCalledWith(expect.any(String), {
      cacheControl: 'max-age=60',
      contentEncoding: 'gzip',
      contentType: 'text/plain',
    })
  })

  it('overwrites file metadata when copyMetadata is false', async () => {
    const setMetadataSpy = vi.spyOn(ctx.backend, 'setFileMetadata')

    await copy(
      'copy-replace.txt',
      {
        cacheControl: 'max-age=999',
        contentEncoding: 'br',
        mimetype: 'image/gif',
      },
      false
    )

    expect(setMetadataSpy).toHaveBeenCalledWith(expect.any(String), {
      cacheControl: 'max-age=999',
      contentEncoding: 'br',
      contentType: 'image/gif',
    })
  })

  it('removes omitted metadata when copyMetadata is false', async () => {
    const setMetadataSpy = vi.spyOn(ctx.backend, 'setFileMetadata')

    await copy(
      'copy-partial-replace.txt',
      {
        cacheControl: 'max-age=999',
      },
      false
    )

    expect(setMetadataSpy).toHaveBeenCalledWith(expect.any(String), {
      cacheControl: 'max-age=999',
      contentEncoding: undefined,
      contentType: undefined,
    })
    expect(xattr.setAttributeSync).toHaveBeenCalledWith(
      expect.any(String),
      'user.supabase.cache-control',
      'max-age=999'
    )
    expect(xattr.removeAttributeSync).toHaveBeenCalledWith(
      expect.any(String),
      'user.supabase.content-type'
    )
  })

  it('removes all metadata when replacement metadata is empty', async () => {
    await copy('copy-empty-replace.txt', {}, false)

    expect(xattr.setAttributeSync).not.toHaveBeenCalled()
    expect(xattr.removeAttributeSync).toHaveBeenCalledTimes(3)
    expect(xattr.removeAttributeSync).toHaveBeenCalledWith(
      expect.any(String),
      'user.supabase.cache-control'
    )
    expect(xattr.removeAttributeSync).toHaveBeenCalledWith(
      expect.any(String),
      'user.supabase.content-type'
    )
  })

  it('preserves absent source metadata when copyMetadata is true', async () => {
    const missingXattr = Object.assign(new Error('missing xattr'), { code: 'ENODATA' })
    vi.mocked(xattr.getAttributeSync).mockImplementation(() => {
      throw missingXattr
    })

    await expect(copy('copy-without-metadata.txt', undefined, true)).resolves.toMatchObject({
      httpStatusCode: 200,
    })

    expect(xattr.removeAttributeSync).toHaveBeenCalledTimes(3)
  })

  it('ignores already absent destination metadata', async () => {
    const missingXattr = Object.assign(new Error('missing xattr'), { code: 'ENOATTR' })
    vi.mocked(xattr.removeAttributeSync).mockImplementation(() => {
      throw missingXattr
    })

    await expect(copy('copy-empty-replace.txt', {}, false)).resolves.toMatchObject({
      httpStatusCode: 200,
    })
  })

  it('propagates genuine source metadata read errors', async () => {
    const readError = Object.assign(new Error('xattr read failed'), { code: 'EIO' })
    vi.mocked(xattr.getAttributeSync).mockImplementation(() => {
      throw readError
    })

    await expect(copy('copy-read-failure.txt', undefined, true)).rejects.toBe(readError)
  })

  it('preserves the destination and cleans up the staged copy on metadata removal errors', async () => {
    const bucket = path.join(ctx.tmpDir, 'bucket')
    const destination = path.join(bucket, 'copy-remove-failure.txt')
    await fsp.writeFile(destination, 'original')
    const files = (await fsp.readdir(bucket)).sort()
    const removeError = Object.assign(new Error('xattr removal failed'), { code: 'EIO' })
    vi.mocked(xattr.removeAttributeSync).mockImplementation((_file, attribute) => {
      if (attribute === 'user.supabase.content-type') throw removeError
    })

    await expect(copy('copy-remove-failure.txt', {}, false)).rejects.toBe(removeError)
    await expect(fsp.readFile(destination, 'utf8')).resolves.toBe('original')
    expect((await fsp.readdir(bucket)).sort()).toEqual(files)
  })
})

describe('FileBackend getObject open', () => {
  const ctx = useFileBackend()

  it.each([undefined, 'bytes=0-1'])(
    'rejects when the file is removed before it is opened (range %s)',
    async (range) => {
      vi.stubEnv('STORAGE_FILE_ETAG_ALGORITHM', 'mtime')
      getConfig({ reload: true })
      const backend = new FileBackend()
      await ctx.upload('bucket', 'key', 'v1', 'content')
      const stat = fsp.stat
      vi.spyOn(fsp, 'stat').mockImplementationOnce(async (file) => {
        const stats = await stat(file)
        await fsp.unlink(file)
        return stats
      })

      await expect(backend.getObject('bucket', 'key', 'v1', { range })).rejects.toMatchObject({
        code: 'ENOENT',
      })
    }
  )
})

describe('FileBackend lastModified', () => {
  const ctx = useFileBackend()

  it('headObject/getObject should return mtime as lastModified', async () => {
    const bucket = 'test-bucket'
    const key = 'test-file.txt'
    const version = 'v1'

    await ctx.upload(bucket, key, version, 'initial content')

    const filePath = ctx.objectPath(bucket, key, version)
    const stat = await fsp.stat(filePath)
    const knownMtime = new Date(stat.birthtimeMs + 60_000) // mtime must be in the future
    await fsp.utimes(filePath, knownMtime, knownMtime)

    const headResult = await ctx.backend.headObject(bucket, key, version)
    expect(headResult.lastModified).toEqual(knownMtime)

    const getResult = await ctx.backend.getObject(bucket, key, version)
    expect(getResult.metadata.lastModified).toEqual(knownMtime)
    await expect(text(getResult.body as Readable)).resolves.toBe('initial content')
  })
})

describe('FileBackend md5 etag cache', () => {
  const ctx = useFileBackend()
  useLinuxPlatform()
  const attribute = 'user.supabase.md5'
  const content = 'a'.repeat(64 * 1024)
  const replacement = 'b'.repeat(content.length)
  const mtime = new Date('2026-01-01T00:00:00.000Z')
  const md5Of = (content: string) => `"${createHash('md5').update(content).digest('hex')}"`

  beforeEach(() => {
    // xattrs belong to the inode, so they follow the staged file through its rename
    const attrs = new Map<string, Buffer>()
    const keyFor = (file: string, attribute: string) => `${fs.statSync(file).ino}:${attribute}`
    vi.mocked(xattr.getAttributeSync).mockImplementation((file, name) => {
      const value = attrs.get(keyFor(file, name))
      if (!value) throw Object.assign(new Error('missing xattr'), { code: 'ENODATA' })
      return value
    })
    vi.mocked(xattr.setAttributeSync).mockImplementation((file, name, value) => {
      attrs.set(keyFor(file, name), Buffer.from(value))
    })
    vi.mocked(xattr.removeAttributeSync).mockImplementation((file, name) => {
      attrs.delete(keyFor(file, name))
    })
    ctx.backend.etagAlgorithm = 'md5'
  })

  it('reuses the md5 stored at upload instead of hashing the file on reads', async () => {
    const uploaded = await ctx.upload('bucket', 'key', 'v1', content)
    const computeMd5 = vi.spyOn(
      ctx.backend as unknown as { computeMd5: () => Promise<string> },
      'computeMd5'
    )

    const head = await ctx.backend.headObject('bucket', 'key', 'v1')
    const get = await ctx.backend.getObject('bucket', 'key', 'v1')
    const range = await ctx.backend.getObject('bucket', 'key', 'v1', { range: 'bytes=0-2' })
    await expect(text(get.body as Readable)).resolves.toBe(content)
    await expect(text(range.body as Readable)).resolves.toBe(content.slice(0, 3))

    expect(computeMd5).not.toHaveBeenCalled()
    expect(uploaded.eTag).toBe(md5Of(content))
    expect(head.eTag).toBe(uploaded.eTag)
    expect(get.metadata.eTag).toBe(uploaded.eTag)
    expect(range.metadata.eTag).toBe(uploaded.eTag)
  })

  it.each([
    ['md5', content.length - 1],
    ['mtime', content.length],
  ] as const)('skips the cache for %s with a %i byte file', async (algorithm, size) => {
    const body = content.slice(0, size)
    ctx.backend.etagAlgorithm = algorithm
    const uploaded = await ctx.upload('bucket', 'key', 'v1', body)
    const copied = await ctx.backend.copyObject('bucket', 'key', 'v1', 'copy', 'v1')
    const head = await ctx.backend.headObject('bucket', 'copy', 'v1')

    if (algorithm === 'md5') expect(uploaded.eTag).toBe(md5Of(body))
    expect(head.eTag).toBe(copied.eTag)
    expect(xattr.getAttributeSync).not.toHaveBeenCalledWith(expect.any(String), attribute)
    expect(xattr.setAttributeSync).not.toHaveBeenCalledWith(
      expect.any(String),
      attribute,
      expect.anything()
    )
    expect(xattr.removeAttributeSync).not.toHaveBeenCalledWith(expect.any(String), attribute)
  })

  it.each(['size', 'mtime'])('invalidates the checksum when only %s changes', async (field) => {
    await ctx.upload('bucket', 'key', 'v1', content)
    const file = ctx.objectPath('bucket', 'key', 'v1')
    await fsp.utimes(file, mtime, mtime)
    await ctx.backend.headObject('bucket', 'key', 'v1')

    const changed = field === 'size' ? content + 'x' : replacement
    const modified = field === 'size' ? mtime : new Date(mtime.getTime() + 1000)
    await fsp.writeFile(file, changed)
    await fsp.utimes(file, modified, modified)
    await expect(ctx.backend.headObject('bucket', 'key', 'v1')).resolves.toMatchObject({
      eTag: md5Of(changed),
    })
  })

  it('does not cache the md5 of a file replaced at the same path while it was hashed', async () => {
    await ctx.upload('bucket', 'key', 'v1', content)
    const file = ctx.objectPath('bucket', 'key', 'v1')
    // Same size and mtime: only the inode tells the two files apart
    await fsp.utimes(file, mtime, mtime)
    const backend = ctx.backend as unknown as { computeMd5: (file: string) => Promise<string> }
    const computeMd5 = backend.computeMd5.bind(backend)
    vi.spyOn(backend, 'computeMd5').mockImplementationOnce(async (hashed: string) => {
      const checksum = await computeMd5(hashed)
      await fsp.writeFile(`${file}.new`, replacement)
      await fsp.utimes(`${file}.new`, mtime, mtime)
      await fsp.rename(`${file}.new`, file)
      return checksum
    })

    vi.mocked(xattr.setAttributeSync).mockClear()
    await ctx.backend.headObject('bucket', 'key', 'v1')
    expect(xattr.setAttributeSync).not.toHaveBeenCalled()

    await expect(ctx.backend.headObject('bucket', 'key', 'v1')).resolves.toMatchObject({
      eTag: md5Of(replacement),
    })
  })

  it('reuses the copied md5 and ignores late cache writes from the previous destination', async () => {
    await ctx.upload('bucket', 'source.txt', 'v1', replacement)
    await ctx.upload('bucket', 'destination.txt', 'v1', content)
    const destination = ctx.objectPath('bucket', 'destination.txt', 'v1')
    await fsp.utimes(destination, mtime, mtime)
    await ctx.backend.headObject('bucket', 'destination.txt', 'v1')
    const oldCache = xattr.getAttributeSync(destination, attribute)
    const { ino } = await fsp.stat(destination)
    const copyFile = fsp.copyFile
    vi.spyOn(fsp, 'copyFile').mockImplementationOnce(async (source, target) => {
      await copyFile(source, target)
      await fsp.utimes(target, mtime, mtime)
      expect(md5Of(await fsp.readFile(destination, 'utf8'))).toBe(md5Of(content))
    })

    const copied = await ctx.backend.copyObject(
      'bucket',
      'source.txt',
      'v1',
      'destination.txt',
      'v1'
    )

    expect((await fsp.stat(destination)).ino).not.toBe(ino)
    expect(copied.eTag).toBe(md5Of(replacement))
    const createReadStream = vi.spyOn(fs, 'createReadStream')
    await expect(ctx.backend.headObject('bucket', 'destination.txt', 'v1')).resolves.toMatchObject({
      eTag: copied.eTag,
    })
    expect(createReadStream).not.toHaveBeenCalled()

    xattr.setAttributeSync(destination, attribute, oldCache)
    await expect(ctx.backend.headObject('bucket', 'destination.txt', 'v1')).resolves.toMatchObject({
      eTag: md5Of(replacement),
    })
  })

  it.each([{ ifMatch: md5Of(replacement) }, { ifNoneMatch: md5Of(content) }])(
    'only populates the source md5 cache when a copy fails %j',
    async (conditions) => {
      await ctx.upload('bucket', 'source', 'v1', content)
      await ctx.upload('bucket', 'destination', 'v1', replacement)
      const source = ctx.objectPath('bucket', 'source', 'v1')
      const destination = ctx.objectPath('bucket', 'destination', 'v1')
      const { ino } = await fsp.stat(destination)
      const cached = xattr.getAttributeSync(source, attribute).toString()
      xattr.removeAttributeSync(source, attribute)
      vi.clearAllMocks()

      await expect(
        ctx.backend.copyObject('bucket', 'source', 'v1', 'destination', 'v1', undefined, conditions)
      ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })

      expect(xattr.setAttributeSync).toHaveBeenCalledExactlyOnceWith(source, attribute, cached)
      expect(xattr.removeAttributeSync).not.toHaveBeenCalled()
      expect((await fsp.stat(destination)).ino).toBe(ino)
      await expect(fsp.readFile(destination, 'utf8')).resolves.toBe(replacement)
    }
  )

  it.each(['abc', 'g'.repeat(32), '0'.repeat(32) + ':extra', '0'.repeat(32) + '\0'])(
    'recomputes and repairs a malformed cached checksum %j',
    async (invalid) => {
      await ctx.upload('bucket', 'key', 'v1', content)
      const file = ctx.objectPath('bucket', 'key', 'v1')
      const cached = xattr.getAttributeSync(file, attribute).toString()
      xattr.setAttributeSync(file, attribute, cached.slice(0, -32) + invalid)

      await expect(ctx.backend.headObject('bucket', 'key', 'v1')).resolves.toMatchObject({
        eTag: md5Of(content),
      })
      expect(xattr.getAttributeSync(file, attribute).toString()).toBe(cached)
    }
  )

  it.each(['ERANGE', 'EIO'])('falls back to hashing on cache read %s', async (code) => {
    await ctx.upload('bucket', 'key', 'v1', content)
    vi.mocked(xattr.getAttributeSync).mockImplementation((_file, name) => {
      if (name === attribute) throw Object.assign(new Error(code), { code })
      return Buffer.from('')
    })

    await expect(ctx.backend.headObject('bucket', 'key', 'v1')).resolves.toMatchObject({
      eTag: md5Of(content),
    })
  })

  it('propagates a missing file when the fallback hash cannot read it', async () => {
    await ctx.upload('bucket', 'key', 'v1', content)
    vi.mocked(xattr.getAttributeSync).mockImplementation((file, name) => {
      if (name === attribute) {
        fs.unlinkSync(file)
        throw Object.assign(new Error('cache read failed'), { code: 'EIO' })
      }
      return Buffer.from('')
    })

    await expect(ctx.backend.headObject('bucket', 'key', 'v1')).rejects.toMatchObject({
      code: 'ENOENT',
    })
  })

  it('returns the md5 etag when it cannot be stored', async () => {
    vi.mocked(xattr.setAttributeSync).mockImplementation((_file, name) => {
      if (name === attribute) throw new Error('EROFS')
    })

    await ctx.upload('bucket', 'key', 'v1', content)

    await expect(ctx.backend.headObject('bucket', 'key', 'v1')).resolves.toMatchObject({
      eTag: md5Of(content),
    })
  })
})

describe('FileBackend uploadObject signal', () => {
  const ctx = useFileBackend()

  it('rejects an already-aborted upload without creating an object or staging file', async () => {
    const controller = new AbortController()
    controller.abort()

    await expect(
      ctx.backend.uploadObject(
        'bucket',
        'key',
        'v1',
        Readable.from('cancelled'),
        'text/plain',
        'no-cache',
        controller.signal
      )
    ).rejects.toMatchObject({ code: ErrorCode.Aborted })

    await expect(fsp.readdir(ctx.tmpDir)).resolves.toEqual([])
  })

  it('cancels an active upload, preserves the old object and removes the staged file', async () => {
    await ctx.upload('bucket', 'key', 'v1', 'old')
    const controller = new AbortController()
    const body = new Readable({ read() {} })
    const started = new Promise<void>((resolve) => body.once('resume', () => resolve()))
    const outcome = ctx.backend
      .uploadObject('bucket', 'key', 'v1', body, 'text/plain', 'no-cache', controller.signal)
      .then(
        () => ({ ok: true as const }),
        (error: unknown) => ({ ok: false as const, error })
      )

    body.push('partial')
    await started
    controller.abort()
    const destroyedOnAbort = body.destroyed
    // Finish even on the unpatched backend so a failed assertion cannot hang the test.
    body.push('remaining')
    body.push(null)

    expect(await outcome).toMatchObject({
      ok: false,
      error: { code: ErrorCode.AbortedTerminate },
    })
    expect(destroyedOnAbort).toBe(true)
    await expect(fsp.readFile(ctx.objectPath('bucket', 'key', 'v1'), 'utf8')).resolves.toBe('old')
    await expect(fsp.readdir(path.dirname(ctx.objectPath('bucket', 'key', 'v1')))).resolves.toEqual(
      [path.basename(ctx.objectPath('bucket', 'key', 'v1'))]
    )
    expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
  })

  it('finishes publishing when cancellation arrives after the body has been received', async () => {
    const controller = new AbortController()
    const setFileMetadata = ctx.backend.setFileMetadata.bind(ctx.backend)
    vi.spyOn(ctx.backend, 'setFileMetadata').mockImplementation(async (...args) => {
      expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
      controller.abort()
      await setFileMetadata(...args)
    })

    await expect(
      ctx.backend.uploadObject(
        'bucket',
        'key',
        'v1',
        Readable.from('complete'),
        'text/plain',
        'no-cache',
        controller.signal
      )
    ).resolves.toMatchObject({ httpStatusCode: 200 })
    await expect(fsp.readFile(ctx.objectPath('bucket', 'key', 'v1'), 'utf8')).resolves.toBe(
      'complete'
    )
  })
})

describe('FileBackend uploadPart signal', () => {
  const ctx = useFileBackend()

  async function createStagedPart(seed?: string) {
    const uploadId = (await ctx.backend.createMultiPartUpload(
      'bucket',
      'key',
      'v1',
      'text/plain',
      'no-cache'
    )) as string
    const uploadPart = (body: Readable, length?: number, signal?: AbortSignal) =>
      ctx.backend.uploadPart('bucket', 'key', 'v1', uploadId, 1, body, length, signal)
    if (seed !== undefined) {
      await uploadPart(Readable.from(seed))
    }
    const partDir = path.join(
      ctx.tmpDir,
      'multiparts',
      uploadId,
      'bucket',
      withOptionalVersion('key', 'v1')
    )
    const partPath = path.join(partDir, 'part-1')
    const expectPreserved = async (signal: AbortSignal) => {
      await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe(seed)
      expect((await fsp.readdir(partDir)).filter((name) => name.endsWith('.tmp'))).toEqual([])
      expect(getEventListeners(signal, 'abort')).toHaveLength(0)
    }
    return { partDir, uploadPart, expectPreserved }
  }

  it('rejects an already-aborted uploadPart without creating a part or staging file', async () => {
    const { partDir, uploadPart } = await createStagedPart()
    const createWriteStream = vi.spyOn(fs, 'createWriteStream')
    const controller = new AbortController()
    controller.abort()

    await expect(
      uploadPart(Readable.from('cancelled'), 9, controller.signal)
    ).rejects.toMatchObject({ code: ErrorCode.AbortedTerminate })

    expect(createWriteStream).not.toHaveBeenCalled()
    const entries = await fsp.readdir(partDir)
    expect(entries.filter((name) => name === 'part-1' || name.endsWith('.tmp'))).toEqual([])
  })

  it('cancels an active uploadPart, preserves an existing part and removes the staged file', async () => {
    const { uploadPart, expectPreserved } = await createStagedPart('old-part')
    const controller = new AbortController()
    const body = new Readable({ read() {} })
    const started = new Promise<void>((resolve) => body.once('resume', () => resolve()))
    const outcome = uploadPart(body, 16, controller.signal).then(
      () => ({ ok: true as const }),
      (error: unknown) => ({ ok: false as const, error })
    )

    body.push('partial')
    await started
    controller.abort()
    const destroyedOnAbort = body.destroyed
    body.push('remaining')
    body.push(null)

    expect(await outcome).toMatchObject({
      ok: false,
      error: { code: ErrorCode.AbortedTerminate },
    })
    expect(destroyedOnAbort).toBe(true)
    await expectPreserved(controller.signal)
  })

  it('cancels during MD5 hashing without overwriting an existing part or leaving a staged file', async () => {
    const { uploadPart, expectPreserved } = await createStagedPart('old-part')
    const controller = new AbortController()
    const createReadStream = fs.createReadStream.bind(fs)
    let hashingStream: fs.ReadStream | undefined
    vi.spyOn(fs, 'createReadStream').mockImplementationOnce((file, options) => {
      hashingStream = createReadStream(file, {
        ...(typeof options === 'string' ? { encoding: options } : options),
        highWaterMark: 1024,
      })
      hashingStream.once('data', () => controller.abort())
      return hashingStream
    })

    await expect(
      uploadPart(Readable.from('x'.repeat(256 * 1024)), 256 * 1024, controller.signal)
    ).rejects.toMatchObject({ code: ErrorCode.AbortedTerminate })

    expect(hashingStream?.destroyed).toBe(true)
    expect(hashingStream?.bytesRead).toBeLessThan(256 * 1024)
    await expectPreserved(controller.signal)
  })

  it('does not overwrite an existing part when cancelled right before rename', async () => {
    const { uploadPart, expectPreserved } = await createStagedPart('old-part')
    const controller = new AbortController()
    const setMetadataAttr = ctx.backend['setMetadataAttr'].bind(ctx.backend)
    vi.spyOn(
      ctx.backend as unknown as { setMetadataAttr: typeof setMetadataAttr },
      'setMetadataAttr'
    ).mockImplementationOnce(async (...args) => {
      await setMetadataAttr(...args)
      controller.abort()
    })

    await expect(uploadPart(Readable.from('new-part'), 8, controller.signal)).rejects.toMatchObject(
      { code: ErrorCode.AbortedTerminate }
    )

    await expectPreserved(controller.signal)
  })
})

describe('FileBackend headObject signal', () => {
  const ctx = useFileBackend()

  it('destroys the active md5 read when aborted after its first chunk', async () => {
    await ctx.upload('bucket', 'key', 'v1', 'x'.repeat(256 * 1024))
    ctx.backend.etagAlgorithm = 'md5'
    const controller = new AbortController()
    const createReadStream = fs.createReadStream.bind(fs)
    let hashingStream: fs.ReadStream | undefined
    let closed: Promise<void> | undefined
    vi.spyOn(fs, 'createReadStream').mockImplementationOnce((file, options) => {
      hashingStream = createReadStream(file, {
        ...(typeof options === 'string' ? { encoding: options } : options),
        highWaterMark: 1024,
      })
      closed = finished(hashingStream, { cleanup: true }).catch(() => {})
      hashingStream.once('data', () => controller.abort())
      return hashingStream
    })

    try {
      await expect(
        ctx.backend.headObject('bucket', 'key', 'v1', { signal: controller.signal })
      ).rejects.toMatchObject({ name: 'AbortError' })
      expect(hashingStream?.bytesRead).toBeGreaterThan(0)
      expect(hashingStream?.destroyed).toBe(true)
    } finally {
      hashingStream?.destroy()
      await closed
    }
  })

  it('removes the abort listener after a successful HEAD', async () => {
    await ctx.upload('bucket', 'key', 'v1', 'content')
    ctx.backend.etagAlgorithm = 'mtime'
    const controller = new AbortController()

    await expect(
      ctx.backend.headObject('bucket', 'key', 'v1', { signal: controller.signal })
    ).resolves.toMatchObject({ size: 7 })
    expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0)
  })

  it.each([
    ['before the call', undefined],
    ['while stat is pending', 'stat'],
    ['while metadata read is pending', 'getFileMetadata'],
  ] as const)('aborts the mtime etag path when aborted %s', async (_name, stalledStep) => {
    await ctx.upload('bucket', 'key', 'v1', 'content')
    type Steps = Record<string, (...args: unknown[]) => unknown>
    ctx.backend.etagAlgorithm = 'mtime'
    const backend = ctx.backend as unknown as Steps
    const controller = new AbortController()
    let release = () => {}
    const stall = new Promise<void>((resolve) => {
      release = resolve
    })
    const stallOn = (target: Steps, step: string) => {
      const original = target[step].bind(target)
      return vi.spyOn(target, step).mockImplementation(async (...args: unknown[]) => {
        if (step === stalledStep) await stall
        return original(...args)
      })
    }
    const statSpy = stallOn(fsp as unknown as Steps, 'stat')
    const metadataSpy = stallOn(backend, 'getFileMetadata')
    if (!stalledStep) controller.abort()

    try {
      const result = ctx.backend.headObject('bucket', 'key', 'v1', { signal: controller.signal })
      if (stalledStep) {
        await vi.waitFor(() =>
          expect(stalledStep === 'stat' ? statSpy : metadataSpy).toHaveBeenCalled()
        )
        controller.abort()
      }
      await expect(result).rejects.toMatchObject({ name: 'AbortError' })
      if (!stalledStep) expect(statSpy).not.toHaveBeenCalled()
    } finally {
      release()
      statSpy.mockRestore()
      metadataSpy.mockRestore()
    }
  })
})

describe('FileBackend conditional reads', () => {
  const ctx = useFileBackend()
  const bucket = 'conditional-bucket'
  const key = 'conditional.txt'
  const version = 'v1'
  // A realistic mtime with a sub-second component
  const mtime = new Date('2026-01-01T00:00:00.700Z')
  const lastModifiedHeader = mtime.toUTCString()

  beforeEach(async () => {
    await ctx.upload(bucket, key, version, 'body')
    const filePath = ctx.objectPath(bucket, key, version)
    await fsp.utimes(filePath, mtime, mtime)
  })

  async function statusFor(headers: BrowserCacheHeaders) {
    const response = await ctx.backend.getObject(bucket, key, version, headers)
    if (response.body instanceof Readable) {
      await text(response.body)
    }
    return response.httpStatusCode
  }

  it('returns 304 when if-modified-since echoes the Last-Modified header', async () => {
    const head = await ctx.backend.headObject(bucket, key, version)
    expect(head.lastModified?.toUTCString()).toBe(lastModifiedHeader)

    await expect(statusFor({ ifModifiedSince: lastModifiedHeader })).resolves.toBe(304)
  })

  it('returns 304 when if-modified-since is later than the last modification', async () => {
    await expect(
      statusFor({ ifModifiedSince: new Date(mtime.getTime() + 60_000).toUTCString() })
    ).resolves.toBe(304)
  })

  it('returns 200 when the object changed after if-modified-since', async () => {
    await expect(
      statusFor({ ifModifiedSince: new Date(mtime.getTime() - 1_000).toUTCString() })
    ).resolves.toBe(200)
  })

  it('returns 304 when if-none-match matches the etag', async () => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(statusFor({ ifNoneMatch: head.eTag })).resolves.toBe(304)
  })

  it('retains the content encoding in not-modified metadata', async () => {
    const attribute =
      process.platform === 'darwin'
        ? 'com.apple.metadata.supabase.content-encoding'
        : 'user.supabase.content-encoding'
    mockXattrs({ [attribute]: 'gzip' })
    const head = await ctx.backend.headObject(bucket, key, version)
    const response = await ctx.backend.getObject(bucket, key, version, { ifNoneMatch: head.eTag })

    expect(response.httpStatusCode).toBe(304)
    expect(response.metadata.contentEncoding).toBe('gzip')
    expect(response.body).toBeUndefined()
  })

  it.each([
    ['a weak tag', (eTag: string) => `W/${eTag}`],
    ['a tag list', (eTag: string) => `"stale-etag", ${eTag}`],
    ['a wildcard', () => '*'],
    ['an unquoted tag', (eTag: string) => eTag.replace(/"/g, '')],
  ])('returns 304 when if-none-match is %s matching the etag', async (_name, toHeader) => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(statusFor({ ifNoneMatch: toHeader(head.eTag) })).resolves.toBe(304)
  })

  it('returns 200 when no tag in an if-none-match list matches', async () => {
    await expect(statusFor({ ifNoneMatch: '"stale-etag", W/"other-etag"' })).resolves.toBe(200)
  })

  it('returns 200 when a quoted if-none-match tag contains commas and a wildcard', async () => {
    await expect(statusFor({ ifNoneMatch: '"stale,*,etag"' })).resolves.toBe(200)
  })

  it('returns 200 when if-none-match contains a wildcard inside a list', async () => {
    await expect(statusFor({ ifNoneMatch: '*, "stale-etag"' })).resolves.toBe(200)
  })

  it('ignores if-modified-since when if-none-match is present and does not match', async () => {
    await expect(
      statusFor({ ifNoneMatch: '"stale-etag"', ifModifiedSince: lastModifiedHeader })
    ).resolves.toBe(200)
    await expect(
      statusFor({
        ifNoneMatch: '"stale-etag"',
        ifModifiedSince: new Date(mtime.getTime() + 60_000).toUTCString(),
      })
    ).resolves.toBe(200)
  })

  it('ignores an invalid if-modified-since date', async () => {
    await expect(statusFor({ ifModifiedSince: 'not a date' })).resolves.toBe(200)
  })

  it.each([lastModifiedHeader, new Date(mtime.getTime() + 60_000).toUTCString()])(
    'ignores if-modified-since %s when if-none-match is empty',
    async (ifModifiedSince) => {
      await expect(statusFor({ ifNoneMatch: '', ifModifiedSince })).resolves.toBe(200)
    }
  )

  it('returns 200 when if-match matches the etag', async () => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(statusFor({ ifMatch: head.eTag })).resolves.toBe(200)
  })

  it.each([
    ['a stale weak tag', (_eTag: string) => 'W/"stale-etag"'],
    ['a matching weak tag', (eTag: string) => `W/${eTag}`],
    ['a matching weak tag in a list', (eTag: string) => `"stale-etag", W/${eTag}`],
    ['a wildcard in a list', () => '*, "stale-etag"'],
    ['a quoted wildcard', () => '"stale,*,etag"'],
  ])('rejects if-match with %s before range and cache checks', async (_name, toHeader) => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(
      statusFor({ ifMatch: toHeader(head.eTag), range: 'bytes=0-1' })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })
    await expect(
      statusFor({ ifMatch: toHeader(head.eTag), ifNoneMatch: head.eTag })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })
  })

  it.each([
    ['a wildcard', () => '*'],
    ['a match in a list', (eTag: string) => `W/"stale-etag", ${eTag}`],
    ['an unquoted tag', (eTag: string) => eTag.slice(1, -1)],
  ])('allows a range when if-match has %s', async (_name, toHeader) => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(statusFor({ ifMatch: toHeader(head.eTag), range: 'bytes=0-1' })).resolves.toBe(206)
  })

  it('rejects with 412 when if-match does not match the etag', async () => {
    await expect(statusFor({ ifMatch: '"stale-etag"' })).rejects.toMatchObject({
      httpStatusCode: 412,
      code: 'PreconditionFailed',
      message: 'PreconditionFailed',
    })
  })

  it('rejects an empty if-match even when if-unmodified-since passes', async () => {
    await expect(
      statusFor({ ifMatch: '', ifUnmodifiedSince: lastModifiedHeader })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })
  })

  it('rejects a matching weak if-match even when if-unmodified-since passes', async () => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(
      statusFor({ ifMatch: `W/${head.eTag}`, ifUnmodifiedSince: lastModifiedHeader })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })
  })

  it('returns 200 when the object was not modified after if-unmodified-since', async () => {
    await expect(statusFor({ ifUnmodifiedSince: lastModifiedHeader })).resolves.toBe(200)
  })

  it('rejects with 412 when the object changed after if-unmodified-since', async () => {
    await expect(
      statusFor({ ifUnmodifiedSince: new Date(mtime.getTime() - 1_000).toUTCString() })
    ).rejects.toMatchObject({ httpStatusCode: 412, code: 'PreconditionFailed' })
  })

  it('ignores an invalid if-unmodified-since date', async () => {
    await expect(statusFor({ ifUnmodifiedSince: 'not a date' })).resolves.toBe(200)
  })

  it('ignores if-unmodified-since when if-match matches', async () => {
    const head = await ctx.backend.headObject(bucket, key, version)
    await expect(
      statusFor({
        ifMatch: head.eTag,
        ifUnmodifiedSince: new Date(mtime.getTime() - 1_000).toUTCString(),
      })
    ).resolves.toBe(200)
  })
})

describe('FileBackend part reads', () => {
  const ctx = useFileBackend()

  it('returns the whole file for part 1', async () => {
    await ctx.upload('bucket', 'key', 'v1', 'content')
    const wholeFile = { contentLength: 7, contentRange: 'bytes 0-6/7', httpStatusCode: 206 }

    const response = await ctx.backend.getObject('bucket', 'key', 'v1', { partNumber: 1 })
    expect(response.httpStatusCode).toBe(206)
    expect(response.metadata).toMatchObject(wholeFile)
    expect(await text(response.body as Readable)).toBe('content')

    const head = await ctx.backend.headObject('bucket', 'key', 'v1', { partNumber: 1 })
    expect(head).toMatchObject(wholeFile)
  })

  it('returns an empty file for part 1, without a range', async () => {
    await ctx.upload('bucket', 'empty', 'v1', '')

    const response = await ctx.backend.getObject('bucket', 'empty', 'v1', { partNumber: 1 })
    expect(response.httpStatusCode).toBe(200)
    expect(response.metadata.contentRange).toBeUndefined()
    expect(await text(response.body as Readable)).toBe('')

    const head = await ctx.backend.headObject('bucket', 'empty', 'v1', { partNumber: 1 })
    expect(head.httpStatusCode).toBe(200)
    expect(head.contentRange).toBeUndefined()
  })

  it('rejects other parts, since part sizes are not stored', async () => {
    await ctx.upload('bucket', 'key', 'v1', 'content')
    const notImplemented = { code: ErrorCode.NotImplemented, httpStatusCode: 501 }

    await expect(
      ctx.backend.getObject('bucket', 'key', 'v1', { partNumber: 2 })
    ).rejects.toMatchObject(notImplemented)
    await expect(
      ctx.backend.headObject('bucket', 'key', 'v1', { partNumber: 2 })
    ).rejects.toMatchObject(notImplemented)
  })
})

describe('FileBackend range reads', () => {
  const ctx = useFileBackend()
  const bucket = 'range-bucket'
  const key = 'range.txt'
  const version = 'v1'
  const payload = '0123456789'

  beforeEach(async () => {
    await ctx.upload(bucket, key, version, payload)
  })

  it.each([
    ['bytes=2-5', '2345', 'bytes 2-5/10'],
    ['Bytes=2-5', '2345', 'bytes 2-5/10'],
    ['bytes=7-', '789', 'bytes 7-9/10'],
    ['BYTES=7-', '789', 'bytes 7-9/10'],
    ['bytes=-5', '56789', 'bytes 5-9/10'],
    ['bYtEs=-5', '56789', 'bytes 5-9/10'],
    ['bytes=8-99', '89', 'bytes 8-9/10'],
    ['bytes=0-9223372036854775807', '0123456789', 'bytes 0-9/10'],
    ['bytes=-9223372036854775807', '0123456789', 'bytes 0-9/10'],
  ])('returns expected bytes and metadata for %s', async (range, expected, contentRange) => {
    const result = await ctx.backend.getObject(bucket, key, version, { range })

    await expect(text(result.body as NodeJS.ReadableStream)).resolves.toBe(expected)
    expect(result.httpStatusCode).toBe(206)
    expect(result.metadata).toMatchObject({
      contentRange,
      contentLength: expected.length,
      size: expected.length,
    })
  })

  it.each(['bytes=-0', 'bytes=10-12', 'bytes=8-4', 'bytes=-', 'bytes=a-b', 'items=0-1'])(
    'rejects invalid byte range %s',
    async (range) => {
      await expect(ctx.backend.getObject(bucket, key, version, { range })).rejects.toMatchObject({
        code: ErrorCode.InvalidRange,
        error: 'invalid_range',
        httpStatusCode: 416,
        userStatusCode: 416,
        message: 'invalid range provided',
      })
    }
  )

  it.each([
    'Bytes=0-1',
    'items=0-5',
    'bytes=0-1,4-5',
    'bytes=5-1',
    'bytes=-',
    'bytes=0-9223372036854775808',
  ])('ignores S3-invalid range %s when rangeMode is s3', async (range) => {
    const result = await ctx.backend.getObject(bucket, key, version, { range, rangeMode: 's3' })

    await expect(text(result.body as NodeJS.ReadableStream)).resolves.toBe(payload)
    expect(result.httpStatusCode).toBe(200)
    expect(result.metadata).toMatchObject({
      contentLength: payload.length,
      size: payload.length,
    })
    expect(result.metadata.contentRange).toBeUndefined()
  })

  it('uses authoritative file size for rangeMode s3 on 0-byte and non-empty files', async () => {
    const emptyKey = 'empty.txt'
    await ctx.upload(bucket, emptyKey, version, '')

    const emptySuffix = await ctx.backend.getObject(bucket, emptyKey, version, {
      range: 'bytes=-5',
      rangeMode: 's3',
    })
    await expect(text(emptySuffix.body as NodeJS.ReadableStream)).resolves.toBe('')
    expect(emptySuffix.httpStatusCode).toBe(200)
    expect(emptySuffix.metadata.contentLength).toBe(0)
    expect(emptySuffix.metadata.contentRange).toBeUndefined()

    await expect(
      ctx.backend.getObject(bucket, emptyKey, version, { range: 'bytes=-5' })
    ).rejects.toMatchObject({
      code: ErrorCode.InvalidRange,
      httpStatusCode: 416,
    })

    for (const range of ['bytes=0-1', 'bytes=-0']) {
      await expect(
        ctx.backend.getObject(bucket, emptyKey, version, { range, rangeMode: 's3' })
      ).rejects.toMatchObject({
        code: ErrorCode.InvalidRange,
        httpStatusCode: 416,
      })
    }

    const nonEmptySuffix = await ctx.backend.getObject(bucket, key, version, {
      range: 'bytes=-3',
      rangeMode: 's3',
    })
    await expect(text(nonEmptySuffix.body as NodeJS.ReadableStream)).resolves.toBe('789')
    expect(nonEmptySuffix.httpStatusCode).toBe(206)
    expect(nonEmptySuffix.metadata.contentRange).toBe('bytes 7-9/10')
  })
})

describe('FileBackend copy source preconditions', () => {
  const ctx = useFileBackend()
  let sourceETag: string
  let sourceLastModified: Date
  const sourceMtime = new Date('2026-01-01T00:00:00.700Z')

  const filePath = (key: string) => ctx.objectPath('bucket', key, 'v1')

  const copy = (conditions: Parameters<FileBackend['copyObject']>[6]) =>
    ctx.backend.copyObject(
      'bucket',
      'source.txt',
      'v1',
      'destination.txt',
      'v1',
      undefined,
      conditions
    )

  beforeEach(async () => {
    await ctx.upload('bucket', 'source.txt', 'v1', 'source-body')
    await fsp.utimes(filePath('source.txt'), sourceMtime, sourceMtime)
    const source = await ctx.backend.headObject('bucket', 'source.txt', 'v1')
    sourceETag = source.eTag
    sourceLastModified = source.lastModified as Date
  })

  async function expectPreconditionFailed(conditions: Parameters<typeof copy>[0]) {
    await expect(copy(conditions)).rejects.toMatchObject({
      httpStatusCode: 412,
      code: 'PreconditionFailed',
      message: 'PreconditionFailed',
    })
    await expect(fsp.stat(filePath('destination.txt'))).rejects.toMatchObject({ code: 'ENOENT' })
  }

  async function expectCopied(conditions: Parameters<typeof copy>[0]) {
    await expect(copy(conditions)).resolves.toMatchObject({ httpStatusCode: 200 })
    expect(await fsp.readFile(filePath('destination.txt'), 'utf8')).toBe('source-body')
  }

  it('rejects the copy when if-match does not match the source etag', async () => {
    await expectPreconditionFailed({ ifMatch: '"not-the-source-etag"' })
  })

  it('copies when if-match matches the source etag', async () => {
    await expectCopied({ ifMatch: sourceETag })
  })

  it('rejects the copy when if-none-match matches the source etag', async () => {
    await expectPreconditionFailed({ ifNoneMatch: sourceETag })
  })

  it('rejects the copy when the source was modified after if-unmodified-since', async () => {
    await expectPreconditionFailed({
      ifUnmodifiedSince: new Date(sourceLastModified.getTime() - 60_000),
    })
  })

  it('copies when the source was not modified after if-unmodified-since', async () => {
    await expectCopied({
      ifUnmodifiedSince: new Date(sourceLastModified.getTime() + 60_000),
    })
  })

  it('rejects the copy when the source was not modified after if-modified-since', async () => {
    await expectPreconditionFailed({
      ifModifiedSince: new Date(sourceLastModified.getTime() + 60_000),
    })
  })

  it('copies when the source was modified after if-modified-since', async () => {
    await expectCopied({
      ifModifiedSince: new Date(sourceLastModified.getTime() - 60_000),
    })
  })

  it('copies when if-match is true even if if-unmodified-since is false', async () => {
    await expectCopied({
      ifMatch: sourceETag,
      ifUnmodifiedSince: new Date(sourceLastModified.getTime() - 60_000),
    })
  })

  it('rejects the copy when if-none-match is false even if if-modified-since is true', async () => {
    await expectPreconditionFailed({
      ifNoneMatch: sourceETag,
      ifModifiedSince: new Date(sourceLastModified.getTime() - 60_000),
    })
  })

  it('rejects the copy when both if-match and if-none-match match the source', async () => {
    await expectPreconditionFailed({ ifMatch: sourceETag, ifNoneMatch: sourceETag })
  })

  it.each([
    { name: 'absent', conditions: undefined },
    { name: 'empty', conditions: {} },
    {
      name: 'all undefined',
      conditions: {
        ifMatch: undefined,
        ifNoneMatch: undefined,
        ifModifiedSince: undefined,
        ifUnmodifiedSince: undefined,
      },
    },
    {
      name: 'date-only',
      conditions: {
        ifModifiedSince: new Date('2025-01-01T00:00:00.000Z'),
        ifUnmodifiedSince: new Date('2027-01-01T00:00:00.000Z'),
      },
    },
    {
      name: 'wildcard-only',
      conditions: { ifMatch: '*' },
    },
  ])('does not hash the source when conditions are $name', async ({ conditions }) => {
    ctx.backend.etagAlgorithm = 'md5'
    const createReadStream = vi.spyOn(fs, 'createReadStream')
    const copyFile = vi.spyOn(fsp, 'copyFile')

    await expectCopied(conditions)
    expect(createReadStream).toHaveBeenCalledWith(copyFile.mock.calls[0][1], {
      signal: undefined,
    })
    expect(createReadStream.mock.calls.map(([file]) => file)).not.toContain(filePath('source.txt'))
  })

  it('ignores invalid precondition dates', async () => {
    await expectCopied({
      ifModifiedSince: new Date('invalid'),
      ifUnmodifiedSince: new Date('invalid'),
    })
  })

  it.each([
    { name: 'if-match', conditions: () => ({ ifMatch: '"not-the-source-etag"' }) },
    { name: 'if-none-match', conditions: () => ({ ifNoneMatch: sourceETag }) },
    {
      name: 'if-modified-since',
      conditions: () => ({ ifModifiedSince: new Date(sourceLastModified.getTime() + 60_000) }),
    },
    {
      name: 'if-unmodified-since',
      conditions: () => ({ ifUnmodifiedSince: new Date(sourceLastModified.getTime() - 60_000) }),
    },
  ])('preserves an existing destination when $name fails', async ({ conditions }) => {
    await ctx.upload(
      'bucket',
      'destination.txt',
      'v1',
      'original-destination-body',
      'application/json',
      'max-age=60'
    )
    const originalMetadata = await ctx.backend.headObject('bucket', 'destination.txt', 'v1')
    vi.mocked(xattr.setAttributeSync).mockClear()
    vi.mocked(xattr.removeAttributeSync).mockClear()

    await expect(copy(conditions())).rejects.toMatchObject({
      httpStatusCode: 412,
      message: 'PreconditionFailed',
    })

    expect(xattr.setAttributeSync).not.toHaveBeenCalled()
    expect(xattr.removeAttributeSync).not.toHaveBeenCalled()
    expect(await fsp.readFile(filePath('destination.txt'), 'utf8')).toBe(
      'original-destination-body'
    )
    await expect(ctx.backend.headObject('bucket', 'destination.txt', 'v1')).resolves.toEqual(
      originalMetadata
    )
  })

  it.each([
    ['a wildcard', () => '*'],
    ['an etag list', () => `"not-the-source-etag", ${sourceETag}`],
    ['an unquoted etag', () => sourceETag.replace(/"/g, '')],
  ])('copies when if-match is %s', async (_, ifMatch) => {
    await expectCopied({ ifMatch: ifMatch() })
  })

  it.each([
    ['a matching weak etag', () => `W/${sourceETag}`],
    ['a matching weak etag in a list', () => `"not-the-source-etag", W/${sourceETag}`],
  ])('rejects the copy when if-match is %s', async (_, ifMatch) => {
    await expectPreconditionFailed({ ifMatch: ifMatch() })
  })

  it.each([
    'W/"not-the-source-etag"',
    '"not-the-source-etag", "another-etag"',
    'not-the-source-etag',
    '*, "not-the-source-etag"',
    '"not-the,*,source-etag"',
  ])('rejects the copy when if-match %s does not match the source', async (ifMatch) => {
    await expectPreconditionFailed({ ifMatch })
  })

  it.each([
    ['a wildcard', () => '*'],
    ['a weak etag', () => `W/${sourceETag}`],
    ['an etag list', () => `"not-the-source-etag", ${sourceETag}`],
    ['an unquoted etag', () => sourceETag.replace(/"/g, '')],
  ])('rejects the copy when if-none-match is %s', async (_, ifNoneMatch) => {
    await expectPreconditionFailed({ ifNoneMatch: ifNoneMatch() })
  })

  it.each([
    'W/"not-the-source-etag"',
    '"not-the-source-etag", "another-etag"',
    'not-the-source-etag',
    '*, "not-the-source-etag"',
    '"not-the,*,source-etag"',
  ])('copies when if-none-match %s does not match the source', async (ifNoneMatch) => {
    await expectCopied({ ifNoneMatch })
  })

  it('copies when if-none-match does not match even if the source was not modified after if-modified-since', async () => {
    await expectCopied({
      ifNoneMatch: '"not-the-source-etag"',
      ifModifiedSince: new Date(sourceLastModified.getTime() + 60_000),
    })
  })

  it('rejects the copy when if-modified-since equals the last-modified second', async () => {
    await expectPreconditionFailed({ ifModifiedSince: new Date('2026-01-01T00:00:00.000Z') })
  })

  it('copies when if-unmodified-since equals the last-modified second', async () => {
    await expectCopied({ ifUnmodifiedSince: new Date('2026-01-01T00:00:00.000Z') })
  })

  it('rejects the copy when if-match is empty', async () => {
    await expectPreconditionFailed({ ifMatch: '' })
  })

  it('copies when if-none-match is empty even if the source was not modified after if-modified-since', async () => {
    await expectCopied({
      ifNoneMatch: '',
      ifModifiedSince: new Date(sourceLastModified.getTime() + 60_000),
    })
  })

  describe('uploadPartCopy', () => {
    const source = 'source.txt'
    const dest = 'dest.txt'
    let uploadId: string
    let partPath: string

    beforeEach(async () => {
      const id = await ctx.backend.createMultiPartUpload(
        'bucket',
        dest,
        'v1',
        'text/plain',
        'no-cache'
      )
      if (!id) throw new Error('Missing upload ID')
      uploadId = id
      partPath = path.join(
        ctx.tmpDir,
        'multiparts',
        id,
        'bucket',
        withOptionalVersion(dest, 'v1'),
        'part-1'
      )
    })

    const copyPart = (
      conditions?: Parameters<typeof copy>[0],
      range?: { fromByte: number; toByte: number }
    ) =>
      ctx.backend.uploadPartCopy('bucket', dest, 'v1', uploadId, 1, source, 'v1', range, conditions)

    it('never writes or replaces a part when the source ETag mismatches', async () => {
      const mismatch = { ifMatch: '"stale"' }
      const failed = { code: ErrorCode.PreconditionFailed, httpStatusCode: 412 }
      await expect(copyPart(mismatch)).rejects.toMatchObject(failed)
      await expect(fsp.stat(partPath)).rejects.toMatchObject({ code: 'ENOENT' })

      await copyPart({ ifMatch: sourceETag }, { fromByte: 0, toByte: 5 })
      await expect(copyPart(mismatch)).rejects.toMatchObject(failed)
      await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('source')
    })

    it('copies a zero-byte source without conditions', async () => {
      await fsp.truncate(filePath(source))
      await expect(copyPart()).resolves.toMatchObject({ eTag: expect.any(String) })
      await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('')
    })

    async function spyOnSourceReads() {
      ctx.backend.etagAlgorithm = 'md5'
      const handle = await fsp.open(filePath(source), 'r')
      const read = vi.spyOn(handle, 'createReadStream')
      vi.spyOn(fsp, 'open').mockResolvedValueOnce(handle)
      return read
    }

    it('reads only the requested range for wildcard conditions', async () => {
      const read = await spyOnSourceReads()
      await copyPart({ ifMatch: ' * ' }, { fromByte: 0, toByte: 0 })
      expect(read).toHaveBeenCalledExactlyOnceWith({ start: 0, end: 0, autoClose: false })
      await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('s')
    })

    it('rejects if-none-match wildcard without reading the source', async () => {
      const read = await spyOnSourceReads()
      await expect(copyPart({ ifNoneMatch: '*' })).rejects.toMatchObject({ httpStatusCode: 412 })
      expect(read).not.toHaveBeenCalled()
    })

    it('rejects a directory as a missing source at both checks', async () => {
      await fsp.unlink(filePath(source))
      await fsp.mkdir(filePath(source))
      await expect(
        ctx.backend.checkCopySourcePreconditions('bucket', source, 'v1', { ifMatch: '*' })
      ).rejects.toMatchObject({ code: 'ENOENT' })
      await expect(copyPart()).rejects.toMatchObject({ code: 'ENOENT' })
    })

    it('reports an aborted destination as NoSuchUpload', async () => {
      await ctx.backend.abortMultipartUpload('bucket', dest, uploadId, 'v1')
      await expect(copyPart()).rejects.toMatchObject({
        code: ErrorCode.NoSuchUpload,
        httpStatusCode: 404,
      })
    })

    it('validates and reads the open file even if the source path is replaced', async () => {
      const open = fsp.open.bind(fsp)
      vi.spyOn(fsp, 'open').mockImplementationOnce(async (file, flags) => {
        const handle = await open(file, flags)
        await ctx.upload('bucket', source, 'v1', 'replaced-body')
        return handle
      })

      await expect(copyPart({ ifMatch: sourceETag })).resolves.toMatchObject({
        eTag: expect.any(String),
      })
      await expect(fsp.readFile(partPath, 'utf8')).resolves.toBe('source-body')
      await expect(fsp.readFile(filePath(source), 'utf8')).resolves.toBe('replaced-body')
    })
  })
})

describe('FileBackend.abortMultipartUpload', () => {
  const ctx = useFileBackend('storage-file-abort-multipart-')
  const key = 'object.txt'

  async function createUpload() {
    const uploadId = await ctx.backend.createMultiPartUpload(
      'bucket',
      key,
      'v1',
      'text/plain',
      'no-cache'
    )
    if (!uploadId) throw new Error('Expected a multipart upload ID')
    return { uploadId, uploadDir: path.join(ctx.tmpDir, 'multiparts', uploadId) }
  }

  it('removes only the requested upload when two uploads target the same object', async () => {
    const first = await createUpload()
    const second = await createUpload()
    await ctx.backend.uploadPart('bucket', key, 'v1', second.uploadId, 1, Readable.from('data'))

    await ctx.backend.abortMultipartUpload('bucket', key, first.uploadId, 'v1')

    const root = path.join(ctx.tmpDir, 'multiparts')
    await expect(fsp.readdir(root)).resolves.toEqual([second.uploadId])
    const part = path.join(second.uploadDir, 'bucket', withOptionalVersion(key, 'v1'), 'part-1')
    await expect(fsp.readFile(part, 'utf8')).resolves.toBe('data')
  })

  it('leaves the multipart folder untouched when the caller signal is already aborted', async () => {
    const { uploadId, uploadDir } = await createUpload()
    const rmSpy = vi.spyOn(fsp, 'rm')
    const reason = new Error('cancelled')

    const pending = ctx.backend.abortMultipartUpload('bucket', key, uploadId, 'v1', {
      signal: AbortSignal.abort(reason),
    })
    await expect(pending).rejects.toMatchObject({
      code: ErrorCode.Aborted,
      message: 'Multipart abort cancelled',
    })
    await expect(pending).rejects.toSatisfy((error) => error.getOriginalError() === reason)

    expect(rmSpy).not.toHaveBeenCalled()
    await expect(fsp.stat(uploadDir)).resolves.toBeDefined()
  })

  it.each(
    ['', '.', '..', '../bucket', '../../escape', 'nested/upload', 'nested\\upload'].flatMap(
      (badUploadId) => [
        { badUploadId, aborted: false },
        { badUploadId, aborted: true },
      ]
    )
  )(
    'confines abortMultipartUpload to a single path segment under multiparts/ (rejecting $badUploadId, aborted=$aborted)',
    async ({ badUploadId, aborted }) => {
      const siblingBucket = path.join(ctx.tmpDir, 'bucket')
      await fsp.mkdir(siblingBucket, { recursive: true })
      await fsp.writeFile(path.join(siblingBucket, 'keep.txt'), 'data')
      const rm = vi.spyOn(fsp, 'rm')
      const controller = new AbortController()
      if (aborted) controller.abort()

      await expect(
        ctx.backend.abortMultipartUpload('bucket', key, badUploadId, 'v1', {
          signal: controller.signal,
        })
      ).rejects.toMatchObject({
        code: ErrorCode.InvalidKey,
      })

      expect(rm).not.toHaveBeenCalled()
      await expect(fsp.readFile(path.join(siblingBucket, 'keep.txt'), 'utf8')).resolves.toBe('data')
    }
  )

  it('removes the multipart folder and skips parent cleanup if aborted after removal', async () => {
    const { uploadId, uploadDir } = await createUpload()
    const controller = new AbortController()
    const realRm = fsp.rm
    vi.spyOn(fsp, 'rm').mockImplementationOnce(async (target, options) => {
      await realRm(target, options)
      controller.abort()
    })
    const rmdirSpy = vi.spyOn(fsp, 'rmdir')

    await ctx.backend.abortMultipartUpload('bucket', key, uploadId, 'v1', {
      signal: controller.signal,
    })

    await expect(fsp.stat(uploadDir)).rejects.toMatchObject({ code: 'ENOENT' })
    expect(rmdirSpy).not.toHaveBeenCalled()
  })

  it('succeeds when the multipart upload directory is already absent', async () => {
    const controller = new AbortController()

    await expect(
      ctx.backend.abortMultipartUpload('bucket', key, 'missing-upload', 'v1', {
        signal: controller.signal,
      })
    ).resolves.toBeUndefined()
  })
})
