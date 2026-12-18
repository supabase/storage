import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdtemp } from 'node:fs/promises'
import * as http from 'node:http'
import { request as httpRequest, type IncomingMessage } from 'node:http'
import { connect } from 'node:net'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { text } from 'node:stream/consumers'
import { setTimeout as sleep } from 'node:timers/promises'

import {
  CompleteMultipartUploadCommand,
  CreateBucketCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListMultipartUploadsCommand,
  PutObjectCommand,
  S3,
  S3Client,
  UploadPartCommand,
} from '@aws-sdk/client-s3'
import { signJWT } from '@internal/auth'
import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { pathExists, removePath } from '@internal/fs'
import { logger } from '@internal/monitoring'
import { Server as TusServer } from '@tus/server'
import { randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import fs from 'fs'
import * as tus from 'tus-js-client'
import { DetailedError } from 'tus-js-client'
import { getConfig } from '../config'
import type { StorageBackendAdapter } from '../storage/backend'
import type { StoragePgDB as StoragePgDBType } from '../storage/database/pg'
import type { TenantLocation as TenantLocationType } from '../storage/locator'
import type { Storage as StorageType } from '../storage/storage'
import { checkBucketExists } from './utils/storage'

const uploadFinishGate = {
  current: null as null | {
    reached: () => void
    release: Promise<void>
    finished: () => void
    closed?: Promise<void>
  },
}

const gatedLifecycle = async (
  importOriginal: () => Promise<typeof import('../http/routes/tus/lifecycle')>
) => {
  const mod = await importOriginal()
  return {
    ...mod,
    onUploadFinish: async (...args: Parameters<typeof mod.onUploadFinish>) => {
      const gate = uploadFinishGate.current
      if (!gate) return mod.onUploadFinish(...args)
      uploadFinishGate.current = null
      const res = args[0].runtime?.node?.res
      gate.closed = res?.closed
        ? Promise.resolve()
        : new Promise<void>((resolve) => res?.once('close', () => resolve()))
      gate.reached()
      await gate.release
      try {
        return await mod.onUploadFinish(...args)
      } finally {
        gate.finished()
      }
    },
  }
}

const assetPath = path.resolve(__dirname, 'assets', 'sadcat.jpg')
const assetSize = fs.statSync(assetPath).size
const openAssetStream = () => fs.createReadStream(assetPath)

function resumeTusUpload(uploadUrl: string, headers: Record<string, string>) {
  return new Promise<tus.HttpResponse>((resolve, reject) => {
    new tus.Upload(openAssetStream(), {
      uploadUrl,
      headers,
      onShouldRetry: () => false,
      onError: reject,
      onSuccess: ({ lastResponse }) => resolve(lastResponse),
    }).start()
  })
}

type TusTestConfig = {
  serviceKeyAsync: Promise<string>
  storageS3Bucket: string
  storageFilePath?: string
  storageBackendType: 'file' | 's3'
  tenantId: string
  tusPath: string
}

type TusTestContext = {
  Storage: typeof StorageType
  StoragePgDB: typeof StoragePgDBType
  TenantLocation: typeof TenantLocationType
  backend: StorageBackendAdapter
  baseUrl: string
  config: TusTestConfig
  fileBackendPath?: string
  server: FastifyInstance
  withOptionalVersion: (key: string, version?: string) => string
}

function expectedAssetEtag(backendType: TusTestConfig['storageBackendType']) {
  return backendType === 's3'
    ? '"53e1323c929d57b09b95fbe6d531865c-1"'
    : '"740f5c4bb4f6f2f73c1a301fa455c747"'
}

function encodeTusMetadata(metadata: Record<string, string>): string {
  return Object.entries(metadata)
    .map(([key, value]) => `${key} ${Buffer.from(value).toString('base64')}`)
    .join(',')
}

async function postRawTusUpload(
  baseUrl: string,
  target: string,
  metadata: Record<string, string>,
  signature?: string
) {
  const { hostname, port } = new URL(baseUrl)
  const request = httpRequest({
    hostname,
    port,
    method: 'POST',
    path: target,
    headers: {
      'tus-resumable': '1.0.0',
      'upload-length': '1',
      'content-type': 'application/offset+octet-stream',
      'upload-metadata': encodeTusMetadata(metadata),
      ...(signature ? { 'x-signature': signature } : {}),
    },
  }).end('x')
  const [response]: IncomingMessage[] = await once(request, 'response')
  return {
    status: response.statusCode,
    body: await text(response),
    location: response.headers.location,
  }
}

function decodeTusUploadId(location: string): string {
  const encodedUploadId = location.split('/').pop()

  if (!encodedUploadId) {
    throw new Error('TUS upload location is missing an encoded upload id')
  }

  return Buffer.from(encodedUploadId, 'base64url').toString('utf8')
}

function getTusDatastoreUploadId(
  config: Pick<TusTestConfig, 'tenantId'>,
  location: string
): string {
  return `${config.tenantId}/${decodeTusUploadId(location)}`
}

function getTusUploadPath(context: TusTestContext, location: string): string {
  if (!context.fileBackendPath) {
    throw new Error('getTusUploadPath is only valid for the file backend')
  }

  const relativeUploadId = decodeTusUploadId(location)
  return path.join(
    context.fileBackendPath,
    context.config.storageS3Bucket,
    context.config.tenantId,
    relativeUploadId
  )
}

function getStoredObjectPath(
  context: TusTestContext,
  bucketId: string,
  objectName: string,
  version: string
): string {
  if (!context.fileBackendPath) {
    throw new Error('getStoredObjectPath is only valid for the file backend')
  }

  return path.join(
    context.fileBackendPath,
    context.config.storageS3Bucket,
    context.config.tenantId,
    context.withOptionalVersion(`${bucketId}/${objectName}`, version)
  )
}

async function createTusUpload(
  context: Pick<TusTestContext, 'baseUrl' | 'config'>,
  authorization: string,
  metadata: Record<string, string>,
  uploadLength = 5
) {
  return fetch(`${context.baseUrl}${context.config.tusPath}`, {
    method: 'POST',
    headers: {
      authorization,
      'tus-resumable': '1.0.0',
      'upload-length': String(uploadLength),
      'upload-metadata': encodeTusMetadata(metadata),
      'x-upsert': 'true',
    },
  })
}

async function deleteTusUpload(location: string, authorization: string) {
  return fetch(location, {
    method: 'DELETE',
    headers: {
      authorization,
      'tus-resumable': '1.0.0',
      'x-upsert': 'true',
    },
  })
}

function expectTusErrorResponse(error: unknown) {
  expect(error).toBeInstanceOf(DetailedError)

  const response = (error as DetailedError).originalResponse
  expect(response).not.toBeNull()
  if (!response) {
    throw error
  }

  return response
}

async function createTusTestContext(
  backendType: 'file' | 's3',
  options: { fileBackendPath?: string; tusBodyIdleTimeoutMs?: number } = {}
): Promise<TusTestContext> {
  vi.resetModules()
  vi.doMock('../http/routes/tus/lifecycle', gatedLifecycle)

  const configModule = await import('../config')
  configModule.setEnvPaths(['.env.test', '.env'])
  configModule.getConfig({ reload: true })

  const overrides: Partial<{
    storageBackendType: 'file' | 's3'
    storageFilePath: string
    tusBodyIdleTimeoutMs: number
    tusS3KeepIncompletePart: boolean
  }> = { storageBackendType: backendType, tusS3KeepIncompletePart: true }
  if (backendType === 'file') {
    overrides.storageFilePath = options.fileBackendPath
  }
  if (options.tusBodyIdleTimeoutMs !== undefined) {
    overrides.tusBodyIdleTimeoutMs = options.tusBodyIdleTimeoutMs
  }
  configModule.mergeConfig(overrides)

  // The module reset above dropped the sync queue vitest-setup installed; requests served by
  // this fresh graph need one of their own to emit lifecycle events.
  const [{ startSyncQueueForTesting }, { buildHandlers, storageQueues }] = await Promise.all([
    import('../internal/queue'),
    import('../storage/events'),
  ])
  await startSyncQueueForTesting({ queues: storageQueues, handlers: buildHandlers() })

  const [appModule, backendModule, storageModule, databaseModule, locatorModule] =
    await Promise.all([
      import('../app'),
      import('../storage/backend'),
      import('../storage/storage'),
      import('../storage/database'),
      import('../storage/locator'),
    ])

  const server = appModule.default({ loggerInstance: logger })
  const listener = await server.listen({ host: '127.0.0.1', port: 0 })
  const config = configModule.getConfig() as TusTestConfig
  const backend = backendModule.createStorageBackend(config.storageBackendType)

  if (backendType === 's3' && backend.client instanceof S3Client) {
    const bucketExists = await checkBucketExists(backend.client, config.storageS3Bucket)
    if (!bucketExists) {
      await backend.client.send(new CreateBucketCommand({ Bucket: config.storageS3Bucket }))
    }
  }

  return {
    Storage: storageModule.Storage,
    StoragePgDB: databaseModule.StoragePgDB,
    TenantLocation: locatorModule.TenantLocation,
    backend,
    baseUrl: listener,
    config,
    fileBackendPath: options.fileBackendPath,
    server,
    withOptionalVersion: backendModule.withOptionalVersion,
  }
}

describe.each([
  { name: 'S3 backend', backendType: 's3' as const },
  { name: 'File backend', backendType: 'file' as const },
])('TUS resumable — $name', ({ backendType }) => {
  let context: TusTestContext
  let fileBackendPath: string | undefined
  let db: StoragePgDBType
  let storage: StorageType
  let connection: Awaited<ReturnType<typeof getPostgresConnection>>
  let bucketName: string

  beforeAll(async () => {
    if (backendType === 'file') {
      fileBackendPath = await mkdtemp(path.join(tmpdir(), 'storage-tus-'))
    }
    context = await createTusTestContext(backendType, { fileBackendPath })
  })

  afterAll(async () => {
    await context?.server?.close()
    vi.resetModules()
    if (fileBackendPath) {
      await removePath(fileBackendPath)
    }
  })

  beforeEach(async () => {
    const superUser = await getServiceKeyUser(context.config.tenantId)
    connection = await getPostgresConnection({
      superUser,
      user: superUser,
      tenantId: context.config.tenantId,
      host: 'localhost',
      disableHostCheck: true,
    })

    db = new context.StoragePgDB(connection, {
      tenantId: context.config.tenantId,
      host: 'localhost',
    })

    bucketName = randomUUID()
    storage = new context.Storage(
      context.backend,
      db,
      new context.TenantLocation(context.config.storageS3Bucket)
    )
  })

  afterEach(async () => {
    vi.useRealTimers()
    connection?.dispose()
  })

  it('advertises TUS protocol headers on OPTIONS preflight', async () => {
    const response = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
      method: 'OPTIONS',
    })

    expect(response.status).toBe(204)
    expect(response.headers.get('tus-extension')).toEqual(expect.stringContaining('creation'))
    expect(response.headers.get('tus-max-size')).toMatch(/^\d+$/)
    expect(response.headers.get('tus-version')).toBe('1.0.0')
  })

  it('keeps completed HEAD resumable with INSERT-only SQL grants', async () => {
    const role = `tus_insert_${randomUUID().replaceAll('-', '')}`
    const policy = `${role}_insert`
    const objectName = 'insert-only.txt'
    let location: string | null = null

    await connection.query(`CREATE ROLE "${role}" NOLOGIN`)
    try {
      await storage.createBucket({ id: bucketName, name: bucketName })
      await connection.query(`GRANT USAGE ON SCHEMA storage TO "${role}"`)
      await connection.query(`GRANT INSERT ON storage.objects TO "${role}"`)
      await connection.query(`
        CREATE POLICY "${policy}" ON storage.objects FOR INSERT TO "${role}"
        WITH CHECK (bucket_id = '${bucketName}')
      `)
      const jwt = await signJWT({ sub: randomUUID(), role }, getConfig().jwtSecret, '1h')
      const headers = { authorization: `Bearer ${jwt}`, 'tus-resumable': '1.0.0' }
      const post = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
        method: 'POST',
        headers: {
          ...headers,
          'upload-length': '1',
          'upload-metadata': encodeTusMetadata({ bucketName, objectName }),
        },
      })
      expect(post.status).toBe(201)
      location = post.headers.get('location')
      if (!location) throw new Error('Missing TUS upload location')

      const partial = await fetch(location, { method: 'HEAD', headers })
      expect(partial.status).toBe(200)
      expect(partial.headers.has('Supabase-Object-Version-Id')).toBe(false)
      const patch = await fetch(location, {
        method: 'PATCH',
        body: 'x',
        headers: {
          ...headers,
          'upload-offset': '0',
          'content-type': 'application/offset+octet-stream',
        },
      })
      expect(patch.status).toBe(204)
      const row = await db.findObject(bucketName, objectName, 'id,version')
      expect(patch.headers.get('Supabase-Object-Id')).toBe(row.id)
      expect(patch.headers.get('Supabase-Object-Version-Id')).toBe(row.version)

      const resumed = await resumeTusUpload(location, headers)
      expect(resumed.getStatus()).toBe(200)
      expect(resumed.getHeader('Upload-Offset')).toBe('1')
      expect(resumed.getHeader('Supabase-Object-Id')).toBeUndefined()
      expect(resumed.getHeader('Supabase-Object-Version-Id')).toBeUndefined()
    } finally {
      await connection.query(`DROP POLICY IF EXISTS "${policy}" ON storage.objects`)
      await connection.query(`DROP OWNED BY "${role}"`)
      await connection.query(`DROP ROLE "${role}"`)
      await storage
        .from(bucketName)
        .deleteObject(objectName)
        .catch(() => undefined)
      if (backendType === 's3' && location) {
        await context.backend.deleteObject(
          context.config.storageS3Bucket,
          `${getTusDatastoreUploadId(context.config, location)}.info`,
          undefined
        )
      }
      await storage.deleteBucket(bucketName).catch(() => undefined)
    }
  })

  it('can upload an asset with the TUS protocol', async () => {
    const objectName = randomUUID() + '-cat.jpeg'

    const bucket = await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`

    let uploadUrl = ''
    const result = await new Promise<tus.HttpResponse>((resolve, reject) => {
      const upload = new tus.Upload(openAssetStream(), {
        endpoint: `${context.baseUrl}${context.config.tusPath}`,
        onShouldRetry: () => false,
        uploadDataDuringCreation: false,
        headers: {
          authorization,
          'x-upsert': 'true',
        },
        metadata: {
          bucketName,
          objectName,
          contentType: 'image/jpeg',
          cacheControl: '3600',
          metadata: JSON.stringify({
            test1: 'test1',
            test2: 'test2',
          }),
        },
        onError(error) {
          console.log('Failed because: ' + error)
          reject(error)
        },
        onSuccess: ({ lastResponse }) => {
          uploadUrl = upload.url ?? ''
          resolve(lastResponse)
        },
      })

      upload.start()
    })

    expect(result.getStatus()).toBe(204)

    const dbAsset = await storage.from(bucket.id).findObject(objectName, '*')
    expect(result.getHeader('Supabase-Object-Id')).toBe(dbAsset.id)
    expect(result.getHeader('Supabase-Object-Version-Id')).toBe(dbAsset.version)
    expect(result.getHeader('X-Supabase-Object-Id')).toBeUndefined()
    expect(result.getHeader('Access-Control-Expose-Headers')).toContain('Supabase-Object-Id')
    expect(result.getHeader('Access-Control-Expose-Headers')).toContain(
      'Supabase-Object-Version-Id'
    )

    const downloaded = await fetch(
      `${context.baseUrl}/object/${bucket.id}/${objectName}?versionId=${result.getHeader('Supabase-Object-Version-Id')}`,
      { headers: { authorization } }
    )
    expect(downloaded.status).toBe(200)
    expect(Buffer.from(await downloaded.arrayBuffer())).toEqual(fs.readFileSync(assetPath))

    const resumed = await resumeTusUpload(uploadUrl, { authorization })
    expect(resumed.getStatus()).toBe(200)
    expect(resumed.getHeader('Supabase-Object-Id')).toBe(dbAsset.id)
    expect(resumed.getHeader('Supabase-Object-Version-Id')).toBe(dbAsset.version)
    expect(resumed.getHeader('Access-Control-Expose-Headers')).toContain('Supabase-Object-Id')
    expect(resumed.getHeader('Access-Control-Expose-Headers')).toContain(
      'Supabase-Object-Version-Id'
    )

    const readerJwt = await signJWT(
      { sub: randomUUID(), role: 'authenticated' },
      getConfig().jwtSecret,
      '1h'
    )
    const hidden = await fetch(uploadUrl, {
      method: 'HEAD',
      headers: { authorization: `Bearer ${readerJwt}`, 'tus-resumable': '1.0.0' },
    })
    expect(hidden.status).toBe(200)
    expect(hidden.headers.has('Supabase-Object-Id')).toBe(false)
    expect(hidden.headers.has('Supabase-Object-Version-Id')).toBe(false)

    expect(dbAsset).toEqual({
      archived_at: null,
      bucket_id: bucket.id,
      created_at: expect.any(Date),
      id: expect.any(String),
      is_delete_marker: false,
      is_versioned: false,
      last_accessed_at: expect.any(Date),
      metadata: {
        cacheControl: 'max-age=3600',
        contentLength: assetSize,
        eTag: expectedAssetEtag(backendType),
        httpStatusCode: 200,
        lastModified: expect.any(String),
        mimetype: 'image/jpeg',
        size: assetSize,
      },
      user_metadata: {
        test1: 'test1',
        test2: 'test2',
      },
      name: objectName,
      owner: null,
      owner_id: null,
      path_tokens: [objectName],
      updated_at: expect.any(Date),
      version: expect.any(String),
    })

    if (backendType === 'file') {
      if (!dbAsset.version) {
        throw new Error('expected uploaded object version')
      }

      const storedObjectPath = getStoredObjectPath(context, bucket.id, objectName, dbAsset.version)
      expect(await pathExists(storedObjectPath)).toBe(true)
    }
  })

  it('can upload an asset with data during TUS creation', async () => {
    const objectName = randomUUID() + '-creation-cat.jpeg'
    const seenResponses: Array<{ method: string; status: number; uploadOffset?: string }> = []

    const bucket = await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`

    const result = await new Promise<tus.HttpResponse>((resolve, reject) => {
      const upload = new tus.Upload(openAssetStream(), {
        endpoint: `${context.baseUrl}${context.config.tusPath}`,
        onShouldRetry: () => false,
        uploadDataDuringCreation: true,
        headers: {
          authorization,
          'x-upsert': 'true',
        },
        metadata: {
          bucketName,
          objectName,
          contentType: 'image/jpeg',
          cacheControl: '3600',
          metadata: JSON.stringify({
            creation: 'with-data',
          }),
        },
        onAfterResponse(req, res) {
          seenResponses.push({
            method: req.getMethod(),
            status: res.getStatus(),
            uploadOffset: res.getHeader('Upload-Offset'),
          })
        },
        onError(error) {
          console.log('Failed because: ' + error)
          reject(error)
        },
        onSuccess: ({ lastResponse }) => {
          resolve(lastResponse)
        },
      })

      upload.start()
    })

    expect(result.getStatus()).toBe(201)
    expect(seenResponses).toEqual([
      {
        method: 'POST',
        status: 201,
        uploadOffset: String(assetSize),
      },
    ])

    const dbAsset = await storage.from(bucket.id).findObject(objectName, '*')
    expect(result.getHeader('Supabase-Object-Version-Id')).toBe(dbAsset.version)
    expect(dbAsset).toEqual({
      archived_at: null,
      bucket_id: bucket.id,
      created_at: expect.any(Date),
      id: expect.any(String),
      is_delete_marker: false,
      is_versioned: false,
      last_accessed_at: expect.any(Date),
      metadata: {
        cacheControl: 'max-age=3600',
        contentLength: assetSize,
        eTag: expectedAssetEtag(backendType),
        httpStatusCode: 200,
        lastModified: expect.any(String),
        mimetype: 'image/jpeg',
        size: assetSize,
      },
      user_metadata: {
        creation: 'with-data',
      },
      name: objectName,
      owner: null,
      owner_id: null,
      path_tokens: [objectName],
      updated_at: expect.any(Date),
      version: expect.any(String),
    })

    if (backendType === 'file') {
      if (!dbAsset.version) {
        throw new Error('expected uploaded object version')
      }

      const storedObjectPath = getStoredObjectPath(context, bucket.id, objectName, dbAsset.version)
      expect(await pathExists(storedObjectPath)).toBe(true)
    }
  })

  it('can resume an interrupted upload with the TUS protocol', async () => {
    const chunkSize = 8 * 1024
    const objectName = `${randomUUID()}-resume-cat.jpeg`

    const bucket = await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`
    let interruptedUploadUrl: string | null = null
    let interruptedBytesAccepted = 0

    await new Promise<void>((resolve, reject) => {
      let aborted = false

      const upload = new tus.Upload(openAssetStream(), {
        chunkSize,
        endpoint: `${context.baseUrl}${context.config.tusPath}`,
        onShouldRetry: () => false,
        uploadDataDuringCreation: false,
        headers: {
          authorization,
          'x-upsert': 'true',
        },
        metadata: {
          bucketName,
          objectName,
          contentType: 'image/jpeg',
          cacheControl: '3600',
          metadata: JSON.stringify({
            resume: 'true',
          }),
        },
        onUploadUrlAvailable: () => {
          interruptedUploadUrl = upload.url
        },
        onChunkComplete: (_chunkLength, bytesAccepted) => {
          interruptedUploadUrl = upload.url
          interruptedBytesAccepted = bytesAccepted

          if (aborted || bytesAccepted < chunkSize) {
            return
          }

          aborted = true
          upload.abort().then(resolve, reject)
        },
        onError(error) {
          reject(error)
        },
        onSuccess: () => {
          reject(new Error('upload should have been interrupted before completion'))
        },
      })

      upload.start()
    })

    expect(interruptedUploadUrl).toBeTruthy()
    expect(interruptedBytesAccepted).toBe(chunkSize)
    expect(interruptedBytesAccepted).toBeLessThan(assetSize)

    if (backendType === 's3') {
      const client = context.backend.client
      if (!(client instanceof S3Client)) {
        throw new Error('Expected S3 client for s3 backend')
      }

      const uploadId = getTusDatastoreUploadId(context.config, interruptedUploadUrl!)
      const metadataKey = `${uploadId}.info`

      const metadataObject = await client.send(
        new HeadObjectCommand({
          Bucket: context.config.storageS3Bucket,
          Key: metadataKey,
        })
      )

      expect(metadataObject.Metadata).toMatchObject({
        'tus-version': expect.any(String),
        'upload-id': expect.any(String),
      })

      const uploads = await client.send(
        new ListMultipartUploadsCommand({
          Bucket: context.config.storageS3Bucket,
          Prefix: uploadId,
        })
      )

      expect(uploads.Uploads?.find((upload) => upload.Key === uploadId)?.Key).toBe(uploadId)
    } else {
      const tusUploadPath = getTusUploadPath(context, interruptedUploadUrl!)
      expect(await pathExists(tusUploadPath)).toBe(true)
      expect(await pathExists(`${tusUploadPath}.json`)).toBe(true)
    }

    await new Promise<void>((resolve, reject) => {
      const upload = new tus.Upload(openAssetStream(), {
        chunkSize,
        uploadUrl: interruptedUploadUrl,
        onShouldRetry: () => false,
        headers: {
          authorization,
          'x-upsert': 'true',
        },
        onError(error) {
          reject(error)
        },
        onSuccess: () => {
          resolve()
        },
      })

      upload.start()
    })

    const dbAsset = await storage.from(bucket.id).findObject(objectName, '*')
    expect(dbAsset).toEqual({
      archived_at: null,
      bucket_id: bucket.id,
      created_at: expect.any(Date),
      id: expect.any(String),
      is_delete_marker: false,
      is_versioned: false,
      last_accessed_at: expect.any(Date),
      metadata: {
        cacheControl: 'max-age=3600',
        contentLength: assetSize,
        eTag: expectedAssetEtag(backendType),
        httpStatusCode: 200,
        lastModified: expect.any(String),
        mimetype: 'image/jpeg',
        size: assetSize,
      },
      user_metadata: {
        resume: 'true',
      },
      name: objectName,
      owner: null,
      owner_id: null,
      path_tokens: [objectName],
      updated_at: expect.any(Date),
      version: expect.any(String),
    })

    if (backendType === 'file') {
      if (!dbAsset.version) {
        throw new Error('expected uploaded object version')
      }

      const storedObjectPath = getStoredObjectPath(context, bucket.id, objectName, dbAsset.version)
      expect(await pathExists(storedObjectPath)).toBe(true)
    }
  })

  it('can delete an incomplete upload via TUS', async () => {
    const objectName = `${randomUUID()}-incomplete.txt`

    await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`
    const createResponse = await createTusUpload(context, authorization, {
      bucketName,
      objectName,
      contentType: 'text/plain',
      cacheControl: '3600',
    })

    expect(createResponse.status).toBe(201)

    const location = createResponse.headers.get('location')
    expect(location).toBeTruthy()

    if (backendType === 's3') {
      const client = context.backend.client
      if (!(client instanceof S3Client)) {
        throw new Error('Expected S3 client for s3 backend')
      }

      const uploadId = getTusDatastoreUploadId(context.config, location!)
      const metadataKey = `${uploadId}.info`

      const metadataObject = await client.send(
        new HeadObjectCommand({
          Bucket: context.config.storageS3Bucket,
          Key: metadataKey,
        })
      )

      expect(metadataObject.Metadata).toMatchObject({
        'tus-version': expect.any(String),
        'upload-id': expect.any(String),
      })

      const uploadsBeforeDelete = await client.send(
        new ListMultipartUploadsCommand({
          Bucket: context.config.storageS3Bucket,
          Prefix: uploadId,
        })
      )

      expect(uploadsBeforeDelete.Uploads?.find((upload) => upload.Key === uploadId)?.Key).toBe(
        uploadId
      )

      const deleteResponse = await deleteTusUpload(location!, authorization)

      expect(deleteResponse.status).toBe(204)

      await expect(
        client.send(
          new HeadObjectCommand({
            Bucket: context.config.storageS3Bucket,
            Key: metadataKey,
          })
        )
      ).rejects.toMatchObject({
        $metadata: {
          httpStatusCode: 404,
        },
      })

      const uploadsAfterDelete = await client.send(
        new ListMultipartUploadsCommand({
          Bucket: context.config.storageS3Bucket,
          Prefix: uploadId,
        })
      )

      expect(uploadsAfterDelete.Uploads?.find((upload) => upload.Key === uploadId)).toBeUndefined()
    } else {
      const tusUploadPath = getTusUploadPath(context, location!)
      expect(await pathExists(tusUploadPath)).toBe(true)
      expect(await pathExists(`${tusUploadPath}.json`)).toBe(true)

      const deleteResponse = await deleteTusUpload(location!, authorization)

      expect(deleteResponse.status).toBe(204)
      expect(await pathExists(tusUploadPath)).toBe(false)
      expect(await pathExists(`${tusUploadPath}.json`)).toBe(false)
    }
  })

  describe('TUS finalization failure', () => {
    const payload = Buffer.from('resumable payload that must be stored')

    const objectName = 'upload.txt'
    let authorization: string

    beforeEach(async () => {
      await storage.createBucket({ id: bucketName, name: bucketName })
      authorization = `Bearer ${await context.config.serviceKeyAsync}`
    })

    function failBackendHeadOnce() {
      return vi
        .spyOn(Object.getPrototypeOf(context.backend) as StorageBackendAdapter, 'headObject')
        .mockRejectedValueOnce(new Error('simulated backend HEAD failure'))
    }

    async function readStoredObject(version: string | null | undefined) {
      const object = await context.backend.getObject(
        context.config.storageS3Bucket,
        `${context.config.tenantId}/${bucketName}/${objectName}`,
        version
      )
      return Buffer.from(await new Response(object.body as ReadableStream).arrayBuffer())
    }

    async function expectStoredPayload() {
      const stored = await db.findObject(bucketName, objectName, 'id,version')
      expect(await readStoredObject(stored.version)).toEqual(payload)
      return stored
    }

    async function runTusUpload(
      options: { headers?: Record<string, string>; uploadUrl?: string; retryDelays?: number[] } = {}
    ) {
      const uploadUrls: string[] = []
      const headStatuses: number[] = []
      await new Promise<void>((resolve, reject) => {
        const upload = new tus.Upload(payload, {
          endpoint: `${context.baseUrl}${context.config.tusPath}`,
          headers: { authorization, ...options.headers },
          metadata: { bucketName, objectName, contentType: 'text/plain' },
          retryDelays: options.retryDelays ?? [0],
          ...(options.uploadUrl ? { uploadUrl: options.uploadUrl } : {}),
          onUploadUrlAvailable: () => {
            if (upload.url && !uploadUrls.includes(upload.url)) uploadUrls.push(upload.url)
          },
          onAfterResponse: (req, res) => {
            if (req.getMethod() === 'HEAD') headStatuses.push(res.getStatus())
          },
          onError: reject,
          onSuccess: () => resolve(),
        })
        upload.start()
      })
      const url = uploadUrls.at(-1)
      if (!url) {
        throw new Error('Missing TUS upload URL')
      }
      return { url, uploadUrls, headStatuses }
    }

    async function expectFirstUploadRemoved(firstUploadUrl: string) {
      expect((await uploadRequests(firstUploadUrl).head()).status).toBe(404)

      if (backendType === 's3') {
        const client = context.backend.client
        if (!(client instanceof S3Client)) {
          throw new Error('Expected S3 client for s3 backend')
        }

        const uploadId = getTusDatastoreUploadId(context.config, firstUploadUrl)
        for (const key of [uploadId, `${uploadId}.info`, `${uploadId}.part`]) {
          await expect(
            client.send(new HeadObjectCommand({ Bucket: context.config.storageS3Bucket, Key: key }))
          ).rejects.toMatchObject({ $metadata: { httpStatusCode: 404 } })
        }
      } else {
        const uploadPath = getTusUploadPath(context, firstUploadUrl)
        expect(await pathExists(uploadPath)).toBe(false)
        expect(await pathExists(`${uploadPath}.json`)).toBe(false)
      }
    }

    it.each([
      { name: 'the backend HEAD fails', failOnce: async () => failBackendHeadOnce() },
      {
        name: 'the row write times out before the queued cleanup runs',
        failOnce: async () => {
          const [{ ObjectAdminDelete }, { ERRORS }] = await Promise.all([
            import('../storage/events'),
            import('../internal/errors'),
          ])
          // The queue deletes the version later, but the sync test queue would run it inline.
          vi.spyOn(ObjectAdminDelete, 'send').mockResolvedValue(undefined)
          return vi
            .spyOn(context.StoragePgDB.prototype, 'upsertObject')
            .mockRejectedValueOnce(ERRORS.DatabaseTimeout(new Error('simulated row write timeout')))
        },
      },
    ])('reports success only once the object is stored when $name', async ({ failOnce }) => {
      const failing = await failOnce()

      const { uploadUrls, headStatuses } = await runTusUpload()

      expect(failing).toHaveBeenCalled()
      await expectStoredPayload()

      expect(headStatuses).toEqual([404])
      expect(uploadUrls).toHaveLength(2)
      await expectFirstUploadRemoved(uploadUrls[0])
    })

    async function startUpload(length?: number, signature?: string) {
      const auth: Record<string, string> = signature
        ? { 'x-signature': signature }
        : { authorization, 'x-upsert': 'true' }
      const endpoint = `${context.baseUrl}${context.config.tusPath}${signature ? '/sign' : ''}`
      const created = await fetch(endpoint, {
        method: 'POST',
        headers: {
          ...auth,
          'tus-resumable': '1.0.0',
          'upload-metadata': encodeTusMetadata({
            bucketName,
            objectName,
            contentType: 'text/plain',
          }),
          ...(length === undefined
            ? { 'upload-defer-length': '1' }
            : { 'upload-length': String(length) }),
        },
      })
      expect(created.status).toBe(201)
      const location = created.headers.get('location')
      if (!location) {
        throw new Error('Missing TUS upload location')
      }
      return uploadRequests(location, auth)
    }

    function uploadRequests(location: string, auth: Record<string, string> = { authorization }) {
      const head = () =>
        fetch(location, {
          method: 'HEAD',
          headers: { ...auth, 'tus-resumable': '1.0.0' },
        })
      const patch = (offset: number, data?: string, headers: Record<string, string> = {}) =>
        fetch(location, {
          method: 'PATCH',
          headers: {
            ...auth,
            'tus-resumable': '1.0.0',
            'upload-offset': String(offset),
            'content-type': 'application/offset+octet-stream',
            ...headers,
          },
          body: data,
        })
      return { location, head, patch, auth }
    }

    it.each([
      { signed: true, denied: false },
      { signed: true, denied: true },
      { signed: false, denied: false },
      { signed: false, denied: true },
    ])(
      'retries HEAD during finalization (signed=$signed, denied=$denied)',
      async ({ signed, denied }) => {
        const signature = signed
          ? await storage
              .from(bucketName)
              .signUploadObjectUrl(objectName, `${bucketName}/${objectName}`, 3600)
          : undefined
        const { location, patch, auth } = await startUpload(payload.length, signature?.token)
        const reached = Promise.withResolvers<void>()
        const release = Promise.withResolvers<void>()
        uploadFinishGate.current = {
          reached: reached.resolve,
          release: release.promise,
          finished: () => {},
        }

        const finalPatch = patch(0, payload.toString()).then(async (res) => {
          await res.text()
          return res.status
        })
        try {
          await reached.promise
          if (denied) {
            const { ERRORS } = await import('../internal/errors')
            vi.spyOn(context.StoragePgDB.prototype, 'upsertObject').mockRejectedValueOnce(
              ERRORS.AccessDenied('final write denied')
            )
          }
          const statuses: number[] = []
          const resume = new Promise<tus.HttpResponse>((resolve, reject) => {
            new tus.Upload(payload, {
              uploadUrl: location,
              headers: auth,
              retryDelays: [0],
              async onAfterResponse(_, response) {
                statuses.push(response.getStatus())
                expect.soft(response.getHeader('Cache-Control')).toBe('no-store')
                // Let the PATCH settle between the first HEAD and the client's retry.
                release.resolve()
                await finalPatch
              },
              onSuccess: ({ lastResponse }) => resolve(lastResponse),
              onError: reject,
            }).start()
          })
          if (denied) {
            await expect(resume).rejects.toBeInstanceOf(DetailedError)
            expect(statuses).toEqual([423, 404])
            expect(await finalPatch).toBe(403)
            return
          }
          const resumed = await resume
          expect(statuses).toEqual([423, 200])
          expect(await finalPatch).toBe(204)
          const row = await db.findObject(bucketName, objectName, 'id,version')
          expect(resumed.getHeader('Supabase-Object-Id')).toBe(row.id)
          expect(resumed.getHeader('Supabase-Object-Version-Id')).toBe(row.version)
        } finally {
          uploadFinishGate.current = null
          release.resolve()
          await finalPatch
        }
      }
    )

    it.runIf(backendType === 'file')('removes the upload if saving completion fails', async () => {
      const { location, patch } = await startUpload(payload.length)
      vi.spyOn(fs.promises, 'rename').mockRejectedValueOnce(new Error('metadata rename failed'))

      const failed = await patch(0, payload.toString())
      await failed.text()
      expect(failed.status).toBe(500)
      await expectFirstUploadRemoved(location)
    })

    it.runIf(backendType === 'file')(
      'keeps a committed file when an empty replay cannot save completion',
      async () => {
        const { location, patch, head } = await startUpload(payload.length)
        const metadataPath = `${getTusUploadPath(context, location)}.json`
        const initialMetadata = await fs.promises.readFile(metadataPath)
        const committed = await patch(0, payload.toString())
        expect(committed.status).toBe(204)

        // Older FileStore versions committed the bytes without updating the completion flag.
        await fs.promises.writeFile(metadataPath, initialMetadata)
        const rename = vi.spyOn(fs.promises, 'rename').mockRejectedValueOnce(new Error('disk full'))
        const replay = await patch(payload.length)
        await replay.text()
        expect(rename).toHaveBeenCalledOnce()
        expect(replay.status).toBe(500)

        expect((await head()).status).toBe(200)
        const stored = await expectStoredPayload()
        expect(stored.version).toBe(committed.headers.get('supabase-object-version-id'))
      }
    )

    it('retries an empty final PATCH after the length was saved but the write failed', async () => {
      const { head, patch } = await startUpload()

      expect((await patch(0, payload.toString())).status).toBe(204)
      // @tus/server persists Upload-Length before rejecting the extra byte.
      const failed = await patch(payload.length, 'x', { 'upload-length': String(payload.length) })
      await failed.text()
      expect(failed.status).toBe(413)
      const missing = await head()
      expect(missing.status).toBe(404)
      expect(missing.headers.get('cache-control')).toBe('no-store')
      const retry = await patch(payload.length)
      expect(retry.status).toBe(204)
      const stored = await expectStoredPayload()
      expect(retry.headers.get('supabase-object-id')).toBe(stored.id)
    })

    it.runIf(backendType === 's3')(
      'refreshes the length declared by another PATCH before the retry acquires the lock',
      async () => {
        const { patch } = await startUpload()
        expect((await patch(0, payload.toString())).status).toBe(204)

        const { S3Store } = await import('../storage/protocols/tus/s3-store')
        const getUpload = S3Store.prototype.getUpload
        let declarationStatus: number | undefined
        vi.spyOn(S3Store.prototype, 'getUpload').mockImplementationOnce(async function (
          this: InstanceType<typeof S3Store>,
          id
        ) {
          const upload = await getUpload.call(this, id)
          // Persist the length between the retry's authorization read and its locked read.
          const failed = await patch(payload.length, 'x', {
            'upload-length': String(payload.length),
          })
          await failed.text()
          declarationStatus = failed.status
          return upload
        })

        const retry = await patch(payload.length)
        expect(declarationStatus).toBe(413)
        expect(retry.status).toBe(204)
        expect(retry.headers.get('tus-complete')).toBe('1')
        await expectStoredPayload()
      }
    )

    it.runIf(backendType === 's3')(
      'finalizes the upload when S3 completes it but the acknowledgement is lost',
      async () => {
        const { head, patch } = await startUpload(payload.length)
        const complete = vi
          .spyOn(S3.prototype, 'completeMultipartUpload')
          .mockImplementationOnce(async function (this: S3, input) {
            await this.send(new CompleteMultipartUploadCommand(input))
            throw new Error('lost completion acknowledgement')
          })

        const response = await patch(0, payload.toString())
        expect(complete).toHaveBeenCalledOnce()
        expect(response.status).toBe(204)
        const stored = await expectStoredPayload()
        expect(response.headers.get('supabase-object-id')).toBe(stored.id)
        expect((await head()).status).toBe(200)
      }
    )

    it.runIf(backendType === 's3')(
      'retries multipart completion with all parts already uploaded',
      async () => {
        const { head, patch } = await startUpload(payload.length)
        vi.spyOn(S3.prototype, 'completeMultipartUpload').mockRejectedValueOnce(
          new Error('completion failed')
        )

        const failed = await patch(0, payload.toString())
        await failed.text()
        expect(failed.status).toBe(500)
        expect((await head()).status).toBe(404)
        const retry = await patch(payload.length)
        expect(retry.status).toBe(204)
        const stored = await expectStoredPayload()
        expect(retry.headers.get('supabase-object-id')).toBe(stored.id)
      }
    )

    it.runIf(backendType === 's3')(
      'recovers with a new upload when multipart completion fails',
      async () => {
        vi.spyOn(S3.prototype, 'completeMultipartUpload').mockRejectedValueOnce(
          new Error('completion failed')
        )

        const { uploadUrls, headStatuses } = await runTusUpload()

        expect(headStatuses).toEqual([404])
        expect(uploadUrls).toHaveLength(2)
        await expectStoredPayload()
      }
    )

    it('re-uploads when resuming an upload whose object was removed by single delete', async () => {
      const { url: firstUrl } = await runTusUpload({ retryDelays: [] })
      const headSidecar = () =>
        context.backend.headObject(
          context.config.storageS3Bucket,
          `${getTusDatastoreUploadId(context.config, firstUrl)}.info`,
          undefined,
          { confirmMissing: true }
        )
      if (backendType === 's3') {
        await expect(headSidecar()).resolves.toMatchObject({ httpStatusCode: 200 })
      }

      await storage.from(bucketName).deleteObject(objectName)

      if (backendType === 's3') {
        const { isMissingBackendObject } = await import('../storage/backend')
        await expect(headSidecar()).rejects.toSatisfy(isMissingBackendObject)
      }

      const { url: secondUrl, headStatuses } = await runTusUpload({
        uploadUrl: firstUrl,
      })

      expect(headStatuses).toEqual([backendType === 's3' ? 404 : 410])
      expect(secondUrl).not.toBe(firstUrl)
      await expectStoredPayload()
    })

    it('handles a replayed final PATCH on a committed upload without running the finalization again', async () => {
      const { url: location } = await runTusUpload({
        headers: { 'x-upsert': 'true' },
        retryDelays: [],
      })

      const stored = await db.findObject(bucketName, objectName, 'id,version')
      const finalizing = vi.spyOn(
        Object.getPrototypeOf(context.backend) as StorageBackendAdapter,
        'headObject'
      )
      const { head, patch } = uploadRequests(location)
      const replay = await patch(payload.length, undefined, { 'x-upsert': 'true' })
      await replay.text()
      if (backendType === 's3') {
        // S3 fails before finalization because the multipart upload is already completed.
        expect(replay.ok).toBe(false)
      } else {
        expect(replay.status).toBe(204)
        expect(replay.headers.get('tus-complete')).toBe('1')
        expect(replay.headers.get('supabase-object-id')).toBe(stored.id)
        expect(replay.headers.get('supabase-object-version-id')).toBe(stored.version)
      }
      expect(finalizing).not.toHaveBeenCalled()

      const resumed = await head()
      expect(resumed.status).toBe(200)
      expect(resumed.headers.get('upload-offset')).toBe(String(payload.length))
      expect(await readStoredObject(stored.version)).toEqual(payload)
    })

    it.each([
      { name: 'a declared length', body: payload.toString(), deferred: false },
      // The last PATCH declares the length of 0 and carries no data.
      { name: 'a deferred length of zero', body: '', deferred: true },
    ])(
      'never leaves a row without its bytes when a replayed final PATCH races a failing finalization with $name',
      async ({ body, deferred }) => {
        const { location, patch } = await startUpload(deferred ? undefined : body.length)

        const { Uploader } = await import('../storage/uploader')
        const completeUpload = Uploader.prototype.completeUpload
        const firstReached = Promise.withResolvers<void>()
        const releaseFirst = Promise.withResolvers<void>()
        const firstFinished = Promise.withResolvers<void>()
        const replayReached = Promise.withResolvers<void>()
        const releaseReplay = Promise.withResolvers<void>()

        try {
          // Hold the first finalization once its PATCH has completed the upload in the store.
          uploadFinishGate.current = {
            reached: firstReached.resolve,
            release: releaseFirst.promise,
            finished: firstFinished.resolve,
          }
          const first = patch(0, body, deferred ? { 'upload-length': String(body.length) } : {})
          await firstReached.promise

          // Hold a replayed finalization after its backend HEAD, right before its commit.
          vi.spyOn(Uploader.prototype, 'completeUpload').mockImplementationOnce(async function (
            this: InstanceType<typeof Uploader>,
            ...args: Parameters<typeof completeUpload>
          ) {
            replayReached.resolve()
            await releaseReplay.promise
            return completeUpload.apply(this, args)
          })
          const replay = patch(body.length)
          await Promise.race([replayReached.promise, replay])

          // The first finalization fails while no row references the version yet.
          const failing = failBackendHeadOnce()
          releaseFirst.resolve()
          const firstResponse = await first
          await firstResponse.text()
          await firstFinished.promise
          releaseReplay.resolve()
          const replayResponse = await replay
          await replayResponse.text()
          expect(failing).toHaveBeenCalledOnce()

          const row = await db.findObject(bucketName, objectName, 'version', {
            dontErrorOnEmpty: true,
          })
          expect(firstResponse.status).toBe(500)
          if (backendType === 's3') {
            expect(replayResponse.ok).toBe(false)
          } else {
            expect(replayResponse.status).toBe(423)
          }
          expect(row).toBeUndefined()
          await expectFirstUploadRemoved(location)
        } finally {
          uploadFinishGate.current = null
          releaseFirst.resolve()
          releaseReplay.resolve()
        }
      }
    )
  })

  // The lock cannot be lost on demand over HTTP, so each late write is sent by hand at the
  // moment it would land.
  describe('TUS late writes', () => {
    const MiB = 1024 * 1024
    const objectName = 'late-write.bin'
    let data: Buffer

    async function startUpload(size: number) {
      await storage.createBucket({ id: bucketName, name: bucketName })
      data = randomBytes(size)
      const headers = {
        authorization: `Bearer ${await context.config.serviceKeyAsync}`,
        'tus-resumable': '1.0.0',
        'x-upsert': 'true',
      }
      const created = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
        method: 'POST',
        headers: {
          ...headers,
          'upload-length': String(size),
          'upload-metadata': encodeTusMetadata({ bucketName, objectName }),
        },
      })
      expect(created.status).toBe(201)
      const location = created.headers.get('location')
      if (!location) throw new Error('Missing TUS upload location')

      const client = context.backend.client as S3Client
      const key = getTusDatastoreUploadId(context.config, location)
      const incompletePart = { Bucket: context.config.storageS3Bucket, Key: `${key}.part` }

      return {
        client,
        key,
        async patch(from: number, to: number) {
          const response = await fetch(location, {
            method: 'PATCH',
            headers: {
              ...headers,
              'upload-offset': String(from),
              'content-type': 'application/offset+octet-stream',
            },
            body: Uint8Array.from(data.subarray(from, to)),
          })
          await response.text()
          return response
        },
        head: () => fetch(location, { method: 'HEAD', headers }),
        // A PATCH whose client hangs up after the first bytes of its body, before the TUS
        // server starts on the request. Resolves once the write of the request has ended.
        async patchFromClientThatLeaves(from: number, to: number) {
          const handle = TusServer.prototype.handle
          const closed = Promise.withResolvers<void>()
          vi.spyOn(TusServer.prototype, 'handle').mockImplementationOnce(async function (
            this: TusServer,
            ...args
          ) {
            await closed.promise
            // The server sees the connection close before it hands the request over.
            await sleep(100)
            return handle.apply(this, args)
          })
          const { S3Store } = await import('../storage/protocols/tus/s3-store')
          const write = S3Store.prototype.write
          const written = Promise.withResolvers<unknown>()
          vi.spyOn(S3Store.prototype, 'write').mockImplementationOnce(function (
            this: InstanceType<typeof S3Store>,
            ...args
          ) {
            const result = write.apply(this, args)
            written.resolve(result.catch((error) => error))
            return result
          })

          const request = httpRequest(location, {
            method: 'PATCH',
            headers: {
              ...headers,
              'upload-offset': String(from),
              'content-type': 'application/offset+octet-stream',
              'content-length': String(to - from),
            },
          })
          request.on('error', () => {})
          request.on('close', () => closed.resolve())
          // Few enough bytes that the server keeps reading the socket and sees it close.
          request.write(data.subarray(from, from + 16 * 1024))
          await sleep(100)
          request.destroy()
          return written.promise
        },
        async offset() {
          const response = await fetch(location, { method: 'HEAD', headers })
          return Number(response.headers.get('upload-offset'))
        },
        // Takes away the incomplete part a request just wrote, as if its PutObject were
        // still in flight, and returns that same request for sending later.
        async holdIncompletePart() {
          const written = await client.send(new GetObjectCommand(incompletePart))
          const body = written.Body as { transformToByteArray(): Promise<Uint8Array> }
          await client.send(new DeleteObjectCommand(incompletePart))
          return new PutObjectCommand({
            ...incompletePart,
            Body: Buffer.from(await body.transformToByteArray()),
            Metadata: written.Metadata,
          })
        },
      }
    }

    async function storedObject() {
      const { version } = await db.findObject(bucketName, objectName, 'id,version')
      const stored = await context.backend.getObject(
        context.config.storageS3Bucket,
        `${context.config.tenantId}/${bucketName}/${objectName}`,
        version
      )
      return Buffer.from(await new Response(stored.body as ReadableStream).arrayBuffer())
    }

    it.runIf(backendType === 's3')(
      'keeps the offset and the content when an incomplete part lands after later parts',
      async () => {
        const upload = await startUpload(14 * MiB)
        expect((await upload.patch(0, 6 * MiB)).status).toBe(204)
        // The request that loses the lock writes 1 MiB to the incomplete part.
        expect((await upload.patch(6 * MiB, 7 * MiB)).status).toBe(204)
        const late = await upload.holdIncompletePart()

        // The next request does not see it, so the client resends from 6 MiB.
        expect(await upload.offset()).toBe(6 * MiB)
        expect((await upload.patch(6 * MiB, 12 * MiB)).status).toBe(204)
        await upload.client.send(late)

        // Without the stamp this is 13 MiB, and the client never sends [12, 13) MiB.
        expect(await upload.offset()).toBe(12 * MiB)
        expect(late.input.Metadata).toEqual({ 'tus-offset': String(6 * MiB) })
        const last = await upload.patch(12 * MiB, 14 * MiB)
        expect(last.status).toBe(204)
        expect(last.headers.get('upload-offset')).toBe(String(data.length))

        expect((await storedObject()).equals(data)).toBe(true)
      },
      60_000
    )

    it.runIf(backendType === 's3')(
      'answers 409 when an incomplete part lands between the offset check and the write',
      async () => {
        const upload = await startUpload(14 * MiB)
        expect((await upload.patch(0, 6 * MiB)).status).toBe(204)
        expect((await upload.patch(6 * MiB, 7 * MiB)).status).toBe(204)
        const late = await upload.holdIncompletePart()
        expect(await upload.offset()).toBe(6 * MiB)

        // The next request has checked the client's offset and is about to write.
        const { S3Store } = await import('../storage/protocols/tus/s3-store')
        const write = S3Store.prototype.write
        vi.spyOn(S3Store.prototype, 'write').mockImplementationOnce(async function (
          this: InstanceType<typeof S3Store>,
          ...args
        ) {
          await upload.client.send(late)
          return write.apply(this, args)
        })

        // Writing would put the body after the late 1 MiB, one position too far.
        const conflict = await upload.patch(6 * MiB, 14 * MiB)
        expect(conflict.status).toBe(409)

        // The late bytes are the right ones for 6 MiB, so the client carries on after them.
        expect(await upload.offset()).toBe(7 * MiB)
        expect((await upload.patch(7 * MiB, 14 * MiB)).status).toBe(204)

        expect((await storedObject()).equals(data)).toBe(true)
      },
      60_000
    )

    it.runIf(backendType === 's3')(
      'keeps the offset when the client of a request that resumes the upload is gone',
      async () => {
        const upload = await startUpload(14 * MiB)
        expect((await upload.patch(0, 6 * MiB)).status).toBe(204)
        // 1 MiB that only the incomplete part holds.
        expect((await upload.patch(6 * MiB, 7 * MiB)).status).toBe(204)

        // The server never hears that this client left, so the body fails the write
        // after the store has read the incomplete part.
        const failure = await upload.patchFromClientThatLeaves(7 * MiB, 14 * MiB)
        expect(failure).toBeInstanceOf(Error)

        // With the incomplete part deleted before the write this is 6 MiB.
        expect(await upload.offset()).toBe(7 * MiB)
        expect((await upload.patch(7 * MiB, 14 * MiB)).status).toBe(204)

        expect((await storedObject()).equals(data)).toBe(true)
      },
      60_000
    )

    it.runIf(backendType === 's3')(
      'removes the upload when a late write replaced a part before completion',
      async () => {
        const upload = await startUpload(12 * MiB)
        expect((await upload.patch(0, 6 * MiB)).status).toBe(204)
        const { Uploads } = await upload.client.send(
          new ListMultipartUploadsCommand({
            Bucket: context.config.storageS3Bucket,
            Prefix: upload.key,
          })
        )
        const uploadId = Uploads?.[0]?.UploadId
        expect(uploadId).toBeDefined()

        // A shorter part 1 lands while the last request is about to complete.
        const complete = vi
          .spyOn(S3.prototype, 'completeMultipartUpload')
          .mockImplementationOnce(async function (this: S3, input) {
            await upload.client.send(
              new UploadPartCommand({
                Bucket: context.config.storageS3Bucket,
                Key: upload.key,
                UploadId: uploadId,
                PartNumber: 1,
                Body: data.subarray(0, 5 * MiB),
              })
            )
            return this.send(new CompleteMultipartUploadCommand(input))
          })

        const failed = await upload.patch(6 * MiB, 12 * MiB)
        expect(complete).toHaveBeenCalledOnce()
        expect(failed.status).toBe(500)

        // The client starts again instead of resuming an upload that cannot be right.
        expect((await upload.head()).status).toBe(404)
        await expect(db.findObject(bucketName, objectName, 'id')).rejects.toMatchObject({
          code: 'NoSuchKey',
        })
        const { Uploads: remaining } = await upload.client.send(
          new ListMultipartUploadsCommand({
            Bucket: context.config.storageS3Bucket,
            Prefix: upload.key,
          })
        )
        expect(remaining ?? []).toEqual([])
      },
      60_000
    )
  })

  describe('TUS Validation', () => {
    it('rejects new and resumed uploads after the bucket limit is lowered to zero', async () => {
      await storage.createBucket({ id: bucketName, name: bucketName, fileSizeLimit: 10 })
      const authorization = `Bearer ${await context.config.serviceKeyAsync}`
      const metadata = { bucketName, objectName: `${randomUUID()}.txt` }
      const pending = await createTusUpload(context, authorization, metadata, 1)
      expect(pending.status).toBe(201)
      const location = pending.headers.get('location')!

      await storage.updateBucket(bucketName, { fileSizeLimit: 0 })
      const rejected = await createTusUpload(context, authorization, metadata, 1)
      expect(rejected.status).toBe(413)
      const deferred = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
        method: 'POST',
        headers: {
          authorization,
          'tus-resumable': '1.0.0',
          'upload-defer-length': '1',
          'upload-metadata': encodeTusMetadata(metadata),
        },
      })
      expect(deferred.status).toBe(413)

      const patch = await fetch(location, {
        method: 'PATCH',
        headers: {
          authorization,
          'tus-resumable': '1.0.0',
          'upload-offset': '0',
          'content-type': 'application/offset+octet-stream',
          'x-upsert': 'true',
        },
        body: 'x',
      })
      expect(patch.status).toBe(413)
      const head = await fetch(location, {
        method: 'HEAD',
        headers: { authorization, 'tus-resumable': '1.0.0' },
      })
      expect(head.status).toBe(200)
      expect(head.headers.get('upload-offset')).toBe('0')
      expect((await deleteTusUpload(location, authorization)).status).toBe(204)
    })

    it('accepts an empty upload when the bucket limit is zero', async () => {
      await storage.createBucket({ id: bucketName, name: bucketName, fileSizeLimit: 0 })
      const authorization = `Bearer ${await context.config.serviceKeyAsync}`

      const emptyObject = `${randomUUID()}-empty.txt`
      const empty = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
        method: 'POST',
        headers: {
          authorization,
          'tus-resumable': '1.0.0',
          'upload-length': '0',
          'upload-metadata': encodeTusMetadata({ bucketName, objectName: emptyObject }),
          'content-type': 'application/offset+octet-stream',
        },
        body: '',
      })
      expect(empty.status).toBe(201)
      expect(empty.headers.get('tus-complete')).toBe('1')
      const completed = await storage.from(bucketName).findObject(emptyObject, '*')
      expect(completed.metadata?.size).toBe(0)

      const bodylessObject = `${randomUUID()}-bodyless.txt`
      const bodyless = await createTusUpload(
        context,
        authorization,
        { bucketName, objectName: bodylessObject },
        0
      )
      expect(bodyless.status).toBe(201)
      expect(bodyless.headers.get('tus-complete')).toBe('1')
      const bodylessCompleted = await storage.from(bucketName).findObject(bodylessObject, '*')
      expect(bodylessCompleted.metadata?.size).toBe(0)
    })

    it('cannot upload to a non-existing bucket', async () => {
      const objectName = randomUUID() + '-cat.jpeg'

      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
        fileSizeLimit: '10kb',
      })

      try {
        const authorization = `Bearer ${await context.config.serviceKeyAsync}`
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            headers: {
              authorization,
              'x-upsert': 'true',
            },
            metadata: {
              bucketName: 'doesn-exist',
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw Error('it should error with bucket not found')
      } catch (e) {
        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('Bucket not found')
        expect(response.getStatus()).toEqual(404)
      }
    })

    it('cannot upload an asset that exceeds the maximum bucket size', async () => {
      const objectName = randomUUID() + '-cat.jpeg'

      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
        fileSizeLimit: '10kb',
      })

      try {
        const authorization = `Bearer ${await context.config.serviceKeyAsync}`
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            headers: {
              authorization,
              'x-upsert': 'true',
            },
            metadata: {
              bucketName,
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw Error('it should error with max-size exceeded')
      } catch (e) {
        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('Maximum size exceeded\n')
        expect(response.getStatus()).toEqual(413)
      }
    })

    it('cannot upload an asset that exceeds the maximum bucket size when the upload length is deferred', async () => {
      const objectName = randomUUID() + '-cat.jpeg'

      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
        fileSizeLimit: '10kb',
      })

      try {
        const authorization = `Bearer ${await context.config.serviceKeyAsync}`
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            uploadLengthDeferred: true,
            chunkSize: 64 * 1024,
            headers: {
              authorization,
              'x-upsert': 'true',
            },
            metadata: {
              bucketName,
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw Error('it should error with max-size exceeded')
      } catch (e) {
        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('Maximum size exceeded\n')
        expect(response.getStatus()).toEqual(413)
      }
    })
  })

  describe('Signed Upload URL', () => {
    it('will allow uploading using signed upload url without authorization token', async () => {
      const bucket = await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
      })

      const objectName = randomUUID() + '-cat.jpeg'

      const signedUpload = await storage
        .from(bucketName)
        .signUploadObjectUrl(objectName, `${bucketName}/${objectName}`, 3600)

      let uploadUrl = ''
      const result = await new Promise<tus.HttpResponse>((resolve, reject) => {
        const upload = new tus.Upload(openAssetStream(), {
          endpoint: `${context.baseUrl}${context.config.tusPath}/sign`,
          onShouldRetry: () => false,
          uploadDataDuringCreation: false,
          headers: {
            'x-signature': signedUpload.token,
          },
          metadata: {
            bucketName,
            objectName,
            contentType: 'image/jpeg',
            cacheControl: '3600',
            metadata: JSON.stringify({
              test1: 'test1',
              test3: 'test3',
            }),
          },
          onError(error) {
            console.log('Failed because: ' + error)
            reject(error)
          },
          onSuccess: ({ lastResponse }) => {
            uploadUrl = upload.url ?? ''
            resolve(lastResponse)
          },
        })

        upload.start()
      })

      expect(result.getStatus()).toBe(204)

      const dbAsset = await storage.from(bucket.id).findObject(objectName, '*')
      expect(result.getHeader('Supabase-Object-Id')).toBe(dbAsset.id)
      expect(result.getHeader('Supabase-Object-Version-Id')).toBe(dbAsset.version)
      const resumed = await resumeTusUpload(uploadUrl, { 'x-signature': signedUpload.token })
      expect(resumed.getStatus()).toBe(200)
      expect(resumed.getHeader('Supabase-Object-Id')).toBe(dbAsset.id)
      expect(resumed.getHeader('Supabase-Object-Version-Id')).toBe(dbAsset.version)

      const unsigned = await fetch(uploadUrl, {
        method: 'HEAD',
        headers: { 'tus-resumable': '1.0.0' },
      })
      expect(unsigned.status).toBe(400)
      expect(unsigned.headers.has('Supabase-Object-Id')).toBe(false)
      expect(unsigned.headers.has('Supabase-Object-Version-Id')).toBe(false)

      expect(dbAsset).toEqual({
        archived_at: null,
        bucket_id: bucket.id,
        created_at: expect.any(Date),
        id: expect.any(String),
        is_delete_marker: false,
        is_versioned: false,
        last_accessed_at: expect.any(Date),
        metadata: {
          cacheControl: 'max-age=3600',
          contentLength: assetSize,
          eTag: expectedAssetEtag(backendType),
          httpStatusCode: 200,
          lastModified: expect.any(String),
          mimetype: 'image/jpeg',
          size: assetSize,
        },
        user_metadata: {
          test1: 'test1',
          test3: 'test3',
        },
        name: objectName,
        owner: null,
        owner_id: null,
        path_tokens: [objectName],
        updated_at: expect.any(Date),
        version: expect.any(String),
      })
    })

    it('will allow uploading using signed upload url without authorization token, honouring the owner id', async () => {
      const bucket = await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
      })

      const objectName = randomUUID() + '-cat.jpeg'

      const signedUpload = await storage
        .from(bucketName)
        .signUploadObjectUrl(objectName, `${bucketName}/${objectName}`, 3600, 'some-owner-id')

      const result = await new Promise((resolve, reject) => {
        const upload = new tus.Upload(openAssetStream(), {
          endpoint: `${context.baseUrl}${context.config.tusPath}/sign`,
          onShouldRetry: () => false,
          uploadDataDuringCreation: false,
          headers: {
            'x-signature': signedUpload.token,
          },
          metadata: {
            bucketName,
            objectName,
            contentType: 'image/jpeg',
            cacheControl: '3600',
          },
          onError(error) {
            console.log('Failed because: ' + error)
            reject(error)
          },
          onSuccess: () => {
            resolve(true)
          },
        })

        upload.start()
      })

      expect(result).toEqual(true)

      const dbAsset = await storage.from(bucket.id).findObject(objectName, '*')
      expect(dbAsset).toEqual({
        archived_at: null,
        bucket_id: bucket.id,
        created_at: expect.any(Date),
        id: expect.any(String),
        is_delete_marker: false,
        is_versioned: false,
        last_accessed_at: expect.any(Date),
        metadata: {
          cacheControl: 'max-age=3600',
          contentLength: assetSize,
          eTag: expectedAssetEtag(backendType),
          httpStatusCode: 200,
          lastModified: expect.any(String),
          mimetype: 'image/jpeg',
          size: assetSize,
        },
        user_metadata: null,
        name: objectName,
        owner: null,
        owner_id: 'some-owner-id',
        path_tokens: [objectName],
        updated_at: expect.any(Date),
        version: expect.any(String),
      })
    })

    it('will not allow uploading using signed upload url with an expired token', async () => {
      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
      })

      const objectName = randomUUID() + '-cat.jpeg'

      const signedAt = new Date()
      vi.setSystemTime(signedAt)

      const signedUpload = await storage
        .from(bucketName)
        .signUploadObjectUrl(objectName, `${bucketName}/${objectName}`, 1)

      vi.setSystemTime(new Date(signedAt.getTime() + 2000))

      try {
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}/sign`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            headers: {
              'x-signature': signedUpload.token,
            },
            metadata: {
              bucketName,
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw new Error('it should error with expired token')
      } catch (e) {
        expect((e as Error).message).not.toEqual('it should error with expired token')

        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('"exp" claim timestamp check failed')
        expect(response.getStatus()).toEqual(400)
      }
    })

    it('will not allow uploading using signed upload url with an invalid token', async () => {
      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
      })

      const objectName = randomUUID() + '-cat.jpeg'

      try {
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}/sign`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            headers: {
              'x-signature': 'invalid-token',
            },
            metadata: {
              bucketName,
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw new Error('it should error with invalid token')
      } catch (e) {
        expect((e as Error).message).not.toEqual('it should error with invalid token')

        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('Invalid Compact JWS')
        expect(response.getStatus()).toEqual(400)
      }
    })

    it('will not allow uploading using signed upload url without a token', async () => {
      await storage.createBucket({
        id: bucketName,
        name: bucketName,
        public: true,
      })

      const objectName = randomUUID() + '-cat.jpeg'

      try {
        await new Promise((resolve, reject) => {
          const upload = new tus.Upload(openAssetStream(), {
            endpoint: `${context.baseUrl}${context.config.tusPath}/sign`,
            onShouldRetry: () => false,
            uploadDataDuringCreation: false,
            metadata: {
              bucketName,
              objectName,
              contentType: 'image/jpeg',
              cacheControl: '3600',
            },
            onError(error) {
              console.log('Failed because: ' + error)
              reject(error)
            },
            onSuccess: () => {
              resolve(true)
            },
          })

          upload.start()
        })

        throw new Error('it should error with missing token')
      } catch (e) {
        expect((e as Error).message).not.toEqual('it should error with missing token')

        const response = expectTusErrorResponse(e)
        expect(response.getBody()).toEqual('Missing x-signature header')
        expect(response.getStatus()).toEqual(400)
      }
    })

    it('requires a signature for every request target routed to the signed upload scope', async () => {
      await storage.createBucket({ id: bucketName, name: bucketName, public: false })

      const { tusPath } = context.config
      const objectName = 'private.txt'
      const metadata = { bucketName, objectName, contentType: 'text/plain' }
      const targets = [
        `${tusPath}/sign/`,
        `${tusPath}/%73ign/`,
        `${tusPath}/sig%6E/`,
        '/upload/%72esumable/%73ign/',
        `${context.baseUrl}${tusPath}/sign/`,
      ]
      const unsigned = await Promise.all([
        ...targets.map((target) => postRawTusUpload(context.baseUrl, target, metadata)),
        postRawTusUpload(context.baseUrl, targets[0], { ...metadata, bucketName: randomUUID() }),
      ])
      expect(unsigned.map(({ status, body }) => ({ status, body }))).toEqual(
        unsigned.map(() => ({ status: 400, body: 'Missing x-signature header' }))
      )
      expect(
        await db.findObject(bucketName, objectName, 'id', { dontErrorOnEmpty: true })
      ).toBeUndefined()

      const { token } = await storage
        .from(bucketName)
        .signUploadObjectUrl(objectName, `${bucketName}/${objectName}`, 3600, undefined, {
          upsert: true,
        })
      for (const target of [targets[1], targets[4]]) {
        const signed = await postRawTusUpload(context.baseUrl, target, metadata, token)
        expect(signed.status).toBe(201)
        expect(signed.location).toContain(`${tusPath}/sign/`)
      }
      expect(await db.findObject(bucketName, objectName, 'id')).toBeDefined()
    })
  })

  it.each(['content-length', 'chunked', 'unterminated chunked'])(
    'completes the upload after final data and disconnect with %s framing',
    async (framing) => {
      const objectName = `${randomUUID()}.bin`
      const body = randomBytes(1024 * 1024)
      const authorization = `Bearer ${await context.config.serviceKeyAsync}`
      await storage.createBucket({ id: bucketName, name: bucketName, public: false })

      const created = await fetch(`${context.baseUrl}${context.config.tusPath}`, {
        method: 'POST',
        headers: {
          authorization,
          'Tus-Resumable': '1.0.0',
          'Upload-Length': String(body.length),
          'Upload-Metadata': encodeTusMetadata({
            bucketName,
            objectName,
            contentType: 'application/octet-stream',
          }),
          'x-upsert': 'true',
        },
      })
      expect(created.status).toBe(201)
      const target = new URL(created.headers.get('location') as string, context.baseUrl)

      const reached = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const finished = Promise.withResolvers<void>()
      const gate = {
        reached: reached.resolve,
        release: release.promise,
        finished: finished.resolve,
        closed: undefined as Promise<void> | undefined,
      }
      uploadFinishGate.current = gate
      const socket = connect({ host: target.hostname, port: Number(target.port) })
      const incoming = Promise.withResolvers<IncomingMessage>()
      const observeRequest = (request: IncomingMessage) => {
        if (request.method === 'PATCH' && request.url === target.pathname + target.search) {
          incoming.resolve(request)
        }
      }
      context.server.server.on('request', observeRequest)

      try {
        socket.on('error', () => {})
        socket.setNoDelay(true)
        const headers =
          `PATCH ${target.pathname}${target.search} HTTP/1.1\r\n` +
          `Host: ${target.host}\r\n` +
          `Authorization: ${authorization}\r\n` +
          'Tus-Resumable: 1.0.0\r\n' +
          'Upload-Offset: 0\r\n' +
          'Content-Type: application/offset+octet-stream\r\n' +
          (framing === 'content-length'
            ? `Content-Length: ${body.length}\r\n\r\n`
            : 'Transfer-Encoding: chunked\r\n\r\n')
        const payload =
          framing === 'content-length'
            ? body
            : Buffer.concat([
                Buffer.from(`${body.length.toString(16)}\r\n`),
                body,
                Buffer.from(framing === 'chunked' ? '\r\n0\r\n\r\n' : '\r\n'),
              ])
        socket.write(headers)
        socket.write(payload)

        if (framing === 'unterminated chunked') {
          const request = await incoming.promise
          await vi.waitFor(() =>
            expect(request.socket.bytesRead).toBeGreaterThanOrEqual(
              Buffer.byteLength(headers) + payload.length
            )
          )
          await vi.waitFor(() => expect(request.readableLength).toBe(0))
          socket.end()
        }

        await reached.promise
        if (framing !== 'unterminated chunked') socket.end()
        await gate.closed
        release.resolve()
        await Promise.race([
          finished.promise,
          sleep(5000).then(() => {
            throw new Error('TUS finalization did not finish')
          }),
        ])
      } finally {
        uploadFinishGate.current = null
        context.server.server.removeListener('request', observeRequest)
        release.resolve()
        socket.destroy()
      }

      const head = await fetch(target, {
        method: 'HEAD',
        headers: { authorization, 'Tus-Resumable': '1.0.0' },
      })
      expect(head.headers.get('upload-offset')).toBe(String(body.length))

      const stored = await db.findObject(bucketName, objectName, 'id,version', {
        dontErrorOnEmpty: true,
      })
      expect(stored).toBeDefined()

      const object = await context.backend.getObject(
        context.config.storageS3Bucket,
        `${context.config.tenantId}/${bucketName}/${objectName}`,
        stored?.version
      )
      const bytes = Buffer.from(await new Response(object.body as ReadableStream).arrayBuffer())
      expect(bytes.length).toBe(body.length)
      expect(bytes.equals(body)).toBe(true)
    }
  )
})

describe('File-backed TUS — path traversal', () => {
  let context: TusTestContext
  let connection: Awaited<ReturnType<typeof getPostgresConnection>>
  let fileBackendPath: string
  let storage: StorageType

  beforeAll(async () => {
    fileBackendPath = await mkdtemp(path.join(tmpdir(), 'storage-tus-traversal-'))
    context = await createTusTestContext('file', { fileBackendPath })
  })

  afterAll(async () => {
    await context?.server?.close()
    vi.resetModules()
    if (fileBackendPath) {
      await removePath(fileBackendPath)
    }
  })

  beforeEach(async () => {
    const superUser = await getServiceKeyUser(context.config.tenantId)
    connection = await getPostgresConnection({
      tenantId: context.config.tenantId,
      user: superUser,
      superUser,
      host: 'localhost',
      disableHostCheck: true,
    })

    const db = new context.StoragePgDB(connection, {
      tenantId: context.config.tenantId,
      host: 'localhost',
    })

    storage = new context.Storage(
      context.backend,
      db,
      new context.TenantLocation(context.config.storageS3Bucket)
    )
  })

  afterEach(async () => {
    connection.dispose()
  })

  it('rejects traversal object names and does not write outside the file-backed TUS root', async () => {
    const bucketName = randomUUID()
    const escapePrefix = `storage-tus-escape-${randomUUID()}`
    const bucketRoot = path.join(
      context.fileBackendPath!,
      context.config.storageS3Bucket,
      context.config.tenantId,
      bucketName
    )
    const escapedPath = path.join(tmpdir(), escapePrefix)
    const objectName = path
      .relative(bucketRoot, path.join(escapedPath, 'escape.txt'))
      .split(path.sep)
      .join('/')

    await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`
    const createResponse = await createTusUpload(context, authorization, {
      bucketName,
      objectName,
      contentType: 'text/plain',
      cacheControl: '3600',
    })

    expect(createResponse.status).toBe(400)
    expect(await createResponse.text()).toContain('Invalid key')
    expect(createResponse.headers.get('location')).toBeNull()
    expect(await pathExists(bucketRoot)).toBe(false)
    expect(await pathExists(escapedPath)).toBe(false)
  })
})

describe('File-backed TUS — TUS_USE_FILE_VERSION_SEPARATOR', () => {
  let context: TusTestContext
  let connection: Awaited<ReturnType<typeof getPostgresConnection>>
  let fileBackendPath: string
  let storage: StorageType

  beforeAll(async () => {
    process.env.TUS_USE_FILE_VERSION_SEPARATOR = 'true'
    fileBackendPath = await mkdtemp(path.join(tmpdir(), 'storage-tus-file-separator-'))
    context = await createTusTestContext('file', { fileBackendPath })
  })

  afterAll(async () => {
    await context?.server?.close()
    delete process.env.TUS_USE_FILE_VERSION_SEPARATOR
    vi.resetModules()
    if (fileBackendPath) {
      await removePath(fileBackendPath)
    }
  })

  beforeEach(async () => {
    const superUser = await getServiceKeyUser(context.config.tenantId)
    connection = await getPostgresConnection({
      tenantId: context.config.tenantId,
      user: superUser,
      superUser,
      host: 'localhost',
      disableHostCheck: true,
    })

    const db = new context.StoragePgDB(connection, {
      tenantId: context.config.tenantId,
      host: 'localhost',
    })

    storage = new context.Storage(
      context.backend,
      db,
      new context.TenantLocation(context.config.storageS3Bucket)
    )
  })

  afterEach(async () => {
    connection.dispose()
  })

  it('uploads an object inside a folder', async () => {
    const bucketName = randomUUID()
    const objectName = `folder/sub/${randomUUID()}-cat.jpeg`

    await storage.createBucket({
      id: bucketName,
      name: bucketName,
      public: true,
    })

    const authorization = `Bearer ${await context.config.serviceKeyAsync}`

    await new Promise((resolve, reject) => {
      const upload = new tus.Upload(openAssetStream(), {
        endpoint: `${context.baseUrl}${context.config.tusPath}`,
        onShouldRetry: () => false,
        uploadDataDuringCreation: false,
        headers: {
          authorization,
          'x-upsert': 'true',
        },
        metadata: {
          bucketName,
          objectName,
          contentType: 'image/jpeg',
        },
        onError: reject,
        onSuccess: () => resolve(true),
      })

      upload.start()
    })

    const dbAsset = await storage.from(bucketName).findObject(objectName, '*')
    expect(dbAsset.name).toBe(objectName)
    expect(dbAsset.metadata?.size).toBe(assetSize)

    if (!dbAsset.version) {
      throw new Error('expected uploaded object version')
    }

    const storedObjectPath = getStoredObjectPath(context, bucketName, objectName, dbAsset.version)
    expect(storedObjectPath.endsWith(`-$v-${dbAsset.version}`)).toBe(true)
    expect(await pathExists(storedObjectPath)).toBe(true)
  })
})

describe('TUS body idle timeout', () => {
  const idleTimeoutMs = 200

  let context: TusTestContext
  let db: StoragePgDBType
  let storage: StorageType
  let connection: Awaited<ReturnType<typeof getPostgresConnection>>
  let bucketName: string
  let fileBackendPath: string

  beforeAll(async () => {
    fileBackendPath = await mkdtemp(path.join(tmpdir(), 'storage-tus-idle-'))
    context = await createTusTestContext('file', {
      fileBackendPath,
      tusBodyIdleTimeoutMs: idleTimeoutMs,
    })
  })

  afterAll(async () => {
    await context?.server?.close()
    vi.resetModules()
    await removePath(fileBackendPath)
  })

  beforeEach(async () => {
    const superUser = await getServiceKeyUser(context.config.tenantId)
    connection = await getPostgresConnection({
      superUser,
      user: superUser,
      tenantId: context.config.tenantId,
      host: 'localhost',
      disableHostCheck: true,
    })

    db = new context.StoragePgDB(connection, {
      tenantId: context.config.tenantId,
      host: 'localhost',
    })

    bucketName = randomUUID()
    storage = new context.Storage(
      context.backend,
      db,
      new context.TenantLocation(context.config.storageS3Bucket)
    )
    await storage.createBucket({ id: bucketName, name: bucketName, public: true })
  })

  afterEach(async () => {
    connection?.dispose()
  })

  async function createRawUpload(totalSize: number) {
    const authorization = `Bearer ${await context.config.serviceKeyAsync}`
    const objectName = `${randomUUID()}-idle-timeout.bin`

    const response = await createTusUpload(
      context,
      authorization,
      { bucketName, objectName, contentType: 'application/octet-stream' },
      totalSize
    )
    const location = response.headers.get('location')
    if (response.status !== 201 || !location) {
      throw new Error(`creation failed with status ${response.status}`)
    }

    return { uploadUrl: new URL(location, context.baseUrl), authorization }
  }

  function openRawPatch(
    uploadUrl: URL,
    authorization: string,
    offset: number,
    declaredLength: number
  ) {
    const req = http.request(uploadUrl, {
      method: 'PATCH',
      headers: {
        authorization,
        'Tus-Resumable': '1.0.0',
        'Upload-Offset': String(offset),
        'Content-Type': 'application/offset+octet-stream',
        'Content-Length': String(declaredLength),
      },
    })
    req.on('error', () => {})
    return req
  }

  async function headOffset(uploadUrl: URL, authorization: string): Promise<number> {
    return new Promise((resolve, reject) => {
      const req = http.request(
        uploadUrl,
        { method: 'HEAD', headers: { authorization, 'Tus-Resumable': '1.0.0' } },
        (res) => {
          res.resume()
          res.on('end', () => resolve(Number(res.headers['upload-offset'])))
        }
      )
      req.on('error', reject)
      req.end()
    })
  }

  it(
    'destroys a connection that goes silent mid-chunk, preserving already-received bytes',
    async () => {
      const totalSize = 2 * 1024 * 1024
      const sentSize = 64 * 1024
      const { uploadUrl, authorization } = await createRawUpload(totalSize)

      const patch = openRawPatch(uploadUrl, authorization, 0, totalSize)
      const destroyed = new Promise<void>((resolve) => {
        patch.on('error', () => resolve())
      })
      patch.write(Buffer.alloc(sentSize))
      // Deliberately never call .end() or .destroy()
      // simulate a connection that goes silent mid-chunk with no closing signal

      await destroyed
      patch.destroy()

      const offset = await headOffset(uploadUrl, authorization)
      expect(offset).toBe(sentSize)
    },
    idleTimeoutMs * 15
  )

  it(
    'does not time out a slow-but-steady trickle whose gaps stay under the idle threshold',
    async () => {
      const chunkSize = 16 * 1024
      const chunkCount = 6
      const totalSize = chunkSize * chunkCount
      const { uploadUrl, authorization } = await createRawUpload(totalSize)

      const patch = openRawPatch(uploadUrl, authorization, 0, totalSize)
      const response = new Promise<number>((resolve, reject) => {
        patch.on('response', (res) => resolve(res.statusCode ?? 0))
        patch.on('error', reject)
      })

      for (let i = 0; i < chunkCount; i++) {
        await sleep(idleTimeoutMs / 2)
        patch.write(Buffer.alloc(chunkSize))
      }
      patch.end()

      expect(await response).toBe(204)
    },
    idleTimeoutMs * 20
  )
})
