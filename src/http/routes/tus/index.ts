import * as https from 'node:https'
import { S3Client } from '@aws-sdk/client-s3'
import { PubSub } from '@internal/database'
import { ERRORS } from '@internal/errors'
import { createAgent } from '@internal/http'
import { createMetastore, defineCollections } from '@internal/metastore'
import { createDynamoClient, dynamodb } from '@internal/metastore/adapters/dynamodb'
import { logSchema } from '@internal/monitoring'
import { NodeHttpHandler } from '@smithy/node-http-handler'
import { getFileSizeLimit } from '@storage/limits'
import {
  AlsMemoryKV,
  FileStore,
  LockNotifier,
  PgLocker,
  S3Store,
  UploadId,
} from '@storage/protocols/tus'
import { ChainedLocker } from '@storage/protocols/tus/chained-locker'
import {
  DEFAULT_TUS_LOCKS_TABLE,
  MetastoreLocker,
  tusLocksCollection,
} from '@storage/protocols/tus/metastore-locker'
import { S3Locker } from '@storage/protocols/tus/s3-locker'
import { DataStore, Server, ServerOptions, ERRORS as TUS_ERRORS } from '@tus/server'
import type {
  FastifyInstance,
  FastifyReply,
  FastifyRequest,
  HookHandlerDoneFunction,
} from 'fastify'
import fastifyPlugin from 'fastify-plugin'
import * as http from 'http'
import type { ServerRequest as Request } from 'srvx'
import { getConfig } from '../../../config'
import { db, dbSuperUser, registerJwtAuth, storage } from '../../plugins'
import { closeConnectionAfterResponse } from '../../plugins/close-connection'
import { ROUTE_OPERATIONS } from '../operations'
import {
  findUploadBucket,
  generateUrl,
  getFileIdFromRequest,
  type MultiPartRequest,
  namingFunction,
  onCreate,
  onIncomingRequest,
  onResponseError,
  onUploadFinish,
  onUploadHead,
  SIGNED_URL_SUFFIX,
  verifySignedUploadRequest,
} from './lifecycle'

const {
  storageS3MaxSockets,
  storageS3Bucket,
  storageS3Endpoint,
  storageS3ForcePathStyle,
  storageS3Region,
  tusS3ClientTimeout,
  tusUrlExpiryMs,
  tusPath,
  tusPartSize,
  tusMaxConcurrentUploads,
  tusAllowS3Tags,
  tusLockType,
  tusLockDynamoTable,
  tusLockDynamoRegion,
  tusLockDynamoEndpoint,
  tusLockDynamoAccessKeyId,
  tusLockDynamoSecretAccessKey,
  tusLockDynamoCreateTable,
  tusLockTickMs,
  tusLockSelfFenceMs,
  tusLockTakeoverAfterMs,
  tusLockAcquireTimeoutMs,
  tusBodyIdleTimeoutMs,
  uploadFileSizeLimit,
  storageBackendType,
  storageFilePath,
} = getConfig()

function createTusStore(agent: { httpsAgent: https.Agent; httpAgent: http.Agent }) {
  if (storageBackendType === 's3') {
    return new S3Store({
      partSize: tusPartSize * 1024 * 1024, // Each uploaded part will have ${tusPartSize}MB,
      expirationPeriodInMilliseconds: tusUrlExpiryMs,
      cache: new AlsMemoryKV(),
      maxConcurrentPartUploads: tusMaxConcurrentUploads,
      useTags: tusAllowS3Tags,
      s3ClientConfig: {
        requestHandler: new NodeHttpHandler({
          ...agent,
          connectionTimeout: 5000,
          socketTimeout: tusS3ClientTimeout,
        }),
        bucket: storageS3Bucket,
        region: storageS3Region,
        endpoint: storageS3Endpoint,
        forcePathStyle: storageS3ForcePathStyle,
      },
    })
  }

  return new FileStore({
    directory: storageFilePath + '/' + storageS3Bucket,
  })
}

export function createTusLockS3Client(agent: { httpsAgent: https.Agent; httpAgent: http.Agent }) {
  const client = new S3Client({
    requestHandler: new NodeHttpHandler({
      ...agent,
      connectionTimeout: 5000,
      socketTimeout: tusS3ClientTimeout,
    }),
    region: storageS3Region,
    endpoint: storageS3Endpoint,
    forcePathStyle: storageS3ForcePathStyle,
  })
  client.middlewareStack.remove('loggerMiddleware')
  return client
}

export async function getTusMaxSize(rawReq: Request, uploadId: string | null) {
  const req = rawReq.runtime?.node?.req as MultiPartRequest

  if (!req.upload.tenantId) {
    return uploadFileSizeLimit
  }

  if (!uploadId) {
    return getFileSizeLimit(req.upload.tenantId)
  }

  const resourceId = UploadId.fromString(uploadId)
  await verifySignedUploadRequest(req, resourceId)

  const bucket =
    req.method === 'POST'
      ? await findUploadBucket(req, resourceId.bucket)
      : await req.upload.storage.asSuperUser().findBucket(resourceId.bucket, 'file_size_limit')

  const fileSizeLimit = await getFileSizeLimit(req.upload.tenantId, bucket.file_size_limit)
  // @tus/server treats a maxSize of 0 as unlimited
  if (fileSizeLimit === 0 && rawReq.headers.get('upload-length') !== '0') {
    throw TUS_ERRORS.ERR_MAX_SIZE_EXCEEDED
  }

  return fileSizeLimit
}

export function usesDynamoLocker(lockType: string) {
  return lockType === 'dynamodb' || lockType === 'postgres+dynamodb'
}

/** Schema changes of the metastore's DynamoDB tables, one JSON file each. */
const METASTORE_MIGRATIONS_DIRECTORY = './migrations/metastore'

/**
 * The TUS upload locker on a DynamoDB-backed metastore. With `TUS_LOCK_DYNAMODB_CREATE_TABLE`
 * the migration files are applied at startup and the result is checked; without it the
 * table is expected to exist already.
 */
export async function createTusDynamoLocker() {
  const metastore = createMetastore({
    adapter: dynamodb({
      client: createDynamoClient({
        region: tusLockDynamoRegion,
        endpoint: tusLockDynamoEndpoint,
        credentials:
          tusLockDynamoAccessKeyId && tusLockDynamoSecretAccessKey
            ? {
                accessKeyId: tusLockDynamoAccessKeyId,
                secretAccessKey: tusLockDynamoSecretAccessKey,
              }
            : undefined,
      }),
      migrations: {
        directory: METASTORE_MIGRATIONS_DIRECTORY,
        // The files name the default table. A deployment that renames it keeps its own
        // record of what was applied, so two of them can share one account and region.
        tables: { [DEFAULT_TUS_LOCKS_TABLE]: tusLockDynamoTable },
        migrationsTable: `${tusLockDynamoTable}-migrations`,
      },
    }),
    collections: defineCollections({ tusLocks: tusLocksCollection(tusLockDynamoTable) }),
    schema: {
      migrate: tusLockDynamoCreateTable,
      verify: tusLockDynamoCreateTable ? 'fail' : 'off',
    },
  })
  await metastore.start()

  return new MetastoreLocker({
    locks: metastore.collection('tusLocks'),
    close: () => metastore.close(),
    tickMs: tusLockTickMs,
    selfFenceMs: tusLockSelfFenceMs,
    takeoverAfterMs: tusLockTakeoverAfterMs,
    acquireTimeoutMs: tusLockAcquireTimeoutMs,
  })
}

export function dynamoLockerForRequest(
  dynamoLocker: MetastoreLocker | undefined,
  req: MultiPartRequest
) {
  if (!dynamoLocker) {
    throw ERRORS.InternalError(undefined, 'DynamoDB TUS locker is not configured')
  }

  return dynamoLocker.forRequest({
    tenantId: req.upload.tenantId,
    // Same path as the body idle timeout: the server aborts the upload context at once.
    abort: (reason) => {
      req.executionError ??= reason
      req.destroy(reason)
    },
  })
}

function createTusServer(
  lockNotifier: LockNotifier,
  agent: { httpsAgent: https.Agent; httpAgent: http.Agent },
  dynamoLocker?: MetastoreLocker
) {
  const datastore = createTusStore(agent)
  const sharedS3Client = tusLockType === 's3' ? createTusLockS3Client(agent) : undefined
  const serverOptions: ServerOptions & {
    datastore: DataStore
  } = {
    path: tusPath,
    datastore,
    disableTerminationForFinishedUploads: true,
    locker: (rawReq: Request) => {
      const req = rawReq.runtime?.node?.req as MultiPartRequest

      if (!req) {
        throw ERRORS.InternalError(undefined, 'Request object is missing')
      }

      switch (tusLockType) {
        case 'postgres':
          return new PgLocker(req.upload.storage.db, lockNotifier)

        case 's3':
          return new S3Locker({
            bucket: storageS3Bucket,
            keyPrefix: `__tus_locks/${req.upload.tenantId}/`,
            logger: console,
            lockTtlMs: 15 * 1000, // 15 seconds
            maxRetries: 10,
            retryDelayMs: 250,
            renewalIntervalMs: 10 * 1000, // 10 seconds
            s3Client: sharedS3Client!,
            notifier: lockNotifier,
          })

        case 'dynamodb':
          return dynamoLockerForRequest(dynamoLocker, req)

        case 'postgres+dynamodb':
          // DynamoDB first: it fails fast and holds no tenant connection while waiting.
          return new ChainedLocker([
            dynamoLockerForRequest(dynamoLocker, req),
            new PgLocker(req.upload.storage.db, lockNotifier),
          ])

        default:
          throw ERRORS.InternalError(undefined, 'Unsupported TUS locker type')
      }
    },
    namingFunction,
    onUploadCreate: onCreate,
    onUploadFinish: (req, upload) => onUploadFinish(req, upload, datastore),
    onIncomingRequest: (req, id) => onIncomingRequest(req, id, datastore),
    generateUrl,
    getFileIdFromRequest,
    onResponseError,
    respectForwardedHeaders: true,
    allowedHeaders: ['Authorization', 'X-Upsert', 'Upload-Expires', 'ApiKey', 'x-signature'],
    exposedHeaders: ['Supabase-Object-Id', 'Supabase-Object-Version-Id'],
    maxSize: getTusMaxSize,
  }
  const server = new Server(serverOptions)
  const headHandler = server.handlers.HEAD
  const sendHead = headHandler.send.bind(headHandler)
  headHandler.send = async (req, context, headers) => {
    // @tus/server builds error responses from the shared headers.
    headers?.set('Cache-Control', 'no-store')
    const response = await sendHead(req, context, headers)
    await onUploadHead(req, response, datastore)
    return response
  }
  return server
}

export default async function routes(fastify: FastifyInstance) {
  const lockNotifier = new LockNotifier(PubSub)
  await lockNotifier.start()

  const agent = createAgent('s3_tus', {
    maxSockets: storageS3MaxSockets,
  })
  agent.monitor()

  const dynamoLocker = usesDynamoLocker(tusLockType) ? await createTusDynamoLocker() : undefined

  fastify.addHook('onClose', async () => {
    agent.close()

    await dynamoLocker?.close().catch((e) => {
      logSchema.error(fastify.log, 'Failed to close TUS DynamoDB locker', {
        type: 'tus',
        error: e,
      })
    })

    await lockNotifier.stop().catch((e) => {
      logSchema.error(fastify.log, 'Failed to stop TUS lock notifier', {
        type: 'tus',
        error: e,
      })
    })
  })

  const tusServer = createTusServer(lockNotifier, agent, dynamoLocker)

  // authenticated routes
  fastify.register(async (fastify) => {
    registerJwtAuth(fastify)
    fastify.register(db)
    fastify.register(storage)

    fastify.register(authenticatedRoutes, {
      tusServer,
      signed: false,
    })
  })

  // signed routes
  fastify.register(
    async (fastify) => {
      fastify.register(dbSuperUser)
      fastify.register(storage)

      fastify.register(authenticatedRoutes, {
        tusServer,
        signed: true,
      })
    },
    { prefix: SIGNED_URL_SUFFIX }
  )

  // public routes
  fastify.register(async (fastify) => {
    fastify.register(publicRoutes, {
      tusServer,
      signed: false,
    })
  })

  // public signed routes
  fastify.register(
    async (fastify) => {
      fastify.register(dbSuperUser)
      fastify.register(storage)

      fastify.register(publicRoutes, {
        tusServer,
        signed: true,
      })
    },
    { prefix: SIGNED_URL_SUFFIX }
  )
}

function setTusRequestContext(
  req: FastifyRequest,
  reply: FastifyReply,
  done: HookHandlerDoneFunction,
  isSigned: boolean
) {
  // TUS protocol rejections write directly and skip Fastify's onSend hook.
  const writeHead = reply.raw.writeHead
  reply.raw.writeHead = (...args) => {
    if (args[0] >= 400) {
      closeConnectionAfterResponse(req.raw, reply.raw, req.raw.executionError)
    }
    req.db?.dispose()
    return Reflect.apply(writeHead, reply.raw, args)
  }

  ;(req.raw as MultiPartRequest).log = req.log
  ;(req.raw as MultiPartRequest).upload = {
    tenantId: req.tenantId,
    storage: req.storage,
    owner: req.owner,
    db: req.db,
    isUpsert: req.headers['x-upsert'] === 'true',
    isSigned,
    reqId: req.id,
    sbReqId: req.sbReqId,
  }
  done()
}

async function handleTusRequest(tusServer: Server, req: FastifyRequest, res: FastifyReply) {
  req.dbLeaseOwnedByHandler = true
  try {
    return await tusServer.handle(req.raw, res.raw)
  } finally {
    // Cover pre-header failures.
    if (!res.raw.headersSent) req.db?.dispose()
  }
}

export async function handleTusRequestWithIdleTimeout(
  tusServer: Server,
  req: FastifyRequest,
  res: FastifyReply
) {
  const socket = req.raw.socket
  const isDone = () => req.raw.complete || req.raw.readableEnded || req.raw.destroyed
  const hasDeclaredBody =
    req.raw.headers['transfer-encoding'] !== undefined ||
    Number(req.raw.headers['content-length']) > 0
  if (!socket || tusBodyIdleTimeoutMs <= 0 || !hasDeclaredBody || isDone()) {
    return handleTusRequest(tusServer, req, res)
  }

  // We use our own timer instead of socket or stream events, so we don't interfere with how the body gets read
  // bytesRead alone is not enough, because it also stalls when our own write to disk or S3 is slow
  // Track incoming-buffer consumption so draining the last buffered bytes gives
  // the client another idle interval. This does not measure backend writes.
  // readableLength > 0 means there is still unread data sitting in the buffer
  let lastBytesRead = socket.bytesRead
  let lastBytesConsumed = lastBytesRead - req.raw.readableLength
  let idleTimer: NodeJS.Timeout

  const disarm = () => {
    clearTimeout(idleTimer)
    req.raw.removeListener('end', disarm)
    req.raw.removeListener('close', disarm)
  }

  const checkIdle = () => {
    if (isDone()) {
      disarm()
      return
    }

    const currentBytesRead = socket.bytesRead
    const currentBytesConsumed = currentBytesRead - req.raw.readableLength
    if (
      currentBytesRead > lastBytesRead ||
      currentBytesConsumed > lastBytesConsumed ||
      req.raw.readableLength > 0
    ) {
      lastBytesRead = currentBytesRead
      lastBytesConsumed = currentBytesConsumed
      idleTimer = setTimeout(checkIdle, tusBodyIdleTimeoutMs)
      return
    }

    const err = ERRORS.TusError('TUS request body idle timeout - no bytes received', 408)
    req.raw.executionError = err
    req.raw.destroy(err)
  }

  idleTimer = setTimeout(checkIdle, tusBodyIdleTimeoutMs)
  // Stop tracking idle time once the client has sent the full body, so
  // slow lock acquisition or upload finalization afterward can't trip a
  // "no bytes received" timeout
  req.raw.once('end', disarm)
  // A disconnect never fires 'end', so also disarm on 'close'
  req.raw.once('close', disarm)

  try {
    return await handleTusRequest(tusServer, req, res)
  } finally {
    disarm()
  }
}

export const authenticatedRoutes = fastifyPlugin(
  async (fastify: FastifyInstance, options: { tusServer: Server; signed: boolean }) => {
    const operationSuffix = options.signed ? '_signed' : ''
    fastify.register(async function authorizationContext(fastify) {
      fastify.addContentTypeParser('application/offset+octet-stream', (request, payload, done) =>
        done(null)
      )

      fastify.addHook('onRequest', (req, res, done) => {
        AlsMemoryKV.localStorage.run(new Map(), () => {
          done()
        })
      })

      fastify.addHook('preHandler', (req, res, done) =>
        setTusRequestContext(req, res, done, options.signed)
      )

      fastify.post(
        '/',
        {
          schema: { summary: 'Handle POST request for TUS Resumable uploads', tags: ['resumable'] },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_CREATE_UPLOAD}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequestWithIdleTimeout(options.tusServer, req, res)
        }
      )

      fastify.post(
        '/*',
        {
          schema: { summary: 'Handle POST request for TUS Resumable uploads', tags: ['resumable'] },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_CREATE_UPLOAD}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequestWithIdleTimeout(options.tusServer, req, res)
        }
      )

      fastify.put(
        '/*',
        {
          schema: { summary: 'Handle PUT request for TUS Resumable uploads', tags: ['resumable'] },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_UPLOAD_PART}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequestWithIdleTimeout(options.tusServer, req, res)
        }
      )
      fastify.patch(
        '/*',
        {
          schema: {
            summary: 'Handle PATCH request for TUS Resumable uploads',
            tags: ['resumable'],
          },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_UPLOAD_PART}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequestWithIdleTimeout(options.tusServer, req, res)
        }
      )
      fastify.head(
        '/*',
        {
          schema: { summary: 'Handle HEAD request for TUS Resumable uploads', tags: ['resumable'] },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_GET_UPLOAD}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequest(options.tusServer, req, res)
        }
      )
      fastify.delete(
        '/*',
        {
          schema: {
            summary: 'Handle DELETE request for TUS Resumable uploads',
            tags: ['resumable'],
          },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_DELETE_UPLOAD}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequest(options.tusServer, req, res)
        }
      )
    })
  }
)

export const publicRoutes = fastifyPlugin(
  async (fastify: FastifyInstance, options: { tusServer: Server; signed: boolean }) => {
    const operationSuffix = options.signed ? '_signed' : ''
    fastify.register(async (fastify) => {
      fastify.addContentTypeParser('application/offset+octet-stream', (request, payload, done) =>
        done(null)
      )

      fastify.addHook('preHandler', (req, res, done) =>
        setTusRequestContext(req, res, done, options.signed)
      )

      fastify.options(
        '/',
        {
          schema: {
            tags: ['resumable'],
            summary: 'Handle OPTIONS request for TUS Resumable uploads',
            description: 'Handle OPTIONS request for TUS Resumable uploads',
          },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_OPTIONS}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequest(options.tusServer, req, res)
        }
      )

      fastify.options(
        '/*',
        {
          schema: {
            tags: ['resumable'],
            summary: 'Handle OPTIONS request for TUS Resumable uploads',
            description: 'Handle OPTIONS request for TUS Resumable uploads',
          },
          config: {
            operation: `${ROUTE_OPERATIONS.TUS_OPTIONS}${operationSuffix}`,
          },
        },
        async (req, res) => {
          await handleTusRequest(options.tusServer, req, res)
        }
      )
    })
  }
)
