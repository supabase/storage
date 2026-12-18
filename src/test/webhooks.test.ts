import type { TenantConnection } from '@internal/database'
import { getConfig, mergeConfig } from '../config'

vi.hoisted(() => {
  process.env.PG_QUEUE_ENABLE = 'true'
  process.env.WEBHOOK_URL = 'https://example.com/webhook'
})

const { serviceKeyAsync, tenantId } = getConfig()

mergeConfig({
  pgQueueEnable: true,
  requestTraceHeader: 'trace-id',
})

import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { Obj } from '@storage/schemas'
import { randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import FormData from 'form-data'
import fs from 'fs'
import type { MockInstance } from 'vitest'
import app from '../app'
import { S3Backend } from '../storage/backend'
import {
  ObjectAdminDeleteAllBefore,
  ObjectAdminDeleteAllBeforeHandler,
  PurgeCdnCache,
  QUEUES,
} from '../storage/events'
import { WEBHOOK_SEND_TIMEOUT_MS } from '../storage/events/webhooks/webhook'
import { mockQueue, useMockObject } from './common'
import { withDeleteEnabled } from './utils/storage'

function webhookCalls(spy: MockInstance) {
  const isPurgeMessage = (message: unknown): boolean =>
    Array.isArray(message)
      ? message.length > 0 && message.every((entry) => entry instanceof PurgeCdnCache)
      : message instanceof PurgeCdnCache
  return spy.mock.calls.filter(([message]) => !isPurgeMessage(message))
}

describe('Webhooks', () => {
  useMockObject()

  let pg: TenantConnection
  beforeAll(async () => {
    const superUser = await getServiceKeyUser(tenantId)
    pg = await getPostgresConnection({
      tenantId,
      superUser,
      user: superUser,
      host: 'localhost',
    })
  })

  let appInstance: FastifyInstance
  let sendSpy: MockInstance
  beforeEach(() => {
    const mocks = mockQueue()
    sendSpy = mocks.sendSpy
    appInstance = app()
  })

  // Objects a test wrote into another bucket (cross-bucket move/copy destinations).
  const destinationObjects: { bucketId: string; name: string }[] = []

  afterEach(async () => {
    await appInstance.close()
    await deleteObjects(pg, destinationObjects.splice(0))
  })

  it('will emit a webhook upon object creation', async () => {
    const form = new FormData()

    const authorization = `Bearer ${await serviceKeyAsync}`
    form.append('file', fs.createReadStream(`./src/test/assets/sadcat.jpg`))
    const headers = Object.assign({}, form.getHeaders(), {
      authorization,
    })

    const fileName = (Math.random() + 1).toString(36).substring(7)

    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/bucket6/public/${fileName}.png`,
      headers,
      payload: form,
    })
    expect(response.statusCode).toBe(200)
    expect(sendSpy).toHaveBeenCalledTimes(1)
    expect(sendSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            type: 'ObjectCreated:Post',
            $version: 'v1',
            applyTime: expect.any(Number),
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              metadata: expect.objectContaining({
                cacheControl: 'no-cache',
                contentLength: 3746,
                eTag: 'abc',
                lastModified: expect.any(Date),
                httpStatusCode: 200,
                mimetype: 'image/png',
                size: 3746,
              }),
              name: `public/${fileName}.png`,
              uploadType: 'standard',
              bytesChanged: 3746,
              objectsChanged: 1,
              tenant: expect.objectContaining({
                ref: 'bjhaohmqunupljrqypxz',
              }),
            }),
          }),
          tenant: expect.objectContaining({
            ref: 'bjhaohmqunupljrqypxz',
          }),
        }),
      }),
      { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS }
    )
  })

  it('keeps trace reqId separate from sbReqId in queued webhook payloads', async () => {
    const form = new FormData()

    const authorization = `Bearer ${await serviceKeyAsync}`
    form.append('file', fs.createReadStream(`./src/test/assets/sadcat.jpg`))
    const headers = Object.assign({}, form.getHeaders(), {
      authorization,
      'trace-id': 'trace-123',
      'sb-request-id': 'sb-req-123',
    })

    const fileName = (Math.random() + 1).toString(36).substring(7)

    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/bucket6/public/${fileName}.png`,
      headers,
      payload: form,
    })

    expect(response.statusCode).toBe(200)
    expect(sendSpy).toHaveBeenCalledTimes(1)
    const queuedWebhook = sendSpy.mock.calls[0][0].data

    expect(queuedWebhook).not.toHaveProperty('sbReqId') // not top level
    expect(queuedWebhook.event.payload.reqId).toEqual(expect.any(String))
    expect(queuedWebhook.event.payload.sbReqId).toBe('sb-req-123')
    expect(queuedWebhook.event.payload.reqId).not.toBe(queuedWebhook.event.payload.sbReqId)
  })

  it('will emit bytesChanged netting the replaced object size upon upsert (ObjectCreated:Put)', async () => {
    const authorization = `Bearer ${await serviceKeyAsync}`
    const fileName = (Math.random() + 1).toString(36).substring(7)
    const url = `/object/bucket6/public/${fileName}.png`

    const uploadForm = () => {
      const form = new FormData()
      form.append('file', fs.createReadStream(`./src/test/assets/sadcat.jpg`))
      return form
    }

    vi.spyOn(S3Backend.prototype, 'uploadObject').mockResolvedValueOnce({
      httpStatusCode: 200,
      size: 111,
      mimetype: 'image/png',
      lastModified: new Date('Thu, 12 Aug 2021 16:00:00 GMT'),
      eTag: 'old-etag',
      cacheControl: 'no-cache',
      contentLength: 111,
    })

    const createForm = uploadForm()
    const created = await appInstance.inject({
      method: 'POST',
      url,
      headers: Object.assign({}, createForm.getHeaders(), { authorization }),
      payload: createForm,
    })
    expect(created.statusCode, created.body).toBe(200)
    expect(webhookCalls(sendSpy)).toHaveLength(1)

    const overwriteForm = uploadForm()
    const overwritten = await appInstance.inject({
      method: 'POST',
      url,
      headers: Object.assign({}, overwriteForm.getHeaders(), {
        authorization,
        'x-upsert': 'true',
      }),
      payload: overwriteForm,
    })
    expect(overwritten.statusCode, overwritten.body).toBe(200)
    // Adds 2 jobs because overwriting also schedules physical cleanup of the replaced S3 object (ObjectAdminDelete)
    expect(webhookCalls(sendSpy)).toHaveLength(3)

    expect(webhookCalls(sendSpy)[2][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          event: expect.objectContaining({
            type: 'ObjectCreated:Put',
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              name: `public/${fileName}.png`,
              metadata: expect.objectContaining({ size: 3746 }),
              // The new upload's size, net of the replaced object's 111 bytes.
              bytesChanged: 3746 - 111,
              objectsChanged: 0,
              // The replaced row is reported so bytesChanged is independently
              // verifiable from the payload: 3746 - 111.
              replacedObject: expect.objectContaining({
                metadata: expect.objectContaining({ size: 111 }),
              }),
            }),
          }),
        }),
      })
    )

    const putPayload = webhookCalls(sendSpy)[2][0].data.event.payload
    expect(putPayload.bytesChanged).toBe(
      putPayload.metadata.size - putPayload.replacedObject.metadata.size
    )
    // A replaced row is netted out: one object removed, one added
    expect(putPayload.objectsChanged).toBe(0)
  })

  it('emits ObjectCreated:Post, not Put, when x-upsert=true is set on a first-time create (nothing existed to replace)', async () => {
    const authorization = `Bearer ${await serviceKeyAsync}`
    const fileName = (Math.random() + 1).toString(36).substring(7)

    const form = new FormData()
    form.append('file', fs.createReadStream(`./src/test/assets/sadcat.jpg`))

    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/bucket6/public/${fileName}.png`,
      headers: Object.assign({}, form.getHeaders(), { authorization, 'x-upsert': 'true' }),
      payload: form,
    })

    expect(response.statusCode, response.body).toBe(200)
    expect(sendSpy).toHaveBeenCalledTimes(1)

    const queuedWebhook = sendSpy.mock.calls[0][0].data
    expect(queuedWebhook.event.type).toBe('ObjectCreated:Post')
    expect(queuedWebhook.event.payload.metadata).toMatchObject({ size: 3746 })
    expect(queuedWebhook.event.payload.oldObject).toBeUndefined()
    // Nothing existed to replace, so the full new size is the byte delta.
    expect(queuedWebhook.event.payload.bytesChanged).toBe(3746)
    expect(queuedWebhook.event.payload.objectsChanged).toBe(1)
    expect(queuedWebhook.event.payload.replacedObject).toBeUndefined()
  })

  it('will emit a webhook upon object deletion', async () => {
    const obj = await createObject(pg, 'bucket6')

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/object/bucket6/${obj.name}`,
      headers: {
        authorization,
      },
    })
    expect(response.statusCode).toBe(200)
    expect(webhookCalls(sendSpy)).toHaveLength(1)

    expect(webhookCalls(sendSpy)[0][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            $version: 'v1',
            type: 'ObjectRemoved:Delete',
            applyTime: expect.any(Number),
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              name: obj.name,
              version: obj.version,
              metadata: obj.metadata,
              bytesChanged: -3746,
              objectsChanged: -1,
              tenant: {
                host: undefined,
                ref: 'bjhaohmqunupljrqypxz',
              },
              reqId: expect.any(String),
            }),
          }),
          tenant: {
            host: undefined,
            ref: 'bjhaohmqunupljrqypxz',
          },
        }),
      })
    )
  })

  it('will emit a webhook upon object moved', async () => {
    const obj = await createObject(pg, 'bucket6')

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/move`,
      headers: {
        authorization,
      },
      payload: {
        bucketId: 'bucket6',
        sourceKey: obj.name,
        destinationKey: `${obj.name}-moved`,
      },
    })

    expect(response.statusCode).toBe(200)
    expect(webhookCalls(sendSpy)).toHaveLength(3)

    expect(webhookCalls(sendSpy)[1][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            $version: 'v1',
            type: 'ObjectRemoved:Move',
            applyTime: expect.any(Number),
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              metadata: expect.objectContaining({
                cacheControl: 'no-cache',
                contentLength: 3746,
                eTag: 'abc',
                lastModified: expect.any(String),
                httpStatusCode: 200,
                mimetype: 'image/png',
                size: 3746,
              }),
              name: obj.name,
              version: expect.any(String),
              // DISABLED: the source's own content is freed by the move.
              bytesChanged: -3746,
              objectsChanged: -1,
              tenant: {
                host: undefined,
                ref: 'bjhaohmqunupljrqypxz',
              },
              reqId: expect.any(String),
            }),
          }),
          tenant: {
            host: undefined,
            ref: 'bjhaohmqunupljrqypxz',
          },
        }),
      })
    )

    expect(webhookCalls(sendSpy)[2][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            $version: 'v1',
            type: 'ObjectCreated:Move',
            applyTime: expect.any(Number),
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              version: expect.any(String),
              metadata: expect.objectContaining({
                cacheControl: 'no-cache',
                contentLength: 3746,
                eTag: 'abc',
                lastModified: expect.any(Date),
                httpStatusCode: 200,
                mimetype: 'image/png',
                size: 3746,
              }),
              name: `${obj.name}-moved`,
              bytesChanged: 3746,
              objectsChanged: 1,
              oldObject: {
                bucketId: 'bucket6',
                name: obj.name,
                version: expect.any(String),
                metadata: expect.objectContaining({ size: 3746 }),
              },
              tenant: {
                host: undefined,
                ref: 'bjhaohmqunupljrqypxz',
              },
              reqId: expect.any(String),
            }),
          }),
          tenant: {
            host: undefined,
            ref: 'bjhaohmqunupljrqypxz',
          },
        }),
      })
    )
  })

  it('will emit destination bucket in ObjectCreated:Move payload for cross-bucket moves', async () => {
    const obj = await createObject(pg, 'bucket6')
    const destinationKey = `${obj.name}-moved-${randomUUID()}`
    destinationObjects.push({ bucketId: 'bucket2', name: destinationKey })

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/move`,
      headers: {
        authorization,
      },
      payload: {
        bucketId: 'bucket6',
        sourceKey: obj.name,
        destinationBucket: 'bucket2',
        destinationKey,
      },
    })

    expect(response.statusCode).toBe(200)
    expect(webhookCalls(sendSpy)).toHaveLength(3)
    expect(webhookCalls(sendSpy)[2][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          event: expect.objectContaining({
            type: 'ObjectCreated:Move',
            payload: expect.objectContaining({
              bucketId: 'bucket2',
              name: destinationKey,
              oldObject: expect.objectContaining({
                bucketId: 'bucket6',
                name: obj.name,
                metadata: expect.objectContaining({ size: 3746 }),
              }),
            }),
          }),
        }),
      })
    )
  })

  it('will emit a webhook upon object copied', async () => {
    const obj = await createObject(pg, 'bucket6')

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/copy`,
      headers: {
        authorization,
      },
      payload: {
        bucketId: 'bucket6',
        sourceKey: obj.name,
        destinationKey: `${obj.name}-copied`,
      },
    })

    expect(response.statusCode).toBe(200)
    expect(sendSpy).toHaveBeenCalledTimes(1)

    expect(sendSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            $version: 'v1',
            applyTime: expect.any(Number),
            type: 'ObjectCreated:Copy',
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              metadata: expect.objectContaining({
                cacheControl: 'no-cache',
                contentLength: 3746,
                eTag: 'abc',
                lastModified: expect.any(Date),
                httpStatusCode: 200,
                mimetype: 'image/png',
                size: 3746,
              }),
              name: `${obj.name}-copied`,
              bytesChanged: 3746,
              objectsChanged: 1,
              tenant: {
                host: undefined,
                ref: 'bjhaohmqunupljrqypxz',
              },
            }),
          }),
          tenant: {
            host: undefined,
            ref: 'bjhaohmqunupljrqypxz',
          },
        }),
      }),
      { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS }
    )
  })

  it('will emit destination bucket in ObjectCreated:Copy payload for cross-bucket copies', async () => {
    const obj = await createObject(pg, 'bucket6')
    const destinationKey = `${obj.name}-copied-${randomUUID()}`
    destinationObjects.push({ bucketId: 'bucket2', name: destinationKey })

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/copy`,
      headers: {
        authorization,
      },
      payload: {
        bucketId: 'bucket6',
        sourceKey: obj.name,
        destinationBucket: 'bucket2',
        destinationKey,
      },
    })

    expect(response.statusCode).toBe(200)
    expect(sendSpy).toHaveBeenCalledTimes(1)
    expect(sendSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          event: expect.objectContaining({
            type: 'ObjectCreated:Copy',
            payload: expect.objectContaining({
              bucketId: 'bucket2',
              name: destinationKey,
              metadata: expect.objectContaining({ size: 3746 }),
            }),
          }),
        }),
      }),
      { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS }
    )
  })

  it('will emit bytesChanged netting the replaced object size when a copy overwrites an existing destination (ObjectCreated:Copy, upsert)', async () => {
    const source = await createObject(pg, 'bucket6')
    const destination = await createObject(pg, 'bucket6', undefined, {
      metadata: {
        cacheControl: 'no-cache',
        contentLength: 111,
        eTag: 'old-etag',
        lastModified: new Date(),
        httpStatusCode: 200,
        mimetype: 'image/png',
        size: 111,
      },
    })

    const authorization = `Bearer ${await serviceKeyAsync}`
    const response = await appInstance.inject({
      method: 'POST',
      url: `/object/copy`,
      headers: {
        authorization,
        'x-upsert': 'true',
      },
      payload: {
        bucketId: 'bucket6',
        sourceKey: source.name,
        destinationKey: destination.name,
      },
    })

    expect(response.statusCode, response.body).toBe(200)
    // Overwriting the destination also schedules physical cleanup of its previous version (ObjectAdminDelete)
    expect(webhookCalls(sendSpy)).toHaveLength(2)
    expect(webhookCalls(sendSpy)[1][0]).toEqual(
      expect.objectContaining({
        data: expect.objectContaining({
          event: expect.objectContaining({
            type: 'ObjectCreated:Copy',
            payload: expect.objectContaining({
              bucketId: 'bucket6',
              name: destination.name,
              metadata: expect.objectContaining({ size: 3746 }),
              // The new copy's size, net of the replaced destination's 111 bytes.
              bytesChanged: 3746 - 111,
              objectsChanged: 0,
              replacedObject: expect.objectContaining({
                metadata: expect.objectContaining({ size: 111 }),
              }),
            }),
          }),
        }),
      })
    )

    const copyPayload = webhookCalls(sendSpy)[1][0].data.event.payload
    expect(copyPayload.bytesChanged).toBe(
      copyPayload.metadata.size - copyPayload.replacedObject.metadata.size
    )
    // A replaced row is netted out: one object removed, one added
    expect(copyPayload.objectsChanged).toBe(0)
  })

  it('will emit webhooks for each deleted object during empty bucket operation', async () => {
    const emptyTestBucketName = `bucket-empty-webhook-test-${randomUUID()}`
    const authorization = `Bearer ${await serviceKeyAsync}`

    // Create a dedicated bucket for this test
    await appInstance.inject({
      method: 'POST',
      url: `/bucket`,
      headers: {
        authorization,
      },
      payload: {
        name: emptyTestBucketName,
      },
    })

    const objectCreatedAt = new Date(Date.now() - 1_000)
    const objects = await Promise.all([
      createObject(pg, emptyTestBucketName, objectCreatedAt),
      createObject(pg, emptyTestBucketName, objectCreatedAt),
      createObject(pg, emptyTestBucketName, objectCreatedAt),
    ])

    const response = await appInstance.inject({
      method: 'POST',
      url: `/bucket/${emptyTestBucketName}/empty`,
      headers: {
        authorization,
      },
    })

    expect(response.statusCode).toBe(200)

    // Pass call invoked by empty on to the job handler to trigger the webhooks
    expect(sendSpy).toHaveBeenCalledTimes(1)
    const deleteJobCall = sendSpy.mock.calls[0][0]
    expect(deleteJobCall).toBeInstanceOf(ObjectAdminDeleteAllBefore)
    await new ObjectAdminDeleteAllBeforeHandler().handle({
      queue: QUEUES.objectAdminDeleteAllBefore,
      message: {
        id: 'test-job',
        data: deleteJobCall.data,
        headers: {},
        timestamp: Date.now(),
        attempt: 1,
      },
      signal: new AbortController().signal,
      heartbeat: async () => {},
    } as never)

    // Check ObjectRemoved:Delete webhooks were sent as expected: the delete job first, then
    // one batch carrying a webhook per object.
    expect(webhookCalls(sendSpy)).toHaveLength(2)
    const emptiedWebhooks = webhookCalls(sendSpy)[1][0]
    expect(emptiedWebhooks).toHaveLength(objects.length)
    objects.forEach((obj) => {
      expect(emptiedWebhooks).toContainEqual(
        expect.objectContaining({
          data: expect.objectContaining({
            $version: 'v1',
            event: expect.objectContaining({
              $version: 'v1',
              type: 'ObjectRemoved:Delete',
              applyTime: expect.any(Number),
              payload: expect.objectContaining({
                bucketId: emptyTestBucketName,
                name: obj.name,
                version: obj.version,
                metadata: obj.metadata,
                bytesChanged: -3746,
                objectsChanged: -1,
                tenant: {
                  host: undefined,
                  ref: 'bjhaohmqunupljrqypxz',
                },
                reqId: expect.any(String),
              }),
            }),
            tenant: {
              host: undefined,
              ref: 'bjhaohmqunupljrqypxz',
            },
          }),
        })
      )
    })

    // Clean up: delete the bucket
    await appInstance.inject({
      method: 'DELETE',
      url: `/bucket/${emptyTestBucketName}`,
      headers: {
        authorization,
      },
    })
  })

  it('will emit webhook for single object deletion', async () => {
    const deleteTestBucketName = 'bucket-delete-object-webhook-test'
    const authorization = `Bearer ${await serviceKeyAsync}`

    // Create a dedicated bucket for this test
    await appInstance.inject({
      method: 'POST',
      url: `/bucket`,
      headers: {
        authorization,
      },
      payload: {
        name: deleteTestBucketName,
      },
    })

    // Create a single object
    const obj = await createObject(pg, deleteTestBucketName)

    // Delete the object via the deleteObject endpoint
    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/object/${deleteTestBucketName}/${obj.name}`,
      headers: {
        authorization,
      },
    })

    expect(response.statusCode).toBe(200)

    // Check ObjectRemoved:Delete webhook was sent
    expect(sendSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        data: expect.objectContaining({
          $version: 'v1',
          event: expect.objectContaining({
            $version: 'v1',
            type: 'ObjectRemoved:Delete',
            applyTime: expect.any(Number),
            payload: expect.objectContaining({
              bucketId: deleteTestBucketName,
              name: obj.name,
              version: obj.version,
              metadata: obj.metadata,
              bytesChanged: -3746,
              objectsChanged: -1,
              tenant: {
                host: undefined,
                ref: tenantId,
              },
              reqId: expect.any(String),
            }),
          }),
          tenant: {
            host: undefined,
            ref: tenantId,
          },
        }),
      }),
      { sendTimeout: WEBHOOK_SEND_TIMEOUT_MS }
    )

    // Clean up: delete the bucket
    await appInstance.inject({
      method: 'DELETE',
      url: `/bucket/${deleteTestBucketName}`,
      headers: {
        authorization,
      },
    })
  })

  it('will emit webhooks for multiple object deletions', async () => {
    const deleteMultipleTestBucketName = 'bucket-delete-objects-webhook-test'
    const authorization = `Bearer ${await serviceKeyAsync}`

    // Create a dedicated bucket for this test
    await appInstance.inject({
      method: 'POST',
      url: `/bucket`,
      headers: {
        authorization,
      },
      payload: {
        name: deleteMultipleTestBucketName,
      },
    })

    // Create multiple objects
    const objects = await Promise.all([
      createObject(pg, deleteMultipleTestBucketName),
      createObject(pg, deleteMultipleTestBucketName),
      createObject(pg, deleteMultipleTestBucketName),
    ])

    // Delete the objects via the deleteObjects endpoint
    const response = await appInstance.inject({
      method: 'DELETE',
      url: `/object/${deleteMultipleTestBucketName}`,
      headers: {
        authorization,
        'Content-Type': 'application/json',
      },
      payload: {
        prefixes: objects.map((obj) => obj.name),
      },
    })

    expect(response.statusCode).toBe(200)

    // Check ObjectRemoved:Delete webhooks were sent for each object, in one batch
    expect(webhookCalls(sendSpy)).toHaveLength(1)
    const deletedWebhooks = webhookCalls(sendSpy)[0][0]
    expect(deletedWebhooks).toHaveLength(objects.length)
    objects.forEach((obj) => {
      expect(deletedWebhooks).toContainEqual(
        expect.objectContaining({
          data: expect.objectContaining({
            $version: 'v1',
            event: expect.objectContaining({
              $version: 'v1',
              type: 'ObjectRemoved:Delete',
              applyTime: expect.any(Number),
              payload: expect.objectContaining({
                bucketId: deleteMultipleTestBucketName,
                name: obj.name,
                version: obj.version,
                metadata: obj.metadata,
                bytesChanged: -3746,
                objectsChanged: -1,
                tenant: {
                  host: undefined,
                  ref: tenantId,
                },
                reqId: expect.any(String),
              }),
            }),
            tenant: {
              host: undefined,
              ref: tenantId,
            },
          }),
        })
      )
    })

    // Clean up: delete the bucket
    await appInstance.inject({
      method: 'DELETE',
      url: `/bucket/${deleteMultipleTestBucketName}`,
      headers: {
        authorization,
      },
    })
  })
})

async function deleteObjects(pg: TenantConnection, objects: { bucketId: string; name: string }[]) {
  if (objects.length === 0) return
  const tnx = await pg.transaction()
  try {
    await withDeleteEnabled(tnx, async (db) => {
      for (const { bucketId, name } of objects) {
        await db.query({
          text: 'DELETE FROM objects WHERE bucket_id = $1 AND name = $2',
          values: [bucketId, name],
        })
      }
    })
    await tnx.commit()
  } catch (error) {
    await tnx.rollback()
    throw error
  }
}

async function createObject(
  pg: TenantConnection,
  bucketId: string,
  createdAt?: Date,
  overrides: { objectName?: string; metadata?: Record<string, unknown> } = {}
) {
  const objectName = overrides.objectName ?? randomUUID()
  const tnx = await pg.transaction()
  const createdAtIso = createdAt?.toISOString()

  const result = await tnx.query<Obj>({
    text: `
      INSERT INTO objects (
        name,
        bucket_id,
        version,
        metadata,
        created_at,
        updated_at,
        last_accessed_at
      )
      VALUES (
        $1,
        $2,
        $3,
        $4,
        COALESCE($5::timestamptz, now() - interval '1 second'),
        COALESCE($5::timestamptz, now() - interval '1 second'),
        COALESCE($5::timestamptz, now() - interval '1 second')
      )
      RETURNING *
    `,
    values: [
      objectName.toString(),
      bucketId,
      randomUUID(),
      overrides.metadata ?? {
        cacheControl: 'no-cache',
        contentLength: 3746,
        eTag: 'abc',
        lastModified: new Date(),
        httpStatusCode: 200,
        mimetype: 'image/png',
        size: 3746,
      },
      createdAtIso,
    ],
  })

  await tnx.commit()

  return result.rows[0]
}
