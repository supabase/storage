import type { StorageJob } from '@internal/queue'
import { describe, expect, it, vi } from 'vitest'
import { spyOnWebhooks } from '../../../test/utils/webhooks'
import { ObjectRemoved } from '../webhooks/lifecycle-events'
import {
  ObjectAdminDeleteByPrefixHandler,
  type ObjectDeleteByPrefixEvent,
} from './object-admin-delete-by-prefix'

const { createStorage } = vi.hoisted(() => ({ createStorage: vi.fn() }))

vi.mock('../base', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../base')>()),
  createStorage,
}))
vi.mock('../../database', () => ({
  StoragePgDB: class {},
}))
vi.mock('../../storage', () => ({
  Storage: class {},
}))

function createCtx(
  overrides: Partial<{ before: string; bucketId: string; prefix: string }> = {}
): StorageJob<ObjectDeleteByPrefixEvent> {
  return {
    queue: 'object-admin-delete-by-prefix',
    message: {
      id: 'job-prefix-1',
      data: {
        before: overrides.before ?? new Date().toISOString(),
        bucketId: overrides.bucketId ?? 'bucket',
        prefix: overrides.prefix ?? 'folder/',
        tenant: { ref: 'tenant-id', host: 'localhost' },
        reqId: 'req-id',
        sbReqId: 'sb-req-id',
        region: 'local',
      },
      headers: {},
      timestamp: 0,
      attempt: 1,
    },
    signal: new AbortController().signal,
    heartbeat: async () => {},
  }
}

describe('ObjectAdminDeleteByPrefixHandler.handle', () => {
  it('lists matching prefix objects, deletes them, cleans backend, and emits ObjectRemoved', async () => {
    const backendDeleteObjectsDetailed = vi.fn((_bucket: string, keys: string[]) =>
      Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
    )
    const db = {
      listObjects: vi
        .fn()
        .mockResolvedValueOnce([{ id: 'id-1', name: 'folder/a.txt' }])
        .mockResolvedValueOnce([]),
      deleteObjects: vi
        .fn()
        .mockResolvedValue([{ id: 'id-1', name: 'folder/a.txt', version: 'v1' }]),
      destroyConnection: vi.fn(),
    }
    const storage = {
      db,
      backend: { deleteObjectsDetailed: backendDeleteObjectsDetailed },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(
          ({ bucketId, objectName }: { bucketId: string; objectName: string }) =>
            `tenant-id/${bucketId}/${objectName}`
        ),
      },
    }
    createStorage.mockResolvedValue(storage)
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    await new ObjectAdminDeleteByPrefixHandler().handle(createCtx({ prefix: 'folder/' }))

    expect(db.listObjects).toHaveBeenCalledWith(
      'bucket',
      'id, name',
      expect.any(Number),
      expect.any(Date),
      undefined,
      undefined,
      { prefix: 'folder/' }
    )
    expect(backendDeleteObjectsDetailed).toHaveBeenCalledWith(expect.any(String), [
      'tenant-id/bucket/folder/a.txt',
      'tenant-id/bucket/folder/a.txt.info',
    ])
    expect(sendWebhook).toHaveBeenCalledOnce()
    expect(db.destroyConnection).toHaveBeenCalled()
  })

  it('does not touch backend content or emit webhooks when metadata delete fails', async () => {
    const backendDeleteObjectsDetailed = vi.fn()
    const db = {
      listObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'folder/a.txt' }]),
      deleteObjects: vi.fn().mockRejectedValue(new Error('commit failed')),
      destroyConnection: vi.fn(),
    }
    const storage = {
      db,
      backend: { deleteObjectsDetailed: backendDeleteObjectsDetailed },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/folder/a.txt'),
      },
    }
    createStorage.mockResolvedValue(storage)
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    await expect(new ObjectAdminDeleteByPrefixHandler().handle(createCtx())).rejects.toThrow(
      'commit failed'
    )

    expect(backendDeleteObjectsDetailed).not.toHaveBeenCalled()
    expect(sendWebhook).not.toHaveBeenCalled()
    expect(db.destroyConnection).toHaveBeenCalled()
  })
})
