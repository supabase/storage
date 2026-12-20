import type { StorageJob } from '@internal/queue'
import { describe, expect, it, vi } from 'vitest'
import { spyOnWebhooks } from '../../../test/utils/webhooks'
import { MAX_OBJECTS_PER_DELETE_BATCH } from '../../limits'
import { ObjectRemoved } from '../webhooks/lifecycle-events'
import {
  ObjectAdminDeleteAllBeforeHandler,
  type ObjectDeleteAllBeforeEvent,
} from './object-admin-delete-all-before'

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
  overrides: Partial<{ before: string; bucketId: string }> = {}
): StorageJob<ObjectDeleteAllBeforeEvent> {
  return {
    queue: 'object-admin-delete-all-before',
    message: {
      id: 'job-1',
      data: {
        before: overrides.before ?? new Date().toISOString(),
        bucketId: overrides.bucketId ?? 'bucket',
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

describe('ObjectAdminDeleteAllBeforeHandler.handle', () => {
  it('does not touch backend content or send a webhook when the metadata delete fails to commit', async () => {
    const backendDeleteObjectsDetailed = vi.fn()
    const db = {
      listObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'a.txt' }]),
      deleteObjects: vi.fn().mockRejectedValue(new Error('commit failed')),
      destroyConnection: vi.fn(),
    }
    const storage = {
      db,
      backend: { deleteObjectsDetailed: backendDeleteObjectsDetailed },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/a.txt'),
      },
    }
    createStorage.mockResolvedValue(storage)
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    await expect(new ObjectAdminDeleteAllBeforeHandler().handle(createCtx())).rejects.toThrow(
      'commit failed'
    )

    // The metadata delete never committed, so backend cleanup must never run
    // and no webhook may fire for content that was never actually removed.
    expect(backendDeleteObjectsDetailed).not.toHaveBeenCalled()
    expect(sendWebhook).not.toHaveBeenCalled()
    expect(db.destroyConnection).toHaveBeenCalled()
  })

  it('stamps applyTime before the backend cleanup resolves, not after', async () => {
    // A monotonic counter in place of the real clock to proves call order
    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    let duringCleanup: number | undefined
    const backendDeleteObjectsDetailed = vi.fn((_bucket: string, keys: string[]) => {
      duringCleanup = Date.now()
      return Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
    })
    const db = {
      listObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'a.txt' }]),
      deleteObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'a.txt', version: 'v1' }]),
      destroyConnection: vi.fn(),
    }
    const storage = {
      db,
      backend: { deleteObjectsDetailed: backendDeleteObjectsDetailed },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/a.txt'),
      },
    }
    createStorage.mockResolvedValue(storage)
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    try {
      await new ObjectAdminDeleteAllBeforeHandler().handle(createCtx())

      const [, appliedAt] = sendWebhook.mock.calls[0] as [unknown, number]
      expect(appliedAt).toBeLessThan(duringCleanup!)
    } finally {
      dateNowSpy.mockRestore()
    }
  })

  describe('notifying a deleted page', () => {
    function arrange() {
      const db = {
        listObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'a.txt' }]),
        deleteObjects: vi.fn().mockResolvedValue([{ id: 'id-1', name: 'a.txt', version: 'v1' }]),
        destroyConnection: vi.fn(),
      }
      createStorage.mockResolvedValue({
        db,
        backend: {
          deleteObjectsDetailed: vi.fn((_bucket: string, keys: string[]) =>
            Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
          ),
        },
        location: {
          getRootLocation: vi.fn(() => 'root-bucket'),
          getKeyLocation: vi.fn(() => 'tenant-id/bucket/a.txt'),
        },
      })
      return vi.spyOn(ObjectRemoved, 'sendWebhookBatch').mockResolvedValue(undefined)
    }

    it('bounds the webhook send, and the fallback behind it, by its own timeout', async () => {
      const sendBatch = arrange()
      const ctx = createCtx()

      await new ObjectAdminDeleteAllBeforeHandler().handle(ctx)

      // A queue failure runs these webhooks in-process: they must not run on without a limit.
      expect(sendBatch).toHaveBeenCalledExactlyOnceWith(expect.any(Array), {
        signal: expect.any(AbortSignal),
      })
      expect(sendBatch.mock.calls[0][1]?.signal).not.toBe(ctx.signal)
    })

    it('still gets its full timeout when the job signal is already spent', async () => {
      const sendBatch = arrange()
      const job = new AbortController()
      job.abort() // e.g. the backend cleanup used up the attempt
      const ctx = { ...createCtx(), signal: job.signal }

      await new ObjectAdminDeleteAllBeforeHandler().handle(ctx)

      // The rows are already deleted and a retry cannot redo the notifications.
      expect(sendBatch).toHaveBeenCalledOnce()
      expect(sendBatch.mock.calls[0][1]?.signal?.aborted).toBe(false)
    })
  })

  it('reports objectsChanged by row, counting zero-byte objects and never delete markers', async () => {
    const db = {
      listObjects: vi
        .fn()
        .mockResolvedValue([{ id: 'id-1' }, { id: 'id-2' }, { id: 'id-3' }, { id: 'id-4' }]),
      deleteObjects: vi.fn().mockResolvedValue([
        { id: 'id-1', name: 'sized.txt', version: 'v1', metadata: { size: 7 } },
        { id: 'id-2', name: 'empty.txt', version: 'v1', metadata: { size: 0 } },
        { id: 'id-3', name: 'nosize.txt', version: 'v1', metadata: null },
        { id: 'id-4', name: 'sized.txt', version: 'v2', is_delete_marker: true, metadata: null },
      ]),
      destroyConnection: vi.fn(),
    }
    createStorage.mockResolvedValue({
      db,
      backend: {
        deleteObjectsDetailed: vi.fn((_bucket: string, keys: string[]) =>
          Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
        ),
      },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/key'),
      },
    })
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    await new ObjectAdminDeleteAllBeforeHandler().handle(createCtx())

    const payloads = sendWebhook.mock.calls.map(
      ([payload]) =>
        payload as { name: string; version: string; bytesChanged: number; objectsChanged: number }
    )
    expect(
      payloads.map(({ version, name, bytesChanged, objectsChanged }) => ({
        name,
        version,
        bytesChanged,
        objectsChanged,
      }))
    ).toEqual([
      { name: 'sized.txt', version: 'v1', bytesChanged: -7, objectsChanged: -1 },
      { name: 'empty.txt', version: 'v1', bytesChanged: 0, objectsChanged: -1 },
      { name: 'nosize.txt', version: 'v1', bytesChanged: 0, objectsChanged: -1 },
      { name: 'sized.txt', version: 'v2', bytesChanged: 0, objectsChanged: 0 },
    ])
  })

  it("captures a fresh applyTime per batch instead of reusing an earlier batch's", async () => {
    let now = 1_700_000_000_000
    const dateNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now++)

    const firstBatchObjects = Array.from({ length: MAX_OBJECTS_PER_DELETE_BATCH + 1 }, (_, i) => ({
      id: `id-${i}`,
      name: `a-${i}.txt`,
    }))
    const secondBatchObjects = [{ id: 'id-last', name: 'b.txt' }]
    const listObjects = vi
      .fn()
      .mockResolvedValueOnce(firstBatchObjects)
      .mockResolvedValueOnce(secondBatchObjects)
    const deleteObjects = vi.fn((_bucketId: string, ids: string[]) =>
      Promise.resolve(ids.map((id) => ({ id, name: `${id}.txt`, version: 'v1' })))
    )
    const backendDeleteObjectsDetailed = vi.fn((_bucket: string, keys: string[]) =>
      Promise.resolve(keys.map((key) => ({ key, outcome: 'DELETED' as const })))
    )
    const db = {
      listObjects,
      deleteObjects,
      destroyConnection: vi.fn(),
    }
    const storage = {
      db,
      backend: { deleteObjectsDetailed: backendDeleteObjectsDetailed },
      location: {
        getRootLocation: vi.fn(() => 'root-bucket'),
        getKeyLocation: vi.fn(() => 'tenant-id/bucket/key'),
      },
    }
    createStorage.mockResolvedValue(storage)
    const sendWebhook = spyOnWebhooks(ObjectRemoved).stub()

    try {
      await new ObjectAdminDeleteAllBeforeHandler().handle(createCtx())

      const calls = sendWebhook.mock.calls as [unknown, number][]
      const firstBatchApplyTimes = new Set(
        calls.slice(0, MAX_OBJECTS_PER_DELETE_BATCH).map((c) => c[1])
      )
      const [, secondBatchApplyTime] = calls[calls.length - 1]

      // Every object in the first batch shares that batch's one commit time...
      expect(firstBatchApplyTimes.size).toBe(1)
      const [firstBatchApplyTime] = firstBatchApplyTimes
      // ...and the second batch gets its own, later one rather than reusing it.
      expect(secondBatchApplyTime).toBeGreaterThan(firstBatchApplyTime)
    } finally {
      dateNowSpy.mockRestore()
    }
  })
})
