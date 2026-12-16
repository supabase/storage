import { once } from 'node:events'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { ERRORS, StorageBackendError } from '@internal/errors'
import { onTestFinished } from 'vitest'
import { S3Backend } from '../backend/s3/adapter'
import { TenantLocation } from '../locator'
import type { Storage } from '../storage'
import {
  abortLifecycleMultipartUploads,
  type LifecycleMultipartUploadTarget,
} from './multipart-abort'

function s3Error(name: string, httpStatusCode: number, message = name) {
  return Object.assign(new Error(message), { name, $metadata: { httpStatusCode } })
}

function sdkAbortError(reason: unknown) {
  return Object.assign(new Error('Request aborted'), {
    name: 'AbortError',
    cause: reason,
  })
}

async function rejectOnAbort(
  signal: AbortSignal | undefined,
  rejectWith: (reason: unknown) => unknown
) {
  if (!signal) throw new Error('Expected the backend to receive an abort signal')
  if (!signal.aborted) await once(signal, 'abort')
  throw rejectWith(signal.reason)
}

function setup(implementation?: Storage['backend']['abortMultipartUpload']) {
  const backend = {
    abortMultipartUpload: vi.fn(implementation ?? (async () => undefined)),
  }
  const getRootLocation = vi.fn(() => 'root')
  const getKeyLocation = vi.fn<Storage['location']['getKeyLocation']>(
    ({ tenantId, bucketId, objectName }) => `${tenantId}/${bucketId}/${objectName}`
  )
  const storage = {
    backend,
    location: { getRootLocation, getKeyLocation },
  }

  const run = <T extends LifecycleMultipartUploadTarget>(
    uploads: readonly T[],
    options: { signal?: AbortSignal; concurrency?: number } = {}
  ) =>
    abortLifecycleMultipartUploads({
      storage,
      tenantId: 'tenant',
      uploads,
      signal: options.signal ?? new AbortController().signal,
      concurrency: options.concurrency,
    })

  return { backend, getRootLocation, getKeyLocation, run }
}

const upload = (
  uploadId: string,
  key = `key-${uploadId}`,
  version = 'v1',
  bucketId = 'one'
): LifecycleMultipartUploadTarget => ({
  bucketId,
  key,
  uploadId,
  version,
})

describe('abortLifecycleMultipartUploads', () => {
  it('skips location lookups and backend calls for an empty batch', async () => {
    const { backend, getRootLocation, getKeyLocation, run } = setup()

    await expect(run([])).resolves.toEqual({
      aborted: [],
      failed: [],
      cancelled: [],
    })
    expect(getRootLocation).not.toHaveBeenCalled()
    expect(getKeyLocation).not.toHaveBeenCalled()
    expect(backend.abortMultipartUpload).not.toHaveBeenCalled()
  })

  it('rejects invalid concurrency even for an empty batch', async () => {
    const { run } = setup()

    await expect(run([], { concurrency: 0 })).rejects.toThrow(/positive integer/i)
  })

  it('forwards each upload and signal to the backend and preserves caller fields', async () => {
    const { backend, run } = setup()
    const attemptedAt = '2026-01-01T00:00:00Z'
    const first = { ...upload('u1', 'dir/a', 'v1'), attemptedAt }
    const second = { ...upload('u2', 'dir/b', 'v2', 'two'), attemptedAt: '2026-01-02T00:00:00Z' }
    const { signal } = new AbortController()

    const result = await run([first, second], { signal })

    expect(result).toEqual({ aborted: [first, second], failed: [], cancelled: [] })
    expect(result.aborted[0].attemptedAt).toBe(attemptedAt)
    expect(backend.abortMultipartUpload.mock.calls).toEqual([
      ['root', 'tenant/one/dir/a', 'u1', 'v1', { signal }],
      ['root', 'tenant/two/dir/b', 'u2', 'v2', { signal }],
    ])
  })

  it('groups mixed outcomes in input order and reports the first failure', async () => {
    const ok = upload('ok')
    const unavailable = upload('unavailable')
    const missing = upload('missing')
    const denied = upload('denied')

    const { run } = setup(async (_bucket, _key, uploadId) => {
      if (uploadId === unavailable.uploadId) {
        throw s3Error('NoSuchUpload', 503, 'service unavailable')
      }
      if (uploadId === missing.uploadId) {
        throw StorageBackendError.fromError(s3Error('NoSuchUpload', 404))
      }
      if (uploadId === denied.uploadId) throw s3Error('AccessDenied', 403, 'access denied')
    })

    await expect(run([ok, unavailable, missing, denied])).resolves.toEqual({
      aborted: [ok, missing],
      failed: [unavailable, denied],
      cancelled: [],
      error: 'service unavailable',
    })
  })

  it.each([
    {
      label: 'SDK AbortError while the caller signal is not aborted',
      thrown: sdkAbortError(new Error('backend socket abort')),
      expected: 'Request aborted',
    },
    { label: 'code fallback', thrown: { message: '', code: 'SlowDown' }, expected: 'SlowDown' },
    {
      label: 'name fallback',
      thrown: { name: 'ServiceUnavailable' },
      expected: 'ServiceUnavailable',
    },
    { label: 'string error', thrown: 'unexpected failure', expected: 'unexpected failure' },
    { label: 'empty string', thrown: '', expected: 'Unknown error' },
    { label: 'numeric zero', thrown: 0, expected: '0' },
    { label: 'boolean false', thrown: false, expected: 'false' },
    { label: 'null', thrown: null, expected: 'Unknown error' },
    { label: 'undefined', thrown: undefined, expected: 'Unknown error' },
    { label: 'empty plain object', thrown: {}, expected: 'Unknown error' },
    {
      label: 'null-prototype error object',
      thrown: Object.create(null),
      expected: 'Unknown error',
    },
  ])('reports a failure for $label', async ({ thrown, expected }) => {
    const ok = upload('ok')
    const target = upload('u1')
    const { run } = setup(async (_bucket, _key, uploadId) => {
      if (uploadId === 'u1') throw thrown
    })

    await expect(run([ok, target])).resolves.toEqual({
      aborted: [ok],
      failed: [target],
      cancelled: [],
      error: expected,
    })
  })

  it('bounds in-flight backend aborts to the configured concurrency and preserves input order', async () => {
    const targets = [upload('u1'), upload('u2'), upload('u3')]
    const started: string[] = []
    const u2Started = Promise.withResolvers<void>()
    const u3Started = Promise.withResolvers<void>()
    const finishU2 = Promise.withResolvers<void>()
    const finishRest = Promise.withResolvers<void>()

    const { run } = setup(async (_bucket, _key, uploadId) => {
      started.push(uploadId)
      if (uploadId === 'u2') u2Started.resolve()
      if (uploadId === 'u3') u3Started.resolve()
      await (uploadId === 'u2' ? finishU2 : finishRest).promise
    })

    const pending = run(targets, { concurrency: 2 })
    await u2Started.promise
    expect(started).toEqual(['u1', 'u2'])

    // Complete out of order to verify queuing and deterministic output order.
    finishU2.resolve()
    await u3Started.promise
    expect(started).toEqual(['u1', 'u2', 'u3'])

    finishRest.resolve()

    await expect(pending).resolves.toEqual({
      aborted: targets,
      failed: [],
      cancelled: [],
    })
  })

  it.each([
    {
      label: 'timeout',
      reason: new DOMException('timed out', 'TimeoutError'),
      expected: 'timed out',
    },
    { label: 'empty string', reason: '', expected: 'Unknown error' },
    { label: 'null', reason: null, expected: 'Unknown error' },
    { label: 'empty plain object', reason: {}, expected: 'Unknown error' },
    { label: 'null-prototype object', reason: Object.create(null), expected: 'Unknown error' },
  ])(
    'skips lookups and backend calls for a pre-aborted signal ($label)',
    async ({ reason, expected }) => {
      const { backend, getRootLocation, getKeyLocation, run } = setup()
      const targets = [upload('u1'), upload('u2')]

      await expect(run(targets, { signal: AbortSignal.abort(reason) })).resolves.toEqual({
        aborted: [],
        failed: [],
        cancelled: targets,
        error: expected,
      })
      expect(getRootLocation).not.toHaveBeenCalled()
      expect(getKeyLocation).not.toHaveBeenCalled()
      expect(backend.abortMultipartUpload).not.toHaveBeenCalled()
    }
  )

  it.each([
    {
      label: 'AccessDenied',
      createError: () => s3Error('AccessDenied', 403, 'access denied'),
      expectedError: 'access denied',
    },
    {
      label: 'unrelated SDK AbortError',
      createError: () => sdkAbortError(new Error('unrelated cancellation')),
      expectedError: 'Request aborted',
    },
    {
      label: 'unrelated controller AbortError',
      createError: () => AbortSignal.abort().reason,
      expectedError: 'This operation was aborted',
    },
    {
      label: 'wrapped unrelated controller AbortError',
      createError: () => StorageBackendError.fromError(AbortSignal.abort().reason),
      expectedError: 'This operation was aborted',
    },
    {
      label: 'ERRORS.Aborted with unrelated cause',
      createError: () => ERRORS.Aborted('other abort', new Error('unrelated')),
      expectedError: 'other abort',
    },
  ])(
    'keeps $label as a failure and skips queued keys after cancellation',
    async ({ createError, expectedError }) => {
      const controller = new AbortController()
      const active = upload('active')
      const queued = upload('queued')
      const { getKeyLocation, run } = setup(async () => {
        controller.abort(new DOMException('lease expiring', 'AbortError'))
        throw createError()
      })

      await expect(
        run([active, queued], { signal: controller.signal, concurrency: 1 })
      ).resolves.toEqual({
        aborted: [],
        failed: [active],
        cancelled: [queued],
        error: expectedError,
      })
      expect(getKeyLocation).toHaveBeenCalledTimes(1)
    }
  )

  it('separates cancelled items from backend failures and preserves confirmed in-flight outcomes', async () => {
    const u1 = upload('u1')
    const u2 = upload('u2')
    const u3 = upload('u3')
    const u4 = upload('u4')
    const u5 = upload('u5')
    const u6 = upload('u6')
    const controller = new AbortController()
    const u5Started = Promise.withResolvers<void>()
    const finishU1AndU2 = Promise.withResolvers<void>()

    const { backend, run } = setup(async (_bucket, _key, uploadId, _version, options) => {
      if (uploadId === 'u1' || uploadId === 'u2') {
        await finishU1AndU2.promise
        if (uploadId === 'u2') throw s3Error('NoSuchUpload', 404)
        return
      }
      if (uploadId === 'u3' || uploadId === 'u5') {
        if (uploadId === 'u5') u5Started.resolve()
        return rejectOnAbort(options?.signal, sdkAbortError)
      }
      if (uploadId === 'u4') {
        throw s3Error('AccessDenied', 403, 'access denied')
      }
    })

    const pending = run([u1, u2, u3, u4, u5, u6], { signal: controller.signal, concurrency: 4 })
    // Only u4 can free a slot for u5, leaving u6 queued.
    await u5Started.promise

    controller.abort(new DOMException('lease expiring', 'AbortError'))
    finishU1AndU2.resolve()

    await expect(pending).resolves.toEqual({
      aborted: [u1, u2],
      failed: [u4],
      cancelled: [u3, u5, u6],
      error: 'access denied',
    })
    expect(backend.abortMultipartUpload).toHaveBeenCalledTimes(5)
  })

  it.each([
    {
      source: 'S3 SDK (Error reason)',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
      rejectWith: sdkAbortError,
    },
    {
      source: 'wrapped S3 SDK AbortError',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
      rejectWith: (reason: unknown) => StorageBackendError.fromError(sdkAbortError(reason)),
    },
    {
      source: 'StorageBackendError.fromError wrapping signal reason',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
      rejectWith: (reason: unknown) => StorageBackendError.fromError(reason),
    },
    {
      source: 'ERRORS.Aborted wrapping signal reason',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
      rejectWith: (reason: unknown) => ERRORS.Aborted('cancelled', reason),
    },
    {
      source: 'signal',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
      rejectWith: (reason: unknown) => reason,
    },
    {
      source: 'direct StorageBackendError signal reason',
      reason: ERRORS.Aborted('shutdown'),
      expectedError: 'shutdown',
      rejectWith: (reason: unknown) => reason,
    },
  ])(
    'uses the signal reason for an in-flight $source cancellation',
    async ({ reason, expectedError, rejectWith }) => {
      const u1 = upload('u1')
      const u2 = upload('u2')
      const controller = new AbortController()
      const u1Started = Promise.withResolvers<void>()

      const { backend, run } = setup(async (_bucket, _key, uploadId, _version, options) => {
        if (uploadId === 'u1') {
          u1Started.resolve()
          return rejectOnAbort(options?.signal, rejectWith)
        }
      })

      const pending = run([u1, u2], { signal: controller.signal, concurrency: 1 })
      await u1Started.promise
      controller.abort(reason)

      await expect(pending).resolves.toEqual({
        aborted: [],
        failed: [],
        cancelled: [u1, u2],
        error: expectedError,
      })
      expect(backend.abortMultipartUpload).toHaveBeenCalledTimes(1)
    }
  )

  it.each([
    {
      label: 'DOMException reason',
      reason: new DOMException('lease expiring', 'TimeoutError'),
      expectedError: 'lease expiring',
    },
    {
      label: 'default AbortError',
      reason: undefined,
      expectedError: 'This operation was aborted',
    },
  ])(
    'classifies an in-flight S3Backend abort as cancelled against the real SDK handler ($label)',
    async ({ reason, expectedError }) => {
      vi.stubEnv('AWS_PROFILE', '')
      vi.stubEnv('AWS_ACCESS_KEY_ID', 'test')
      vi.stubEnv('AWS_SECRET_ACCESS_KEY', 'test')
      vi.stubEnv('AWS_SESSION_TOKEN', '')

      const controller = new AbortController()
      let requests = 0
      const server = http.createServer((req, _res) => {
        requests++
        req.resume()
        req.on('end', () => controller.abort(reason))
      })
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      onTestFinished(async () => {
        server.closeAllConnections()
        await new Promise<void>((resolve) => server.close(() => resolve()))
      })

      const backend = new S3Backend({
        region: 'us-east-1',
        endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        forcePathStyle: true,
      })
      onTestFinished(() => backend.close())
      onTestFinished(() => backend.client.destroy())

      const first = upload('u1')
      const second = upload('u2')
      const result = await abortLifecycleMultipartUploads({
        storage: { backend, location: new TenantLocation('root') },
        tenantId: 'tenant',
        uploads: [first, second],
        signal: controller.signal,
        concurrency: 1,
      })

      expect(result).toEqual({
        aborted: [],
        failed: [],
        cancelled: [first, second],
        error: expectedError,
      })
      expect(requests).toBe(1)
    }
  )
})
