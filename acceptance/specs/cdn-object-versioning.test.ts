import { setTimeout as delay } from 'node:timers/promises'
import {
  type AccessMethod,
  CACHE_PURGE_RETRIES,
  CACHE_RETRIES,
  type GetObjectUrlOptions,
  getObjectUrl,
  KV_SETTLE_DELAY_MS,
  KV_SETTLE_RETRIES,
  pauseForWebhookIfNeeded,
  warmCacheEndpoint,
} from '../support/cdn'
import { purgeCdnCache } from '../support/cdn-purge'
import { itConcurrent } from '../support/concurrency'
import { describeAcceptance, encodePathSegments, getAcceptanceConfig } from '../support/config'
import { onePixelPng, onePixelPng2 } from '../support/fixtures'
import { AcceptanceHttpClient, createRestClient, parseStorageError } from '../support/http'
import {
  createRestBucket,
  requireServiceKey,
  uniqueBucketName,
  uniqueObjectKey,
  uploadRestObject,
} from '../support/resources'
import { getInfo, purgeVersionedBucket } from '../support/versioning'

function getVersionedObjectUrl(
  bucketName: string,
  objectKey: string,
  accessMethod: AccessMethod,
  options: GetObjectUrlOptions = {}
) {
  return getObjectUrl(
    bucketName,
    objectKey,
    accessMethod === 'public' ? 'public' : 'private',
    accessMethod,
    { ...options, authenticatedToken: requireServiceKey() }
  )
}

;(['public', 'authenticated', 'signed'] as const).forEach((accessMethod) => {
  const isPublic = accessMethod === 'public'
  const isSigned = accessMethod === 'signed'

  describeAcceptance(
    `CDN object versioning - ${accessMethod} access`,
    {
      destructive: true,
      profiles: ['full'],
      requires: ['cdnEdge', 'versioning'],
    },
    () => {
      const canRender = getAcceptanceConfig().capabilities.render
      const isCdnV2 = getAcceptanceConfig().cdnVersion === '2'
      let client: AcceptanceHttpClient
      let bucketName: string

      beforeAll(async () => {
        client = createRestClient()
        bucketName = uniqueBucketName(`cdn-ver-${accessMethod}`)
        await createRestBucket(bucketName, { isPublic, versioningStatus: 'ENABLED' })
      })

      afterAll(async () => {
        await purgeVersionedBucket(client, requireServiceKey(), bucketName)
      })

      async function uploadAndGetVersion(
        objectKey: string,
        content: BodyInit,
        contentType?: string
      ): Promise<{ version: string; etag: string }> {
        await uploadRestObject(bucketName, objectKey, content, { contentType })
        const info = await getInfo(client, requireServiceKey(), bucketName, objectKey)
        return {
          version: info.json?.version as string,
          etag: info.json?.etag as string,
        }
      }

      // How explicit versionId requests are cached, per CDN version:
      //  - V1 public/authenticated: read origin object info on every request (KV and the info cache
      //    only describe the current version) and cache the bytes under a `version` key namespace
      //    keyed by that etag + versionId. They never share an entry with `current` (no versionId).
      //  - V1 signed: a token carrying a versionId bypasses edge caching entirely, so it is never a
      //    HIT. (Lifecycle rules can delete a version without a purge, and V1 has no per-version purge.)
      //  - V2: object + versionId is part of the cache key, purged directly by version tag, so each
      //    explicit version and `current` are independent entries.
      // `current` (no versionId) is its own independently cached entry everywhere.
      const versionedRoutesBypassCache = !isCdnV2 && isSigned

      // Warms an explicit versionId route: MISS then HIT, except where V1 never caches it
      async function warmVersionedRoute(route: string, token: string | undefined) {
        if (versionedRoutesBypassCache) {
          const request = () =>
            client.request('GET', route, {
              expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
              expectedStatus: 200,
              token,
            })
          // Twice: a second request must still not be served from cache
          const miss = await request()
          const hit = await request()
          return { hit, miss }
        }
        return warmCacheEndpoint(client, route, token)
      }

      itConcurrent(
        'serves distinct, independently-cached content for each explicit versionId',
        async () => {
          const objectKey = uniqueObjectKey('ver-explicit')
          const a = await uploadAndGetVersion(objectKey, 'content-a')
          const b = await uploadAndGetVersion(objectKey, 'content-b')
          expect(a.etag).toBeTruthy()
          expect(b.etag).toBeTruthy()
          expect(a.etag).not.toBe(b.etag)

          await pauseForWebhookIfNeeded(accessMethod)

          const { route: routeA, token: tokenA } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: a.version }
          )
          const { route: routeB, token: tokenB } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: b.version }
          )

          const { hit: hitA, miss: missA } = await warmVersionedRoute(routeA, tokenA)
          expect(missA.body).toBe('content-a')
          expect(missA.headers.get('etag')).toBe(a.etag)
          expect(hitA.body).toBe('content-a')
          expect(hitA.headers.get('etag')).toBe(a.etag)

          // B is a fresh MISS despite A already being warmed under the same object key
          // proves the versionId segment of the cache key actually discriminates between versions
          const { hit: hitB, miss: missB } = await warmVersionedRoute(routeB, tokenB)
          expect(missB.body).toBe('content-b')
          expect(missB.headers.get('etag')).toBe(b.etag)
          expect(hitB.body).toBe('content-b')
          expect(hitB.headers.get('etag')).toBe(b.etag)

          // Signed fresh here, not alongside A/B above, so its token's freshness window
          // isn't spent on A/B's own warm-up round trips before it is ever requested.
          const { route: routeCurrent, token: tokenCurrent } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod
          )

          // "current" (no versionId) resolves to B.
          // "current" is its own entry, not warmed by the explicit version requests above.
          await client.request('GET', routeCurrent, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            token: tokenCurrent,
            retries: CACHE_RETRIES,
          })
          // A signed route only ever gets Expires (no Cache-Control), so its freshness can run
          // out under real latency - REVALIDATED still proves it's the same cached entry.
          const current = await client.request('GET', routeCurrent, {
            expectedCacheStatus: isSigned ? ['HIT', 'REVALIDATED'] : 'HIT',
            expectedStatus: 200,
            token: tokenCurrent,
            retries: CACHE_RETRIES,
          })
          expect(current.body).toBe('content-b')
          expect(current.headers.get('etag')).toBe(b.etag)
        }
      )

      itConcurrent(
        'serves distinct, independently-cached content for each explicit versionId on a render/transform route',
        { skip: !canRender },
        async () => {
          const objectKey = uniqueObjectKey('ver-explicit-transform', 'png')
          const a = await uploadAndGetVersion(objectKey, onePixelPng, 'image/png')
          const b = await uploadAndGetVersion(objectKey, onePixelPng2, 'image/png')
          expect(a.etag).not.toBe(b.etag)

          await delay(KV_SETTLE_DELAY_MS)

          const { route: routeA, token: tokenA } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: a.version, transform: { width: 10, height: 10 } }
          )
          const { route: routeB, token: tokenB } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: b.version, transform: { width: 10, height: 10 } }
          )

          const { hit: hitA } = await warmVersionedRoute(routeA, tokenA)
          const etagA = hitA.headers.get('etag')
          expect(etagA).toBeTruthy()

          const { hit: hitB, miss: missB } = await warmVersionedRoute(routeB, tokenB)
          expect(missB.status).toBe(200)
          const etagB = hitB.headers.get('etag')
          expect(etagB).toBeTruthy()

          // Different source versions must render to genuinely different bytes
          expect(etagB).not.toBe(etagA)
        }
      )

      itConcurrent(
        'moving the current version does not disturb an explicit historical versionId, ' +
          'and the current route still invalidates normally',
        { timeout: isCdnV2 ? 90_000 : 240_000 },
        async () => {
          const objectKey = uniqueObjectKey('ver-current-move')
          const a = await uploadAndGetVersion(objectKey, 'content-a')

          await pauseForWebhookIfNeeded(accessMethod)

          const { route: currentRoute, token: currentToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod
          )
          const { miss: missA, hit: hitA } = await warmCacheEndpoint(
            client,
            currentRoute,
            currentToken
          )
          expect(missA.body).toBe('content-a')
          expect(missA.headers.get('etag')).toBe(a.etag)
          expect(hitA.body).toBe('content-a')
          expect(hitA.headers.get('etag')).toBe(a.etag)

          const b = await uploadAndGetVersion(objectKey, 'content-b')
          expect(b.etag).not.toBe(a.etag)
          await pauseForWebhookIfNeeded(accessMethod)

          const { route: afterRoute, token: afterToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod
          )
          const afterUpdate = await client.request('GET', afterRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            // V1 can require longer to settle due to KV cache latency
            retries: isCdnV2 ? CACHE_RETRIES : KV_SETTLE_RETRIES,
            token: afterToken,
          })
          expect(afterUpdate.body).toBe('content-b')
          expect(afterUpdate.headers.get('etag')).toBe(b.etag)

          // Explicit historical lookup is its own entry rather than sharing the "current"
          // warm-up above (or is never cached at all on V1 signed, see warmVersionedRoute).
          const { route: historicalRoute, token: historicalToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: a.version }
          )
          const { miss: historical } = await warmVersionedRoute(historicalRoute, historicalToken)
          expect(historical.body).toBe('content-a')
          expect(historical.headers.get('etag')).toBe(a.etag)
        }
      )

      itConcurrent(
        'moving the current version does not disturb an explicit historical versionId on a render/transform route',
        { skip: !canRender, timeout: isCdnV2 ? 90_000 : 240_000 },
        async () => {
          const objectKey = uniqueObjectKey('ver-current-move-transform', 'png')
          const a = await uploadAndGetVersion(objectKey, onePixelPng, 'image/png')

          await delay(KV_SETTLE_DELAY_MS)

          const { route: currentRoute, token: currentToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { transform: { width: 10, height: 10 } }
          )
          const { hit: hitA } = await warmCacheEndpoint(client, currentRoute, currentToken)
          const etagA = hitA.headers.get('etag')
          expect(etagA).toBeTruthy()

          const b = await uploadAndGetVersion(objectKey, onePixelPng2, 'image/png')
          expect(b.etag).not.toBe(a.etag)
          if (!isCdnV2) {
            // PNG responses are aggressively cached for 60s on V1
            // V2 doesn't need this since it purges by tag above instead.
            await delay(60_000)
          }

          const { route: afterRoute, token: afterToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { transform: { width: 10, height: 10 } }
          )
          // V1 can require longer to settle due to KV cache latency
          const afterUpdate = await client.request('GET', afterRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: isCdnV2 ? CACHE_RETRIES : KV_SETTLE_RETRIES,
            token: afterToken,
          })
          const etagAfter = afterUpdate.headers.get('etag')
          expect(etagAfter).toBeTruthy()
          expect(etagAfter).not.toBe(etagA)

          const { route: historicalRoute, token: historicalToken } = await getVersionedObjectUrl(
            bucketName,
            objectKey,
            accessMethod,
            { versionId: a.version, transform: { width: 10, height: 10 } }
          )
          const { miss: historical } = await warmVersionedRoute(historicalRoute, historicalToken)
          expect(historical.headers.get('etag')).toBe(etagA)
        }
      )
    },
    90_000
  )
})

describeAcceptance(
  'CDN object-version purge',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['cdnEdge', 'versioning'],
  },
  () => {
    const isCdnV2 = getAcceptanceConfig().cdnVersion === '2'
    let client: AcceptanceHttpClient
    let bucketName: string

    beforeAll(async () => {
      client = createRestClient()
      bucketName = uniqueBucketName('cdn-ver-purge')
      await createRestBucket(bucketName, { isPublic: true, versioningStatus: 'ENABLED' })
    })

    afterAll(async () => {
      await purgeVersionedBucket(client, requireServiceKey(), bucketName)
    })

    async function uploadVersion(objectKey: string, content: BodyInit): Promise<string> {
      await uploadRestObject(bucketName, objectKey, content)
      const info = await getInfo(client, requireServiceKey(), bucketName, objectKey)
      return info.json?.version as string
    }

    // Uploading the second version is an overwrite, which sends its own purge of the whole
    // object. That purge has to land before anything is warmed, or it clears the entries
    // mid-test and hides whether a narrower version purge really left the others alone.
    async function uploadTwoVersionsAndSettle(objectKey: string) {
      const { route: routeCurrent } = await getVersionedObjectUrl(bucketName, objectKey, 'public')

      const a = await uploadVersion(objectKey, 'content-a')
      await warmCacheEndpoint(client, routeCurrent)

      const b = await uploadVersion(objectKey, 'content-b')
      const afterOverwrite = await client.request('GET', routeCurrent, {
        expectedCacheStatus: 'MISS',
        expectedStatus: 200,
        retries: CACHE_PURGE_RETRIES,
      })
      expect(afterOverwrite.body).toBe('content-b')
      await client.request('GET', routeCurrent, {
        expectedCacheStatus: 'HIT',
        expectedStatus: 200,
        retries: CACHE_RETRIES,
      })

      return { a, b, routeCurrent }
    }

    // V1 has no per-version purge: a version purge is a no-op or hits the whole object
    itConcurrent(
      'purges only the targeted version, leaving the current version and other versions cached',
      { skip: !isCdnV2 },
      async () => {
        const objectKey = uniqueObjectKey('ver-purge-target')
        const { a, b, routeCurrent } = await uploadTwoVersionsAndSettle(objectKey)

        const { route: routeA } = await getVersionedObjectUrl(bucketName, objectKey, 'public', {
          versionId: a,
        })
        const { route: routeB } = await getVersionedObjectUrl(bucketName, objectKey, 'public', {
          versionId: b,
        })

        await warmCacheEndpoint(client, routeA)
        await warmCacheEndpoint(client, routeB)

        const purge = await purgeCdnCache(client, { bucketName, objectKey, versionId: a })
        expect(purge.json).toMatchObject({ message: 'success' })

        const missA = await client.request('GET', routeA, {
          expectedCacheStatus: 'MISS',
          expectedStatus: 200,
          retries: CACHE_PURGE_RETRIES,
        })
        expect(missA.body).toBe('content-a')

        // Neither was named by the purge - both must still be cached, proving it was scoped to
        // just the one asset-version tag for `a`. No retries: a retry would re-warm an entry that
        // a broader purge had cleared and let this pass anyway.
        const hitB = await client.request('GET', routeB, {
          expectedCacheStatus: 'HIT',
          expectedStatus: 200,
        })
        expect(hitB.body).toBe('content-b')

        const hitCurrent = await client.request('GET', routeCurrent, {
          expectedCacheStatus: 'HIT',
          expectedStatus: 200,
        })
        expect(hitCurrent.body).toBe('content-b')
      }
    )

    itConcurrent(
      "automatically purges a noncurrent version's cache entry when it is hard-deleted",
      { skip: !isCdnV2 },
      async () => {
        const objectKey = uniqueObjectKey('ver-purge-auto')
        // `a` is archived and `b` is current
        const { a, routeCurrent } = await uploadTwoVersionsAndSettle(objectKey)

        const { route: routeA } = await getVersionedObjectUrl(bucketName, objectKey, 'public', {
          versionId: a,
        })

        await warmCacheEndpoint(client, routeA)

        // Hard-deletes the noncurrent version `a` specifically (not the current row)
        await client.request(
          'DELETE',
          `/object/${bucketName}/${encodePathSegments(objectKey)}?versionId=${encodeURIComponent(a)}`,
          { expectedStatus: 200, token: requireServiceKey() }
        )

        const afterDelete = await client.request('GET', routeA, {
          expectedCacheStatus: ['MISS', 'BYPASS', 'DYNAMIC'],
          expectedStatus: 400,
          retries: CACHE_PURGE_RETRIES,
        })
        expect(parseStorageError(afterDelete.json)).toMatchObject({ statusCode: '404' })

        // The current version was never touched by the delete - still cached, proving the
        // automatic purge was scoped to just the deleted version. No retries: a retry would
        // re-warm an entry that a broader purge had cleared and let this pass anyway.
        const stillCurrent = await client.request('GET', routeCurrent, {
          expectedCacheStatus: 'HIT',
          expectedStatus: 200,
        })
        expect(stillCurrent.body).toBe('content-b')
      }
    )

    itConcurrent(
      'automatically purges the current entry when a noncurrent version is restored by a same-path move',
      async () => {
        const objectKey = uniqueObjectKey('ver-purge-restore')
        const { a, routeCurrent } = await uploadTwoVersionsAndSettle(objectKey)

        await client.request('POST', '/object/move', {
          body: {
            bucketId: bucketName,
            sourceKey: objectKey,
            destinationKey: objectKey,
            sourceVersionId: a,
          },
          expectedStatus: 200,
          token: requireServiceKey(),
        })

        if (isCdnV2) {
          // V2 keys have no etag, so the restore must purge the `b` entry
          const afterRestore = await client.request('GET', routeCurrent, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          expect(afterRestore.body).toBe('content-a')
        } else {
          // V1 exception: the key is the etag, and `uploadTwoVersionsAndSettle` cached `a` while it
          // was current. Once the webhook points KV back at a's etag, that old entry is valid again,
          // so a HIT with content-a is correct (and a MISS would mean it was needlessly purged).
          // we allow miss too because this will be the behavior when storage cdn active purge is enabled
          const afterRestore = await client.request('GET', routeCurrent, {
            expectedCacheStatus: ['HIT', 'MISS'],
            expectedStatus: 200,
            retries: KV_SETTLE_RETRIES,
            isExpectedResponse: (response) => response.body === 'content-a',
          })
          expect(afterRestore.body).toBe('content-a')
        }
      }
    )
  },
  240_000
)
