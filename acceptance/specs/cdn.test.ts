import { randomUUID } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import {
  type AccessMethod,
  type BucketType,
  CACHE_PURGE_RETRIES,
  CACHE_RETRIES,
  getMaxAge,
  getObjectUrl,
  pauseForWebhookIfNeeded,
  warmCacheEndpoint,
} from '../support/cdn'
import { purgeCdnCache } from '../support/cdn-purge'
import { itConcurrent } from '../support/concurrency'
import {
  describeAcceptance,
  encodePathSegments,
  getAcceptanceConfig,
  requireConfigValue,
} from '../support/config'
import { onePixelPng, onePixelPng2 } from '../support/fixtures'
import { AcceptanceHttpClient, createRestClient, parseStorageError } from '../support/http'
import {
  cleanupRestObjects,
  cleanupRestResources,
  createRestBucket,
  requireServiceKey,
  uniqueBucketName,
  uniqueObjectKey,
  uploadRestObject,
} from '../support/resources'

interface TestConfig {
  bucketType: BucketType
  accessMethods: AccessMethod[]
}

const TEST_CONFIGS: TestConfig[] = [
  { bucketType: 'public', accessMethods: ['public'] },
  { bucketType: 'private', accessMethods: ['authenticated', 'signed'] },
]

/**
 * Replaces the `token` query param on a signed route
 */
function withToken(route: string, token: string): string {
  const parsed = new URL(route, 'http://abc')
  parsed.searchParams.set('token', token)
  return parsed.pathname + parsed.search
}

/**
 * Returns the `token` query param from a signed route
 */
function getToken(route: string): string {
  return new URL(route, 'http://abc').searchParams.get('token') || ''
}

describeAcceptance(
  'CDN cache purge operations',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['cdn'],
  },
  () => {
    let client: AcceptanceHttpClient
    let bucketName: string
    const canCdnEdge = getAcceptanceConfig().capabilities.cdnEdge
    const canRender = getAcceptanceConfig().capabilities.render

    beforeAll(async () => {
      client = createRestClient()
      bucketName = uniqueBucketName('cdn-purge')
      await createRestBucket(bucketName, { isPublic: true })
    })

    afterAll(async () => {
      await cleanupRestResources(bucketName, [], client)
    })

    it('purges an object cache entry', async () => {
      const purgedKey = uniqueObjectKey('cdn-purge-target')
      const controlKey = uniqueObjectKey('cdn-purge-control')
      let purgedRoute = ''
      let controlRoute = ''

      try {
        if (canCdnEdge) {
          await uploadRestObject(bucketName, purgedKey, 'cdn-purge-target-content')
          await uploadRestObject(bucketName, controlKey, 'cdn-purge-control-content')

          purgedRoute = (await getObjectUrl(bucketName, purgedKey, 'public', 'public')).route
          controlRoute = (await getObjectUrl(bucketName, controlKey, 'public', 'public')).route

          await warmCacheEndpoint(client, purgedRoute)
          await warmCacheEndpoint(client, controlRoute)
        }

        const purge = await purgeCdnCache(client, { bucketName, objectKey: purgedKey })

        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge) {
          await client.request('GET', purgedRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', controlRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge) {
          await cleanupRestObjects(bucketName, [purgedKey, controlKey], client)
        }
      }
    })

    it('purges object transformations cache', async () => {
      const objectKey = uniqueObjectKey('cdn-purge', 'png')
      const controlKey = uniqueObjectKey('cdn-purge-control', 'png')
      let objectRoute = ''
      let transformRoute = ''
      let controlObjectRoute = ''
      let controlTransformRoute = ''

      try {
        if (canCdnEdge && canRender) {
          await uploadRestObject(bucketName, objectKey, onePixelPng, {
            contentType: 'image/png',
          })
          await uploadRestObject(bucketName, controlKey, onePixelPng, {
            contentType: 'image/png',
          })

          objectRoute = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
          transformRoute = (
            await getObjectUrl(bucketName, objectKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route
          controlObjectRoute = (await getObjectUrl(bucketName, controlKey, 'public', 'public'))
            .route
          controlTransformRoute = (
            await getObjectUrl(bucketName, controlKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route

          await warmCacheEndpoint(client, objectRoute)
          await warmCacheEndpoint(client, transformRoute)
          await warmCacheEndpoint(client, controlObjectRoute)
          await warmCacheEndpoint(client, controlTransformRoute)
        }

        const purge = await purgeCdnCache(client, {
          bucketName,
          objectKey,
          transformations: true,
        })
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge && canRender) {
          await client.request('GET', transformRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', objectRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
          // Control object's transformation must survive
          // proves the purge was scoped to objectKey's transforms
          await client.request('GET', controlTransformRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
          await client.request('GET', controlObjectRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge && canRender) {
          await cleanupRestObjects(bucketName, [objectKey, controlKey], client)
        }
      }
    })

    it('purges an entire bucket cache', async () => {
      const objectKey = uniqueObjectKey('cdn-purge-bucket')
      const controlBucketName = uniqueBucketName('cdn-purge-bucket-control')
      const controlKey = uniqueObjectKey('cdn-purge-bucket-control')
      let route = ''
      let controlRoute = ''

      try {
        if (canCdnEdge) {
          await createRestBucket(controlBucketName, { isPublic: true })
          await uploadRestObject(bucketName, objectKey, 'cdn-purge-bucket-target')
          await uploadRestObject(controlBucketName, controlKey, 'cdn-purge-bucket-control')

          route = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
          controlRoute = (await getObjectUrl(controlBucketName, controlKey, 'public', 'public'))
            .route

          await warmCacheEndpoint(client, route)
          await warmCacheEndpoint(client, controlRoute)
        }

        const purge = await purgeCdnCache(client, { bucketName })
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge) {
          await client.request('GET', route, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', controlRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge) {
          await cleanupRestResources(controlBucketName, [controlKey], client)
          await cleanupRestObjects(bucketName, [objectKey], client)
        }
      }
    })

    it('purges bucket transformations cache', async () => {
      const objectKey = uniqueObjectKey('cdn-purge-bucket', 'png')
      const controlBucketName = uniqueBucketName('cdn-purge-bucket-transforms-control')
      const controlKey = uniqueObjectKey('cdn-purge-bucket-transforms-control', 'png')
      let objectRoute = ''
      let transformRoute = ''
      let controlTransformRoute = ''

      try {
        if (canCdnEdge && canRender) {
          await createRestBucket(controlBucketName, { isPublic: true })
          await uploadRestObject(bucketName, objectKey, onePixelPng, {
            contentType: 'image/png',
          })
          await uploadRestObject(controlBucketName, controlKey, onePixelPng, {
            contentType: 'image/png',
          })

          objectRoute = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
          transformRoute = (
            await getObjectUrl(bucketName, objectKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route
          controlTransformRoute = (
            await getObjectUrl(controlBucketName, controlKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route

          await warmCacheEndpoint(client, objectRoute)
          await warmCacheEndpoint(client, transformRoute)
          await warmCacheEndpoint(client, controlTransformRoute)
        }

        const purge = await purgeCdnCache(client, { bucketName, transformations: true })
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge && canRender) {
          await client.request('GET', transformRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', objectRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
          // A different bucket's transformation must survive - proves the
          // purge was scoped to this bucket, not tenant-wide transforms.
          await client.request('GET', controlTransformRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge && canRender) {
          await cleanupRestResources(controlBucketName, [controlKey], client)
          await cleanupRestObjects(bucketName, [objectKey], client)
        }
      }
    })

    it('purges entire tenant cache', async () => {
      const objectKey = uniqueObjectKey('cdn-purge-tenant')
      const secondBucketName = uniqueBucketName('cdn-purge-tenant')
      const secondKey = uniqueObjectKey('cdn-purge-tenant')
      let route = ''
      let secondRoute = ''

      try {
        if (canCdnEdge) {
          await createRestBucket(secondBucketName, { isPublic: true })
          await uploadRestObject(bucketName, objectKey, 'cdn-purge-tenant-target')
          await uploadRestObject(secondBucketName, secondKey, 'cdn-purge-tenant-target-2')

          route = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
          secondRoute = (await getObjectUrl(secondBucketName, secondKey, 'public', 'public')).route

          await warmCacheEndpoint(client, route)
          await warmCacheEndpoint(client, secondRoute)
        }

        const purge = await purgeCdnCache(client)
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge) {
          await client.request('GET', route, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', secondRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge) {
          await cleanupRestResources(secondBucketName, [secondKey], client)
          await cleanupRestObjects(bucketName, [objectKey], client)
        }
      }
    })

    it('purges tenant transformations cache', async () => {
      const objectKey = uniqueObjectKey('cdn-purge-tenant', 'png')
      const secondBucketName = uniqueBucketName('cdn-purge-tenant')
      const secondKey = uniqueObjectKey('cdn-purge-tenant', 'png')
      let objectRoute = ''
      let transformRoute = ''
      let secondObjectRoute = ''
      let secondTransformRoute = ''

      try {
        if (canCdnEdge && canRender) {
          await createRestBucket(secondBucketName, { isPublic: true })
          await uploadRestObject(bucketName, objectKey, onePixelPng, { contentType: 'image/png' })
          await uploadRestObject(secondBucketName, secondKey, onePixelPng, {
            contentType: 'image/png',
          })

          objectRoute = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
          transformRoute = (
            await getObjectUrl(bucketName, objectKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route
          secondObjectRoute = (await getObjectUrl(secondBucketName, secondKey, 'public', 'public'))
            .route
          secondTransformRoute = (
            await getObjectUrl(secondBucketName, secondKey, 'public', 'public', {
              transform: {
                width: 10,
                height: 10,
              },
            })
          ).route

          await warmCacheEndpoint(client, objectRoute)
          await warmCacheEndpoint(client, transformRoute)
          await warmCacheEndpoint(client, secondObjectRoute)
          await warmCacheEndpoint(client, secondTransformRoute)
        }

        const purge = await purgeCdnCache(client, { transformations: true })
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        if (canCdnEdge && canRender) {
          await client.request('GET', transformRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', secondTransformRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', objectRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
          await client.request('GET', secondObjectRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })
        }
      } finally {
        if (canCdnEdge && canRender) {
          await cleanupRestResources(secondBucketName, [secondKey], client)
          await cleanupRestObjects(bucketName, [objectKey], client)
        }
      }
    })
  },
  240_000
)

describeAcceptance(
  'CDN cache purge edge cases',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['cdnEdge'],
  },
  () => {
    let client: AcceptanceHttpClient
    let bucketName: string

    beforeAll(async () => {
      client = createRestClient()
      bucketName = uniqueBucketName('cdn-purge-edge')
      await createRestBucket(bucketName, { isPublic: true })
    })

    afterAll(async () => {
      await cleanupRestResources(bucketName, [], client)
    })

    const isCdnV2 = getAcceptanceConfig().cdnVersion === '2'
    const randomSuffix = () => randomUUID().replace(/-/g, '').slice(0, 8)

    async function purgesCacheEntryFor({ makeKey }: { makeKey: () => string }) {
      const objectKey = makeKey()

      try {
        await uploadRestObject(bucketName, objectKey, 'cdn-purge-edge-content')

        const objectRoute = (await getObjectUrl(bucketName, objectKey, 'public', 'public')).route
        await warmCacheEndpoint(client, objectRoute)

        const purge = await purgeCdnCache(client, { bucketName, objectKey })
        expect(purge.json).toMatchObject({
          message: 'success',
        })

        await client.request('GET', objectRoute, {
          expectedCacheStatus: 'MISS',
          expectedStatus: 200,
          retries: CACHE_PURGE_RETRIES,
        })
      } finally {
        await cleanupRestObjects(bucketName, [objectKey], client)
      }
    }

    itConcurrent.each([
      {
        name: 'a maximum-length object name',
        makeKey: () => {
          // S3 Key = project_ref/bucket_name/object_path/version_uuid
          // S3_max(1024) - project_ref(20) - bucket_name(?) - version_uuid(36) - slashes(3)
          const objectNameLength = 1024 - 20 - bucketName.length - 36 - 3
          const suffix = randomSuffix()
          return `${'x'.repeat(objectNameLength - suffix.length - 1)}-${suffix}`
        },
      },
    ])('purges a cache entry for $name', purgesCacheEntryFor)

    // V1 purges by the raw object name as a cache tag, which can't match a name with a space
    // or a comma (invalid / split tags) and folds case, so these tests fail without V2's hashed tags
    itConcurrent.each([
      {
        name: 'an object name containing a space',
        makeKey: () => `cdn-purge-space ${randomSuffix()}.txt`,
      },
      {
        name: 'an object name containing a comma',
        makeKey: () => `cdn-purge-comma,${randomSuffix()}.txt`,
      },
    ])('purges a cache entry for $name', { skip: !isCdnV2 }, purgesCacheEntryFor)

    itConcurrent(
      'does not cross-purge a case-differing sibling object',
      { skip: !isCdnV2 },
      async () => {
        const suffix = randomUUID().replace(/-/g, '').slice(0, 8)
        const lowerKey = `cdn-purge-case-${suffix}.txt`
        const upperKey = lowerKey.toUpperCase()

        try {
          await uploadRestObject(bucketName, lowerKey, 'cdn-purge-case-lower-content')
          await uploadRestObject(bucketName, upperKey, 'cdn-purge-case-upper-content')

          const lowerRoute = (await getObjectUrl(bucketName, lowerKey, 'public', 'public')).route
          const upperRoute = (await getObjectUrl(bucketName, upperKey, 'public', 'public')).route

          await warmCacheEndpoint(client, lowerRoute)
          await warmCacheEndpoint(client, upperRoute)

          const purge = await purgeCdnCache(client, { bucketName, objectKey: lowerKey })
          expect(purge.json).toMatchObject({
            message: 'success',
          })

          // wait for the lower route's purge to propagate (can take up to 60s), then re-warm it
          await client.request('GET', lowerRoute, {
            expectedCacheStatus: 'MISS',
            expectedStatus: 200,
            retries: CACHE_PURGE_RETRIES,
          })
          await client.request('GET', lowerRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
            retries: CACHE_RETRIES,
          })

          // upper route should still HIT since we didn't purge it (this fails on CDN V1 due to shared cache key)
          await client.request('GET', upperRoute, {
            expectedCacheStatus: 'HIT',
            expectedStatus: 200,
          })
        } finally {
          await cleanupRestObjects(bucketName, [lowerKey, upperKey], client)
        }
      }
    )
  },
  240_000
)

describeAcceptance(
  'CDN bucket visibility',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['cdnEdge'],
  },
  () => {
    let client: AcceptanceHttpClient
    let bucketName: string

    beforeAll(async () => {
      client = createRestClient()
      bucketName = uniqueBucketName('cdn-visibility')
      await createRestBucket(bucketName, { isPublic: true })
    })

    afterAll(async () => {
      await cleanupRestResources(bucketName, [], client)
    })

    it('stops serving a warmed public object once its bucket is made private', async () => {
      const objectKey = uniqueObjectKey('visibility')

      try {
        await uploadRestObject(bucketName, objectKey, 'visibility-content')
        const { route } = await getObjectUrl(bucketName, objectKey, 'public', 'public')
        await warmCacheEndpoint(client, route)

        await client.request('PUT', `/bucket/${bucketName}`, {
          body: { public: false },
          expectedStatus: 200,
          token: requireServiceKey(),
        })

        const denied = await client.request('GET', route, {
          expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
          expectedStatus: 400,
          retries: CACHE_PURGE_RETRIES,
        })
        expect(parseStorageError(denied.json)).toMatchObject({ statusCode: '404' })
      } finally {
        await cleanupRestObjects(bucketName, [objectKey], client)
      }
    })
  },
  240_000
)

TEST_CONFIGS.forEach(({ bucketType, accessMethods }) => {
  accessMethods.forEach((accessMethod) => {
    const isPublic = bucketType === 'public'
    const isAuthenticated = accessMethod === 'authenticated'
    const isSigned = accessMethod === 'signed'
    const testLabel = `${bucketType} bucket with ${accessMethod} access`

    describeAcceptance(
      `CDN cache behavior - ${testLabel}`,
      {
        destructive: true,
        profiles: ['full'],
        requires: isAuthenticated ? ['cdnEdge', 'rlsSetup'] : ['cdnEdge'],
      },
      () => {
        const canRender = getAcceptanceConfig().capabilities.render
        const isCdnV2 = getAcceptanceConfig().cdnVersion === '2'
        let client: AcceptanceHttpClient
        let bucketName: string
        let writePrefix: string | undefined

        beforeAll(async () => {
          client = createRestClient()

          if (isAuthenticated) {
            // Authenticated access is governed by RLS, so reuse the shared RLS
            // bucket/prefix instead of provisioning a dedicated bucket.
            const config = getAcceptanceConfig()
            bucketName = requireConfigValue(config.rlsBucket, 'ACCEPTANCE_RLS_BUCKET')
            writePrefix = requireConfigValue(
              config.rlsWritePrefix,
              'ACCEPTANCE_RLS_WRITE_PREFIX'
            ).replace(/\/+$/, '')
          } else {
            bucketName = uniqueBucketName(`cdn-${bucketType}-${accessMethod}`)
            await createRestBucket(bucketName, { isPublic })
          }
        })

        afterAll(async () => {
          if (!isAuthenticated) {
            await cleanupRestResources(bucketName, [], client)
          }
        })

        function makeObjectKey(kind: string, extension = 'txt'): string {
          const key = uniqueObjectKey(kind, extension)
          return writePrefix ? `${writePrefix}/${key}` : key
        }

        it('supports basic cache MISS / HIT for multiple files', async () => {
          const files = [
            { key: makeObjectKey('file1'), content: 'Content of file 1' },
            { key: makeObjectKey('file2'), content: 'Content of file 2' },
            { key: makeObjectKey('file3'), content: 'Content of file 3' },
          ]

          try {
            const items = await Promise.all(
              files.map(async (file) => {
                await uploadRestObject(bucketName, file.key, file.content)
                const { route, token } = await getObjectUrl(
                  bucketName,
                  file.key,
                  bucketType,
                  accessMethod
                )
                return { file, route, token }
              })
            )

            await pauseForWebhookIfNeeded(accessMethod)

            for (let i = 0; i < items.length; i++) {
              const { file, route, token } = items[i]
              const first = await client.request('GET', route, {
                expectedCacheStatus: 'MISS',
                expectedStatus: 200,
                token,
              })
              expect(first.body).toBe(file.content)

              const second = await client.request('GET', route, {
                expectedCacheStatus: 'HIT',
                expectedStatus: 200,
                retries: CACHE_RETRIES,
                token,
              })
              expect(second.body).toBe(file.content)
            }
          } finally {
            await cleanupRestObjects(
              bucketName,
              files.map((f) => f.key),
              client
            )
          }
        })

        if (isAuthenticated) {
          it('marks authenticated responses private and vary by credentials', async () => {
            const objectKey = makeObjectKey('private-headers')
            const content = 'private-headers-content'

            try {
              await uploadRestObject(bucketName, objectKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              const response = await client.request('GET', route, {
                expectedStatus: 200,
                token,
              })

              expect(response.headers.get('cache-control')).toMatch(/\bprivate\b/)
              const vary = (response.headers.get('vary') ?? '').toLowerCase()
              expect(vary).toContain('authorization')
              expect(vary).toContain('apikey')
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })

          it('overrides a mistaken public directive on authenticated responses to private', async () => {
            const objectKey = makeObjectKey('mistaken-public-cc')
            const content = 'mistaken-public-cache-control-content'

            try {
              await uploadRestObject(bucketName, objectKey, content, {
                cacheControl: 'max-age=60, public',
              })

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              const response = await client.request('GET', route, {
                expectedStatus: 200,
                token,
              })

              const directives = (response.headers.get('cache-control') ?? '')
                .split(',')
                .map((d) => d.trim().toLowerCase())
              expect(directives).toContain('private')
              expect(directives).not.toContain('public')
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        if (isPublic) {
          it('does not duplicate the public directive when the object already declares one', async () => {
            const objectKey = makeObjectKey('already-public-cc')
            const content = 'already-public-cache-control-content'

            try {
              await uploadRestObject(bucketName, objectKey, content, {
                cacheControl: 'max-age=60, public',
              })

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              const response = await client.request('GET', route, {
                expectedStatus: 200,
                token,
              })
              expect(response.headers.get('cache-control')).toBe('max-age=60, public')
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        // Only meaningful when access is actually gated - a public route has
        // no credential to reject in the first place.
        if (!isPublic) {
          it("denies access with another object's signature, an unauthenticated key, or the public route, even when an authorized request has cached the object", async () => {
            const keyA = makeObjectKey('access-denied-a')
            const keyB = makeObjectKey('access-denied-b')

            try {
              await uploadRestObject(bucketName, keyA, 'content-a')
              const { route: routeA, token: tokenA } = await getObjectUrl(
                bucketName,
                keyA,
                bucketType,
                accessMethod
              )

              await pauseForWebhookIfNeeded(accessMethod)

              if (isSigned) {
                await uploadRestObject(bucketName, keyB, 'content-b')
                const { route: routeB } = await getObjectUrl(
                  bucketName,
                  keyB,
                  bucketType,
                  accessMethod
                )

                const invalidRoute = withToken(routeA, getToken(routeB))
                const denied = await client.request('GET', invalidRoute, {
                  expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                  expectedStatus: 400,
                })
                expect(parseStorageError(denied.json)).toMatchObject({
                  statusCode: '400',
                  error: 'InvalidSignature',
                })
              } else {
                await warmCacheEndpoint(client, routeA, tokenA)

                const anonKey = requireConfigValue(
                  getAcceptanceConfig().anonKey,
                  'ACCEPTANCE_ANON_KEY'
                )
                const denied = await client.request('GET', routeA, {
                  expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                  expectedStatus: 400,
                  token: anonKey,
                })
                expect(parseStorageError(denied.json)).toMatchObject({
                  statusCode: '404',
                  error: 'not_found',
                })

                const publicRoute = routeA.replace('/object/authenticated/', '/object/public/')
                const viaPublic = await client.request('GET', publicRoute, {
                  expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                  expectedStatus: 400,
                })
                expect(parseStorageError(viaPublic.json)).toMatchObject({ statusCode: '404' })
              }
            } finally {
              await cleanupRestObjects(bucketName, isSigned ? [keyA, keyB] : [keyA], client)
            }
          })
        }

        if (isSigned) {
          it('shares cached bytes across two signed tokens for the same object once edge-verified, otherwise isolates them by token', async () => {
            const objectKey = makeObjectKey('signed-token-scoped')
            const content = 'signed-token-scoped-content'
            // Far apart so the max-age comparison below is unambiguous.
            const shortExpiresIn = 60
            const longExpiresIn = 600

            try {
              await uploadRestObject(bucketName, objectKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route: routeA } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod,
                { expiresIn: shortExpiresIn }
              )
              const { route: routeB } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod,
                { expiresIn: longExpiresIn }
              )
              expect(getToken(routeA)).not.toEqual(getToken(routeB))

              const { hit: hitA, miss: missA } = await warmCacheEndpoint(client, routeA)
              expect(missA.body).toBe(content)
              expect(hitA.body).toBe(content)

              const isEdgeVerified = missA.headers.get('x-smart-cdn-access') === 'signed-verified'

              if (isEdgeVerified) {
                // known token (edge verified)
                // Shares the object-level cache entry A already warmed
                const shared = await client.request('GET', routeB, {
                  expectedCacheStatus: 'HIT',
                  expectedStatus: 200,
                })
                expect(shared.body).toBe(content)

                // Cache-Control/Age/Expires must reflect each token's own exp, never
                // whichever token happened to populate or last touch the shared entry.
                expect(shared.headers.get('age')).toBeFalsy()
                expect(shared.headers.get('expires')).toBeNull()
                expect(getMaxAge(shared)).toBeGreaterThan(longExpiresIn / 2)

                // Re-requesting A proves its max-age wasn't clobbered by B's visit.
                const revisitedA = await client.request('GET', routeA, {
                  expectedCacheStatus: 'HIT',
                  expectedStatus: 200,
                })
                expect(revisitedA.headers.get('age')).toBeFalsy()
                expect(revisitedA.headers.get('expires')).toBeNull()
                expect(getMaxAge(revisitedA)).toBeLessThanOrEqual(shortExpiresIn)
              } else {
                // unknown or symmetric token (origin verified)
                // token B is a fresh MISS despite A already being warmed
                const { hit: hitB, miss: missB } = await warmCacheEndpoint(client, routeB)
                expect(missB.body).toBe(content)
                expect(hitB.body).toBe(content)

                if (isCdnV2) {
                  // V2 deletes Age on both signed branches; V1 never touches it.
                  expect(hitA.headers.get('age')).toBeFalsy()
                  expect(hitB.headers.get('age')).toBeFalsy()
                }
              }
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })

          it('bypasses a warmed cache entry once its signed token has expired', async () => {
            const objectKey = makeObjectKey('signed-expiry')
            const content = 'signed-expiry-content'
            const expiresInSeconds = 5

            try {
              await uploadRestObject(bucketName, objectKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod,
                {
                  expiresIn: expiresInSeconds,
                }
              )

              const { hit, miss } = await warmCacheEndpoint(client, route)
              expect(miss.body).toBe(content)
              expect(hit.body).toBe(content)

              // Comfortably past the token's own expiry
              await delay((expiresInSeconds + 10) * 1000)

              const expired = await client.request('GET', route, {
                expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                expectedStatus: 400,
              })
              expect(parseStorageError(expired.json)).toMatchObject({
                statusCode: '400',
                error: 'InvalidJWT',
              })
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        it('supports ETag-based conditional requests with 304 responses', async () => {
          const objectKey = makeObjectKey('etag')
          const content = 'etag-test-content'

          try {
            await uploadRestObject(bucketName, objectKey, content)

            await pauseForWebhookIfNeeded(accessMethod)

            const { route, token } = await getObjectUrl(
              bucketName,
              objectKey,
              bucketType,
              accessMethod
            )

            const first = await client.request('GET', route, {
              expectedCacheStatus: 'MISS',
              expectedStatus: 200,
              token,
            })
            const etag = first.headers.get('etag')
            expect(etag).toBeTruthy()

            const second = await client.request('GET', route, {
              expectedCacheStatus: 'HIT',
              expectedStatus: 304,
              headers: { 'If-None-Match': etag! },
              retries: CACHE_RETRIES,
              token,
            })

            expect(second.body).toBe('')
          } finally {
            await cleanupRestObjects(bucketName, [objectKey], client)
          }
        })

        it('serves a correct partial response for a ranged request without corrupting the full response', async () => {
          const objectKey = makeObjectKey('range')
          const content = '0123456789'

          try {
            await uploadRestObject(bucketName, objectKey, content)

            await pauseForWebhookIfNeeded(accessMethod)

            const { route, token } = await getObjectUrl(
              bucketName,
              objectKey,
              bucketType,
              accessMethod
            )

            const full = await client.request('GET', route, {
              expectedStatus: 200,
              token,
            })
            expect(full.body).toBe(content)

            const ranged = await client.request('GET', route, {
              expectedStatus: 206,
              headers: { Range: 'bytes=0-3' },
              retries: CACHE_RETRIES,
              token,
            })
            expect(ranged.body).toBe('0123')

            const fullAgain = await client.request('GET', route, {
              expectedStatus: 200,
              retries: CACHE_RETRIES,
              token,
            })
            expect(fullAgain.body).toBe(content)
          } finally {
            await cleanupRestObjects(bucketName, [objectKey], client)
          }
        })

        // Signed URLs don't have a dedicated HEAD route to bypass.
        if (!isSigned) {
          it('HEAD requests always bypass the cache', async () => {
            const objectKey = makeObjectKey('head-bypass')
            const content = 'head-bypass-content'

            try {
              await uploadRestObject(bucketName, objectKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              await warmCacheEndpoint(client, route, token)

              const head = await client.request('HEAD', route, {
                expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                expectedStatus: 200,
                token,
              })
              expect(head.headers.get('cache-control')).toMatch(/\bno-(?:store|cache)\b/)
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        it('invalidates cache after UPSERT operation', async () => {
          const objectKey = makeObjectKey('upsert')
          const initialContent = 'initial-content'
          const updatedContent = 'updated-content'

          try {
            await uploadRestObject(bucketName, objectKey, initialContent)

            await pauseForWebhookIfNeeded(accessMethod)

            const { route, token } = await getObjectUrl(
              bucketName,
              objectKey,
              bucketType,
              accessMethod
            )

            await warmCacheEndpoint(client, route, token)

            await uploadRestObject(bucketName, objectKey, updatedContent)

            await pauseForWebhookIfNeeded(accessMethod)

            const { route: newRoute, token: newToken } = await getObjectUrl(
              bucketName,
              objectKey,
              bucketType,
              accessMethod
            )

            const afterUpsert = await client.request('GET', newRoute, {
              expectedCacheStatus: 'MISS',
              expectedStatus: 200,
              retries: CACHE_RETRIES,
              token: newToken,
            })
            expect(afterUpsert.body).toBe(updatedContent)

            await client.request('GET', newRoute, {
              expectedCacheStatus: 'HIT',
              expectedStatus: 200,
              retries: CACHE_RETRIES,
              token: newToken,
            })
          } finally {
            await cleanupRestObjects(bucketName, [objectKey], client)
          }
        })

        // A cache-busting query string only forces freshness on
        // public/authenticated routes. A signed URL is scoped to its own
        // token, so a new signed token is what busts it, not a query string.
        if (!isSigned) {
          it('serves fresh content for every variant of an object when the same cache-busting param is added to each', async () => {
            const objectKey = makeObjectKey('cache-bust-variants')
            const initialContent = 'initial-cache-bust-variants-content'
            const updatedContent = 'updated-cache-bust-variants-content'

            try {
              await uploadRestObject(bucketName, objectKey, initialContent)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )
              const downloadRoute = `${route}?download=variant.txt`

              await warmCacheEndpoint(client, route, token)
              await warmCacheEndpoint(client, downloadRoute, token)

              await uploadRestObject(bucketName, objectKey, updatedContent)

              // No retries: a stale HIT has to fail here, not wait for the overwrite's purge to land
              const bust = `cdn-bust=${randomUUID()}`
              for (const bustedRoute of [`${route}?${bust}`, `${downloadRoute}&${bust}`]) {
                const busted = await client.request('GET', bustedRoute, {
                  expectedCacheStatus: ['EXPIRED', 'MISS'],
                  expectedStatus: 200,
                  token,
                })
                expect(busted.body).toBe(updatedContent)
              }
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })

          it('serves an object right after upload even if its path was requested while it was missing', async () => {
            const objectKey = makeObjectKey('missing-then-upload')
            const content = 'missing-then-upload-content'

            try {
              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              for (let attempt = 0; attempt < 2; attempt++) {
                await client.request('GET', route, {
                  expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                  expectedStatus: 400,
                  token,
                })
              }

              await uploadRestObject(bucketName, objectKey, content)

              const created = await client.request('GET', route, {
                expectedStatus: 200,
                token,
              })
              expect(created.body).toBe(content)
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        // Same reasoning as the object-route busting test above: a signed
        // URL ignores an extra query param, so busting doesn't apply here.
        if (!isSigned) {
          it.skipIf(!canRender)(
            'a cache-busting query string also works on a render/transform route, alongside the transform params already in the query string',
            async () => {
              const objectKey = makeObjectKey('cache-bust-transform', 'png')

              try {
                await uploadRestObject(bucketName, objectKey, onePixelPng, {
                  contentType: 'image/png',
                })

                await pauseForWebhookIfNeeded(accessMethod)

                const { route, token } = await getObjectUrl(
                  bucketName,
                  objectKey,
                  bucketType,
                  accessMethod,
                  { transform: { width: 10, height: 10 } }
                )

                await warmCacheEndpoint(client, route, token)

                await uploadRestObject(bucketName, objectKey, onePixelPng2, {
                  contentType: 'image/png',
                })

                // route already has ?width=&height= from the transform, so the
                // busting param is appended with & rather than ?
                const bustedRoute = `${route}&cdn-bust=${randomUUID()}`
                await client.request('GET', bustedRoute, {
                  expectedCacheStatus: ['EXPIRED', 'MISS'],
                  expectedStatus: 200,
                  retries: CACHE_RETRIES,
                  token,
                })
              } finally {
                await cleanupRestObjects(bucketName, [objectKey], client)
              }
            }
          )
        }

        // Relies on cache-busting to force a fresh check, which (as above)
        // only applies to public/authenticated routes, not signed ones.
        if (!isSigned) {
          it('does not needlessly churn the object cache when identical content is re-uploaded', async () => {
            const objectKey = makeObjectKey('no-churn')
            const content = 'no-churn-content'

            try {
              await uploadRestObject(bucketName, objectKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route, token } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod
              )

              // A busted request forces a genuinely fresh info-check (and so
              // a fresh etag read straight from origin), independent of any
              // info-cache TTL.
              const firstBustedRoute = `${route}?cdn-bust=${randomUUID()}`
              const first = await client.request('GET', firstBustedRoute, {
                expectedCacheStatus: 'MISS',
                expectedStatus: 200,
                retries: CACHE_RETRIES,
                token,
              })
              expect(first.body).toBe(content)

              // Re-upload the exact same bytes - this should not change the etag.
              await uploadRestObject(bucketName, objectKey, content)

              // A second, independently-busted request forces another fresh
              // info-check of its own. If the etag is genuinely unchanged,
              // the object-bytes fetch below should still find the entry
              // warmed by the first busted request
              const secondBustedRoute = `${route}?cdn-bust=${randomUUID()}`
              // No retries: a retry would re-cache a genuinely churned (MISS) entry and let this
              // pass anyway. A busted request may legitimately report REVALIDATED (the conditional
              // check against origin returned 304 and reused the warm entry) but never MISS.
              const second = await client.request('GET', secondBustedRoute, {
                expectedCacheStatus: ['HIT', 'REVALIDATED'],
                expectedStatus: 200,
                token,
              })
              expect(second.body).toBe(content)
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          })
        }

        itConcurrent('invalidates cache at old path and creates new cache after MOVE', async () => {
          const config = getAcceptanceConfig()
          const oldKey = makeObjectKey('move-old')
          const newKey = makeObjectKey('move-new')
          const content = 'move-test-content'

          try {
            await uploadRestObject(bucketName, oldKey, content)

            await pauseForWebhookIfNeeded(accessMethod)

            const { route: oldRoute, token: oldToken } = await getObjectUrl(
              bucketName,
              oldKey,
              bucketType,
              accessMethod
            )

            await warmCacheEndpoint(client, oldRoute, oldToken)

            await client.request('POST', '/object/move', {
              body: {
                bucketId: bucketName,
                destinationKey: newKey,
                sourceKey: oldKey,
              },
              expectedStatus: 200,
              token: requireServiceKey(config),
            })

            const oldResult = await client.request('GET', oldRoute, {
              expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
              expectedStatus: 400,
              // V1: signed requests return HIT for up to 60s due to KV; poll through it
              retries: isCdnV2 ? CACHE_RETRIES : CACHE_PURGE_RETRIES,
              token: oldToken,
            })
            expect(parseStorageError(oldResult.json)).toMatchObject({
              statusCode: '404',
              error: 'not_found',
            })

            await pauseForWebhookIfNeeded(accessMethod)

            const { route: newRoute, token: newToken } = await getObjectUrl(
              bucketName,
              newKey,
              bucketType,
              accessMethod
            )

            const { hit, miss } = await warmCacheEndpoint(client, newRoute, newToken)
            expect(hit.body).toBe(content)
            expect(miss.body).toBe(content)
          } finally {
            await cleanupRestObjects(bucketName, [newKey], client)
          }
        })

        itConcurrent(
          'creates new cache entry for COPY destination without affecting source',
          async () => {
            const config = getAcceptanceConfig()
            const sourceKey = makeObjectKey('copy-src')
            const destKey = makeObjectKey('copy-dest')
            const content = 'copy-test-content'

            try {
              await uploadRestObject(bucketName, sourceKey, content)

              await pauseForWebhookIfNeeded(accessMethod)

              const { route: sourceRoute, token: sourceToken } = await getObjectUrl(
                bucketName,
                sourceKey,
                bucketType,
                accessMethod
              )
              await warmCacheEndpoint(client, sourceRoute, sourceToken)

              await client.request('POST', '/object/copy', {
                body: {
                  bucketId: bucketName,
                  destinationKey: destKey,
                  sourceKey,
                },
                expectedStatus: 200,
                token: requireServiceKey(config),
              })

              await pauseForWebhookIfNeeded(accessMethod)

              const { route: destRoute, token: destToken } = await getObjectUrl(
                bucketName,
                destKey,
                bucketType,
                accessMethod
              )

              const { hit, miss } = await warmCacheEndpoint(client, destRoute, destToken)
              expect(hit.body).toBe(content)
              expect(miss.body).toBe(content)

              await client.request('GET', sourceRoute, {
                expectedCacheStatus: 'HIT',
                expectedStatus: 200,
                token: sourceToken,
                retries: CACHE_RETRIES,
              })
            } finally {
              await cleanupRestObjects(bucketName, [sourceKey, destKey], client)
            }
          }
        )

        // A DELETE can arrive one object at a time or as one bulk request; a PNG also has a cached
        // transformation that has to go with it
        // Concurrent: in V1 each one waits out the 60s KV/edge cache, so running them together costs
        // one wait per describe instead of one per test. Each uses its own object keys.
        itConcurrent.each(
          [
            { name: 'single', bulk: false, transform: false },
            { name: 'bulk', bulk: true, transform: false },
            { name: 'single (object and transformation)', bulk: false, transform: true },
          ].filter(({ transform }) => canRender || !transform)
        )('invalidates the cache after a $name DELETE', async ({ bulk, transform }) => {
          const objectKeys = transform
            ? [makeObjectKey('delete-transform', 'png')]
            : [makeObjectKey('delete-a'), makeObjectKey('delete-b')]

          try {
            for (const objectKey of objectKeys) {
              await uploadRestObject(
                bucketName,
                objectKey,
                transform ? onePixelPng : `content of ${objectKey}`,
                transform ? { contentType: 'image/png' } : undefined
              )
            }

            await pauseForWebhookIfNeeded(accessMethod)

            const targets: { route: string; token?: string }[] = []
            for (const objectKey of objectKeys) {
              const target = await getObjectUrl(bucketName, objectKey, bucketType, accessMethod)
              await warmCacheEndpoint(client, target.route, target.token)
              targets.push(target)

              if (transform) {
                const transformTarget = await getObjectUrl(
                  bucketName,
                  objectKey,
                  bucketType,
                  accessMethod,
                  { transform: { width: 10, height: 10 } }
                )
                await warmCacheEndpoint(client, transformTarget.route, transformTarget.token)
                targets.push(transformTarget)
              }
            }

            if (bulk) {
              await client.request('DELETE', `/object/${bucketName}`, {
                body: { prefixes: objectKeys },
                expectedStatus: 200,
                token: requireServiceKey(),
              })
            } else {
              for (const objectKey of objectKeys) {
                await client.request(
                  'DELETE',
                  `/object/${bucketName}/${encodePathSegments(objectKey)}`,
                  {
                    expectedStatus: 200,
                    token: requireServiceKey(),
                  }
                )
              }
            }

            for (const { route, token } of targets) {
              const result = await client.request('GET', route, {
                expectedCacheStatus: ['BYPASS', 'DYNAMIC'],
                expectedStatus: 400,
                // V1 only: KV is cached at the edge for 60s, and a .png is "aggressively cached" for
                // 60s, so a deleted entry can keep being served (a HIT) that long. Poll through that
                // window instead of sleeping. V2 purges by tag instead.
                retries: isCdnV2 ? CACHE_RETRIES : CACHE_PURGE_RETRIES,
                token,
              })
              expect(parseStorageError(result.json)).toMatchObject({
                statusCode: '404',
                error: 'not_found',
              })
            }
          } finally {
            await cleanupRestObjects(bucketName, objectKeys, client)
          }
        })

        itConcurrent(
          'caches different transformations independently',
          { skip: !canRender },
          async () => {
            const objectKey = makeObjectKey('transform', 'png')

            try {
              await uploadRestObject(bucketName, objectKey, onePixelPng, {
                contentType: 'image/png',
              })

              // give cdn webhook time to complete
              await delay(5000)

              const { route: transform1Route, token: token1 } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod,
                { transform: { width: 10, height: 10 } }
              )
              const { route: transform2Route, token: token2 } = await getObjectUrl(
                bucketName,
                objectKey,
                bucketType,
                accessMethod,
                { transform: { width: 20, height: 20 } }
              )

              await warmCacheEndpoint(client, transform1Route, token1)
              await warmCacheEndpoint(client, transform2Route, token2)

              await client.request('GET', transform1Route, {
                expectedCacheStatus: 'HIT',
                expectedStatus: 200,
                retries: CACHE_RETRIES,
                token: token1,
              })
            } finally {
              await cleanupRestObjects(bucketName, [objectKey], client)
            }
          }
        )

        // Only meaningful when the bucket is actually private - a public
        // bucket has nothing to reject via its own public route.
        if (!isPublic) {
          itConcurrent(
            "rejects a private bucket's transformation via the public route, even when it is cached",
            { skip: !canRender },
            async () => {
              const objectKey = makeObjectKey('transform-public-reject', 'png')

              try {
                await uploadRestObject(bucketName, objectKey, onePixelPng, {
                  contentType: 'image/png',
                })

                // give cdn webhook time to complete
                await delay(5000)

                const { route: transformRoute, token: transformToken } = await getObjectUrl(
                  bucketName,
                  objectKey,
                  bucketType,
                  accessMethod,
                  { transform: { width: 10, height: 10 } }
                )
                await warmCacheEndpoint(client, transformRoute, transformToken)

                const { route: publicTransformRoute } = await getObjectUrl(
                  bucketName,
                  objectKey,
                  'public',
                  'public',
                  { transform: { width: 10, height: 10 } }
                )

                const result = await client.request('GET', publicTransformRoute, {
                  expectedCacheStatus: 'BYPASS',
                  expectedStatus: 400,
                })
                expect(parseStorageError(result.json)).toMatchObject({
                  statusCode: '404',
                  error: 'Bucket not found',
                })
              } finally {
                await cleanupRestObjects(bucketName, [objectKey], client)
              }
            }
          )
        }

        // Public/authenticated routes deliberately ignore the object's own
        // Cache-Control, relying on an active purge rather than a TTL for freshness.
        // Signed routes are excluded because their freshness comes from
        // the token's own expiry, not Cache-Control
        if (!isSigned) {
          describe('edge caching ignores the objects own Cache-Control', () => {
            it.each(['private', 'no-store'])(
              'edge-caches a Cache-Control: %s object anyway',
              async (cacheControl) => {
                const objectKey = makeObjectKey(`${cacheControl}-cc`)
                const content = `${cacheControl}-cache-control-content`

                try {
                  await uploadRestObject(bucketName, objectKey, content, { cacheControl })

                  await pauseForWebhookIfNeeded(accessMethod)

                  const { route, token } = await getObjectUrl(
                    bucketName,
                    objectKey,
                    bucketType,
                    accessMethod
                  )

                  const { hit, miss } = await warmCacheEndpoint(client, route, token)
                  expect(miss.body).toBe(content)
                  expect(hit.body).toBe(content)
                } finally {
                  await cleanupRestObjects(bucketName, [objectKey], client)
                }
              }
            )

            it('keeps serving a cached object past its own stated max-age', async () => {
              const objectKey = makeObjectKey('short-max-age')
              const maxAgeSeconds = 5
              const content = 'short-max-age-content'

              try {
                await uploadRestObject(bucketName, objectKey, content, {
                  cacheControl: `max-age=${maxAgeSeconds}`,
                })

                await pauseForWebhookIfNeeded(accessMethod)

                const { route, token } = await getObjectUrl(
                  bucketName,
                  objectKey,
                  bucketType,
                  accessMethod
                )

                await warmCacheEndpoint(client, route, token)

                // Comfortably past the object's own stated max-age
                await delay((maxAgeSeconds + 10) * 1000)

                // No retries: a retry would re-cache an entry that had expired and let this pass
                const stillCached = await client.request('GET', route, {
                  expectedCacheStatus: 'HIT',
                  expectedStatus: 200,
                  token,
                })
                expect(stillCached.body).toBe(content)
              } finally {
                await cleanupRestObjects(bucketName, [objectKey], client)
              }
            })
          })
        }
      },
      isSigned ? 120_000 : 90_000
    )
  })
})
