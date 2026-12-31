import { Readable } from 'node:stream'
import { signJWT } from '@internal/auth'
import { EDGE_CACHE_CONTROL_HEADER, GATEWAY_EDGE_CACHE_HEADER } from '@internal/http/edge-cache'
import { FastifyInstance } from 'fastify'
import app from '../app'
import { getConfig, mergeConfig } from '../config'
import { ImageRenderer } from '../storage/renderer'
import { useMockObject } from './common'

const { jwtSecret } = getConfig()

const GATEWAY_VALUE = 'max-age=60, stale-while-revalidate=30'
const PUBLIC = 'public-bucket-2/favicon.ico'
const PRIVATE = 'bucket2/authenticated/casestudy.png'
const authorization = `Bearer ${process.env.AUTHENTICATED_KEY}`

describe('Edge cache header', () => {
  let appInstance: FastifyInstance

  useMockObject()

  beforeEach(() => {
    getConfig({ reload: true })
    mergeConfig({ responseEdgeCacheEnabled: true })
    appInstance = app()
    vi.spyOn(ImageRenderer.prototype, 'getClient').mockReturnValue({
      get: vi.fn().mockImplementation(async () => ({
        data: Readable.from(['image']),
        status: 200,
        headers: { 'content-type': 'image/png' },
      })),
    })
  })

  afterEach(async () => {
    await appInstance.close()
    getConfig({ reload: true })
  })

  const get = (url: string, headers: Record<string, string> = {}) =>
    appInstance.inject({
      url,
      headers: { authorization, [GATEWAY_EDGE_CACHE_HEADER]: GATEWAY_VALUE, ...headers },
    })

  const sign = (claims: object = {}) => signJWT({ url: PRIVATE, ...claims }, jwtSecret, 100)

  it.each([
    ['public object', () => `/object/public/${PUBLIC}`],
    ['authenticated object', () => `/object/authenticated/${PRIVATE}`],
    ['signed object', async () => `/object/sign/${PRIVATE}?token=${await sign()}`],
  ])('is sent for: %s', async (_name, url) => {
    const response = await get(await url())

    expect(response.statusCode).toBe(200)
    expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBe(`public, ${GATEWAY_VALUE}`)
  })

  it.each([
    ['public image', () => `/render/image/public/${PUBLIC}?width=100`],
    ['authenticated image', () => `/render/image/authenticated/${PRIVATE}?width=100`],
    [
      'signed image',
      async () =>
        `/render/image/sign/${PRIVATE}?token=${await sign({ transformations: 'width:100' })}`,
    ],
  ])('is sent for: %s, and when it is unchanged', async (_name, makeUrl) => {
    const url = await makeUrl()
    const full = await get(url)
    const unchanged = await get(url, { 'if-none-match': full.headers.etag as string })

    expect(full.statusCode).toBe(200)
    expect(full.headers[EDGE_CACHE_CONTROL_HEADER]).toBe(`public, ${GATEWAY_VALUE}`)
    expect(unchanged.statusCode).toBe(304)
    expect(unchanged.headers[EDGE_CACHE_CONTROL_HEADER]).toBe(`public, ${GATEWAY_VALUE}`)
  })

  it.each([
    ['public', `/object/info/public/${PUBLIC}`],
    ['authenticated', `/object/info/authenticated/${PRIVATE}`],
  ])('is never sent for %s info', async (_name, url) => {
    const response = await get(url)

    expect(response.statusCode).toBe(200)
    expect(response.headers[EDGE_CACHE_CONTROL_HEADER]).toBeUndefined()
  })
})
