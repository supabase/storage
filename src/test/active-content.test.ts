import { randomUUID } from 'node:crypto'
import {
  CreateBucketCommand,
  DeleteBucketCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { FastifyInstance } from 'fastify'
import app from '../app'
import { getConfig, mergeConfig } from '../config'

const { s3ProtocolAccessKeyId, s3ProtocolAccessKeySecret, storageS3Region, serviceKeyAsync } =
  getConfig()

const SCRIPT = '<script xmlns="http://www.w3.org/1999/xhtml">document.title = "ran"</script>'
const OBJECTS = {
  'logo.svg': {
    type: 'image/svg+xml',
    body: `<svg xmlns="http://www.w3.org/2000/svg">${SCRIPT}</svg>`,
  },
  'page.xhtml': {
    type: 'Application/XHTML+XML',
    body: `<html xmlns="http://www.w3.org/1999/xhtml"><body>${SCRIPT}</body></html>`,
  },
  'data.xml': { type: 'text/xml', body: `<root>${SCRIPT}</root>` },
  'feed.xml': { type: 'application/atom+xml; charset=utf-8', body: `<feed>${SCRIPT}</feed>` },
  'page.html': { type: 'text/html', body: '<script>document.title = "ran"</script>' },
  'photo.png': { type: 'image/png', body: 'not really a png' },
} as const

type Key = keyof typeof OBJECTS

describe('Active content sandbox', () => {
  const bucket = `active-content-${randomUUID()}`
  let testApp: FastifyInstance
  let client: S3Client
  let baseUrl: string
  let authorization: string

  beforeAll(async () => {
    testApp = app()
    const listener = await testApp.listen()
    baseUrl = listener.replace('[::1]', 'localhost')
    authorization = `Bearer ${await serviceKeyAsync}`
    client = new S3Client({
      endpoint: `${baseUrl}/s3`,
      forcePathStyle: true,
      region: storageS3Region,
      credentials: {
        accessKeyId: s3ProtocolAccessKeyId!,
        secretAccessKey: s3ProtocolAccessKeySecret!,
      },
    })

    await client.send(new CreateBucketCommand({ Bucket: bucket, ACL: 'public-read' }))
    for (const [key, { type, body }] of Object.entries(OBJECTS)) {
      await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ContentType: type })
      )
    }
  })

  afterAll(async () => {
    try {
      await client.send(
        new DeleteObjectsCommand({
          Bucket: bucket,
          Delete: { Objects: Object.keys(OBJECTS).map((Key) => ({ Key })) },
        })
      )
      await client.send(new DeleteBucketCommand({ Bucket: bucket }))
    } finally {
      client.destroy()
      await testApp.close()
    }
  })

  async function signedRestUrl(key: Key) {
    const response = await fetch(`${baseUrl}/object/sign/${bucket}/${key}`, {
      method: 'POST',
      headers: { authorization, 'content-type': 'application/json' },
      body: JSON.stringify({ expiresIn: 60 }),
    })
    const { signedURL } = (await response.json()) as { signedURL: string }
    return `${baseUrl}${signedURL}`
  }

  const rest = [
    ['GET public object', (key: Key) => fetch(`${baseUrl}/object/public/${bucket}/${key}`)],
    [
      'GET authenticated object',
      (key: Key) =>
        fetch(`${baseUrl}/object/authenticated/${bucket}/${key}`, { headers: { authorization } }),
    ],
    ['GET signed object', async (key: Key) => fetch(await signedRestUrl(key))],
    [
      'HEAD public object',
      (key: Key) => fetch(`${baseUrl}/object/public/${bucket}/${key}`, { method: 'HEAD' }),
    ],
    [
      'HEAD authenticated object',
      (key: Key) =>
        fetch(`${baseUrl}/object/authenticated/${bucket}/${key}`, {
          method: 'HEAD',
          headers: { authorization },
        }),
    ],
  ] as const

  const s3 = [
    [
      'S3 GetObject',
      async (key: Key) =>
        fetch(await getSignedUrl(client, new GetObjectCommand({ Bucket: bucket, Key: key }))),
    ],
    [
      'S3 HeadObject',
      async (key: Key) =>
        fetch(await getSignedUrl(client, new HeadObjectCommand({ Bucket: bucket, Key: key })), {
          method: 'HEAD',
        }),
    ],
  ] as const

  const activeKeys = ['logo.svg', 'page.xhtml', 'data.xml', 'feed.xml'] as const

  function expectSandboxed(response: Response) {
    expect(response.headers.get('content-security-policy')).toBe('sandbox')
    expect(response.headers.get('x-content-type-options')).toBe('nosniff')
  }

  function expectUntouched(response: Response) {
    expect(response.headers.get('content-security-policy')).toBeNull()
    expect(response.headers.get('x-content-type-options')).toBeNull()
  }

  describe.each([...rest, ...s3])('%s', (_name, request) => {
    it.each([...activeKeys, 'photo.png'] as const)(
      'serves %s as before when disabled',
      async (key) => {
        mergeConfig({ responseActiveContentSandboxEnabled: false })
        const response = await request(key)

        expect(response.status).toBe(200)
        expect(response.headers.get('content-type')).toBe(OBJECTS[key].type)
        expectUntouched(response)
      }
    )

    it.each(activeKeys)('sandboxes %s when enabled', async (key) => {
      mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await request(key)

      expect(response.status).toBe(200)
      expect(response.headers.get('content-type')).toBe(OBJECTS[key].type)
      expect(response.headers.get('content-disposition')).toBeNull()
      expectSandboxed(response)
    })

    it('leaves an image untouched when enabled', async () => {
      mergeConfig({ responseActiveContentSandboxEnabled: true })
      const response = await request('photo.png')

      expect(response.status).toBe(200)
      expect(response.headers.get('content-type')).toBe('image/png')
      expectUntouched(response)
    })
  })

  it.each(rest)('%s keeps rewriting text/html to text/plain', async (_name, request) => {
    mergeConfig({ responseActiveContentSandboxEnabled: false })
    const disabled = await request('page.html')
    expect(disabled.headers.get('content-type')).toBe('text/plain')
    expectUntouched(disabled)

    mergeConfig({ responseActiveContentSandboxEnabled: true })
    const enabled = await request('page.html')
    expect(enabled.headers.get('content-type')).toBe('text/plain')
    expectSandboxed(enabled)
  })

  it.each(s3)('%s sandboxes text/html, which it serves as stored', async (_name, request) => {
    mergeConfig({ responseActiveContentSandboxEnabled: false })
    const disabled = await request('page.html')
    expect(disabled.headers.get('content-type')).toBe('text/html')
    expectUntouched(disabled)

    mergeConfig({ responseActiveContentSandboxEnabled: true })
    const enabled = await request('page.html')
    expect(enabled.headers.get('content-type')).toBe('text/html')
    expectSandboxed(enabled)
  })

  describe('revalidation', () => {
    async function etagOf(key: Key) {
      const response = await fetch(`${baseUrl}/object/public/${bucket}/${key}`, { method: 'HEAD' })
      return response.headers.get('etag') as string
    }

    const conditional = [
      [
        'GET public object',
        (key: Key, etag: string) =>
          fetch(`${baseUrl}/object/public/${bucket}/${key}`, {
            headers: { 'if-none-match': etag },
          }),
      ],
      [
        'GET authenticated object',
        (key: Key, etag: string) =>
          fetch(`${baseUrl}/object/authenticated/${bucket}/${key}`, {
            headers: { authorization, 'if-none-match': etag },
          }),
      ],
      [
        'GET signed object',
        async (key: Key, etag: string) =>
          fetch(await signedRestUrl(key), { headers: { 'if-none-match': etag } }),
      ],
      [
        'S3 GetObject',
        async (key: Key, etag: string) =>
          fetch(await getSignedUrl(client, new GetObjectCommand({ Bucket: bucket, Key: key })), {
            headers: { 'if-none-match': etag },
          }),
      ],
    ] as const

    describe.each(conditional)('%s', (_name, request) => {
      it('adds nothing to a 304 when disabled', async () => {
        mergeConfig({ responseActiveContentSandboxEnabled: false })
        const response = await request('logo.svg', await etagOf('logo.svg'))

        expect(response.status).toBe(304)
        expectUntouched(response)
      })

      it.each(activeKeys)('sandboxes a 304 for %s when enabled', async (key) => {
        mergeConfig({ responseActiveContentSandboxEnabled: true })
        const response = await request(key, await etagOf(key))

        expect(response.status).toBe(304)
        expectSandboxed(response)
      })

      it('leaves a 304 for an image untouched when enabled', async () => {
        mergeConfig({ responseActiveContentSandboxEnabled: true })
        const response = await request('photo.png', await etagOf('photo.png'))

        expect(response.status).toBe(304)
        expectUntouched(response)
      })
    })
  })

  it('keeps the headers on a download', async () => {
    mergeConfig({ responseActiveContentSandboxEnabled: true })

    const restDownload = await fetch(
      `${baseUrl}/object/public/${bucket}/logo.svg?download=logo.svg`
    )
    expect(restDownload.headers.get('content-disposition')).toContain('attachment')
    expect(restDownload.headers.get('content-type')).toBe('image/svg+xml')
    expectSandboxed(restDownload)

    const s3Download = await fetch(
      await getSignedUrl(
        client,
        new GetObjectCommand({
          Bucket: bucket,
          Key: 'logo.svg',
          ResponseContentDisposition: 'attachment',
        })
      )
    )
    expect(s3Download.headers.get('content-disposition')).toBe('attachment')
    expectSandboxed(s3Download)
  })

  it('sandboxes an object the S3 caller asks to be served as active content', async () => {
    mergeConfig({ responseActiveContentSandboxEnabled: true })

    const response = await fetch(
      await getSignedUrl(
        client,
        new GetObjectCommand({
          Bucket: bucket,
          Key: 'photo.png',
          ResponseContentType: 'image/svg+xml',
        })
      )
    )

    expect(response.headers.get('content-type')).toBe('image/svg+xml')
    expectSandboxed(response)
  })

  it('does not touch the object info response', async () => {
    mergeConfig({ responseActiveContentSandboxEnabled: true })
    const response = await fetch(`${baseUrl}/object/info/public/${bucket}/logo.svg`)

    expect(response.status).toBe(200)
    expect(response.headers.get('content-type')).toContain('application/json')
    expectUntouched(response)
  })
})
