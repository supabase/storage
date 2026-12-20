import { crc32, deflateSync } from 'node:zlib'
import {
  describeAcceptance,
  encodePathSegments,
  getAcceptanceConfig,
  joinUrl,
} from '../support/config'
import { createAcceptanceHeaders, createRestClient } from '../support/http'
import {
  cleanupRestResources,
  createRestBucket,
  requireServiceKey,
  uniqueBucketName,
  uniqueObjectKey,
  uploadRestObject,
} from '../support/resources'

interface SignedUrlResponse {
  signedURL: string
}

const onePixelPng = new Uint8Array(
  Buffer.from(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/p94AAAAASUVORK5CYII=',
    'base64'
  )
)
// Minimal ftypmif1 HEIF-family header without heic/avif compatible brands. imgproxy
// identifies it as HEIF-like, then rejects it as an invalid/incompatible source image.
const incompatibleMif1Heif = new Uint8Array(Buffer.from('00000010667479706d69663100000000', 'hex'))

describeAcceptance(
  'image rendering contract',
  {
    destructive: true,
    profiles: ['full'],
    requires: ['render'],
  },
  () => {
    it('renders public, authenticated, and signed images with and without focal-point gravity', async () => {
      const config = getAcceptanceConfig()
      const client = createRestClient()
      const token = requireServiceKey(config)
      const bucketName = uniqueBucketName('render')
      const objectKey = uniqueObjectKey('render', 'png')

      try {
        await createRestBucket(bucketName, { isPublic: true })
        await uploadRestObject(bucketName, objectKey, onePixelPng, {
          contentType: 'image/png',
        })

        await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(objectKey)}?width=1&height=1`
          )
        )

        await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(
              objectKey
            )}?width=1&height=1&format=webp`
          ),
          undefined,
          'image/webp'
        )

        await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/authenticated/${bucketName}/${encodePathSegments(objectKey)}?width=1&height=1`
          ),
          token
        )

        const plainSigned = await client.request<SignedUrlResponse>(
          'POST',
          `/object/sign/${bucketName}/${encodePathSegments(objectKey)}`,
          {
            body: {
              expiresIn: 60,
              transform: {
                height: 1,
                width: 1,
              },
            },
            expectedStatus: 200,
            token,
          }
        )
        const plainSignedPath = plainSigned.json?.signedURL ?? ''
        const plainSignedUrl = new URL(joinUrl(config.baseUrl, plainSignedPath))
        const plainSignedToken = plainSignedUrl.searchParams.get('token')
        expect(plainSignedToken).toBeTruthy()

        const plainSignedRendered = await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/sign/${bucketName}/${encodePathSegments(objectKey)}?token=${encodeURIComponent(
              plainSignedToken ?? ''
            )}`
          )
        )
        expect(plainSignedRendered.transformations ?? '').not.toContain('gravity:')

        const focalPointSigned = await client.request<SignedUrlResponse>(
          'POST',
          `/object/sign/${bucketName}/${encodePathSegments(objectKey)}`,
          {
            body: {
              expiresIn: 60,
              transform: {
                gravity: 'fp',
                height: 1,
                resize: 'cover',
                width: 1,
                x_offset: 0,
                y_offset: 1,
              },
            },
            expectedStatus: 200,
            token,
          }
        )
        const focalPointSignedUrl = new URL(
          joinUrl(config.baseUrl, focalPointSigned.json?.signedURL ?? '')
        )
        const focalPointSignedToken = focalPointSignedUrl.searchParams.get('token')
        expect(focalPointSignedToken).toBeTruthy()

        const signedRendered = await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/sign/${bucketName}/${encodePathSegments(objectKey)}?token=${encodeURIComponent(
              focalPointSignedToken ?? ''
            )}`
          )
        )
        expect(signedRendered.transformations).toContain('gravity:fp:0:1')
      } finally {
        await cleanupRestResources(bucketName, [objectKey], client)
      }
    })

    it('renders images whose file name contains @', async () => {
      const config = getAcceptanceConfig()
      const client = createRestClient()
      const token = requireServiceKey(config)
      const bucketName = uniqueBucketName('render-at-sign')
      // imgproxy reads an unescaped @ in the source URL as the output format separator.
      const objectKey = uniqueObjectKey('render-at-sign', 'png').replace(/\.png$/, '/avatar@2x.png')

      try {
        await createRestBucket(bucketName, { isPublic: true })
        await uploadRestObject(bucketName, objectKey, onePixelPng, {
          contentType: 'image/png',
        })

        await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(objectKey)}?width=1&height=1`
          )
        )

        await expectRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/authenticated/${bucketName}/${encodePathSegments(objectKey)}?width=1&height=1`
          ),
          token
        )
      } finally {
        await cleanupRestResources(bucketName, [objectKey], client)
      }
    })

    it('preserves aspect ratio for single-dimension renders across resize modes', async () => {
      const config = getAcceptanceConfig()
      const client = createRestClient()
      const token = requireServiceKey(config)
      const bucketName = uniqueBucketName('render-single-axis')
      const objectKey = uniqueObjectKey('render-single-axis', 'png')
      const sourcePng = createSolidPng(1200, 800)

      try {
        await createRestBucket(bucketName, { isPublic: true })
        await uploadRestObject(bucketName, objectKey, sourcePng, {
          contentType: 'image/png',
        })

        const path = `${bucketName}/${encodePathSegments(objectKey)}`
        for (const { axis, expectedSize } of [
          { axis: 'width', expectedSize: { width: 400, height: 267 } },
          { axis: 'height', expectedSize: { width: 600, height: 400 } },
        ]) {
          const checkRender = async (url: string, label: string) => {
            const rendered = await expectRenderedImage(joinUrl(config.baseUrl, url))
            expect(rendered.transformations, label).toBe(`${axis}:400,resizing_type:fit`)
            expect(readImageDimensions(rendered.body, rendered.contentType), label).toEqual(
              expectedSize
            )
          }

          for (const resize of [undefined, 'cover', 'contain', 'fill']) {
            const query = `${axis}=400${resize ? `&resize=${resize}` : ''}`
            await checkRender(`/render/image/public/${path}?${query}`, query)
          }

          const signed = await client.request<SignedUrlResponse>('POST', `/object/sign/${path}`, {
            body: { expiresIn: 60, transform: { [axis]: 400, resize: 'fill' } },
            expectedStatus: 200,
            token,
          })
          const signedUrl = new URL(joinUrl(config.baseUrl, signed.json?.signedURL ?? ''))
          const signedToken = signedUrl.searchParams.get('token')
          expect(signedToken).toBeTruthy()

          await checkRender(
            `/render/image/sign/${path}?token=${encodeURIComponent(signedToken ?? '')}`,
            `signed ${axis}=400&resize=fill`
          )
        }
      } finally {
        await cleanupRestResources(bucketName, [objectKey], client)
      }
    })

    it('returns bad request for no-transform imgproxy source-image validation failures', async () => {
      const config = getAcceptanceConfig()
      const client = createRestClient()
      const bucketName = uniqueBucketName('render-invalid-heif')
      const objectKey = uniqueObjectKey('render-invalid-heif', 'heic')

      try {
        await createRestBucket(bucketName, { isPublic: true })
        await uploadRestObject(bucketName, objectKey, incompatibleMif1Heif, {
          contentType: 'image/heic',
        })

        const rendered = await fetchRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(objectKey)}`
          )
        )

        expect(rendered.contentType).not.toMatch(/^image\//)
        const payload = JSON.parse(rendered.bodyText)
        if (!config.imgProxyDevelopmentErrorsMode) {
          expect(rendered.status, rendered.bodyText).toBe(500)
          expect(payload).toMatchObject({
            code: 'InternalError',
            error: 'InternalError',
            message: 'Internal error',
            statusCode: '500',
          })
        } else {
          expect(rendered.status, rendered.bodyText).toBe(400)
          expect(payload).toMatchObject({
            error: 'InvalidRequest',
            message: 'The source image is invalid or unsupported for rendering',
            statusCode: '400',
          })
        }
      } finally {
        await cleanupRestResources(bucketName, [objectKey], client)
      }
    })

    it('rejects non-image input and invalid transformations', async () => {
      const config = getAcceptanceConfig()
      const client = createRestClient()
      const bucketName = uniqueBucketName('render-errors')
      const objectKey = uniqueObjectKey('render-text', 'txt')

      try {
        await createRestBucket(bucketName, { isPublic: true })
        await uploadRestObject(bucketName, objectKey, 'not an image', {
          contentType: 'text/plain',
        })

        const invalidTransform = await fetchRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(objectKey)}?width=-1`
          )
        )
        expect(invalidTransform.status).toBe(400)
        expect(invalidTransform.contentType).not.toMatch(/^image\//)
        expect(invalidTransform.bodyText).toContain('width')

        const nonImage = await fetchRenderedImage(
          joinUrl(
            config.baseUrl,
            `/render/image/public/${bucketName}/${encodePathSegments(objectKey)}?width=1&height=1`
          )
        )
        expect([400, 415, 422]).toContain(nonImage.status)
        expect(nonImage.contentType).not.toMatch(/^image\//)
        expect(nonImage.bodyText.length).toBeGreaterThan(0)
      } finally {
        await cleanupRestResources(bucketName, [objectKey], client)
      }
    })
  }
)

async function expectRenderedImage(url: string, token?: string, expectedContentType?: string) {
  const rendered = await fetchRenderedImage(url, token)
  const failureBody = rendered.contentType.startsWith('image/') ? '' : rendered.bodyText

  expect(rendered.status, failureBody).toBe(200)
  if (expectedContentType) {
    expect(rendered.contentType, failureBody).toBe(expectedContentType)
  } else {
    expect(rendered.contentType, failureBody).toMatch(/^image\//)
  }
  expect(rendered.body.byteLength, failureBody).toBeGreaterThan(0)
  return rendered
}

async function fetchRenderedImage(url: string, token?: string) {
  let response: Response | undefined
  try {
    response = await fetch(url, {
      headers: createAcceptanceHeaders(
        token
          ? {
              authorization: `Bearer ${token}`,
            }
          : undefined
      ),
    })

    const contentType = response.headers.get('content-type') ?? ''
    const body = await response.arrayBuffer()
    const bodyText = /^image\//.test(contentType) ? '' : new TextDecoder().decode(body)

    return {
      body,
      bodyText,
      contentType,
      status: response.status,
      transformations: response.headers.get('x-transformations'),
    }
  } finally {
    if (response && !response.bodyUsed) {
      await response.body?.cancel()
    }
  }
}

function createSolidPng(width: number, height: number): Uint8Array<ArrayBuffer> {
  const signature = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])
  const ihdr = Buffer.alloc(13)
  ihdr.writeUInt32BE(width, 0)
  ihdr.writeUInt32BE(height, 4)
  ihdr[8] = 8 // 8-bit depth
  ihdr[9] = 2 // RGB truecolor

  const rawScanlines = Buffer.alloc(height * (1 + width * 3))
  const idat = deflateSync(rawScanlines)

  return new Uint8Array(
    Buffer.concat([
      signature,
      makePngChunk('IHDR', ihdr),
      makePngChunk('IDAT', idat),
      makePngChunk('IEND', Buffer.alloc(0)),
    ])
  )
}

function makePngChunk(type: string, data: Buffer): Buffer {
  const typeBytes = Buffer.from(type, 'ascii')
  const length = Buffer.alloc(4)
  length.writeUInt32BE(data.length, 0)
  const crc = Buffer.alloc(4)
  crc.writeUInt32BE(crc32(data, crc32(typeBytes)) >>> 0, 0)
  return Buffer.concat([length, typeBytes, data, crc])
}

function readImageDimensions(
  body: ArrayBuffer,
  contentType: string
): {
  width: number
  height: number
} {
  const bytes = new Uint8Array(body)
  const view = new DataView(body)
  const mime = contentType.split(';', 1)[0]?.trim().toLowerCase()

  if (mime === 'image/png') {
    if (
      bytes.byteLength < 24 ||
      view.getUint32(0, false) !== 0x89504e47 ||
      view.getUint32(4, false) !== 0x0d0a1a0a ||
      Buffer.from(bytes.subarray(12, 16)).toString('ascii') !== 'IHDR'
    ) {
      throw new Error(`Invalid PNG payload (${bytes.byteLength} bytes)`)
    }
    return {
      width: view.getUint32(16, false),
      height: view.getUint32(20, false),
    }
  }

  if (mime === 'image/webp') {
    if (
      bytes.byteLength < 16 ||
      Buffer.from(bytes.subarray(0, 4)).toString('ascii') !== 'RIFF' ||
      Buffer.from(bytes.subarray(8, 12)).toString('ascii') !== 'WEBP'
    ) {
      throw new Error(`Invalid WebP payload (${bytes.byteLength} bytes)`)
    }

    const chunk = Buffer.from(bytes.subarray(12, 16)).toString('ascii')
    if (chunk === 'VP8X' && bytes.byteLength >= 30) {
      return {
        width: (bytes[24] | (bytes[25] << 8) | (bytes[26] << 16)) + 1,
        height: (bytes[27] | (bytes[28] << 8) | (bytes[29] << 16)) + 1,
      }
    }
    if (chunk === 'VP8L' && bytes.byteLength >= 25 && bytes[20] === 0x2f) {
      const bits = view.getUint32(21, true)
      return {
        width: (bits & 0x3fff) + 1,
        height: ((bits >> 14) & 0x3fff) + 1,
      }
    }
    if (
      chunk === 'VP8 ' &&
      bytes.byteLength >= 30 &&
      bytes[23] === 0x9d &&
      bytes[24] === 0x01 &&
      bytes[25] === 0x2a
    ) {
      return {
        width: view.getUint16(26, true) & 0x3fff,
        height: view.getUint16(28, true) & 0x3fff,
      }
    }
    throw new Error(`Unsupported WebP chunk "${chunk}" (${bytes.byteLength} bytes)`)
  }

  throw new Error(`Unsupported image content-type for dimension inspection: ${contentType}`)
}
