import { getPostgresConnection, getServiceKeyUser } from '@internal/database'
import { ErrorCode } from '@internal/errors'
import { StoragePgDB } from '@storage/database'
import { randomUUID } from 'crypto'
import { FastifyInstance } from 'fastify'
import FormData from 'form-data'
import app from '../app'
import { getConfig } from '../config'

const serviceKey = process.env.SERVICE_KEY || ''
const { tenantId } = getConfig()

let appInstance: FastifyInstance
let adminDb: StoragePgDB

beforeAll(async () => {
  const serviceKeyUser = await getServiceKeyUser(tenantId)
  const pg = await getPostgresConnection({
    superUser: serviceKeyUser,
    user: serviceKeyUser,
    tenantId,
    host: 'localhost',
  })

  adminDb = new StoragePgDB(pg, {
    host: 'localhost',
    tenantId,
  })
})

beforeEach(() => {
  appInstance = app()
})

afterEach(async () => {
  await appInstance.close()
})

afterAll(() => {
  adminDb.destroyConnection()
})

async function createBucket(
  id: string,
  options: { file_size_limit?: number | null; allowed_mime_types?: string[] | null } = {}
) {
  const res = await appInstance.inject({
    method: 'POST',
    url: '/bucket',
    headers: { authorization: `Bearer ${serviceKey}` },
    payload: {
      id,
      name: id,
      public: false,
      file_size_limit: options.file_size_limit,
      allowed_mime_types: options.allowed_mime_types,
    },
  })
  expect(res.statusCode).toBe(200)
}

async function cleanupBucket(bucketId: string) {
  const rows = await adminDb.listObjects(bucketId, 'name', 100)
  if (rows.length > 0) {
    await adminDb.deleteObjects(
      bucketId,
      rows.map((r) => r.name),
      'name'
    )
  }
  await adminDb.deleteBucket(bucketId).catch(() => {})
}

function encodeTusMetadata(entries: Record<string, string>) {
  return Object.entries(entries)
    .map(([key, value]) => `${key} ${Buffer.from(value, 'utf8').toString('base64')}`)
    .join(',')
}

describe('signed upload URL size and content-type constraints', () => {
  test('validates x-upload-max-size and x-upload-content-type headers when signing', async () => {
    const bucketId = `sign-validate-${randomUUID()}`
    try {
      await createBucket(bucketId)

      const badSizeRes = await appInstance.inject({
        method: 'POST',
        url: `/object/upload/sign/${bucketId}/file.pdf`,
        headers: {
          authorization: `Bearer ${serviceKey}`,
          'x-upload-max-size': '-10',
        },
      })
      expect(badSizeRes.statusCode).toBe(400)
      expect(badSizeRes.json()).toMatchObject({ code: ErrorCode.InvalidParameter })

      const badMimeRes = await appInstance.inject({
        method: 'POST',
        url: `/object/upload/sign/${bucketId}/file.pdf`,
        headers: {
          authorization: `Bearer ${serviceKey}`,
          'x-upload-content-type': 'not-a-mime-type',
        },
      })
      expect(badMimeRes.statusCode).toBe(400)
      expect(badMimeRes.json()).toMatchObject({ code: ErrorCode.InvalidMimeType })
    } finally {
      await cleanupBucket(bucketId)
    }
  })

  test('enforces bound maxSize and contentType on standard signed uploads (binary and multipart)', async () => {
    const bucketId = `sign-std-${randomUUID()}`
    try {
      await createBucket(bucketId)

      const signRes = await appInstance.inject({
        method: 'POST',
        url: `/object/upload/sign/${bucketId}/report.pdf`,
        headers: {
          authorization: `Bearer ${serviceKey}`,
          'x-upload-max-size': '10',
          'x-upload-content-type': 'application/pdf',
        },
      })
      expect(signRes.statusCode).toBe(200)
      const { token } = signRes.json() as { token: string }

      // Oversized binary upload rejected
      const tooBigRes = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/report.pdf?token=${token}`,
        headers: { 'content-type': 'application/pdf' },
        payload: Buffer.alloc(11, 65),
      })
      expect(tooBigRes.statusCode).toBe(400)
      expect(tooBigRes.json()).toMatchObject({ code: ErrorCode.EntityTooLarge, statusCode: '413' })

      // Mismatched Content-Type rejected
      const wrongMimeRes = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/report.pdf?token=${token}`,
        headers: { 'content-type': 'text/plain' },
        payload: Buffer.from('hello'),
      })
      expect(wrongMimeRes.statusCode).toBe(400)
      expect(wrongMimeRes.json()).toMatchObject({
        code: ErrorCode.InvalidMimeType,
        statusCode: '415',
      })

      // Oversized multipart upload rejected
      const badForm = new FormData()
      badForm.append('file', Buffer.alloc(15, 66), {
        filename: 'report.pdf',
        contentType: 'application/pdf',
      })
      const badFormRes = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/report.pdf?token=${token}`,
        headers: badForm.getHeaders(),
        payload: badForm,
      })
      expect(badFormRes.statusCode).toBe(400)
      expect(badFormRes.json()).toMatchObject({ code: ErrorCode.EntityTooLarge, statusCode: '413' })

      // Matching size and content type succeeds
      const okRes = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/report.pdf?token=${token}`,
        headers: { 'content-type': 'application/pdf' },
        payload: Buffer.from('1234567890'),
      })
      expect(okRes.statusCode).toBe(200)
      expect(okRes.json()).toMatchObject({ Key: `${bucketId}/report.pdf` })
    } finally {
      await cleanupBucket(bucketId)
    }
  })

  test('intersects token constraints with stricter bucket file_size_limit and allowed_mime_types', async () => {
    const bucketId = `sign-intersect-${randomUUID()}`
    try {
      await createBucket(bucketId, {
        file_size_limit: 5,
        allowed_mime_types: ['image/png'],
      })

      const signRes = await appInstance.inject({
        method: 'POST',
        url: `/object/upload/sign/${bucketId}/avatar.png`,
        headers: {
          authorization: `Bearer ${serviceKey}`,
          'x-upload-max-size': '100',
          'x-upload-content-type': 'image/*',
        },
      })
      expect(signRes.statusCode).toBe(200)
      const { token } = signRes.json() as { token: string }

      // Cannot exceed bucket limit (5) even though token maxSize is 100
      const overBucketSize = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/avatar.png?token=${token}`,
        headers: { 'content-type': 'image/png' },
        payload: Buffer.from('123456'),
      })
      expect(overBucketSize.statusCode).toBe(400)
      expect(overBucketSize.json()).toMatchObject({
        code: ErrorCode.EntityTooLarge,
        statusCode: '413',
      })

      // Cannot upload image/jpeg even though token allows image/*
      const disallowedByBucketMime = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/avatar.png?token=${token}`,
        headers: { 'content-type': 'image/jpeg' },
        payload: Buffer.from('1234'),
      })
      expect(disallowedByBucketMime.statusCode).toBe(400)
      expect(disallowedByBucketMime.json()).toMatchObject({
        code: ErrorCode.InvalidMimeType,
        statusCode: '415',
      })

      const okRes = await appInstance.inject({
        method: 'PUT',
        url: `/object/upload/sign/${bucketId}/avatar.png?token=${token}`,
        headers: { 'content-type': 'image/png' },
        payload: Buffer.from('12345'),
      })
      expect(okRes.statusCode).toBe(200)
    } finally {
      await cleanupBucket(bucketId)
    }
  })

  test('enforces bound maxSize and contentType across TUS signed upload flow', async () => {
    const bucketId = `sign-tus-${randomUUID()}`
    const baseUrl = await appInstance.listen({ port: 0, host: '127.0.0.1' })
    try {
      await createBucket(bucketId)

      const signRes = await appInstance.inject({
        method: 'POST',
        url: `/object/upload/sign/${bucketId}/doc.pdf`,
        headers: {
          authorization: `Bearer ${serviceKey}`,
          'x-upload-max-size': '6',
          'x-upload-content-type': 'application/pdf',
        },
      })
      expect(signRes.statusCode).toBe(200)
      const { token } = signRes.json() as { token: string }

      // Oversized TUS creation rejected before starting upload
      const oversizedCreate = await fetch(`${baseUrl}/upload/resumable/sign`, {
        method: 'POST',
        headers: {
          'tus-resumable': '1.0.0',
          'upload-length': '20',
          'upload-metadata': encodeTusMetadata({
            bucketName: bucketId,
            objectName: 'doc.pdf',
            contentType: 'application/pdf',
          }),
          'x-signature': token,
        },
      })
      expect(oversizedCreate.status).toBe(413)

      // Mismatched contentType rejected on TUS creation
      const badMimeCreate = await fetch(`${baseUrl}/upload/resumable/sign`, {
        method: 'POST',
        headers: {
          'tus-resumable': '1.0.0',
          'upload-length': '6',
          'upload-metadata': encodeTusMetadata({
            bucketName: bucketId,
            objectName: 'doc.pdf',
            contentType: 'text/plain',
          }),
          'x-signature': token,
        },
      })
      expect(badMimeCreate.status).toBe(415)

      // Valid TUS creation + PATCH completion within bounds succeeds
      const okCreate = await fetch(`${baseUrl}/upload/resumable/sign`, {
        method: 'POST',
        headers: {
          'tus-resumable': '1.0.0',
          'upload-length': '6',
          'upload-metadata': encodeTusMetadata({
            bucketName: bucketId,
            objectName: 'doc.pdf',
            contentType: 'application/pdf',
          }),
          'x-signature': token,
        },
      })
      expect(okCreate.status).toBe(201)
      const locationHeader = okCreate.headers.get('location')
      expect(locationHeader).toBeTruthy()
      const patchUrl = locationHeader!.startsWith('http')
        ? locationHeader!
        : `${baseUrl}${locationHeader}`

      const patchRes = await fetch(patchUrl, {
        method: 'PATCH',
        headers: {
          'tus-resumable': '1.0.0',
          'upload-offset': '0',
          'content-type': 'application/offset+octet-stream',
          'x-signature': token,
        },
        body: Buffer.from('%PDF-1'),
      })
      expect(patchRes.status).toBe(204)
      expect(patchRes.headers.get('tus-complete')).toBe('1')
    } finally {
      await cleanupBucket(bucketId)
    }
  })
})
