import { createServer, IncomingMessage, ServerResponse } from 'node:http'
import { type AddressInfo, Socket } from 'node:net'
import { ERRORS, ErrorCode, StorageBackendError } from '@internal/errors'
import { S3Client, S3ServiceError } from '@platformatic/fast-s3'
import { DBError } from '@storage/database/errors'
import type { FastifyReply, FastifyRequest } from 'fastify'
import { DatabaseError } from 'pg'
import { vi } from 'vitest'
import { formatS3ErrorResponse, s3ErrorHandler } from './error-handler'

describe('formatS3ErrorResponse resource normalization', () => {
  it('includes the current server time for clock skew errors', () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2026-10-09T12:00:00Z'))
    try {
      expect(
        formatS3ErrorResponse(ERRORS.RequestTimeTooSkewed(), { url: '/s3/public/object' })
      ).toEqual({
        Error: {
          Resource: 'public/object',
          Code: 'RequestTimeTooSkewed',
          Message: "The difference between the request time and the server's time is too large.",
          ServerTime: '2026-10-09T12:00:00.000Z',
        },
      })
    } finally {
      vi.useRealTimers()
    }
  })

  it.each([
    ['strips the S3 route prefix', '/s3/public/object', 'public/object'],
    ['drops the query string', '/s3/public/object?uploads', 'public/object'],
    ['preserves nested s3 segments', '/s3/bucket/s3/key', 'bucket/s3/key'],
    ['normalizes a trailing slash', '/s3/public/object/', 'public/object'],
    ['returns an empty resource for the root path', '/s3', ''],
    ['returns an empty resource for the slash root path', '/s3/', ''],
    ['returns an empty resource for an empty URL', '', ''],
  ])('%s', (_case, url, expected) => {
    expect(
      formatS3ErrorResponse({ code: 'TestError', message: 'test error' }, { url }).Error.Resource
    ).toBe(expected)
  })
})

describe('s3ErrorHandler', () => {
  it.each([
    [
      'the upstream XML code',
      412,
      '<Error><Code>PreconditionFailed</Code><Message>ETag changed</Message></Error>',
      'PreconditionFailed',
      'ETag changed',
      {},
    ],
    ['S3Error when the upstream response has no XML code', 403, '', 'S3Error', 'Forbidden', {}],
    [
      'the upstream clock skew code with Storage server time',
      403,
      '<Error><Code>RequestTimeTooSkewed</Code><Message>Clock differs</Message></Error>',
      'RequestTimeTooSkewed',
      'Clock differs',
      { ServerTime: expect.any(String) },
    ],
  ])('reports %s for an S3 SDK error', async (_name, statusCode, body, Code, Message, details) => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)

    try {
      s3ErrorHandler(await createS3ServiceError(statusCode, body), request, reply)

      expect(reply.status).toHaveBeenCalledWith(statusCode)
      expect(reply.send).toHaveBeenCalledWith({
        Error: { Resource: 'public/object', Code, Message, ...details },
      })
    } finally {
      request.raw.destroy()
    }
  })

  it.each([
    [
      'the backend XML code',
      400,
      '<Error><Code>KeyTooLongError</Code><Message>Your key is too long</Message></Error>',
      'KeyTooLongError',
      'KeyTooLongError',
    ],
    [
      'the backend XML code when its tag has whitespace',
      412,
      '<Error><Code >PreconditionFailed</Code ><Message>ETag changed</Message></Error>',
      'PreconditionFailed',
      'PreconditionFailed',
    ],
    [
      'the backend XML code when its tag has attributes',
      412,
      '<Error><Code xml:space="preserve">PreconditionFailed</Code><Message>ETag changed</Message></Error>',
      'PreconditionFailed',
      'PreconditionFailed',
    ],
    [
      'S3Error when the backend response only has a tag starting with Code',
      403,
      '<Error><CodeName>AccessDenied</CodeName></Error>',
      'S3Error',
      'Forbidden',
    ],
    ['S3Error when the backend response has no XML code', 403, '', 'S3Error', 'Forbidden'],
  ])('reports %s for a wrapped backend error', async (_name, statusCode, body, Code, Message) => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)
    const error = StorageBackendError.fromError(await createS3ServiceError(statusCode, body))

    try {
      s3ErrorHandler(error, request, reply)

      expect(reply.status).toHaveBeenCalledWith(statusCode)
      expect(reply.send).toHaveBeenCalledWith({
        Error: { Resource: 'public/object', Code, Message },
      })
    } finally {
      request.raw.destroy()
    }
  })

  it('keeps a code the backend adapter assigned to a wrapped error', async () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)
    const error = StorageBackendError.fromError(
      await createS3ServiceError(
        412,
        '<Error><Code>ConditionalRequestConflict</Code><Message>ETag changed</Message></Error>'
      )
    )
    error.code = ErrorCode.PreconditionFailed

    try {
      s3ErrorHandler(error, request, reply)

      expect(reply.status).toHaveBeenCalledWith(412)
      expect(reply.send).toHaveBeenCalledWith({
        Error: {
          Resource: 'public/object',
          Code: ErrorCode.PreconditionFailed,
          Message: 'ConditionalRequestConflict',
        },
      })
    } finally {
      request.raw.destroy()
    }
  })

  it('answers a missing content length with 411', () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)

    try {
      s3ErrorHandler(ERRORS.MissingContentLength(), request, reply)

      expect(reply.status).toHaveBeenCalledWith(411)
      expect(reply.send).toHaveBeenCalledWith({
        Error: {
          Resource: 'public/object',
          Code: ErrorCode.MissingContentLength,
          Message: 'You must provide the Content-Length HTTP header.',
        },
      })
    } finally {
      request.raw.destroy()
    }
  })

  it('records the error before clearing staged headers', () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)
    vi.spyOn(reply.raw, 'removeHeader').mockImplementation(() => {
      throw new Error('headers sent')
    })
    const error = ERRORS.InvalidRequest('rejected')

    try {
      expect(() => s3ErrorHandler(error, request, reply)).toThrow('headers sent')
      expect(request.executionError).toBe(error)
    } finally {
      request.raw.destroy()
    }
  })

  it('retains explicit-close errors for the response hook', () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)
    const error = ERRORS.InvalidRequest('rejected').withConnectionClose()

    try {
      s3ErrorHandler(error, request, reply)
      expect(request.executionError).toBe(error)
      expect(reply.status).toHaveBeenCalledWith(400)
    } finally {
      request.raw.destroy()
    }
  })

  it('maps wrapped database slowdown errors to 429', () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)

    s3ErrorHandler(
      DBError.fromDBError(createPgError('08P01', 'no more connections allowed (max_client_conn)')),
      request,
      reply
    )

    expect(reply.status).toHaveBeenCalledWith(429)
    expect(reply.send).toHaveBeenCalledWith({
      Error: {
        Resource: 'public/object',
        Code: ErrorCode.SlowDown,
        Message: 'Too many connections issued to the database',
      },
    })
  })

  it('keeps wrapped non-slowdown connection errors as database errors', () => {
    const request = createRequest('/s3/public/object')
    const reply = createReply(request)

    s3ErrorHandler(
      DBError.fromDBError(createPgError('08P01', 'received invalid response: 58')),
      request,
      reply
    )

    expect(reply.status).toHaveBeenCalledWith(500)
    expect(reply.send).toHaveBeenCalledWith({
      Error: {
        Resource: 'public/object',
        Code: ErrorCode.DatabaseError,
        Message: 'database error, code: 08P01',
      },
    })
  })
})

async function createS3ServiceError(statusCode: number, body: string) {
  const server = createServer((_req, res) => {
    res.writeHead(statusCode, { 'content-type': 'application/xml' })
    res.end(body)
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const client = new S3Client({
    region: 'us-east-1',
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    forcePathStyle: true,
    maxAttempts: 1,
    credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
  })

  try {
    const error = await client
      .getObject({ Bucket: 'public', Key: 'object', IfMatch: '"stale"' })
      .catch((error: unknown) => error)
    expect(error).toBeInstanceOf(S3ServiceError)
    return error as S3ServiceError
  } finally {
    await client.destroy()
    await new Promise<void>((resolve) => server.close(() => resolve()))
  }
}

function createPgError(code: string, message: string): DatabaseError {
  const error = new DatabaseError(message, message.length, 'error')
  error.code = code
  return error
}

function createRequest(url: string): FastifyRequest {
  return { url, raw: new IncomingMessage(new Socket()) } as FastifyRequest
}

function createReply(request: FastifyRequest): FastifyReply {
  const reply = {
    raw: new ServerResponse(request.raw),
    removeHeader: vi.fn(),
    getHeader: vi.fn(),
    getHeaders: () => reply.raw.getHeaders(),
    header: vi.fn(),
    status: vi.fn(),
    send: vi.fn(),
  }
  reply.status.mockReturnValue(reply)
  reply.send.mockReturnValue(reply)
  return reply as unknown as FastifyReply
}
