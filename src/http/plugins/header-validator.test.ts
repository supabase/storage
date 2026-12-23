import fs from 'node:fs'
import fsp from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { Readable } from 'node:stream'
import { StorageBackendError } from '@internal/errors'
import Fastify, { FastifyInstance } from 'fastify'
import { Response as UndiciResponse } from 'undici'
import { setErrorHandler } from '../error-handler'
import { closeConnectionOnError } from './close-connection'
import { headerValidator } from './header-validator'

describe('header-validator plugin', () => {
  let app: FastifyInstance

  beforeEach(async () => {
    app = Fastify()
    await app.register(closeConnectionOnError)
    await app.register(headerValidator())
    setErrorHandler(app)
  })

  afterEach(async () => {
    await app.close()
  })

  it('should reject response with newline in header value', async () => {
    app.get('/test', async (_request, reply) => {
      reply.header('x-test', 'value\nwith\nnewlines')
      return { ok: true }
    })

    const response = await app.inject({ method: 'GET', url: '/test' })

    expect(response.statusCode).toBe(400)
    const body = response.json()
    expect(body.message).toContain('Invalid character in response header')
    expect(body.message).toContain('x-test')
  })

  it('should allow normal ASCII header values', async () => {
    app.get('/test', async (_request, reply) => {
      reply.header('x-transformations', 'width:100,height:200,resize:cover')
      return { ok: true }
    })

    const response = await app.inject({ method: 'GET', url: '/test' })

    expect(response.statusCode).toBe(200)
    expect(response.headers['x-transformations']).toBe('width:100,height:200,resize:cover')
  })

  it('should reject response with newline in array header value', async () => {
    app.get('/test', async (_request, reply) => {
      reply.header('x-test', ['blah', 'stuff', 'value\nwith\nnewlines', 'other'])
      return { ok: true }
    })

    const response = await app.inject({ method: 'GET', url: '/test' })

    expect(response.statusCode).toBe(400)
    const body = response.json()
    expect(body.message).toContain('Invalid character in response header')
    expect(body.message).toContain('x-test')
  })

  it('should allow normal ASCII array header values', async () => {
    app.get('/test', async (_request, reply) => {
      reply.header('x-transformations', ['width:100,height:200,resize:cover', 'blah', 'blah'])
      return { ok: true }
    })

    const response = await app.inject({ method: 'GET', url: '/test' })

    expect(response.statusCode).toBe(200)
    expect(response.headers['x-transformations']).toEqual([
      'width:100,height:200,resize:cover',
      'blah',
      'blah',
    ])
  })

  it('should close the connection when a renderable error requests it', async () => {
    app.get('/test-close-connection', async () => {
      throw StorageBackendError.fromError(new Error('socket hang up')).withConnectionClose()
    })

    const response = await app.inject({ method: 'GET', url: '/test-close-connection' })

    expect(response.statusCode).toBe(500)
    expect(response.headers.connection).toBe('close')
  })

  async function rejectPayload(
    headerName: string,
    headerValue: string | string[],
    payload: unknown
  ) {
    app.get('/reject', async (_request, reply) => {
      reply.header(headerName, headerValue)
      return reply.send(payload)
    })

    return app.inject({ method: 'GET', url: '/reject' })
  }

  it.each([
    {
      label: 'array header',
      headerName: 'x-test',
      headerValue: ['valid', 'bad\nvalue'],
      createStream: () => new Readable({ read() {} }),
    },
    {
      label: 'destroy error',
      headerName: 'cache-control',
      headerValue: 'max-age=3600€',
      createStream: () =>
        new Readable({
          read() {},
          destroy(_err, callback) {
            callback(new Error('destroy failure'))
          },
        }),
    },
  ])(
    'should destroy a Node Readable payload on invalid header ($label)',
    async ({ headerName, headerValue, createStream }) => {
      const stream = createStream()
      const response = await rejectPayload(headerName, headerValue, stream)

      expect(response.statusCode).toBe(400)
      expect(response.json().message).toContain('Invalid character in response header')
      expect(stream.destroyed).toBe(true)
    }
  )

  it('should close an fs.ReadStream file descriptor when rejecting an invalid header', async () => {
    const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'header-validator-'))
    const file = path.join(dir, 'asset.txt')
    await fsp.writeFile(file, 'payload')

    const fileStream = fs.createReadStream(file)
    const opened = Promise.withResolvers<void>()
    const closed = Promise.withResolvers<void>()
    fileStream.once('open', () => opened.resolve())
    fileStream.once('close', () => closed.resolve())

    try {
      await opened.promise
      const response = await rejectPayload('cache-control', 'max-age=3600€', fileStream)

      expect(response.statusCode).toBe(400)
      expect(fileStream.destroyed).toBe(true)
      await closed.promise
    } finally {
      fileStream.destroy()
      await fsp.rm(dir, { recursive: true, force: true })
    }
  })

  it.each([
    ['ReadableStream', (stream: ReadableStream) => stream],
    ['Response', (stream: ReadableStream) => new Response(stream)],
    ['undici Response', (stream: ReadableStream) => new UndiciResponse(stream)],
  ])('should cancel a %s on invalid headers', async (_label, wrap) => {
    const onCancel = vi.fn()
    const response = await rejectPayload(
      'x-test',
      'bad\nvalue',
      wrap(new ReadableStream({ cancel: onCancel }))
    )

    expect(response.statusCode).toBe(400)
    expect(onCancel).toHaveBeenCalledTimes(1)
  })

  it('should handle a locked Web ReadableStream without unhandled rejection', async () => {
    const stream = new ReadableStream({})
    const cancelSpy = vi.spyOn(stream, 'cancel')
    const reader = stream.getReader()

    try {
      const response = await rejectPayload('x-test', 'bad\nvalue', stream)

      expect(response.statusCode).toBe(400)
      expect(cancelSpy).toHaveBeenCalledTimes(1)
    } finally {
      reader.releaseLock()
      await stream.cancel()
    }
  })
})
