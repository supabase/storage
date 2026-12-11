import { Writable } from 'node:stream'
import { vi } from 'vitest'

const mockedLoggerModules = ['pino', '../../config'] as const

function setupLoggerMocks(configOverrides: Record<string, unknown> = {}) {
  const loggerStub = {
    child: vi.fn(),
    debug: vi.fn(),
    error: vi.fn(),
    fatal: vi.fn(),
    flush: vi.fn(),
    info: vi.fn(),
    level: 'info',
    silent: vi.fn(),
    trace: vi.fn(),
    warn: vi.fn(),
  }
  loggerStub.child.mockReturnValue(loggerStub)

  const pinoMock = Object.assign(
    vi.fn(() => loggerStub),
    {
      stdTimeFunctions: {
        epochTime: vi.fn(),
        isoTime: vi.fn(),
      },
    }
  )

  vi.doMock('pino', () => ({
    default: pinoMock,
    Logger: class Logger {},
  }))
  vi.doMock('../../config', () => ({
    getConfig: vi.fn(() => ({
      logLevel: 'info',
      logflareApiKey: undefined,
      logflareBatchSize: 1,
      logflareEnabled: false,
      logflareSourceToken: undefined,
      region: 'local',
      ...configOverrides,
    })),
  }))

  return { pinoMock }
}

describe('logger serializers', () => {
  function createHostMaskRequest(
    host = 'storage-api-canary-lb-us-west-2-ext.storage.supabase.com',
    hostname = host
  ) {
    return {
      id: 'trace-1',
      method: 'GET',
      url: '/object/public/bucket/file.png',
      headers: {
        host,
        'x-forwarded-host': 'my-canary-project.supabase.co',
      },
      hostname,
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 1234 },
    }
  }

  async function createRequestUrlRedactor() {
    setupLoggerMocks()
    const { serializeRequestLog } = await import('./logger')

    return (url: string, query?: unknown) =>
      serializeRequestLog({
        id: 'trace-1',
        method: 'GET',
        url,
        ...(query === undefined ? {} : { query }),
        headers: {},
        hostname: 'storage.test',
        ip: '127.0.0.1',
        protocol: 'https',
        socket: { remotePort: 1234 },
      } as never).url
  }

  afterEach(() => {
    for (const moduleId of mockedLoggerModules) {
      vi.doUnmock(moduleId)
    }

    vi.resetModules()
  })

  test('serializeRequestLog redacts sensitive query params and whitelists headers', async () => {
    setupLoggerMocks()
    const { serializeRequestLog } = await import('./logger')

    const request = {
      id: 'trace-1',
      method: 'GET',
      url: '/object?token=hidden-query&keep=visible',
      headers: {
        authorization: 'Bearer hidden-auth',
        'x-client-info': 'storage-js',
      },
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 1234 },
    } as never

    expect(serializeRequestLog(request)).toEqual({
      region: 'local',
      traceId: 'trace-1',
      method: 'GET',
      url: '/object?token=redacted&keep=visible',
      headers: { x_client_info: 'storage-js' },
      hostname: 'storage.test',
      remoteAddress: '127.0.0.1',
      remotePort: 1234,
    })
  })

  test('serializeRequestLog masks host header and hostname when configured without mutating request or x-forwarded-host', async () => {
    setupLoggerMocks({
      logHostMaskPattern: '-canary-',
      logHostMaskReplacement: '-2-',
    })
    const { serializeRequestLog } = await import('./logger')

    const request = createHostMaskRequest()

    expect(serializeRequestLog(request as never)).toEqual({
      region: 'local',
      traceId: 'trace-1',
      method: 'GET',
      url: '/object/public/bucket/file.png',
      headers: {
        host: 'storage-api-2-lb-us-west-2-ext.storage.supabase.com',
        x_forwarded_host: 'my-canary-project.supabase.co',
      },
      hostname: 'storage-api-2-lb-us-west-2-ext.storage.supabase.com',
      remoteAddress: '127.0.0.1',
      remotePort: 1234,
    })

    expect(request.headers.host).toBe('storage-api-canary-lb-us-west-2-ext.storage.supabase.com')
    expect(request.hostname).toBe('storage-api-canary-lb-us-west-2-ext.storage.supabase.com')
  })

  test('serializeRequestLog strips host mask pattern when replacement is omitted', async () => {
    setupLoggerMocks({
      logHostMaskPattern: '-canary',
    })
    const { serializeRequestLog } = await import('./logger')

    expect(serializeRequestLog(createHostMaskRequest() as never)).toMatchObject({
      headers: {
        host: 'storage-api-lb-us-west-2-ext.storage.supabase.com',
      },
      hostname: 'storage-api-lb-us-west-2-ext.storage.supabase.com',
    })
  })

  test('serializeRequestLog leaves host and hostname unchanged when mask pattern is empty', async () => {
    setupLoggerMocks({
      logHostMaskPattern: '',
      logHostMaskReplacement: '-2-',
    })
    const { serializeRequestLog } = await import('./logger')

    expect(serializeRequestLog(createHostMaskRequest() as never)).toMatchObject({
      headers: {
        host: 'storage-api-canary-lb-us-west-2-ext.storage.supabase.com',
      },
      hostname: 'storage-api-canary-lb-us-west-2-ext.storage.supabase.com',
    })
  })

  test('serializeRequestLog masks host case-insensitively, escapes regex metacharacters, and updates cache across hosts', async () => {
    setupLoggerMocks({
      logHostMaskPattern: '.canary.',
      logHostMaskReplacement: '.2.',
    })
    const { serializeRequestLog } = await import('./logger')

    expect(
      serializeRequestLog(
        createHostMaskRequest(
          'storage.CANARY.lb.supabase.com:443',
          'storage.Canary.lb.supabase.com'
        ) as never
      )
    ).toMatchObject({
      headers: { host: 'storage.2.lb.supabase.com:443' },
      hostname: 'storage.2.lb.supabase.com',
    })

    // Literal `.` must not act as a regex wildcard
    expect(
      serializeRequestLog(createHostMaskRequest('storageXcanaryYlb.supabase.com') as never)
    ).toMatchObject({
      headers: { host: 'storageXcanaryYlb.supabase.com' },
      hostname: 'storageXcanaryYlb.supabase.com',
    })

    // Cache updates cleanly when switching back to a matching host
    expect(
      serializeRequestLog(createHostMaskRequest('storage.canary.lb.supabase.com') as never)
    ).toMatchObject({
      headers: { host: 'storage.2.lb.supabase.com' },
      hostname: 'storage.2.lb.supabase.com',
    })
  })

  test('serializeRequestLog treats $ sequences in logHostMaskReplacement literally', async () => {
    setupLoggerMocks({
      logHostMaskPattern: '-canary-',
      logHostMaskReplacement: '-$&-$$-$1-',
    })
    const { serializeRequestLog } = await import('./logger')

    expect(serializeRequestLog(createHostMaskRequest() as never)).toMatchObject({
      headers: {
        host: 'storage-api-$&-$$-$1-lb-us-west-2-ext.storage.supabase.com',
      },
      hostname: 'storage-api-$&-$$-$1-lb-us-west-2-ext.storage.supabase.com',
    })
  })

  test('redactLogUrl redacts sensitive keys from the parsed query', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?token=secret&keep=1', { token: 'secret', keep: '1' })).toBe(
      '/o?token=redacted&keep=1'
    )
  })

  test('redactLogUrl redacts encoded sensitive keys from the parsed query', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?to%6Ben=leaked-jwt', { token: 'leaked-jwt' })).toBe('/o?token=redacted')
  })

  test('redactLogUrl leaves URLs untouched when the parsed query has no sensitive keys', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?tokenizer=foo', { tokenizer: 'foo' })).toBe('/o?tokenizer=foo')
    expect(redact('/o?keep=visible', { keep: 'visible' })).toBe('/o?keep=visible')
  })

  test('redactLogUrl redacts exact sensitive keys when no parsed query is available', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?a=1&X-Amz-Signature=sig&b=2')).toBe('/o?a=1&X-Amz-Signature=redacted&b=2')
  })

  test('redactLogUrl redacts encoded sensitive keys when no parsed query is available', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?X-Amz-%53ignature=leaked-sig')).toBe('/o?X-Amz-Signature=redacted')
  })

  test('redactLogUrl does not redact sensitive key prefixes or suffixes', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/o?tokenizer=foo')).toBe('/o?tokenizer=foo')
    expect(redact('/o?notX-Amz-Signature=foo')).toBe('/o?notX-Amz-Signature=foo')
  })

  test('redactLogUrl does not treat path ampersands as query separators', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('/object/sign/bucket/a&b.txt?token=leaked-jwt')).toBe(
      '/object/sign/bucket/a&b.txt?token=redacted'
    )
  })

  test('redactLogUrl strips url fragments', async () => {
    const redact = await createRequestUrlRedactor()

    expect(redact('https://app.test/callback#access_token=secret')).toBe(
      'https://app.test/callback'
    )
    expect(redact('https://app.test/app#/reset?token=secret')).toBe('https://app.test/app')
    expect(redact('https://app.test/view?keep=visible#access_token=secret')).toBe(
      'https://app.test/view?keep=visible'
    )
    expect(redact('https://app.test/view?token=secret&keep=visible#section')).toBe(
      'https://app.test/view?token=redacted&keep=visible'
    )
    expect(redact('https://app.test/view?keep=visible&token=secret#section')).toBe(
      'https://app.test/view?keep=visible&token=redacted'
    )
    expect(
      redact('/o?token=secret&keep=visible#access_token=secret', {
        token: 'secret',
        keep: 'visible#access_token=secret',
      })
    ).toBe('/o?token=redacted&keep=visible')
  })

  test('serializeRequestLog redacts sensitive query params in referer header without mutating request', async () => {
    setupLoggerMocks()
    const { serializeRequestLog } = await import('./logger')

    const signedReferer =
      'https://project.supabase.co/storage/v1/object/sign/bucket/file.pdf?token=leaked-jwt&X-Amz-Credential=cred&X-Amz-Signature=sig&X-Amz-Security-Token=sess&keep=visible#page=2'
    const request = {
      id: 'trace-1',
      method: 'GET',
      url: '/object/public/bucket/file.png',
      headers: {
        referer: signedReferer,
      },
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 1234 },
    }

    expect(serializeRequestLog(request as never).headers.referer).toBe(
      'https://project.supabase.co/storage/v1/object/sign/bucket/file.pdf?token=redacted&X-Amz-Credential=redacted&X-Amz-Signature=redacted&X-Amz-Security-Token=redacted&keep=visible'
    )
    expect(request.headers.referer).toBe(signedReferer)

    expect(
      serializeRequestLog({
        ...request,
        headers: {
          referer: 'https://app.test/view?to%6Ben=leaked-jwt&X-Amz-%53ignature=leaked-sig',
        },
      } as never).headers.referer
    ).toBe('https://app.test/view?token=redacted&X-Amz-Signature=redacted')

    expect(
      serializeRequestLog({
        ...request,
        headers: {
          referer: 'https://app.test/view?token=first&token=second&keep=1',
        },
      } as never).headers.referer
    ).toBe('https://app.test/view?token=redacted&keep=1')
  })

  test('serializeRequestLog leaves referer header untouched when it has no sensitive query params', async () => {
    setupLoggerMocks()
    const { serializeRequestLog } = await import('./logger')

    const baseRequest = {
      id: 'trace-1',
      method: 'GET',
      url: '/object/public/bucket/file.png',
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 1234 },
    }

    expect(
      serializeRequestLog({
        ...baseRequest,
        headers: { referer: 'https://app.test/dashboard' },
      } as never).headers.referer
    ).toBe('https://app.test/dashboard')

    expect(
      serializeRequestLog({
        ...baseRequest,
        headers: { referer: 'https://app.test/dashboard?tokenizer=foo&keep=visible' },
      } as never).headers.referer
    ).toBe('https://app.test/dashboard?tokenizer=foo&keep=visible')
  })

  test('serializeReplyLog whitelists reply headers and tolerates undefined replies', async () => {
    setupLoggerMocks()
    const { serializeReplyLog } = await import('./logger')

    expect(serializeReplyLog(undefined)).toBeUndefined()

    const getHeaders = vi.fn(() => ({ etag: 'fresh-etag', 'x-secret-response': 'hidden' }))
    expect(serializeReplyLog({ statusCode: 200, getHeaders } as never)).toEqual({
      statusCode: 200,
      headers: { etag: 'fresh-etag' },
    })
    expect(getHeaders).toHaveBeenCalledTimes(1)
  })

  test('base req/res serializers pass through safe logs and sanitize raw fastify values', async () => {
    const { pinoMock } = setupLoggerMocks()
    const { serializeReplyLog, serializeRequestLog } = await import('./logger')

    const pinoCalls = pinoMock.mock.calls as unknown as Array<
      [
        {
          serializers: {
            req: (request: unknown) => unknown
            res: (reply: unknown) => unknown
          }
          timestamp: () => string
        },
      ]
    >
    const pinoCall = pinoCalls.at(0)
    expect(pinoCall).toBeDefined()
    expect(pinoCall![0].timestamp).toBe(pinoMock.stdTimeFunctions.epochTime)
    const serializers = pinoCall![0].serializers
    const serializedRequest = serializeRequestLog({
      id: 'trace-1',
      method: 'GET',
      url: '/object?token=redacted',
      headers: { 'x-client-info': 'storage-js' },
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 1234 },
    } as never)
    const serializedReply = serializeReplyLog({
      statusCode: 200,
      getHeaders: vi.fn(() => ({ etag: 'fresh-etag' })),
    } as never)!

    expect(serializers.req(serializedRequest)).toBe(serializedRequest)
    expect(serializers.res(serializedReply)).toBe(serializedReply)

    const clonedRequest = {
      ...serializedRequest,
      url: '/object?token=hidden-query&keep=visible',
      headers: {
        ...serializedRequest.headers,
        authorization: 'Bearer hidden-auth',
      },
      rawHeaders: ['authorization: hidden-auth'],
    }
    const clonedReply = {
      ...serializedReply,
      headers: {
        ...serializedReply.headers,
        set_cookie: 'hidden-cookie',
      },
      secretHeaders: ['set-cookie'],
    }

    expect(serializers.req(clonedRequest)).toBeUndefined()
    expect(serializers.res(clonedReply)).toEqual({
      statusCode: 200,
      headers: {},
    })

    const rawRequest = {
      id: 'trace-raw',
      traceId: 'spoofed-trace-id',
      method: 'GET',
      url: '/object?token=hidden-query&keep=visible',
      headers: {
        authorization: 'Bearer hidden-auth',
        cookie: 'hidden-cookie',
        referer: 'https://app.test/view?token=hidden-referer&keep=visible',
        'x-client-info': 'storage-js',
      },
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: 4321 },
      circular: undefined as unknown,
    }
    rawRequest.circular = rawRequest

    const rawReply = {
      statusCode: 201,
      getHeaders: vi.fn(() => ({
        etag: 'fresh-etag',
        'set-cookie': 'hidden-cookie',
      })),
    }
    const partialReply = {
      statusCode: 202,
      headers: { etag: 'hidden-etag' },
      secretHeaders: ['set-cookie'],
    }

    expect(serializers.req(rawRequest)).toEqual({
      region: 'local',
      traceId: 'trace-raw',
      method: 'GET',
      url: '/object?token=redacted&keep=visible',
      headers: {
        referer: 'https://app.test/view?token=redacted&keep=visible',
        x_client_info: 'storage-js',
      },
      hostname: 'storage.test',
      remoteAddress: '127.0.0.1',
      remotePort: 4321,
    })
    expect(serializers.res(rawReply)).toEqual({
      statusCode: 201,
      headers: { etag: 'fresh-etag' },
    })
    expect(rawReply.getHeaders).toHaveBeenCalledTimes(1)
    expect(serializers.res(partialReply)).toEqual({
      statusCode: 202,
      headers: {},
    })

    const serializedRawValues = JSON.stringify({
      clonedRes: serializers.res(clonedReply),
      req: serializers.req(rawRequest),
      res: serializers.res(rawReply),
      partialRes: serializers.res(partialReply),
    })
    expect(serializedRawValues).not.toContain('hidden-query')
    expect(serializedRawValues).not.toContain('hidden-auth')
    expect(serializedRawValues).not.toContain('hidden-cookie')
    expect(serializedRawValues).not.toContain('hidden-referer')
  })

  test('base logger serializes req/res payloads on child loggers without leaking secrets', async () => {
    const lines: string[] = []
    const stream = new Writable({
      write(chunk, _encoding, callback) {
        lines.push(chunk.toString())
        callback()
      },
    })

    vi.doMock('pino', async () => {
      type PinoFactory = typeof import('pino')
      const actual = await vi.importActual<{ default: PinoFactory } & Record<string, unknown>>(
        'pino'
      )
      const actualPino = actual.default
      const pinoMock = Object.assign(
        vi.fn((options: unknown) =>
          actualPino(
            {
              ...((options ?? {}) as Record<string, unknown>),
              base: null,
              timestamp: false,
              transport: undefined,
            } as never,
            stream as never
          )
        ),
        actualPino,
        {
          stdTimeFunctions: actualPino.stdTimeFunctions,
        }
      )

      return {
        ...actual,
        default: pinoMock,
      }
    })
    vi.doMock('../../config', () => ({
      getConfig: vi.fn(() => ({
        logLevel: 'info',
        logflareApiKey: undefined,
        logflareBatchSize: 1,
        logflareEnabled: false,
        logflareSourceToken: undefined,
        region: 'local',
        version: 'test-version',
      })),
    }))

    const { logger, serializeReplyLog, serializeRequestLog } = await import('./logger')
    const req = serializeRequestLog({
      id: 'trace-1',
      method: 'GET',
      url: '/object?token=hidden-query&keep=visible',
      query: { token: 'hidden-query', keep: 'visible' },
      headers: {
        authorization: 'Bearer hidden-auth',
        referer: 'https://app.test/view?token=hidden-referer&keep=visible',
        'x-client-info': 'storage-js',
      },
      hostname: 'storage.test',
      ip: '127.0.0.1',
      protocol: 'https',
      socket: { remotePort: undefined },
    } as never)
    const res = serializeReplyLog({
      statusCode: 200,
      getHeaders: vi.fn(() => ({
        etag: 'fresh-etag',
        'set-cookie': 'hidden-cookie',
      })),
    } as never)!

    logger.info({ req, res }, 'request log smoke')

    expect(lines).toHaveLength(1)
    expect(lines[0]).not.toContain('remotePort')
    const log = JSON.parse(lines[0])
    expect(log.req).toEqual({
      region: 'local',
      traceId: 'trace-1',
      method: 'GET',
      url: '/object?token=redacted&keep=visible',
      headers: {
        referer: 'https://app.test/view?token=redacted&keep=visible',
        x_client_info: 'storage-js',
      },
      hostname: 'storage.test',
      remoteAddress: '127.0.0.1',
    })
    expect(log.res).toEqual({
      statusCode: 200,
      headers: { etag: 'fresh-etag' },
    })

    const serializedLog = JSON.stringify(log)
    expect(serializedLog).not.toContain('hidden-query')
    expect(serializedLog).not.toContain('hidden-auth')
    expect(serializedLog).not.toContain('hidden-cookie')
    expect(serializedLog).not.toContain('hidden-referer')
  })

  test('buildTransport wires logflare hooks when logflare is enabled', async () => {
    setupLoggerMocks({
      logLevel: 'debug',
      logflareApiKey: 'api-key',
      logflareBatchSize: 25,
      logflareEnabled: true,
      logflareSourceToken: 'source-token',
    })
    const { buildTransport } = await import('./logger')
    interface LogflareTransportOptions {
      apiKey: string
      sourceToken: string
      batchSize: number
      onPreparePayload: { module: string; method: string }
      onError: { module: string; method: string }
    }
    const transport = buildTransport() as {
      targets: Array<{
        level: string
        target: string
        options: LogflareTransportOptions
      }>
    }

    const logflareTarget = transport.targets.find((target) => target.target === 'pino-logflare')

    expect(logflareTarget).toMatchObject({
      level: 'debug',
      target: 'pino-logflare',
      options: {
        apiKey: 'api-key',
        sourceToken: 'source-token',
        batchSize: 25,
        onPreparePayload: {
          method: 'onPreparePayload',
        },
        onError: {
          method: 'onError',
        },
      },
    })
    expect(logflareTarget?.options.onPreparePayload.module).toMatch(/logflare$/)
    expect(logflareTarget?.options.onPreparePayload.module).toBe(
      logflareTarget?.options.onError.module
    )
  })
})

describe('logSchema.request level', () => {
  afterEach(() => {
    for (const moduleId of mockedLoggerModules) {
      vi.doUnmock(moduleId)
    }

    vi.resetModules()
  })

  test('logs only our NotImplemented 501 at warn', async () => {
    setupLoggerMocks()
    const { logSchema } = await import('./logger')
    const { ERRORS } = await import('@internal/errors')
    const logger = { info: vi.fn(), warn: vi.fn(), error: vi.fn() }
    const ours = ERRORS.NotImplemented('tagging')
    const other = { code: 'NotImplemented' }

    for (const error of [ours, other]) {
      logSchema.request(logger as never, 'req', { res: { statusCode: 501 }, error } as never)
    }

    expect(logger.warn).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ error: ours }),
      'req'
    )
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ error: other }),
      'req'
    )
  })
})

describe('logger destination levels', () => {
  const logflareConfig = {
    logflareApiKey: 'api-key',
    logflareEnabled: true,
    logflareSourceToken: 'source-token',
  }

  async function loadLevels(configOverrides: Record<string, unknown>) {
    const { pinoMock } = setupLoggerMocks(configOverrides)
    const { buildTransport } = await import('./logger')
    const { targets } = buildTransport() as {
      targets: Array<{ level: string; target: string }>
    }

    return {
      pinoMock,
      targetLevels: Object.fromEntries(targets.map(({ target, level }) => [target, level])),
    }
  }

  afterEach(() => {
    for (const moduleId of mockedLoggerModules) {
      vi.doUnmock(moduleId)
    }

    vi.resetModules()
  })

  test('both destinations follow LOG_LEVEL when no override is set', async () => {
    const { pinoMock, targetLevels } = await loadLevels({ ...logflareConfig, logLevel: 'debug' })

    expect(targetLevels).toEqual({ 'pino/file': 'debug', 'pino-logflare': 'debug' })
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'debug' }))
  })

  test('STDOUT_LOG_LEVEL and LOGFLARE_LOG_LEVEL override LOG_LEVEL per destination', async () => {
    const { pinoMock, targetLevels } = await loadLevels({
      ...logflareConfig,
      logLevel: 'debug',
      stdoutLogLevel: 'warn',
      logflareLogLevel: 'info',
    })

    expect(targetLevels).toEqual({ 'pino/file': 'warn', 'pino-logflare': 'info' })
    // the logger has to emit everything the most verbose destination wants
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'info' }))
  })

  test('an override applies on its own while the other destination keeps LOG_LEVEL', async () => {
    const { pinoMock, targetLevels } = await loadLevels({
      ...logflareConfig,
      logLevel: 'info',
      stdoutLogLevel: 'error',
    })

    expect(targetLevels).toEqual({ 'pino/file': 'error', 'pino-logflare': 'info' })
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'info' }))
  })

  test('the logger runs at the stdout level when stdout is the more verbose destination', async () => {
    const { pinoMock, targetLevels } = await loadLevels({
      ...logflareConfig,
      stdoutLogLevel: 'debug',
      logflareLogLevel: 'error',
    })

    expect(targetLevels).toEqual({ 'pino/file': 'debug', 'pino-logflare': 'error' })
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'debug' }))
  })

  test('LOGFLARE_LOG_LEVEL does not lower the logger level while logflare is disabled', async () => {
    const { pinoMock, targetLevels } = await loadLevels({
      logflareEnabled: false,
      stdoutLogLevel: 'warn',
      logflareLogLevel: 'debug',
    })

    expect(targetLevels).toEqual({ 'pino/file': 'warn' })
    // with a single target pino ignores the target level, so the logger level is the filter
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'warn' }))
  })

  test('one destination can be silenced without silencing the other', async () => {
    const { pinoMock, targetLevels } = await loadLevels({
      ...logflareConfig,
      logLevel: 'info',
      stdoutLogLevel: 'silent',
    })

    expect(targetLevels).toEqual({ 'pino/file': 'silent', 'pino-logflare': 'info' })
    expect(pinoMock).toHaveBeenCalledWith(expect.objectContaining({ level: 'info' }))
  })

  test.each([
    [{ stdoutLogLevel: 'warning' }, 'STDOUT_LOG_LEVEL must be one of'],
    [{ logflareLogLevel: 'WARN' }, 'LOGFLARE_LOG_LEVEL must be one of'],
    [{ logLevel: 'verbose' }, 'LOG_LEVEL must be one of'],
  ])('rejects an unknown level %o', async (configOverrides, message) => {
    setupLoggerMocks(configOverrides)

    await expect(import('./logger')).rejects.toThrow(message)
  })
})
