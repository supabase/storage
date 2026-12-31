import { vi } from 'vitest'

const CONFIG_ENV_KEYS = [
  'MULTI_TENANT',
  'IS_MULTITENANT',
  'JWT_JWKS',
  'TENANT_POOL_CACHE_MAX_ENTRIES',
  ...[
    'TENANT_CONFIG',
    'TENANT_JWKS',
    'TENANT_S3_CREDENTIALS',
    'JWT',
    'JWT_SIGNING_KEY',
    'JWT_VERIFICATION_KEY',
    'PGVECTOR_METRIC',
    'PROGRESSIVE_MIGRATION_SUBMISSIONS',
  ].flatMap((name) => [`${name}_CACHE_MAX_ENTRIES`, `${name}_CACHE_TTL_MS`]),
  'DATABASE_POOL_DRAIN_TIMEOUT',
  'DATABASE_POOL_STATS_INTERVAL_MS',
  'DATABASE_ENABLE_PIPELINING',
  'DATABASE_HEALTHCHECK_UNSCOPED',
  'DB_SERVICE_ROLE',
  'DB_SUPER_USER',
  'DB_REJECT_SUPER_USER_ROLE',
  'OTEL_EXPORTER_OTLP_ENDPOINT',
  'OTEL_EXPORTER_OTLP_METRICS_ENDPOINT',
  'REQUEST_HARD_LIMITS_ENABLED',
  'STORAGE_VERSIONING_ENABLED',
  'STORAGE_LIFECYCLE_PAUSED',
  'STORAGE_LIFECYCLE_PAGE_SIZE',
  'STORAGE_LIFECYCLE_DELETE_BATCH_SIZE',
  'STORAGE_LIFECYCLE_JOB_BUDGET_MS',
  'STORAGE_LIFECYCLE_CLAIM_LEASE_MS',
  'STORAGE_LIFECYCLE_TENANT_DISPATCH_LIMIT',
  'STORAGE_LIFECYCLE_TENANT_CONCURRENCY',
  'STORAGE_LIFECYCLE_BUCKET_CONCURRENCY',
  'STORAGE_LIFECYCLE_TENANT_FANOUT',
  'QUEUE_ADAPTER',
  'STORAGE_S3_REQUEST_CHECKSUM_CALCULATION',
  'STORAGE_S3_RESPONSE_CHECKSUM_VALIDATION',
  'STORAGE_S3_CLIENT_TIMEOUT',
  'GLOBAL_S3_BUCKET',
  'GLOBAL_S3_ENDPOINT',
  'GLOBAL_S3_FORCE_PATH_STYLE',
  'REGION',
  'STORAGE_S3_BUCKET',
  'STORAGE_S3_ENDPOINT',
  'STORAGE_S3_FORCE_PATH_STYLE',
  'STORAGE_S3_REGION',
  'PROFILING_AUTOMATIC_ENABLED',
  'PROFILING_S3_BUCKET',
  'PROFILING_S3_REGION',
  'PROFILING_S3_ENDPOINT',
  'PROFILING_S3_FORCE_PATH_STYLE',
  'PROFILING_CAPTURE_SECONDS',
  'PROFILING_CPU_INTERVAL_MICROS',
  'PROFILING_TRIGGER_ELU',
  'PROFILING_MAX_ELU',
  'PROFILING_TRIGGER_DELAY_P99_MS',
  'PROFILING_SEVERE_DELAY_P99_MS',
  'PROFILING_COOLDOWN_SECONDS',
  'PROFILING_MAX_CAPTURES_PER_HOUR',
  'AUTH_URL_SIGNING_JWK_TYPE',
  'AUTH_JWT_ALGORITHM',
  'CLUSTER_DISCOVERY_TIMEOUT_MS',
  'CLUSTER_DISCOVERY_POLL_INTERVAL_MS',
  'CLUSTER_DISCOVERY_ECS_MAX_RPS',
  'UPLOAD_FILE_SIZE_LIMIT',
  'FILE_SIZE_LIMIT',
  'DATABASE_APPLICATION_NAME',
  'VERSION',
  'LOG_LEVEL',
  'STDOUT_LOG_LEVEL',
  'LOGFLARE_LOG_LEVEL',
  'LOG_HOST_MASK_PATTERN',
  'LOG_HOST_MASK_REPLACEMENT',
  'IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE',
  'IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE',
  'IMG_LIMITS_MIN_SIZE',
  'IMG_LIMITS_MAX_SIZE',
] as const

type ConfigEnvKey = (typeof CONFIG_ENV_KEYS)[number]

function setConfigEnv(env: Partial<Record<ConfigEnvKey, string>>) {
  for (const key of CONFIG_ENV_KEYS) {
    vi.stubEnv(key, undefined)
  }

  vi.stubEnv('MULTI_TENANT', 'true')

  for (const [key, value] of Object.entries(env)) {
    vi.stubEnv(key, value)
  }
}

describe('configuration parsing', () => {
  test.each([
    [undefined, false],
    ['', false],
    ['false', false],
    ['true', true],
    ['TRUE', false],
  ])('parses STORAGE_LIFECYCLE_PAUSED=%s as %s', async (value, paused) => {
    setConfigEnv({})
    vi.stubEnv('STORAGE_LIFECYCLE_PAUSED', value)
    const { getConfig } = await import('./config')
    expect(getConfig({ reload: true }).storageLifecyclePaused).toBe(paused)
  })

  test.each([
    ['TENANT_CONFIG', 'tenantConfig', 16384, 3600000],
    ['TENANT_JWKS', 'tenantJwks', 16384, 3600000],
    ['TENANT_S3_CREDENTIALS', 'tenantS3Credentials', 16384, 3600000],
    ['JWT', 'jwt', 65536, 0],
    ['JWT_SIGNING_KEY', 'jwtSigningKey', 16384, 0],
    ['JWT_VERIFICATION_KEY', 'jwtVerificationKey', 16384, 0],
    ['PGVECTOR_METRIC', 'pgvectorMetric', 1000, 300000],
    ['PROGRESSIVE_MIGRATION_SUBMISSIONS', 'progressiveMigrationSubmissions', 4096, 60000],
  ] as const)(
    'parses %s cache limits and preserves defaults for invalid values',
    async (prefix, key, max, ttl) => {
      setConfigEnv({})
      const { getConfig, setEnvPaths } = await import('./config')
      setEnvPaths([])
      expect(getConfig({ reload: true }).caches[key]).toEqual({ maxEntries: max, ttlMs: ttl })
      vi.stubEnv(`${prefix}_CACHE_MAX_ENTRIES`, '2')
      vi.stubEnv(`${prefix}_CACHE_TTL_MS`, '123')
      expect(getConfig({ reload: true }).caches[key]).toEqual({
        maxEntries: 2,
        ttlMs: 123,
      })
      const maximum = prefix === 'JWT' ? 262144 : 65536
      vi.stubEnv(`${prefix}_CACHE_MAX_ENTRIES`, String(maximum))
      vi.stubEnv(`${prefix}_CACHE_TTL_MS`, '2147483647')
      expect(getConfig({ reload: true }).caches[key]).toEqual({
        maxEntries: maximum,
        ttlMs: 2147483647,
      })
      for (const invalid of ['0', '-1', '1e3', '1.5', ' 2', '999999999999999999999']) {
        vi.stubEnv(`${prefix}_CACHE_MAX_ENTRIES`, invalid)
        vi.stubEnv(`${prefix}_CACHE_TTL_MS`, invalid)
        expect(getConfig({ reload: true }).caches[key]).toEqual({ maxEntries: max, ttlMs: ttl })
      }
      vi.stubEnv(`${prefix}_CACHE_MAX_ENTRIES`, prefix === 'JWT' ? '262145' : '65537')
      vi.stubEnv(`${prefix}_CACHE_TTL_MS`, '2147483648')
      expect(getConfig({ reload: true }).caches[key]).toEqual({ maxEntries: max, ttlMs: ttl })
    }
  )
  test.each([
    ['true', 'true', 'admin', 'admin', true],
    ['true', 'true', 'postgres', undefined, true],
    ['true', 'true', 'service_role', 'postgres', false],
    ['true', 'false', 'admin', 'admin', false],
    ['false', 'true', 'admin', 'admin', false],
  ])(
    'validates service role with multitenant=%s, rejection=%s, service=%s, superuser=%s',
    async (multitenant, reject, serviceRole, superUser, invalid) => {
      setConfigEnv({ MULTI_TENANT: multitenant, DB_REJECT_SUPER_USER_ROLE: reject })
      vi.stubEnv('DB_SERVICE_ROLE', serviceRole)
      vi.stubEnv('DB_SUPER_USER', superUser)
      vi.stubEnv('AUTH_JWT_SECRET', 'test-secret')
      vi.stubEnv('DATABASE_URL', 'postgresql://localhost/test')
      const { getConfig, setEnvPaths } = await import('./config')
      setEnvPaths([])
      const load = () => getConfig({ reload: true })
      if (invalid) {
        expect(load).toThrow('DB_SERVICE_ROLE must differ from DB_SUPER_USER')
      } else {
        expect(load).not.toThrow()
      }
    }
  )

  test.each([
    [undefined, false],
    ['false', false],
    ['true', true],
  ])('opts in to admin role rejection with %s', async (value, expected) => {
    setConfigEnv({})
    vi.stubEnv('DB_REJECT_SUPER_USER_ROLE', value)
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])
    expect(getConfig({ reload: true }).dbRejectSuperUserRole).toBe(expected)
  })

  afterEach(() => {
    vi.resetModules()
  })

  test.each([
    [undefined, 'Supabase Storage API Worker 1.2.3'],
    ['custom', 'custom'],
  ])('worker application name with override %s', async (override, expected) => {
    setConfigEnv({})
    vi.stubEnv('DATABASE_APPLICATION_NAME', override)
    vi.stubEnv('VERSION', '1.2.3')
    const { getConfig, markWorker, setEnvPaths } = await import('./config')
    setEnvPaths([])
    markWorker()
    expect(getConfig({ reload: true }).databaseApplicationName).toBe(expected)
  })

  test.each([
    // Unset or blank: documented default.
    [undefined, undefined, 524_288_000],
    ['', undefined, 524_288_000],
    ['   ', undefined, 524_288_000],
    [undefined, '', 524_288_000],
    ['', '   ', 524_288_000],
    // Valid values, from either variable.
    ['1048576', undefined, 1_048_576],
    [undefined, '1048576', 1_048_576],
    ['9007199254740991', undefined, Number.MAX_SAFE_INTEGER],
    // UPLOAD_FILE_SIZE_LIMIT wins; a blank value falls through to FILE_SIZE_LIMIT.
    ['100', '200', 100],
    ['100', 'abc', 100],
    ['', '200', 200],
    ['   ', '200', 200],
    // Surrounding whitespace is trimmed.
    [' 100 ', undefined, 100],
    ['52428800\n', undefined, 52_428_800],
    // 0 is a real limit ("no uploads"), not a missing value.
    ['0', undefined, 0],
    ['0', '200', 0],
    [undefined, '0', 0],
    ['-0', undefined, 0],
    // Other notations for a whole byte count keep working. A Helm chart that quotes an
    // unquoted integer renders 524288000 as "5.24288e+08".
    ['5.24288e+08', undefined, 524_288_000],
    [undefined, '5.24288e+08', 524_288_000],
    ['524288000.0', undefined, 524_288_000],
    ['1e9', undefined, 1_000_000_000],
    ['+5', undefined, 5],
    ['0x10', undefined, 16],
    ['0o17', undefined, 15],
    ['0b101', undefined, 5],
  ])(
    'parses UPLOAD_FILE_SIZE_LIMIT=%j FILE_SIZE_LIMIT=%j as %d bytes',
    async (limit, legacyLimit, expected) => {
      setConfigEnv({})
      vi.stubEnv('UPLOAD_FILE_SIZE_LIMIT', limit)
      vi.stubEnv('FILE_SIZE_LIMIT', legacyLimit)
      const { getConfig, setEnvPaths } = await import('./config')
      setEnvPaths([])

      expect(getConfig({ reload: true }).uploadFileSizeLimit).toBe(expected)
    }
  )

  test.each([
    ['UPLOAD_FILE_SIZE_LIMIT', 'abc'],
    ['UPLOAD_FILE_SIZE_LIMIT', '50MB'],
    ['UPLOAD_FILE_SIZE_LIMIT', '-5'],
    ['UPLOAD_FILE_SIZE_LIMIT', '1.5'],
    ['UPLOAD_FILE_SIZE_LIMIT', '1e-1'],
    ['UPLOAD_FILE_SIZE_LIMIT', 'Infinity'],
    ['UPLOAD_FILE_SIZE_LIMIT', 'NaN'],
    ['UPLOAD_FILE_SIZE_LIMIT', '9007199254740992'],
    ['UPLOAD_FILE_SIZE_LIMIT', '"524288000"'],
    ['UPLOAD_FILE_SIZE_LIMIT', '1_000'],
    ['UPLOAD_FILE_SIZE_LIMIT', '1,000'],
    ['UPLOAD_FILE_SIZE_LIMIT', '1 2'],
    ['UPLOAD_FILE_SIZE_LIMIT', '\uFF11\uFF12\uFF13'],
    ['FILE_SIZE_LIMIT', 'abc'],
    ['FILE_SIZE_LIMIT', '50MB'],
    ['FILE_SIZE_LIMIT', '-5'],
  ])('rejects %s=%j at startup', async (name, value) => {
    setConfigEnv({})
    vi.stubEnv(name, value)
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(() => getConfig({ reload: true })).toThrow(`Invalid ${name} "${value}"`)
  })

  test('rejects a 400-digit UPLOAD_FILE_SIZE_LIMIT, which overflows to Infinity', async () => {
    setConfigEnv({})
    vi.stubEnv('UPLOAD_FILE_SIZE_LIMIT', '9'.repeat(400))
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(() => getConfig({ reload: true })).toThrow('Invalid UPLOAD_FILE_SIZE_LIMIT "999')
  })

  test('rejects an invalid UPLOAD_FILE_SIZE_LIMIT instead of falling back to FILE_SIZE_LIMIT', async () => {
    setConfigEnv({})
    vi.stubEnv('UPLOAD_FILE_SIZE_LIMIT', '50MB')
    vi.stubEnv('FILE_SIZE_LIMIT', '200')
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(() => getConfig({ reload: true })).toThrow('Invalid UPLOAD_FILE_SIZE_LIMIT "50MB"')
  })

  test.each([
    [undefined, 0, 60_000],
    ['0', 0, 0],
    ['15000', 15_000, 15_000],
    ['2147483647', 2_147_483_647, 2_147_483_647],
    ['-1', 0, 60_000],
    ['not-a-number', 0, 60_000],
    ['Infinity', 0, 60_000],
    ['1.5', 0, 60_000],
    ['1000ms', 0, 60_000],
    ['2147483648', 0, 60_000],
  ])('parses S3 inactivity timeout %s for the backend and TUS', async (value, backend, tus) => {
    setConfigEnv({})
    vi.stubEnv('STORAGE_S3_CLIENT_TIMEOUT', value)
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true })).toMatchObject({
      storageS3ClientTimeout: backend,
      tusS3ClientTimeout: tus,
    })
  })

  test('defaults tenant pool cache settings', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.tenantPoolCacheMaxEntries).toBe(16_384)
    expect(config.databasePoolDrainTimeout).toBe(30_000)
    expect(config.requestHardLimitsEnabled).toBe(false)
  })

  test('configures the cluster discovery deadline, cadence and ECS family budget', async () => {
    setConfigEnv({
      CLUSTER_DISCOVERY_TIMEOUT_MS: '45000',
      CLUSTER_DISCOVERY_POLL_INTERVAL_MS: '60000',
      CLUSTER_DISCOVERY_ECS_MAX_RPS: '5',
    })
    const { getConfig } = await import('./config')
    expect(getConfig({ reload: true })).toMatchObject({
      clusterDiscoveryTimeoutMs: 45_000,
      clusterDiscoveryPollIntervalMs: 60_000,
      clusterDiscoveryEcsMaxRps: 5,
    })
  })

  test.each(['0', '9007199254740992'])('uses safe discovery defaults for RPS=%s', async (rps) => {
    setConfigEnv({
      CLUSTER_DISCOVERY_TIMEOUT_MS: '2147483648',
      CLUSTER_DISCOVERY_POLL_INTERVAL_MS: '2147483648',
      CLUSTER_DISCOVERY_ECS_MAX_RPS: rps,
    })
    const { getConfig } = await import('./config')
    expect(getConfig({ reload: true })).toMatchObject({
      clusterDiscoveryTimeoutMs: 30_000,
      clusterDiscoveryPollIntervalMs: 20_000,
      clusterDiscoveryEcsMaxRps: 10,
    })
  })

  test('uses the general OTLP endpoint as the metrics endpoint fallback', async () => {
    setConfigEnv({
      OTEL_EXPORTER_OTLP_ENDPOINT: 'http://otel-collector:4317',
      OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: '',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.otlpMetricsEndpoint).toBe('http://otel-collector:4317')
  })

  test('prefers the metrics-specific OTLP endpoint', async () => {
    setConfigEnv({
      OTEL_EXPORTER_OTLP_ENDPOINT: 'http://otel-collector:4317',
      OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: 'http://metrics-collector:4317',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.otlpMetricsEndpoint).toBe('http://metrics-collector:4317')
  })

  test.each([
    [
      'lifecycle job budget and claim 1 ms above the queue expiry limit',
      {
        STORAGE_LIFECYCLE_JOB_BUDGET_MS: '100000',
        STORAGE_LIFECYCLE_CLAIM_LEASE_MS: '86240001',
      },
      'must not exceed 23 hours 59 minutes',
    ],
    [
      'lifecycle job budget and claim 1 ms above the SQS delivery limit',
      {
        QUEUE_ADAPTER: 'sqs',
        STORAGE_LIFECYCLE_JOB_BUDGET_MS: '100000',
        STORAGE_LIFECYCLE_CLAIM_LEASE_MS: '41300001',
      },
      'must not exceed 11 hours 30 minutes with QUEUE_ADAPTER=sqs',
    ],
    [
      'lifecycle job budget at the largest accepted knob value',
      { STORAGE_LIFECYCLE_JOB_BUDGET_MS: '2147483647' },
      'STORAGE_LIFECYCLE_JOB_BUDGET_MS must be shorter than STORAGE_LIFECYCLE_CLAIM_LEASE_MS',
    ],
    [
      'lifecycle job budget outliving its claim',
      { STORAGE_LIFECYCLE_JOB_BUDGET_MS: '120000', STORAGE_LIFECYCLE_CLAIM_LEASE_MS: '120000' },
      'STORAGE_LIFECYCLE_JOB_BUDGET_MS must be shorter than STORAGE_LIFECYCLE_CLAIM_LEASE_MS',
    ],
  ])('rejects %s at startup', async (_label, env, message) => {
    setConfigEnv(env)

    const { getConfig } = await import('./config')

    expect(() => getConfig({ reload: true })).toThrow(message)
  })

  test.each([
    ['pgboss', '86240000'],
    ['sqs', '41300000'],
  ])(
    'accepts lifecycle timers at the maximum budget and claim total on %s',
    async (adapter, lease) => {
      setConfigEnv({
        QUEUE_ADAPTER: adapter,
        STORAGE_LIFECYCLE_JOB_BUDGET_MS: '100000',
        STORAGE_LIFECYCLE_CLAIM_LEASE_MS: lease,
      })
      const { getConfig } = await import('./config')

      expect(() => getConfig({ reload: true })).not.toThrow()
    }
  )

  test.each([
    ['STORAGE_LIFECYCLE_PAGE_SIZE', 480],
    ['STORAGE_LIFECYCLE_DELETE_BATCH_SIZE', 48],
    ['STORAGE_LIFECYCLE_JOB_BUDGET_MS', 2147483647],
    ['STORAGE_LIFECYCLE_CLAIM_LEASE_MS', 2147483647],
    ['STORAGE_LIFECYCLE_TENANT_DISPATCH_LIMIT', 10_000],
    ['STORAGE_LIFECYCLE_TENANT_CONCURRENCY', 1024],
    ['STORAGE_LIFECYCLE_BUCKET_CONCURRENCY', 1024],
    ['STORAGE_LIFECYCLE_TENANT_FANOUT', 1024],
  ] as const)('rejects invalid values of %s naming the variable', async (name, maximum) => {
    const { getConfig } = await import('./config')

    for (const value of [
      '120s',
      '0',
      '-1',
      '04',
      '1.5',
      'NaN',
      '5e4',
      String(maximum + 1),
      '9007199254740992',
      '050000',
      '50000.0',
      '+50000',
      '0x10',
    ]) {
      setConfigEnv({ [name]: value })
      expect(() => getConfig({ reload: true })).toThrow(
        `${name} must be a positive integer of at most ${maximum}`
      )
    }
  })

  test.each([1, 1024])('accepts lifecycle concurrency and fan-out boundary %i', async (value) => {
    setConfigEnv({
      STORAGE_LIFECYCLE_TENANT_CONCURRENCY: String(value),
      STORAGE_LIFECYCLE_BUCKET_CONCURRENCY: String(value),
      STORAGE_LIFECYCLE_TENANT_FANOUT: String(value),
    })
    const { getConfig } = await import('./config')

    expect(getConfig({ reload: true })).toMatchObject({
      storageLifecycleTenantConcurrency: value,
      storageLifecycleBucketConcurrency: value,
      storageLifecycleTenantFanout: value,
    })
  })

  test('defaults unset lifecycle settings and parses valid ones', async () => {
    const { getConfig, setEnvPaths } = await import('./config')

    setEnvPaths([])
    setConfigEnv({})
    expect(getConfig({ reload: true })).toMatchObject({
      storageLifecyclePageSize: 480,
      storageLifecycleDeleteBatchSize: 48,
      storageLifecycleJobBudgetMs: 50_000,
      storageLifecycleClaimLeaseMs: 120_000,
      storageLifecycleTenantDispatchLimit: 100,
      storageLifecycleTenantConcurrency: 4,
      storageLifecycleBucketConcurrency: 8,
      storageLifecycleTenantFanout: 8,
    })

    setConfigEnv({
      STORAGE_LIFECYCLE_PAGE_SIZE: '',
      STORAGE_LIFECYCLE_DELETE_BATCH_SIZE: '',
      STORAGE_LIFECYCLE_JOB_BUDGET_MS: '',
      STORAGE_LIFECYCLE_CLAIM_LEASE_MS: '',
      STORAGE_LIFECYCLE_TENANT_DISPATCH_LIMIT: '',
      STORAGE_LIFECYCLE_TENANT_CONCURRENCY: '',
      STORAGE_LIFECYCLE_BUCKET_CONCURRENCY: '',
      STORAGE_LIFECYCLE_TENANT_FANOUT: '',
    })
    expect(getConfig({ reload: true })).toMatchObject({
      storageLifecyclePageSize: 480,
      storageLifecycleDeleteBatchSize: 48,
      storageLifecycleJobBudgetMs: 50_000,
      storageLifecycleClaimLeaseMs: 120_000,
      storageLifecycleTenantDispatchLimit: 100,
      storageLifecycleTenantConcurrency: 4,
      storageLifecycleBucketConcurrency: 8,
      storageLifecycleTenantFanout: 8,
    })

    setConfigEnv({
      STORAGE_LIFECYCLE_PAGE_SIZE: '200',
      STORAGE_LIFECYCLE_DELETE_BATCH_SIZE: '12',
      STORAGE_LIFECYCLE_JOB_BUDGET_MS: '10000',
      STORAGE_LIFECYCLE_CLAIM_LEASE_MS: '90000',
      STORAGE_LIFECYCLE_TENANT_DISPATCH_LIMIT: '1000',
      STORAGE_LIFECYCLE_TENANT_CONCURRENCY: '16',
      STORAGE_LIFECYCLE_BUCKET_CONCURRENCY: '128',
      STORAGE_LIFECYCLE_TENANT_FANOUT: '16',
    })
    expect(getConfig({ reload: true })).toMatchObject({
      storageLifecyclePageSize: 200,
      storageLifecycleDeleteBatchSize: 12,
      storageLifecycleJobBudgetMs: 10_000,
      storageLifecycleClaimLeaseMs: 90_000,
      storageLifecycleTenantDispatchLimit: 1000,
      storageLifecycleTenantConcurrency: 16,
      storageLifecycleBucketConcurrency: 128,
      storageLifecycleTenantFanout: 16,
    })

    setConfigEnv({
      STORAGE_LIFECYCLE_PAGE_SIZE: ' 200\n',
      STORAGE_LIFECYCLE_DELETE_BATCH_SIZE: ' \t',
    })
    expect(getConfig({ reload: true })).toMatchObject({
      storageLifecyclePageSize: 200,
      storageLifecycleDeleteBatchSize: 48,
    })
  })

  test('freezes JWT JWKS configuration and its keys', async () => {
    setConfigEnv({
      JWT_JWKS: JSON.stringify({ keys: [{ kty: 'oct', k: 'secret' }] }),
    })

    const { getConfig } = await import('./config')
    const jwks = getConfig({ reload: true }).jwtJWKS!

    expect(Object.isFrozen(jwks)).toBe(true)
    expect(Object.isFrozen(jwks.keys)).toBe(true)
    expect(Reflect.set(jwks, 'keys', [])).toBe(false)
    const otherKey = { kty: 'oct', k: 'other-secret' }
    const didAppendKey = Reflect.set(jwks.keys, jwks.keys.length, otherKey)
    expect(didAppendKey).toBe(false)
  })

  test('defaults automatic profiling to off with incident-safe thresholds', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingAutomaticEnabled).toBe(false)
    expect(config.profilingTriggerElu).toBe(0.55)
    expect(config.profilingMaxElu).toBe(0.8)
    expect(config.profilingTriggerDelayP99Ms).toBe(150)
    expect(config.profilingSevereDelayP99Ms).toBe(1_000)
    expect(config.profilingCaptureSeconds).toBe(30)
  })

  test.each([
    ['PROFILING_CAPTURE_SECONDS', '0'],
    ['PROFILING_CAPTURE_SECONDS', '301'],
    ['PROFILING_CAPTURE_SECONDS', '1.5'],
    ['PROFILING_CPU_INTERVAL_MICROS', '999'],
    ['PROFILING_CPU_INTERVAL_MICROS', '1000001'],
    ['PROFILING_CPU_INTERVAL_MICROS', '1.5'],
  ] as const)('rejects unsafe profiling setting %s=%s', async (key, value) => {
    setConfigEnv({ [key]: value })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingCaptureSeconds).toBe(30)
    expect(config.profilingCpuIntervalMicros).toBe(33_000)
  })

  test('accepts bounded profiling capture and sampling settings', async () => {
    setConfigEnv({
      PROFILING_CAPTURE_SECONDS: '300',
      PROFILING_CPU_INTERVAL_MICROS: '1000',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingCaptureSeconds).toBe(300)
    expect(config.profilingCpuIntervalMicros).toBe(1_000)
  })

  test('preserves explicit zero profiling cooldown and capture budget', async () => {
    setConfigEnv({
      PROFILING_COOLDOWN_SECONDS: '0',
      PROFILING_MAX_CAPTURES_PER_HOUR: '0',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingCooldownSeconds).toBe(0)
    expect(config.profilingMaxCapturesPerHour).toBe(0)
  })

  test('inherits the storage S3 transport for profiles', async () => {
    setConfigEnv({
      STORAGE_S3_REGION: 'storage-region',
      STORAGE_S3_ENDPOINT: 'http://storage-s3:9000',
      STORAGE_S3_FORCE_PATH_STYLE: 'true',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingS3Region).toBe('storage-region')
    expect(config.profilingS3Endpoint).toBe('http://storage-s3:9000')
    expect(config.profilingS3ForcePathStyle).toBe(true)
  })

  test('prefers the explicit profiling S3 transport', async () => {
    setConfigEnv({
      STORAGE_S3_REGION: 'storage-region',
      STORAGE_S3_ENDPOINT: 'http://storage-s3:9000',
      STORAGE_S3_FORCE_PATH_STYLE: 'true',
      PROFILING_S3_REGION: 'profile-region',
      PROFILING_S3_ENDPOINT: 'http://profile-s3:9000',
      PROFILING_S3_FORCE_PATH_STYLE: 'false',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.profilingS3Region).toBe('profile-region')
    expect(config.profilingS3Endpoint).toBe('http://profile-s3:9000')
    expect(config.profilingS3ForcePathStyle).toBe(false)
  })

  test('rejects using the normal data bucket for profiles', async () => {
    setConfigEnv({ STORAGE_S3_BUCKET: 'data', PROFILING_S3_BUCKET: 'data' })

    const { getConfig } = await import('./config')
    expect(() => getConfig({ reload: true })).toThrow(
      'PROFILING_S3_BUCKET must be different from the normal storage data bucket'
    )
  })

  test('rejects a profiling overload cutoff at or below the trigger threshold', async () => {
    setConfigEnv({ PROFILING_TRIGGER_ELU: '0.55', PROFILING_MAX_ELU: '0.55' })

    const { getConfig } = await import('./config')
    expect(() => getConfig({ reload: true })).toThrow(
      'PROFILING_MAX_ELU must be greater than PROFILING_TRIGGER_ELU'
    )
  })

  test.each(['149', '150'])(
    'rejects a severe delay threshold at or below the trigger threshold: %s',
    async (severeDelay) => {
      setConfigEnv({
        PROFILING_TRIGGER_DELAY_P99_MS: '150',
        PROFILING_SEVERE_DELAY_P99_MS: severeDelay,
      })

      const { getConfig } = await import('./config')
      expect(() => getConfig({ reload: true })).toThrow(
        'PROFILING_SEVERE_DELAY_P99_MS must be greater than PROFILING_TRIGGER_DELAY_P99_MS'
      )
    }
  )

  test('parses request hard limits as disabled by default', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.requestHardLimitsEnabled).toBe(false)
  })

  test('enables request hard limits from env', async () => {
    setConfigEnv({
      REQUEST_HARD_LIMITS_ENABLED: 'true',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.requestHardLimitsEnabled).toBe(true)
  })

  test('leaves the per-destination log levels unset by default', async () => {
    setConfigEnv({ LOG_LEVEL: 'debug' })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.logLevel).toBe('debug')
    expect(config.stdoutLogLevel).toBeUndefined()
    expect(config.logflareLogLevel).toBeUndefined()
  })

  test('parses the per-destination log level overrides from env', async () => {
    setConfigEnv({
      LOG_LEVEL: 'info',
      STDOUT_LOG_LEVEL: 'warn',
      LOGFLARE_LOG_LEVEL: 'debug',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.logLevel).toBe('info')
    expect(config.stdoutLogLevel).toBe('warn')
    expect(config.logflareLogLevel).toBe('debug')
  })

  test('does not force S3 checksum config by default', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.storageS3RequestChecksumCalculation).toBeUndefined()
    expect(config.storageS3ResponseChecksumValidation).toBeUndefined()
  })

  test('parses split S3 checksum config independently', async () => {
    setConfigEnv({
      STORAGE_S3_REQUEST_CHECKSUM_CALCULATION: 'WHEN_SUPPORTED',
      STORAGE_S3_RESPONSE_CHECKSUM_VALIDATION: 'WHEN_REQUIRED',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.storageS3RequestChecksumCalculation).toBe('WHEN_SUPPORTED')
    expect(config.storageS3ResponseChecksumValidation).toBe('WHEN_REQUIRED')
  })

  test('defaults the url signing key type to HS512', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.urlSigningJwkType).toBe('HS512')
  })

  test('parses the url signing key type from env', async () => {
    setConfigEnv({
      AUTH_URL_SIGNING_JWK_TYPE: 'ES256',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.urlSigningJwkType).toBe('ES256')
  })

  test('rejects an unrecognized url signing key type', async () => {
    setConfigEnv({
      AUTH_URL_SIGNING_JWK_TYPE: 'RS256',
    })

    const { getConfig } = await import('./config')
    expect(() => getConfig({ reload: true })).toThrow(
      'Invalid url signing key type "RS256". Expected one of: HS512, ES256.'
    )
  })

  test('defaults the jwt algorithm to HS256', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.jwtAlgorithm).toBe('HS256')
  })

  test('parses the jwt algorithm from env', async () => {
    setConfigEnv({
      AUTH_JWT_ALGORITHM: 'HS384',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.jwtAlgorithm).toBe('HS384')
  })

  test('rejects an unsupported jwt algorithm', async () => {
    setConfigEnv({
      AUTH_JWT_ALGORITHM: 'ES256',
    })

    const { getConfig } = await import('./config')
    expect(() => getConfig({ reload: true })).toThrow(
      'Invalid jwt algorithm "ES256". Expected one of: HS256, HS384, HS512.'
    )
  })

  test('parses database pool drain timeout in milliseconds', async () => {
    setConfigEnv({
      DATABASE_POOL_DRAIN_TIMEOUT: '45000',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.databasePoolDrainTimeout).toBe(45_000)
  })

  test.each([
    [undefined, 15_000],
    ['60000', 60_000],
    ['1', 1],
    ['2147483647', 2_147_483_647],
    ['0', 15_000],
    ['-1', 15_000],
    ['1.5', 15_000],
    ['1000ms', 15_000],
    ['2147483648', 15_000],
  ])('parses DATABASE_POOL_STATS_INTERVAL_MS=%s as %s', async (value, expected) => {
    setConfigEnv({ DATABASE_POOL_STATS_INTERVAL_MS: value })
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])
    expect(getConfig({ reload: true }).databasePoolStatsIntervalMs).toBe(expected)
  })

  test('disables unscoped database healthchecks by default', async () => {
    setConfigEnv({})

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.databaseHealthcheckUnscoped).toBe(false)
  })

  test.each([
    [undefined, false],
    ['false', false],
    ['true', true],
    ['1', false],
    ['TRUE', false],
  ])('parses DATABASE_ENABLE_PIPELINING=%s as %s', async (value, enabled) => {
    setConfigEnv({ DATABASE_ENABLE_PIPELINING: value })

    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true }).databaseEnablePipelining).toBe(enabled)
  })

  test('enables unscoped database healthchecks from env', async () => {
    setConfigEnv({ DATABASE_HEALTHCHECK_UNSCOPED: 'true' })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.databaseHealthcheckUnscoped).toBe(true)
  })

  test.each(['0', '-1', 'nope', '1.5', '1000ms', '2147483648'])(
    'falls back to the default database pool drain timeout for %s',
    async (timeout) => {
      setConfigEnv({
        DATABASE_POOL_DRAIN_TIMEOUT: timeout,
      })

      const { getConfig } = await import('./config')
      const config = getConfig({ reload: true })

      expect(config.databasePoolDrainTimeout).toBe(30_000)
    }
  )

  test('parses tenant pool cache maximum entries', async () => {
    setConfigEnv({
      TENANT_POOL_CACHE_MAX_ENTRIES: '24576',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.tenantPoolCacheMaxEntries).toBe(24_576)
  })

  test('accepts the tenant pool cache maximum entry ceiling', async () => {
    setConfigEnv({
      TENANT_POOL_CACHE_MAX_ENTRIES: '65536',
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.tenantPoolCacheMaxEntries).toBe(65_536)
  })

  test.each([
    '0',
    '-1',
    'nope',
    '1.5',
    '1e3',
    '0x100',
    '+123',
    '0123',
    ' 123',
    '123 ',
    '16384oops',
    '65537',
  ])('falls back to the default tenant pool cache maximum for %s', async (maximum) => {
    setConfigEnv({
      TENANT_POOL_CACHE_MAX_ENTRIES: maximum,
    })

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.tenantPoolCacheMaxEntries).toBe(16_384)
  })

  test('retains the valid cached configuration after a rejected reload', async () => {
    setConfigEnv({})
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])
    const valid = getConfig({ reload: true })

    setConfigEnv({ PROFILING_TRIGGER_ELU: '0.9', PROFILING_MAX_ELU: '0.5' })

    expect(() => getConfig({ reload: true })).toThrow(
      'PROFILING_MAX_ELU must be greater than PROFILING_TRIGGER_ELU'
    )
    expect(getConfig()).toBe(valid)
  })
})

describe('webhooksEnabled config parsing', () => {
  test('defaults to enabled when unset, so existing self-hosted deployments keep working', async () => {
    vi.stubEnv('WEBHOOKS_ENABLED', undefined)
    vi.stubEnv('ENABLE_WEBHOOKS', undefined)
    const { getConfig, setEnvPaths } = await import('./config')
    // Not the .env file: CI's is .env.sample, which sets this and would refill what is stubbed away
    setEnvPaths([])

    expect(getConfig({ reload: true }).webhooksEnabled).toBe(true)
  })

  test('is disabled only by an explicit "false"', async () => {
    vi.stubEnv('WEBHOOKS_ENABLED', 'false')
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true }).webhooksEnabled).toBe(false)
  })

  test('ENABLE_WEBHOOKS is an alias for WEBHOOKS_ENABLED', async () => {
    vi.stubEnv('WEBHOOKS_ENABLED', undefined)
    vi.stubEnv('ENABLE_WEBHOOKS', 'false')
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true }).webhooksEnabled).toBe(false)
  })
})

describe('cdnActivePurgeEnabled config parsing', () => {
  test('defaults to disabled when unset, so existing deployments keep their behavior', async () => {
    vi.stubEnv('CDN_ACTIVE_PURGE_ENABLED', undefined)
    const { getConfig, setEnvPaths } = await import('./config')
    // Not the .env file: CI's is .env.sample, which sets this and would refill what is stubbed away
    setEnvPaths([])

    expect(getConfig({ reload: true }).cdnActivePurgeEnabled).toBe(false)
  })

  test('is enabled only by an explicit "true"', async () => {
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    vi.stubEnv('CDN_ACTIVE_PURGE_ENABLED', 'true')
    expect(getConfig({ reload: true }).cdnActivePurgeEnabled).toBe(true)

    vi.stubEnv('CDN_ACTIVE_PURGE_ENABLED', 'false')
    expect(getConfig({ reload: true }).cdnActivePurgeEnabled).toBe(false)
  })
})

describe('vectorS3Buckets config parsing', () => {
  afterEach(() => {
    vi.resetModules()
  })

  test('defaults to an empty array when VECTOR_S3_BUCKETS is unset', async () => {
    vi.stubEnv('VECTOR_S3_BUCKETS', undefined)

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.vectorS3Buckets).toEqual([])
  })

  test('defaults to an empty array when VECTOR_S3_BUCKETS is an empty string', async () => {
    vi.stubEnv('VECTOR_S3_BUCKETS', '')

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.vectorS3Buckets).toEqual([])
  })

  test('parses a comma-separated list of bucket names', async () => {
    vi.stubEnv('VECTOR_S3_BUCKETS', 'bucket-0,bucket-1,bucket-2')

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.vectorS3Buckets).toEqual(['bucket-0', 'bucket-1', 'bucket-2'])
  })

  test('ignores a trailing comma', async () => {
    vi.stubEnv('VECTOR_S3_BUCKETS', 'bucket-0, bucket-1,')

    const { getConfig } = await import('./config')
    const config = getConfig({ reload: true })

    expect(config.vectorS3Buckets).toEqual(['bucket-0', 'bucket-1'])
  })
})

describe('log host mask configuration', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
    vi.resetModules()
  })

  test('defaults to undefined when unset or empty', async () => {
    setConfigEnv({})
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true })).toMatchObject({
      logHostMaskPattern: undefined,
      logHostMaskReplacement: undefined,
    })

    vi.stubEnv('LOG_HOST_MASK_PATTERN', '')
    vi.stubEnv('LOG_HOST_MASK_REPLACEMENT', '')
    expect(getConfig({ reload: true })).toMatchObject({
      logHostMaskPattern: undefined,
      logHostMaskReplacement: '',
    })
  })

  test('reads LOG_HOST_MASK_PATTERN and LOG_HOST_MASK_REPLACEMENT', async () => {
    setConfigEnv({
      LOG_HOST_MASK_PATTERN: '-canary-',
      LOG_HOST_MASK_REPLACEMENT: '-2-',
    })
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])

    expect(getConfig({ reload: true })).toMatchObject({
      logHostMaskPattern: '-canary-',
      logHostMaskReplacement: '-2-',
    })
  })
})

describe('image transformation size limits', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
    vi.resetModules()
  })

  async function loadImageLimits(env: Partial<Record<ConfigEnvKey, string>>) {
    setConfigEnv(env)
    const { getConfig, setEnvPaths } = await import('./config')
    setEnvPaths([])
    return getConfig({ reload: true }).imgLimits.size
  }

  test.each<[string, Partial<Record<ConfigEnvKey, string>>, { min: number; max: number }]>([
    ['defaults when unset', {}, { min: 1, max: 2000 }],
    [
      'IMAGE_TRANSFORMATION_LIMIT_*',
      { IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: '0', IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: '3000' },
      { min: 0, max: 3000 },
    ],
    [
      'legacy IMG_LIMITS_*',
      { IMG_LIMITS_MIN_SIZE: '16', IMG_LIMITS_MAX_SIZE: '2400' },
      { min: 16, max: 2400 },
    ],
    [
      'zero max falls back to default max',
      { IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: '0', IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: '0' },
      { min: 0, max: 2000 },
    ],
    [
      'equal min and max',
      { IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: '2000', IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: '2000' },
      { min: 2000, max: 2000 },
    ],
  ])('parses %s', async (_label, env, expected) => {
    expect(await loadImageLimits(env)).toEqual(expected)
  })

  test.each<[string, Partial<Record<ConfigEnvKey, string>>]>([
    [
      'explicit min > max',
      { IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: '3000', IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: '2000' },
    ],
    [
      'min above default max when max is invalid',
      { IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: '3000', IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: 'abc' },
    ],
    ['legacy IMG_LIMITS_* min > max', { IMG_LIMITS_MIN_SIZE: '2500', IMG_LIMITS_MAX_SIZE: '2000' }],
  ])('rejects inverted image limits (%s)', async (_label, env) => {
    await expect(loadImageLimits(env)).rejects.toThrow(
      'IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE must be less than or equal to IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE'
    )
  })

  test.each(['', '   ', 'abc', '-1', '1.5', '16px', 'Infinity', '999999999999999999999'])(
    'falls back to defaults for invalid size limit %j',
    async (invalid) => {
      expect(
        await loadImageLimits({
          IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE: invalid,
          IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE: invalid,
        })
      ).toEqual({ min: 1, max: 2000 })
    }
  )
})

describe('URL-signing JWK capability helpers', () => {
  test('accepts a well-formed oct signing key', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret' } as never)).toBe(true)
  })

  test('rejects malformed JWKS entries without throwing', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    // `JSON.parse` accepts `null` and primitive values inside `keys`. A
    // property probe on `null` would throw, so capability check must guard
    // early. Operator-supplied `JWT_JWKS` with a stray `null` entry must not
    // crash config loading.
    expect(isUrlSigningCapableJwk(null as unknown as never)).toBe(false)
    expect(isUrlSigningCapableJwk(undefined as unknown as never)).toBe(false)
    expect(isUrlSigningCapableJwk('secret' as unknown as never)).toBe(false)
    expect(isUrlSigningCapableJwk(42 as unknown as never)).toBe(false)
  })

  test('rejects an oct key without k', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct' } as never)).toBe(false)
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: '' } as never)).toBe(false)
  })

  test('accepts a P-256 EC key with d', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(
      isUrlSigningCapableJwk({ kty: 'EC', crv: 'P-256', d: 'priv', x: 'xv', y: 'yv' } as never)
    ).toBe(true)
  })

  test('rejects an EC key without d', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'EC', crv: 'P-256', x: 'xv', y: 'yv' } as never)).toBe(
      false
    )
    expect(
      isUrlSigningCapableJwk({ kty: 'EC', crv: 'P-256', d: '', x: 'xv', y: 'yv' } as never)
    ).toBe(false)
  })

  test.each(['P-384', 'P-521', 'secp256k1', 'invalid', ''])(
    'rejects an EC key with non-P-256 curve %s',
    async (crv) => {
      const { isUrlSigningCapableJwk } = await import('./config')
      expect(
        isUrlSigningCapableJwk({ kty: 'EC', crv, d: 'priv', x: 'xv', y: 'yv' } as never)
      ).toBe(false)
    }
  )

  test('rejects RSA keys even with private material', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'RSA', n: 'n', e: 'AQAB', d: 'priv' } as never)).toBe(
      false
    )
  })

  test('rejects OKP keys', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(
      isUrlSigningCapableJwk({ kty: 'OKP', crv: 'Ed25519', x: 'xv', k: 'something' } as never)
    ).toBe(false)
  })

  test('rejects a key with use: "enc" regardless of shape', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', use: 'enc' } as never)).toBe(false)
    expect(
      isUrlSigningCapableJwk({
        kty: 'EC',
        crv: 'P-256',
        d: 'priv',
        x: 'x',
        y: 'y',
        use: 'enc',
      } as never)
    ).toBe(false)
  })

  test('accepts a key with use: "sig"', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', use: 'sig' } as never)).toBe(true)
  })

  test('accepts a key with key_ops containing "sign"', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', key_ops: ['sign'] } as never)).toBe(
      true
    )
    expect(
      isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', key_ops: ['sign', 'verify'] } as never)
    ).toBe(true)
  })

  test('rejects a key with key_ops set but not containing "sign"', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', key_ops: ['verify'] } as never)).toBe(
      false
    )
    expect(
      isUrlSigningCapableJwk({
        kty: 'oct',
        k: 'secret',
        key_ops: ['encrypt', 'decrypt'],
      } as never)
    ).toBe(false)
  })

  test('ignores a non-array key_ops value', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', key_ops: 'sign' } as never)).toBe(
      true
    )
  })

  test('accepts a key with alg in URL_SIGNING_JWK_TYPES', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', alg: 'HS512' } as never)).toBe(true)
    expect(
      isUrlSigningCapableJwk({
        kty: 'EC',
        crv: 'P-256',
        d: 'priv',
        x: 'x',
        y: 'y',
        alg: 'ES256',
      } as never)
    ).toBe(true)
  })

  test('rejects a key with alg outside URL_SIGNING_JWK_TYPES', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', alg: 'HS256' } as never)).toBe(false)
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret', alg: 'HS384' } as never)).toBe(false)
    expect(
      isUrlSigningCapableJwk({
        kty: 'EC',
        crv: 'P-256',
        d: 'priv',
        x: 'x',
        y: 'y',
        alg: 'ES384',
      } as never)
    ).toBe(false)
  })

  test('accepts a key with no alg', async () => {
    const { isUrlSigningCapableJwk } = await import('./config')
    expect(isUrlSigningCapableJwk({ kty: 'oct', k: 'secret' } as never)).toBe(true)
  })
})

describe('pickUrlSigningKey', () => {
  test('returns undefined for an empty list', async () => {
    const { pickUrlSigningKey } = await import('./config')
    expect(pickUrlSigningKey([])).toBeUndefined()
  })

  test('returns undefined when no key qualifies', async () => {
    const { pickUrlSigningKey } = await import('./config')
    expect(
      pickUrlSigningKey([
        { kty: 'RSA', n: 'n', e: 'AQAB' } as never,
        { kty: 'oct' } as never,
      ])
    ).toBeUndefined()
  })

  test('returns the first signing-capable key preserving order', async () => {
    const { pickUrlSigningKey } = await import('./config')
    const picked = pickUrlSigningKey([
      { kty: 'RSA', n: 'n', e: 'AQAB' } as never,
      { kty: 'oct', k: 'first' } as never,
      { kty: 'oct', k: 'second' } as never,
    ])
    expect(picked).toEqual({ kty: 'oct', k: 'first' })
  })

  test('skips use: "enc" keys to find the next capable one', async () => {
    const { pickUrlSigningKey } = await import('./config')
    const picked = pickUrlSigningKey([
      { kty: 'oct', k: 'enc-only', use: 'enc' } as never,
      { kty: 'oct', k: 'sig-ok' } as never,
    ])
    expect(picked).toEqual({ kty: 'oct', k: 'sig-ok' })
  })
})

describe('describeJwtJwksMisconfiguration', () => {
  test('returns undefined when jwtJWKS is unset', async () => {
    const { describeJwtJwksMisconfiguration } = await import('./config')
    expect(describeJwtJwksMisconfiguration(undefined)).toBeUndefined()
  })

  test('returns undefined when keys is empty', async () => {
    const { describeJwtJwksMisconfiguration, freezeJwksConfig } = await import('./config')
    expect(describeJwtJwksMisconfiguration(freezeJwksConfig({ keys: [] }))).toBeUndefined()
  })

  test('returns undefined when urlSigningKey is set and capable', async () => {
    const { describeJwtJwksMisconfiguration, freezeJwksConfig } = await import('./config')
    const jwks = freezeJwksConfig({
      keys: [{ kty: 'oct', k: 'secret' }] as never,
      urlSigningKey: { kty: 'oct', k: 'secret' } as never,
    })
    expect(describeJwtJwksMisconfiguration(jwks)).toBeUndefined()
  })

  test('flags the mis-config when keys are present but none can sign', async () => {
    const { describeJwtJwksMisconfiguration, freezeJwksConfig } = await import('./config')
    const jwks = freezeJwksConfig({
      keys: [
        { kty: 'RSA', n: 'n', e: 'AQAB' },
        { kty: 'OKP', crv: 'Ed25519', x: 'xv' },
      ] as never,
    })
    const result = describeJwtJwksMisconfiguration(jwks, 'ES256')
    expect(result).toBeDefined()
    expect(result?.metadata).toEqual({
      keyCount: 2,
      keyTypes: ['RSA', 'OKP'],
      urlSigningJwkType: 'ES256',
    })
  })

  test('flags an explicit urlSigningKey that is not actually capable', async () => {
    const { describeJwtJwksMisconfiguration, freezeJwksConfig } = await import('./config')
    const jwks = freezeJwksConfig({
      keys: [{ kty: 'oct' }] as never,
      urlSigningKey: { kty: 'oct' } as never,
    })
    const result = describeJwtJwksMisconfiguration(jwks)
    expect(result).toBeDefined()
    expect(result?.metadata.explicitUrlSigningKeyInvalid).toBe(true)
  })

  test('never includes key material in the payload', async () => {
    const { describeJwtJwksMisconfiguration, freezeJwksConfig } = await import('./config')
    const jwks = freezeJwksConfig({
      keys: [{ kty: 'RSA', n: 'nnnnnnn', e: 'AQAB', d: 'super-secret', kid: 'kid-x' }] as never,
    })
    const result = describeJwtJwksMisconfiguration(jwks, 'HS512')
    const serialized = JSON.stringify(result)
    expect(serialized).not.toContain('nnnnnnn')
    expect(serialized).not.toContain('super-secret')
    expect(serialized).not.toContain('kid-x')
    expect(serialized).not.toContain('AQAB')
  })
})

describe('JWT_JWKS env auto-selection', () => {
  afterEach(() => {
    // `getConfig` carries a module-level `jwtJwksMisconfigWarned` flag that
    // suppresses repeated warnings within a process. Reset between tests so
    // the mis-config warning assertion is reliable.
    vi.resetModules()
  })

  test('auto-populates urlSigningKey from a signing-capable oct key', async () => {
    setConfigEnv({
      JWT_JWKS: JSON.stringify({ keys: [{ kty: 'oct', k: 'secret-key' }] }),
    })
    const { getConfig } = await import('./config')
    const jwks = getConfig({ reload: true }).jwtJWKS!
    expect(jwks.urlSigningKey).toEqual({ kty: 'oct', k: 'secret-key' })
  })

  test('auto-populates urlSigningKey from a P-256 EC signing key', async () => {
    setConfigEnv({
      JWT_JWKS: JSON.stringify({
        keys: [{ kty: 'EC', crv: 'P-256', d: 'priv', x: 'xv', y: 'yv' }],
      }),
    })
    const { getConfig } = await import('./config')
    const jwks = getConfig({ reload: true }).jwtJWKS!
    expect(jwks.urlSigningKey).toEqual({
      kty: 'EC',
      crv: 'P-256',
      d: 'priv',
      x: 'xv',
      y: 'yv',
    })
  })

  test('preserves an explicit urlSigningKey', async () => {
    setConfigEnv({
      JWT_JWKS: JSON.stringify({
        keys: [
          { kty: 'oct', k: 'first' },
          { kty: 'oct', k: 'second' },
        ],
        urlSigningKey: { kty: 'oct', k: 'explicit' },
      }),
    })
    const { getConfig } = await import('./config')
    const jwks = getConfig({ reload: true }).jwtJWKS!
    expect(jwks.urlSigningKey).toEqual({ kty: 'oct', k: 'explicit' })
  })

  test('leaves urlSigningKey undefined when no key qualifies', async () => {
    setConfigEnv({
      JWT_JWKS: JSON.stringify({ keys: [{ kty: 'RSA', n: 'n', e: 'AQAB' }] }),
    })
    const { getConfig } = await import('./config')
    const jwks = getConfig({ reload: true }).jwtJWKS!
    expect(jwks.urlSigningKey).toBeUndefined()
  })

  test('warns on mis-config and leaves the config loadable', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined)
    try {
      setConfigEnv({
        JWT_JWKS: JSON.stringify({
          keys: [{ kty: 'RSA', n: 'n', e: 'AQAB' }],
        }),
      })
      const { getConfig } = await import('./config')
      getConfig({ reload: true })
      expect(warn).toHaveBeenCalledTimes(1)
      const [message, metadata] = warn.mock.calls[0]
      expect(String(message)).toContain('[Config]')
      expect(metadata).toMatchObject({ keyCount: 1, keyTypes: ['RSA'] })
    } finally {
      warn.mockRestore()
    }
  })
})
