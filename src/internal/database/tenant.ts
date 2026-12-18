import {
  CACHE_LOOKUP_WITHOUT_METRICS,
  createLruCache,
  DEFAULT_CACHE_PURGE_STALE_INTERVAL_MS,
  DEFAULT_CACHE_TTL_JITTER_RATIO,
  TENANT_CONFIG_CACHE_NAME,
} from '@internal/cache'
import { lastLocalMigrationName } from '@internal/database/migrations/files'
import {
  highestKnownMigrationName,
  isDBMigrationName,
  isUnrecognizedMigration,
} from '@internal/database/migrations/guards'
import { ERRORS } from '@internal/errors'
import { logger, logSchema } from '@internal/monitoring'
import {
  S3CredentialsManager,
  S3CredentialsManagerStorePg,
} from '@storage/protocols/s3/credentials'
import { JWTPayload } from 'jose'
import {
  EMPTY_JWKS_CONFIG,
  freezeJwksConfig,
  getConfig,
  JwksConfig,
  JwksConfigKey,
  UrlSigningJwksConfigKey,
} from '../../config'
import { decrypt, jwkSupportsPublic, toPublicJwk } from '../auth'
import { JWKSManager, JWKSManagerStorePg } from '../auth/jwks'
import { createInvalidatableSingleFlightByKey } from '../concurrency'
import { isStringMessage, PubSubAdapter } from '../pubsub'
import { DBMigration } from './migrations/types'
import { multitenantPgExecutor } from './multitenant-pg'
import { TenantConfigStorePg } from './tenant-store-pg'

interface TenantConfig {
  anonKey?: string
  databaseUrl: string
  databasePoolUrl?: string
  maxConnections?: number
  fileSizeLimit: number
  features: Features
  jwtSecret: string
  jwks?: { keys: JwksConfigKey[] } | null
  serviceKey: string
  serviceKeyPayload: {
    role: string
  }
  deleteObjectsLimit?: number
  migrationVersion?: keyof typeof DBMigration
  /** The recorded version is unknown to this binary, so a newer release already migrated past it. */
  migrationVersionAhead?: boolean
  migrationStatus?: TenantMigrationStatus
  syncMigrationsDone?: boolean
  tracingMode?: string
  disableEvents?: string[]
  subscriptionTier?: string
  webhook?: TenantWebhookConfig
  updatedAtUs?: string
}

export interface TenantWebhookConfig {
  url: string
  secret?: string
  buckets?: string[]
  prefixes?: string[]
  events?: string[]
}

type GetTenantConfigOptions = {
  recordMetrics?: boolean
}

type LegacyJwksConfig = NonNullable<TenantConfig['jwks']>

export interface Features {
  vectorBuckets: {
    enabled: boolean
    maxBuckets: number
    maxIndexes: number
  }
  imageTransformation: {
    enabled: boolean
    maxResolution?: number | null
  }
  s3Protocol: {
    enabled: boolean
  }
  purgeCache: {
    enabled: boolean
  }
  icebergCatalog: {
    enabled: boolean
    maxNamespaces: number
    maxTables: number
    maxCatalogs: number
  }
  objectVersioning: {
    enabled: boolean
  }
}

export enum TenantMigrationStatus {
  COMPLETED = 'COMPLETED',
  FAILED = 'FAILED',
  FAILED_STALE = 'FAILED_STALE',
}

const { isMultitenant, dbServiceRole, dbMigrationFreezeAt, storageVersioningEnabled } = getConfig()

const tenantConfigCache = createLruCache<string, TenantConfig>(TENANT_CONFIG_CACHE_NAME, {
  max: getConfig().caches.tenantConfig.maxEntries,
  ttl: getConfig().caches.tenantConfig.ttlMs,
  ttlJitterRatio: DEFAULT_CACHE_TTL_JITTER_RATIO,
  allowStale: false,
  purgeStaleIntervalMs: DEFAULT_CACHE_PURGE_STALE_INTERVAL_MS,
})

const tenantConfigSingleFlight = createInvalidatableSingleFlightByKey<TenantConfig>()

export const jwksManager = new JWKSManager(new JWKSManagerStorePg(multitenantPgExecutor))

export const s3CredentialsManager = new S3CredentialsManager(
  new S3CredentialsManagerStorePg(multitenantPgExecutor)
)

const tenantConfigStorePg = new TenantConfigStorePg(multitenantPgExecutor)

// Cache merged legacy JWKS objects by the active + legacy config object identities
// so repeated reads reuse a stable merged object without mutating either input.
const mergedTenantJwksCache = new WeakMap<JwksConfig, WeakMap<LegacyJwksConfig, JwksConfig>>()
const singleTenantUrlSigningJwksCache = new WeakMap<JwksConfig, JwksConfig>()

function getUsableUrlSigningKey(jwks: JwksConfig): UrlSigningJwksConfigKey | undefined {
  const key = jwks.urlSigningKey
  return typeof key?.kid === 'string' && key.kid.length > 0 ? key : undefined
}

function getSingleTenantUrlSigningJwks(jwks: JwksConfig): JwksConfig {
  const urlSigningKey = getUsableUrlSigningKey(jwks)
  if (!urlSigningKey) {
    return EMPTY_JWKS_CONFIG
  }

  const cached = singleTenantUrlSigningJwksCache.get(jwks)
  if (cached) {
    return cached
  }

  const urlSigningJwks = freezeJwksConfig({ keys: [urlSigningKey] })
  singleTenantUrlSigningJwksCache.set(jwks, urlSigningJwks)
  return urlSigningJwks
}

function getSingleTenantJwtConfig(): {
  secret: string
  jwks: JwksConfig
} {
  const { jwtSecret, jwtJWKS } = getConfig()
  const jwks = jwtJWKS || EMPTY_JWKS_CONFIG

  return {
    secret: jwtSecret,
    jwks,
  }
}

async function getSingleTenantServiceKeyUser(): Promise<{
  jwt: string
  payload: { role: string } & JWTPayload
}> {
  const { serviceKeyAsync, dbServiceRole } = getConfig()

  return {
    jwt: await serviceKeyAsync,
    payload: {
      role: dbServiceRole,
    },
  }
}

function mergeTenantJwksWithLegacyKeys(
  tenantJwks: JwksConfig,
  legacyJwks: LegacyJwksConfig
): JwksConfig {
  let mergedByLegacyJwks = mergedTenantJwksCache.get(tenantJwks)

  if (!mergedByLegacyJwks) {
    mergedByLegacyJwks = new WeakMap<LegacyJwksConfig, JwksConfig>()
    mergedTenantJwksCache.set(tenantJwks, mergedByLegacyJwks)
  }

  const cachedMergedJwks = mergedByLegacyJwks.get(legacyJwks)
  if (cachedMergedJwks) {
    return cachedMergedJwks
  }

  const mergedJwks = freezeJwksConfig({
    ...tenantJwks,
    keys: [...tenantJwks.keys, ...legacyJwks.keys],
  })

  mergedByLegacyJwks.set(legacyJwks, mergedJwks)

  return mergedJwks
}

/**
 * Deletes tenants config from the in-memory cache
 * @param tenantId
 */
export function deleteTenantConfig(tenantId: string): void {
  tenantConfigSingleFlight.invalidate(tenantId)
  tenantConfigCache.delete(tenantId)
}

export function clearTenantConfigs(): void {
  tenantConfigSingleFlight.invalidateAll()
  tenantConfigCache.clear()
}

/**
 * Queries the tenant config from the multi-tenant database and stores them in a local cache
 * for quick subsequent access
 * @param tenantId
 */
export async function getTenantConfig(
  tenantId: string,
  options?: GetTenantConfigOptions
): Promise<TenantConfig> {
  if (!tenantId) {
    throw ERRORS.InvalidTenantId()
  }

  const cachedConfig = tenantConfigCache.get(tenantId, options)
  if (cachedConfig !== undefined) {
    return cachedConfig
  }

  return tenantConfigSingleFlight(tenantId, {
    load: async () => {
      const tenant = await getTenantConfigRow(tenantId)

      if (!tenant) {
        throw ERRORS.MissingTenantConfig(tenantId)
      }
      const {
        anon_key,
        database_url,
        file_size_limit,
        jwt_secret,
        jwks,
        service_key,
        feature_purge_cache,
        feature_image_transformation,
        feature_s3_protocol,
        feature_iceberg_catalog,
        feature_iceberg_catalog_max_catalogs,
        feature_iceberg_catalog_max_namespaces,
        feature_iceberg_catalog_max_tables,
        feature_vector_buckets,
        feature_vector_buckets_max_buckets,
        feature_vector_buckets_max_indexes,
        feature_object_versioning,
        image_transformation_max_resolution,
        database_pool_url,
        max_connections,
        delete_objects_limit,
        migrations_version,
        migrations_status,
        tracing_mode,
        disable_events,
        subscription_tier,
        webhook_url,
        webhook_secret,
        webhook_buckets,
        webhook_prefixes,
        webhook_events,
      } = tenant

      const serviceKey = decrypt(service_key)
      const jwtSecret = decrypt(jwt_secret)

      const migrationVersionAhead = isUnrecognizedMigration(migrations_version)
      if (migrationVersionAhead) {
        logSchema.warning(logger, '[Migrations] Tenant migration unrecognized by this binary', {
          type: 'migrations',
          project: tenantId,
          metadata: JSON.stringify({
            recordedMigration: migrations_version,
            highestKnownMigration: highestKnownMigrationName(),
          }),
        })
      }

      const config = {
        anonKey: decrypt(anon_key),
        databaseUrl: decrypt(database_url),
        databasePoolUrl: database_pool_url ? decrypt(database_pool_url) : undefined,
        fileSizeLimit: Number(file_size_limit),
        jwtSecret,
        jwks: jwks ? { keys: jwks.keys ?? [] } : jwks,
        serviceKey,
        serviceKeyPayload: { role: dbServiceRole },
        maxConnections: max_connections ? Number(max_connections) : undefined,
        deleteObjectsLimit:
          delete_objects_limit === null ||
          delete_objects_limit === undefined ||
          delete_objects_limit <= 0
            ? undefined
            : Number(delete_objects_limit),
        features: {
          imageTransformation: {
            enabled: Boolean(feature_image_transformation),
            maxResolution: image_transformation_max_resolution,
          },
          s3Protocol: {
            enabled: Boolean(feature_s3_protocol),
          },
          purgeCache: {
            enabled: Boolean(feature_purge_cache),
          },
          icebergCatalog: {
            enabled: Boolean(feature_iceberg_catalog),
            maxNamespaces: feature_iceberg_catalog_max_namespaces ?? 0,
            maxTables: feature_iceberg_catalog_max_tables ?? 0,
            maxCatalogs: feature_iceberg_catalog_max_catalogs ?? 0,
          },
          vectorBuckets: {
            enabled: Boolean(feature_vector_buckets),
            maxBuckets: feature_vector_buckets_max_buckets ?? 0,
            maxIndexes: feature_vector_buckets_max_indexes ?? 0,
          },
          objectVersioning: {
            enabled: Boolean(feature_object_versioning),
          },
        },
        // Present an ahead version as the newest one this binary understands.
        migrationVersion: migrationVersionAhead
          ? highestKnownMigrationName()
          : (migrations_version as keyof typeof DBMigration | undefined),
        migrationVersionAhead,
        migrationStatus: migrations_status as TenantMigrationStatus | undefined,
        migrationsRun: false,
        tracingMode: tracing_mode ?? undefined,
        disableEvents: disable_events ?? undefined,
        subscriptionTier: subscription_tier ?? undefined,
        webhook: webhook_url
          ? {
              url: webhook_url,
              secret: webhook_secret ? decrypt(webhook_secret) : undefined,
              buckets: webhook_buckets ?? undefined,
              prefixes: webhook_prefixes ?? undefined,
              events: webhook_events ?? undefined,
            }
          : undefined,
        updatedAtUs: tenant.updated_at_us ?? undefined,
      }
      return config
    },
    retry: () => getTenantConfig(tenantId, CACHE_LOOKUP_WITHOUT_METRICS),
    commit: (config) => tenantConfigCache.set(tenantId, config),
  })
}

function getTenantConfigRow(tenantId: string) {
  return tenantConfigStorePg.findById(tenantId)
}

export async function getServiceKeyUser(tenantId: string) {
  if (isMultitenant) {
    const tenant = await getTenantConfig(tenantId)

    return {
      jwt: tenant.serviceKey,
      payload: tenant.serviceKeyPayload,
    }
  }

  return getSingleTenantServiceKeyUser()
}

/**
 * Get the service key from the tenant config
 * @param tenantId
 */
export async function getServiceKey(tenantId: string): Promise<string> {
  const { serviceKey } = await getTenantConfig(tenantId)
  return serviceKey
}

enum Capability {
  LIST_V2 = 'list_V2',
  ICEBERG_CATALOG = 'iceberg_catalog',
  OBJECT_VERSIONING = 'object_versioning',
}

/**
 * Get the capabilities for a specific tenant
 * @param tenantId
 */
export async function getTenantCapabilities(tenantId: string) {
  const capabilities: Record<Capability, boolean> = {
    [Capability.LIST_V2]: false,
    [Capability.ICEBERG_CATALOG]: false,
    [Capability.OBJECT_VERSIONING]: false,
  }

  let latestMigrationName = dbMigrationFreezeAt || (await lastLocalMigrationName())
  let objectVersioningEnabled = storageVersioningEnabled

  if (isMultitenant) {
    const { migrationVersion, features } = await getTenantConfig(tenantId)
    latestMigrationName = migrationVersion || 'initialmigration'
    objectVersioningEnabled = storageVersioningEnabled || features.objectVersioning.enabled
  }

  if (DBMigration[latestMigrationName] >= DBMigration['optimise-existing-functions']) {
    capabilities[Capability.LIST_V2] = true
  }

  if (DBMigration[latestMigrationName] >= DBMigration['iceberg-catalog-flag-on-buckets']) {
    capabilities[Capability.ICEBERG_CATALOG] = true
  }

  if (
    objectVersioningEnabled &&
    DBMigration[latestMigrationName] >= DBMigration['unlock-object-versioning']
  ) {
    capabilities[Capability.OBJECT_VERSIONING] = true
  }

  return capabilities
}

/**
 * Check if a tenant has a specific feature enabled
 *
 * @param tenantId
 * @param feature
 */
export async function tenantHasFeature(
  tenantId: string,
  feature: keyof Features
): Promise<boolean> {
  if (!isMultitenant) {
    return true // single tenant always has all features
  }

  const { features } = await getTenantConfig(tenantId)
  return features ? features[feature].enabled : false
}

async function getTenantJwks(tenantId: string): Promise<{
  secret: string
  jwks: JwksConfig
  urlSigningJwks: JwksConfig
}> {
  if (isMultitenant) {
    const config = await getTenantConfig(tenantId)
    const tenantJwks = await jwksManager.getJwksTenantConfig(tenantId)
    const jwks = config.jwks?.keys
      ? mergeTenantJwksWithLegacyKeys(tenantJwks, config.jwks)
      : tenantJwks

    return {
      secret: config.jwtSecret,
      jwks,
      urlSigningJwks: tenantJwks.urlSigningJwks ?? EMPTY_JWKS_CONFIG,
    }
  }

  const { secret, jwks } = getSingleTenantJwtConfig()
  return {
    secret,
    jwks,
    urlSigningJwks: getSingleTenantUrlSigningJwks(jwks),
  }
}

/**
 * Get the jwt key from the tenant config
 * @param tenantId
 */
export async function getJwtSecret(tenantId: string): Promise<{
  secret: string
  urlSigningKey: string | UrlSigningJwksConfigKey
  jwks: JwksConfig
  urlSigningJwks: JwksConfig
}> {
  const { secret, jwks, urlSigningJwks } = await getTenantJwks(tenantId)
  const urlSigningKey = getUsableUrlSigningKey(jwks) || secret
  return { secret, urlSigningKey, jwks, urlSigningJwks }
}

/**
 * Get the public URL-signing jwks for a tenant, suitable for exposing on a public jwks endpoint.
 * Symmetric (oct) keys have no public form and are excluded; asymmetric keys are reduced
 * to their public components only.
 * @param tenantId
 */
export async function getPublicJwks(tenantId: string): Promise<JwksConfigKey[]> {
  const { urlSigningJwks } = await getTenantJwks(tenantId)

  const publicJwks: JwksConfigKey[] = []
  for (const jwk of urlSigningJwks.keys) {
    if (jwkSupportsPublic(jwk)) {
      publicJwks.push(toPublicJwk(jwk))
    }
  }
  return publicJwks
}

/**
 * Get the file size limit from the tenant config
 * @param tenantId
 */
export async function getFileSizeLimit(tenantId: string): Promise<number> {
  const { fileSizeLimit } = await getTenantConfig(tenantId)
  return fileSizeLimit
}

/**
 * Get the maximum objects allowed per bulk object request for a tenant.
 * Undefined means the tenant uses the service default.
 * @param tenantId
 */
export async function getDeleteObjectsLimit(tenantId: string): Promise<number | undefined> {
  const { deleteObjectsLimit } = await getTenantConfig(tenantId)
  return deleteObjectsLimit
}

/**
 * Get features flags config for a specific tenant
 * @param tenantId
 */
export async function getFeatures(tenantId: string): Promise<Features> {
  const { features } = await getTenantConfig(tenantId)
  return features
}

const TENANTS_UPDATE_CHANNEL = 'tenants_update'
const TENANTS_MIGRATIONS_UPDATE_CHANNEL = 'tenants_migrations_update'

type TenantMigrationUpdate = {
  type: 'update'
  migrationVersion: keyof typeof DBMigration | null
  migrationStatus: TenantMigrationStatus | null
  updatedAtUs: string
}

function isTenantMigrationUpdate(
  message: Record<string, unknown>
): message is TenantMigrationUpdate {
  const { type, migrationVersion, migrationStatus, updatedAtUs } = message
  return (
    type === 'update' &&
    (migrationVersion === null || isDBMigrationName(migrationVersion)) &&
    (migrationStatus === null || typeof migrationStatus === 'string') &&
    typeof updatedAtUs === 'string' &&
    /^-?\d{1,20}$/.test(updatedAtUs)
  )
}

function onTenantMigrationNotification(payload: unknown): void {
  if (!payload || typeof payload !== 'object') return
  const message = payload as Record<string, unknown>
  if (typeof message.tenantId !== 'string') return

  const config = tenantConfigCache.peek(message.tenantId)
  if (config?.updatedAtUs !== undefined && isTenantMigrationUpdate(message)) {
    // updated_at strictly increases per row, so an equal or older value is already cached.
    if (BigInt(message.updatedAtUs) > BigInt(config.updatedAtUs)) {
      Object.assign(config, {
        migrationVersion: message.migrationVersion,
        migrationVersionAhead: false,
        migrationStatus: message.migrationStatus,
        syncMigrationsDone: false,
        updatedAtUs: message.updatedAtUs,
      })
    }
    return
  }
  deleteTenantConfig(message.tenantId)
}

/**
 * Get per-tenant webhook delivery configuration if multitenancy is enabled and configured.
 * @param tenantId
 */
export async function getTenantWebhook(tenantId: string): Promise<TenantWebhookConfig | undefined> {
  if (!getConfig().isMultitenant) {
    return undefined
  }

  const { webhook } = await getTenantConfig(tenantId)
  return webhook
}

/**
 * Keeps the in memory config cache up to date
 */
export async function listenForTenantUpdate(pubSub: PubSubAdapter): Promise<void> {
  await pubSub.subscribe(TENANTS_UPDATE_CHANNEL, (cacheKey) => {
    if (!isStringMessage(cacheKey)) {
      return
    }

    void onTenantConfigChange(cacheKey)
  })
  await pubSub.subscribe(TENANTS_MIGRATIONS_UPDATE_CHANNEL, onTenantMigrationNotification)
  pubSub.on('reconnected', clearTenantConfigs)
  await s3CredentialsManager.listenForTenantUpdate(pubSub)
  await jwksManager.listenForTenantUpdate(pubSub)
}

/**
 * Invalidates the tenant config so the next lookup loads current settings.
 * @param cacheKey
 */
export function onTenantConfigChange(cacheKey: string): void {
  deleteTenantConfig(cacheKey)
}
