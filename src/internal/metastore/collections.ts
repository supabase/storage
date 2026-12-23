import { collection, type Row, t } from './client'

/** The lock table on DynamoDB, unless `TUS_LOCK_DYNAMODB_TABLE` names another. */
export const DEFAULT_TUS_LOCKS_TABLE = 'storage-tus-locks'

/** Where the tenant migrations put the metastore's tables in a tenant database. */
export const TENANT_METASTORE_SCHEMA = 'storage'
export const TENANT_TUS_LOCKS_TABLE = 'tus_locks'

/**
 * The lock records of the TUS upload locker, one row per upload id.
 *
 * `ttl` is epoch seconds and exists for garbage collection only: nothing reads it to decide
 * who holds a lock. That is why it is a plain column and not the collection's expiry
 * column, which would make readers compare it to their clock.
 *
 * A lock that is released deletes its row. A row stays behind only when its holder died,
 * until the same upload is locked again. DynamoDB deletes such a row once it is past
 * `ttl`. Postgres deletes nothing by itself, and nothing removes these rows there yet.
 */
export function tusLocksCollection(table: string = DEFAULT_TUS_LOCKS_TABLE) {
  return collection({
    table,
    columns: {
      /**
       * Hash of the whole upload id (`tenant/bucket/object/version`). The tenant is part of
       * what is hashed, so one table serves every tenant without two of them sharing a row.
       */
      id: t.string().column('pk'),
      /** Token of the acquisition that holds the lock. */
      owner: t.string(),
      /** Set by a waiting request to ask the holder to finish. Stays until the row is replaced. */
      releaseRequestedAt: t.integer().optional(),
      /** For debugging. Tenants are told apart by `id`, not by this column. */
      tenant: t.string().optional(),
      ttl: t.integer(),
    },
    key: ['id'],
  })
}

export type TusLocksCollection = ReturnType<typeof tusLocksCollection>
export type TusLockRow = Row<TusLocksCollection>
