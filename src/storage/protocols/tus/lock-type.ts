/**
 * Where the lock of a TUS upload lives.
 * - `postgres`: an advisory lock on the tenant database, held by a transaction for as long
 *   as the request runs (`PgLocker`). The default, and the only driver of older releases.
 * - `postgres-v2`: a row in the `tus_locks` table of the tenant database (`MetastoreLocker`
 *   on Postgres), written through the tenant's connection pool. No connection is held
 *   while the request runs.
 * - `dynamodb`: an item in a DynamoDB table (`MetastoreLocker` on DynamoDB).
 * - `s3`: an object in the storage bucket (`S3Locker`).
 */
export type TusLockDriver = 'postgres' | 'postgres-v2' | 'dynamodb' | 's3'

/**
 * The order the locks of one request are taken in, whatever order they were written in.
 * Instances that hold the same drivers must take them in the same order, or two requests
 * could each hold one lock and wait for the other. `postgres` comes last: it keeps a
 * tenant connection for as long as it waits.
 */
const ACQUIRE_ORDER: readonly TusLockDriver[] = ['dynamodb', 'postgres-v2', 's3', 'postgres']

const DRIVER_NAMES = new Map<string, TusLockDriver>([
  ['postgres', 'postgres'],
  ['postgres-v1', 'postgres'],
  ['postgres-v2', 'postgres-v2'],
  ['dynamodb', 'dynamodb'],
  ['s3', 's3'],
])

/**
 * Reads `TUS_LOCK_TYPE`: one driver, or several joined by `+`. A request then takes the
 * lock of every driver named, which is how a fleet moves from one driver to another:
 * `a` → `a+b` → `b`, one deploy each, so that instances of neighbouring deploys always
 * share a lock.
 */
export function parseTusLockType(value: string): TusLockDriver[] {
  const drivers = new Set<TusLockDriver>()

  for (const name of value.split('+')) {
    const driver = DRIVER_NAMES.get(name.trim().toLowerCase())
    if (!driver) {
      throw new Error(
        `TUS_LOCK_TYPE "${value}" is not supported: use ${[...DRIVER_NAMES.keys()].join(', ')}, or several joined by "+"`
      )
    }
    if (drivers.has(driver)) {
      throw new Error(`TUS_LOCK_TYPE "${value}" names the ${driver} driver twice`)
    }
    drivers.add(driver)
  }

  return ACQUIRE_ORDER.filter((driver) => drivers.has(driver))
}
