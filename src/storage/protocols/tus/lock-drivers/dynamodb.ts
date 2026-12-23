import { createMetastore, defineCollections } from '@internal/metastore'
import { createDynamoClient, dynamodb } from '@internal/metastore/adapters/dynamodb'
import { logger, logSchema } from '@internal/monitoring'
import { getConfig } from '../../../../config'
import { DEFAULT_TUS_LOCKS_TABLE, MetastoreLocker, tusLocksCollection } from '../metastore-locker'
import { configuredLockTimings, MetastoreLockDriver } from './metastore'

/** Schema changes of the metastore's DynamoDB tables, one JSON file each. */
const MIGRATIONS_DIRECTORY = './migrations/metastore'

/**
 * `dynamodb`: an item in a DynamoDB table (`MetastoreLocker`).
 *
 * With `TUS_LOCK_DYNAMODB_CREATE_TABLE` (local and self-hosted) the migration files are
 * applied at startup and the table must then match the locker. Without it the table belongs
 * to infrastructure code: this instance only compares it with what the locker expects and
 * logs what differs.
 */
export class DynamoLockDriver extends MetastoreLockDriver {
  static async start(): Promise<DynamoLockDriver> {
    const {
      tusLockDynamoTable: table,
      tusLockDynamoRegion,
      tusLockDynamoEndpoint,
      tusLockDynamoAccessKeyId,
      tusLockDynamoSecretAccessKey,
      tusLockDynamoCreateTable,
      tusLockDynamoVerify,
    } = getConfig()

    const metastore = createMetastore({
      adapter: dynamodb({
        client: createDynamoClient({
          region: tusLockDynamoRegion,
          endpoint: tusLockDynamoEndpoint,
          credentials:
            tusLockDynamoAccessKeyId && tusLockDynamoSecretAccessKey
              ? {
                  accessKeyId: tusLockDynamoAccessKeyId,
                  secretAccessKey: tusLockDynamoSecretAccessKey,
                }
              : undefined,
        }),
        migrations: {
          directory: MIGRATIONS_DIRECTORY,
          // The files name the default table. A deployment that renames it keeps its own
          // record of what was applied, so two of them can share one account and region.
          tables: { [DEFAULT_TUS_LOCKS_TABLE]: table },
          migrationsTable: `${table}-migrations`,
        },
        // `ttl` is a plain column of the lock collection, so the startup check is told here
        // that DynamoDB must delete records on it.
        expiryAttributes: { [table]: 'ttl' },
      }),
      collections: defineCollections({ tusLocks: tusLocksCollection(table) }),
      schema: { migrate: tusLockDynamoCreateTable, verify: tusLockDynamoVerify },
      onDrift: (drift) => {
        logSchema.warning(logger, '[TUS] The DynamoDB lock table is not as the locker expects', {
          type: 'tus',
          metadata: JSON.stringify(drift),
        })
      },
      onVerifyError: (error) => {
        logSchema.warning(logger, '[TUS] Could not check the DynamoDB lock table', {
          type: 'tus',
          error,
        })
      },
    })

    try {
      await metastore.start()
    } catch (e) {
      await metastore.close().catch(() => {})
      throw e
    }

    return new DynamoLockDriver(
      new MetastoreLocker({
        locks: metastore.collection('tusLocks'),
        close: () => metastore.close(),
        ...configuredLockTimings(),
      })
    )
  }
}
