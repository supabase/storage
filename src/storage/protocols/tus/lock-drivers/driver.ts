import type { Locker } from '@tus/server'
import type { Database } from '../../../database'

/** What a lock driver may use of the request that asks for a lock. */
export interface LockRequest {
  readonly tenantId: string
  /** The tenant database, as the request reaches it. */
  readonly db: Database
  /** Stops the request at once: no more of its body may reach the store. */
  abort(reason: Error): void
}

/**
 * The upload locks of one backend, started once per process. A driver owns what its locks
 * share between requests, such as a client, and gives each request a locker of its own.
 */
export interface LockDriver {
  forRequest(request: LockRequest): Locker
  /** Closes what the driver keeps open. Locks of requests still running are left alone. */
  close(): Promise<void>
}
