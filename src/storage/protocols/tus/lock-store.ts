/**
 * Storage contract behind the TUS upload locker (`DynamoLocker`).
 *
 * One record per lock key. Every method touches that single record and every write is
 * conditional, so the backend needs exactly two things: an atomic compare-and-write on one
 * record and a read that reflects every write acknowledged before it started. DynamoDB is
 * the production implementation (`DynamoLockStore`).
 *
 * Contract shared by all methods:
 * - A returned value means the backend answered. It never means "probably".
 * - Anything else (timeout, network error, throttling, abort) rejects. The caller treats a
 *   rejection as "outcome unknown": the write may or may not have been applied.
 * - `signal` aborts the call; the promise then rejects.
 */
export interface LockRecord {
  /** Token of the acquisition that currently holds the lock. */
  owner: string
  /** Counter the holder bumps to answer a release request. Starts at 0. */
  heartbeat: number
  /** A waiting request asked the holder to finish. Stays set until the record is replaced. */
  releaseRequested: boolean
}

export interface LockStoreCallOptions {
  signal?: AbortSignal
}

export type AcquireResult =
  | { acquired: true }
  /**
   * `holder` is the record that blocked the acquire. Left out when the backend cannot return
   * it with the failed write; the caller then reads it.
   */
  | { acquired: false; holder?: LockRecord }

/**
 * - `released`: the record was held by `owner` and is now gone.
 * - `missing`: there was no record.
 * - `not-owner`: the record belongs to another owner and was left untouched.
 */
export type ReleaseResult = 'released' | 'missing' | 'not-owner'

export interface LockStore {
  /** Creates the record with `heartbeat` 0 when none exists. */
  acquire(
    input: { key: string; owner: string; tenant?: string },
    options?: LockStoreCallOptions
  ): Promise<AcquireResult>

  /**
   * Marks the record as "release requested" when it is held by `owner` and not marked yet.
   * Resolves true only when this call set the mark.
   */
  requestRelease(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<boolean>

  /** Strongly consistent read. Undefined when there is no record. */
  read(key: string, options?: LockStoreCallOptions): Promise<LockRecord | undefined>

  /** Bumps `heartbeat` when the record is held by `owner`. False when it is not. */
  heartbeat(input: { key: string; owner: string }, options?: LockStoreCallOptions): Promise<boolean>

  /**
   * Replaces the record with a fresh one for `owner` (`heartbeat` 0, no release request) when
   * it is still exactly `(seenOwner, seenHeartbeat)`. False when it is not.
   */
  takeover(
    input: {
      key: string
      owner: string
      tenant?: string
      seenOwner: string
      seenHeartbeat: number
    },
    options?: LockStoreCallOptions
  ): Promise<boolean>

  /** Deletes the record when it is held by `owner`. */
  release(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<ReleaseResult>

  /**
   * Pushes the record's garbage-collection deadline forward when it is held by `owner`.
   * False when it is not. Backends without expiry resolve true for a held record.
   */
  refreshTtl(
    input: { key: string; owner: string },
    options?: LockStoreCallOptions
  ): Promise<boolean>

  /** Frees the backend's resources. Calls made afterwards may reject. */
  close?(): void | Promise<void>
}
