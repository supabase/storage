import { it } from 'vitest'
import { getAcceptanceConfig } from './config'

/**
 * `it.concurrent` for tests that mostly wait (on cache propagation, webhooks, etc.) and only
 * touch their own resources, so they can overlap safely.
 *
 * Falls back to sequential `it` when the usage ledger is on, since its per-test byte checkpoint
 * assumes one test at a time.
 */
export const itConcurrent = getAcceptanceConfig().usageLedgerUrl ? it : it.concurrent
