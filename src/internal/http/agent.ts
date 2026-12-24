import {
  httpPoolBusySockets,
  httpPoolErrors,
  httpPoolFreeSockets,
  httpPoolPendingRequests,
} from '@internal/monitoring/metrics'
import { Agent } from 'undici'
import { getConfig } from '../../config'

const { region } = getConfig()

const CONNECT_TIMEOUT_MS = 5000
const KEEP_ALIVE_TIMEOUT_MS = 1000 * 15
const TIMEOUT_ERROR_CODES = new Set([
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT',
  'ETIMEDOUT',
])
// Idle sockets expiring and the pool shutting down are not failures.
const EXPECTED_DISCONNECT_CODES = new Set(['UND_ERR_INFO', 'UND_ERR_DESTROYED', 'UND_ERR_CLOSED'])

export interface InstrumentedAgent {
  dispatcher: Agent
  monitor: () => NodeJS.Timeout
  close: () => void
}

export interface AgentStats {
  busySocketCount: number
  freeSocketCount: number
  pendingRequestCount: number
  errorSocketCount: number
  timeoutSocketCount: number
  createSocketErrorCount: number
}

interface AgentErrorCounters {
  errorSocketCount: number
  timeoutSocketCount: number
  createSocketErrorCount: number
}

type PoolStats = Agent['stats'][string]

/**
 * Creates an instrumented agent
 * Adding metrics to the agent
 */
export function createAgent(name: string, options: { maxSockets: number }): InstrumentedAgent {
  const dispatcher = new Agent({
    connections: options.maxSockets,
    pipelining: 1,
    keepAliveTimeout: KEEP_ALIVE_TIMEOUT_MS,
    connect: { timeout: CONNECT_TIMEOUT_MS },
    allowH2: false,
  })
  const errors: AgentErrorCounters = {
    errorSocketCount: 0,
    timeoutSocketCount: 0,
    createSocketErrorCount: 0,
  }
  dispatcher.on('connectionError', (_origin, _targets, error) => {
    errors.createSocketErrorCount++
    countSocketError(errors, error)
  })
  dispatcher.on('disconnect', (_origin, _targets, error) => {
    if (!EXPECTED_DISCONNECT_CODES.has(getErrorCode(error))) countSocketError(errors, error)
  })
  let watcher: NodeJS.Timeout | undefined = undefined

  return {
    dispatcher,
    monitor: () => {
      watcher ??= watchAgent(name, dispatcher, errors)
      return watcher
    },
    close: () => {
      if (watcher) {
        clearInterval(watcher)
        watcher = undefined
      }
    },
  }
}

function getErrorCode(error: unknown): string {
  const code = (error as { code?: unknown } | null)?.code
  return typeof code === 'string' ? code : ''
}

function countSocketError(errors: AgentErrorCounters, error: unknown) {
  if (TIMEOUT_ERROR_CODES.has(getErrorCode(error))) {
    errors.timeoutSocketCount++
  } else {
    errors.errorSocketCount++
  }
}

/**
 * Updates HTTP agent metrics
 */
function updateHttpAgentMetrics(name: string, protocol: string, stats: AgentStats) {
  const baseAttrs = { name, protocol }

  httpPoolBusySockets.record(stats.busySocketCount, baseAttrs)
  httpPoolFreeSockets.record(stats.freeSocketCount, baseAttrs)
  httpPoolPendingRequests.record(stats.pendingRequestCount, { name, region })
  httpPoolErrors.record(stats.errorSocketCount, { ...baseAttrs, type: 'socket_error' })
  httpPoolErrors.record(stats.timeoutSocketCount, { ...baseAttrs, type: 'timeout_socket_error' })
  httpPoolErrors.record(stats.createSocketErrorCount, { ...baseAttrs, type: 'create_socket_error' })
}

function watchAgent(name: string, agent: Agent, errors: AgentErrorCounters) {
  return setInterval(() => {
    updateHttpAgentMetrics(name, 'https', gatherHttpAgentStats(agent.stats, errors))
  }, 5000).unref()
}

// Function to update metrics based on the current status of the agent
export function gatherHttpAgentStats(
  status: Record<string, PoolStats>,
  errors: AgentErrorCounters = {
    errorSocketCount: 0,
    timeoutSocketCount: 0,
    createSocketErrorCount: 0,
  }
): AgentStats {
  let busySocketCount = 0
  let freeSocketCount = 0
  let pendingRequestCount = 0

  for (const origin in status) {
    const stats = status[origin]
    busySocketCount += stats.running
    // A single client has no free count: it is free when connected and idle.
    freeSocketCount += 'free' in stats ? stats.free : stats.connected && !stats.running ? 1 : 0
    pendingRequestCount += stats.pending
  }

  return {
    busySocketCount,
    freeSocketCount,
    pendingRequestCount,
    errorSocketCount: errors.errorSocketCount,
    timeoutSocketCount: errors.timeoutSocketCount,
    createSocketErrorCount: errors.createSocketErrorCount,
  }
}
