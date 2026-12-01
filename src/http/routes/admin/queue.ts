import { SYSTEM_TENANT } from '@internal/queue'
import { ownDeadLetterQueue } from '@internal/queue/manager'
import {
  getStorageQueue,
  MOVE_TO_SQS_DEFAULT_MINUTES,
  MOVE_TO_SQS_MAX_LANES,
  MoveJobsV10ToSqs,
  MoveJobsV10ToV12,
  MoveJobsV12ToV10,
  outstandingOf,
  REPLAY_DEFAULTS,
  REPLAY_MAX_BATCH_SIZE,
  REPLAY_MAX_LIMIT,
  ReplayDeadLetters,
  storageQueues,
} from '@storage/events'
import { FastifyInstance, RequestGenericInterface } from 'fastify'
import { FromSchema } from 'json-schema-to-ts'
import { getConfig } from '../../../config'
import { registerApiKeyAuth } from '../../plugins/apikey'

const { pgQueueEnable, queueAdapter } = getConfig()

const moveJobsSchema = {
  body: {
    type: 'object',
    properties: {
      // Where to move jobs INTO. `pgboss-v12` / `pgboss-v10` are schema-generation moves
      // between the v1 fleet's pgboss_v10 and v2's pgboss_v12, direct SQL on both sides.
      // `sqs` drains pgboss_v10 into SQS (see storage/events/upgrades/move-jobs-sqs.ts).
      to: {
        type: 'string',
        enum: ['pgboss-v12', 'pgboss-v10', 'sqs'],
      },
      // The rest applies to `sqs` only.
      // Lanes moving at once. Each is a chain of jobs, one round per job.
      parallelism: { type: 'integer', minimum: 1, maximum: MOVE_TO_SQS_MAX_LANES },
      // Jobs one round moves at most: also the most a crashed lane can send twice.
      batchSize: { type: 'integer', minimum: 10, maximum: 1000 },
      // The pause between two rounds of a lane.
      delaySeconds: { type: 'number', minimum: 0, maximum: 900 },
      // How long the move may run. A lane stops at this limit whatever is left in v10.
      maxMinutes: { type: 'integer', minimum: 1, maximum: 1440 },
    },
    required: ['to'],
  },
} as const

interface MoveJobsRequestInterface extends RequestGenericInterface {
  Body: FromSchema<typeof moveJobsSchema.body>
}

/** Every queue whose dead letters can be replayed: those with a dead-letter queue of their own. */
const REPLAYABLE = storageQueues.names().flatMap((queue) => {
  try {
    return [{ queue, deadLetter: ownDeadLetterQueue(storageQueues, queue) }]
  } catch {
    return []
  }
})

const replaySchema = {
  body: {
    type: 'object',
    properties: {
      // The queue to replay onto. Its own dead-letter queue is where the messages come from.
      queue: { type: 'string', enum: REPLAYABLE.map(({ queue }) => queue) },
      // The most dead letters this replay moves, oldest first where the engine knows the order.
      limit: { type: 'integer', minimum: 1, maximum: REPLAY_MAX_LIMIT },
      // The most one round moves.
      batchSize: { type: 'integer', minimum: 1, maximum: REPLAY_MAX_BATCH_SIZE },
      // The pause between two rounds.
      delaySeconds: { type: 'number', minimum: 0, maximum: 900 },
      // A round moves nothing while the queue has this many messages waiting or running: on
      // pg-boss its backlog, in-flight deliveries and due retries; on SQS its backlog, since
      // SQS counts parked retries as in flight. Retries parked for later never count.
      maxBacklog: { type: 'integer', minimum: 1, maximum: REPLAY_MAX_LIMIT },
      // How long the replay may run. It stops at this limit whatever is left.
      maxMinutes: { type: 'integer', minimum: 1, maximum: 1440 },
    },
    required: ['queue', 'limit'],
  },
} as const

interface ReplayRequestInterface extends RequestGenericInterface {
  Body: FromSchema<typeof replaySchema.body>
}

export default async function routes(fastify: FastifyInstance) {
  registerApiKeyAuth(fastify)

  // v2 reshape of the v1 MoveJobs maintenance tool: schedules a backlog move between the
  // pg-boss schema generations (see storage/events/upgrades/move-jobs.ts).
  fastify.post<MoveJobsRequestInterface>(
    '/move',
    { schema: { ...moveJobsSchema, tags: ['queue'] } },
    async (req, reply) => {
      if (!pgQueueEnable) {
        return reply.status(400).send({ message: 'Queue is not enabled' })
      }
      const base = { sbReqId: req.sbReqId, tenant: SYSTEM_TENANT }

      if (req.body.to === 'sqs') {
        if (queueAdapter !== 'sqs') {
          return reply.status(400).send({
            message: `Cannot move jobs to SQS: the running queue adapter is '${queueAdapter}'.`,
          })
        }
        // 3 lanes of 500 jobs every 5s is 300 jobs a second: a 100k backlog in under 6 minutes.
        const {
          parallelism = 3,
          batchSize = 500,
          delaySeconds = 5,
          maxMinutes = MOVE_TO_SQS_DEFAULT_MINUTES,
        } = req.body
        const expiresAt = Date.now() + maxMinutes * 60_000
        const lanes = Array.from(
          { length: parallelism },
          (_, lane) =>
            new MoveJobsV10ToSqs({
              ...base,
              lane,
              batchSize,
              delayMs: Math.round(delaySeconds * 1000),
              // Lanes start on different queues, so the first round spreads over them.
              round: lane,
              expiresAt,
            })
        )
        await getStorageQueue().produce(lanes)

        return reply.send({
          message: `Move jobs to sqs scheduled on ${parallelism} lanes (${batchSize} jobs every ${delaySeconds}s each, for at most ${maxMinutes} minutes)`,
        })
      }

      if (queueAdapter !== 'pgboss') {
        return reply.status(400).send({
          message: `Cannot move jobs: the running queue adapter is '${queueAdapter}'. Moves are between pg-boss schemas.`,
        })
      }

      const event =
        req.body.to === 'pgboss-v12' ? new MoveJobsV10ToV12(base) : new MoveJobsV12ToV10(base)

      await getStorageQueue().produce(event)

      return reply.send({ message: `Move jobs to ${req.body.to} scheduled` })
    }
  )

  // What sits in each dead-letter queue, and how busy the queue it would be replayed onto is
  // right now (what a replay's maxBacklog is measured against). Counts are the engine's
  // sampled gauges: approximate on SQS. On pg-boss, `conflicts` are dead letters a replay could
  // not move because the queue already held a job with the same key: they stay in the
  // dead-letter queue, failed, outside `deadLetters`, and no replay takes them again.
  fastify.get('/dead-letters', { schema: { tags: ['queue'] } }, async (_req, reply) => {
    if (!pgQueueEnable) {
      return reply.status(400).send({ message: 'Queue is not enabled' })
    }
    const storageQueue = getStorageQueue()
    // Two reads: conflicts are counted on the dead-letter queues alone, since that count walks
    // a queue's rows, and a busy queue's rows are mostly its completed history.
    const [busy, held] = await Promise.all([
      storageQueue.stats({ queues: REPLAYABLE.map(({ queue }) => queue) }),
      storageQueue.stats({
        queues: REPLAYABLE.map(({ deadLetter }) => deadLetter),
        redriveConflicts: true,
      }),
    ])
    const queues = REPLAYABLE.map(({ queue, deadLetter }) => {
      const row = held.queues.find((stats) => stats.queue === deadLetter)
      const dead = row?.backlog
      const conflicts = row?.redriveConflicts
      return {
        queue,
        deadLetter,
        deadLetters: dead?.count ?? 0,
        // A count that stopped at the stats cap: the queue holds at least this many.
        ...(dead?.saturated ? { deadLettersSaturated: true } : {}),
        ...(conflicts !== undefined ? { conflicts: conflicts.count } : {}),
        ...(conflicts?.saturated ? { conflictsSaturated: true } : {}),
        outstanding: outstandingOf(busy, queue) ?? null,
      }
    }).sort((a, b) => b.deadLetters - a.deadLetters)
    return reply.send({ queues })
  })

  // Replays a queue's dead letters back onto it, in the background: a chain of rounds, each
  // moving at most `batchSize`, `delaySeconds` apart, and none while the queue has
  // `maxBacklog` messages waiting or running (see storage/events/dead-letters).
  fastify.post<ReplayRequestInterface>(
    '/dead-letters/replay',
    { schema: { ...replaySchema, tags: ['queue'] } },
    async (req, reply) => {
      if (!pgQueueEnable) {
        return reply.status(400).send({ message: 'Queue is not enabled' })
      }
      const {
        queue,
        limit,
        batchSize = REPLAY_DEFAULTS.batchSize,
        delaySeconds = REPLAY_DEFAULTS.delaySeconds,
        maxBacklog = REPLAY_DEFAULTS.maxBacklog,
        maxMinutes = REPLAY_DEFAULTS.maxMinutes,
      } = req.body
      const deadLetter = ownDeadLetterQueue(storageQueues, queue)
      const expiresAt = Date.now() + maxMinutes * 60_000

      await getStorageQueue().produce(
        new ReplayDeadLetters({
          sbReqId: req.sbReqId,
          tenant: SYSTEM_TENANT,
          queue,
          remaining: limit,
          batchSize,
          delayMs: Math.round(delaySeconds * 1000),
          maxBacklog,
          moved: 0,
          round: 0,
          expiresAt,
        })
      )

      return reply.send({
        message:
          `Replay of up to ${limit} dead letters from ${deadLetter} onto ${queue} scheduled ` +
          `(${batchSize} every ${delaySeconds}s, paused while ${queue} has ${maxBacklog} or ` +
          `more waiting or running, for at most ${maxMinutes} minutes)`,
        replay: {
          queue,
          deadLetter,
          limit,
          batchSize,
          delaySeconds,
          maxBacklog,
          expiresAt: new Date(expiresAt).toISOString(),
        },
      })
    }
  )
}
