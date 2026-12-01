import type { PgBoss } from 'pg-boss'
import { redrive } from './redrive'

/** A pg-boss whose redrive moves `moved` jobs and whose probe finds `left` more, or fails. */
const boss = (moved: number, left: number | Error) => {
  const fake = {
    redrive: vi.fn(async () => moved),
    previewRedrive: vi.fn(async () => {
      if (left instanceof Error) throw left
      return { total: left }
    }),
  }
  return { fake, boss: fake as unknown as PgBoss }
}

describe('pg-boss redrive', () => {
  it('a call that stopped at its limit reports more remaining without probing', async () => {
    const { fake, boss: pgboss } = boss(10, 0)
    expect(await redrive(pgboss, 'dlq', 'jobs', { limit: 10 })).toEqual({
      moved: 10,
      remaining: true,
    })
    expect(fake.previewRedrive).not.toHaveBeenCalled()
  })

  it('a call short of its limit probes for one more candidate', async () => {
    const short = boss(3, 0)
    expect(await redrive(short.boss, 'dlq', 'jobs', { limit: 10 })).toEqual({
      moved: 3,
      remaining: false,
    })
    expect(short.fake.previewRedrive).toHaveBeenCalledWith('dlq', {
      destination: 'jobs',
      limit: 1,
    })

    // Fewer moved than asked, yet some left: jobs the move skipped, still waiting.
    const skipped = boss(3, 1)
    expect(await redrive(skipped.boss, 'dlq', 'jobs', { limit: 10 })).toEqual({
      moved: 3,
      remaining: true,
    })
  })

  it('reports a committed move when the probe after it fails', async () => {
    const down = new Error('connection lost')
    // The move is done: losing it would let the caller move as many again from its limit.
    const { boss: pgboss } = boss(3, down)
    expect(await redrive(pgboss, 'dlq', 'jobs', { limit: 10 })).toEqual({
      moved: 3,
      remaining: true,
      failure: down,
    })
    // Nothing moved: the failure is the answer.
    await expect(redrive(boss(0, down).boss, 'dlq', 'jobs', { limit: 10 })).rejects.toBe(down)
  })
})
