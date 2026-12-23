import { randomUUID } from 'node:crypto'
import { getPostgresConnection, getServiceKeyUser, PubSub } from '@internal/database'
import { createAgent } from '@internal/http'
import type { Lock } from '@tus/server'
import { getConfig } from '../config'
import { StoragePgDB } from '../storage/database'
import { type LockRequest, TusLocker } from '../storage/protocols/tus/locker'
import { UploadId } from '../storage/protocols/tus/upload-id'

/**
 * The cutover from `postgres` to `s3`: an instance that takes both locks next to an
 * instance of the fleet it replaces, which takes the `postgres` one only. Both ask a
 * holder to finish over the same pub/sub channel.
 */
describe('TUS locks of two drivers held as one', () => {
  const { tenantId } = getConfig()
  const agents = createAgent('tus_chained_lock_test', { maxSockets: 4 })
  let request: LockRequest
  let oldFleet: TusLocker
  let cutover: TusLocker
  const taken: Lock[] = []

  beforeAll(async () => {
    await PubSub.start()
    const superUser = await getServiceKeyUser(tenantId)
    const connection = await getPostgresConnection({
      superUser,
      user: superUser,
      tenantId,
      host: 'localhost',
      disableHostCheck: true,
    })
    request = {
      tenantId,
      db: new StoragePgDB(connection, { tenantId, host: 'localhost' }),
      abort: () => {},
    }
    oldFleet = await TusLocker.start(['postgres'], agents)
    cutover = await TusLocker.start(['postgres', 's3'], agents)
  })

  afterEach(async () => {
    await Promise.all(taken.splice(0).map((lock) => lock.unlock()))
  })

  afterAll(async () => {
    await Promise.all([oldFleet.close(), cutover.close()])
    await PubSub.close()
    agents.httpAgent.destroy()
    agents.httpsAgent.destroy()
  })

  const uploadId = () =>
    new UploadId({
      tenant: tenantId,
      bucket: randomUUID(),
      objectName: 'chained-lock',
      version: randomUUID(),
    }).toString()

  async function lockOf(fleet: TusLocker, id: string) {
    const lock = (await fleet.forRequest(request)).newLock(id)
    const cancelReq = vi.fn()
    const acquire = async () => {
      await lock.lock(new AbortController().signal, cancelReq)
      taken.push(lock)
    }
    return { lock, cancelReq, acquire }
  }

  it('takes an upload over from the old fleet without cancelling the request that asks', async () => {
    const id = uploadId()
    const holder = await lockOf(oldFleet, id)
    await holder.acquire()

    // Takes the s3 lock, then waits for the postgres one and asks its holder to finish.
    const waiter = await lockOf(cutover, id)
    const acquired = waiter.acquire()
    await vi.waitFor(() => expect(holder.cancelReq).toHaveBeenCalled())
    await holder.lock.unlock()
    await acquired

    expect(waiter.cancelReq).not.toHaveBeenCalled()
  })

  it('finishes when the old fleet asks for an upload it holds', async () => {
    const id = uploadId()
    const holder = await lockOf(cutover, id)
    await holder.acquire()

    const waiter = await lockOf(oldFleet, id)
    const acquired = waiter.acquire()
    await vi.waitFor(() => expect(holder.cancelReq).toHaveBeenCalled())
    await holder.lock.unlock()
    await acquired

    expect(waiter.cancelReq).not.toHaveBeenCalled()
  })
})
