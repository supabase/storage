import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { DescribeTableCommand } from '@aws-sdk/client-dynamodb'
import { createDynamoClient } from './client'

describe('metastore DynamoDB client', () => {
  let server: Server
  let requests = 0

  beforeAll(async () => {
    // Takes every request and never answers it.
    server = createServer(() => {
      requests++
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  })

  afterAll(async () => {
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
  })

  it('fails an attempt that gets no answer in time and sends the request again', async () => {
    const { port } = server.address() as AddressInfo
    const client = createDynamoClient({
      endpoint: `http://127.0.0.1:${port}`,
      region: 'us-east-1',
      credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
      requestTimeoutMs: 100,
      maxAttempts: 2,
    })

    try {
      // No signal, as the schema work at startup calls it.
      await expect(
        client.send(new DescribeTableCommand({ TableName: 'any' }))
      ).rejects.toMatchObject({ name: 'TimeoutError' })
      expect(requests).toBe(2)
    } finally {
      client.destroy()
    }
  })
})
