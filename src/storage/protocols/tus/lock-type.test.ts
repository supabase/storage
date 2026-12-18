import { parseTusLockType } from './lock-type'

describe('parseTusLockType', () => {
  it.each([
    ['postgres', ['postgres']],
    ['postgres-v1', ['postgres']],
    ['postgres-v2', ['postgres-v2']],
    ['dynamodb', ['dynamodb']],
    ['s3', ['s3']],
  ])('reads the single driver %s', (value, drivers) => {
    expect(parseTusLockType(value)).toEqual(drivers)
  })

  it.each([
    ['postgres+dynamodb', ['dynamodb', 'postgres']],
    ['dynamodb+postgres', ['dynamodb', 'postgres']],
    ['postgres+postgres-v2', ['postgres-v2', 'postgres']],
    ['postgres-v2+postgres-v1', ['postgres-v2', 'postgres']],
    ['postgres-v2+dynamodb', ['dynamodb', 'postgres-v2']],
    ['postgres+s3+postgres-v2+dynamodb', ['dynamodb', 'postgres-v2', 's3', 'postgres']],
  ])('takes the locks of %s in one fixed order', (value, drivers) => {
    expect(parseTusLockType(value)).toEqual(drivers)
  })

  it('ignores case and the spaces around a name', () => {
    expect(parseTusLockType(' Postgres + DynamoDB ')).toEqual(['dynamodb', 'postgres'])
  })

  it.each(['', 'redis', 'postgres+', 'postgres,dynamodb', 'postgres-v3', 'constructor'])(
    'rejects "%s"',
    (value) => {
      expect(() => parseTusLockType(value)).toThrow(/is not supported/)
    }
  )

  it.each(['postgres+postgres', 'postgres+postgres-v1', 'dynamodb+postgres+dynamodb'])(
    'rejects "%s", which names a driver twice',
    (value) => {
      expect(() => parseTusLockType(value)).toThrow(/twice/)
    }
  )
})
