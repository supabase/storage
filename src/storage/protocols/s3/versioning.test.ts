import { describe, expect, it } from 'vitest'
import { NULL_VERSION_ID, versionIdHeader } from './versioning'

const VERSION = '0b6f8bb1-5d0f-4fb5-8b1b-0e7c6c2f0a3e'

describe('versionIdHeader', () => {
  it('returns the version id of a versioned row, whatever the bucket status', () => {
    const row = { version: VERSION, is_versioned: true }
    expect(versionIdHeader(row)).toBe(VERSION)
    expect(versionIdHeader(row, 'SUSPENDED')).toBe(VERSION)
    expect(versionIdHeader(row, 'DISABLED')).toBe(VERSION)
  })

  it('never names a versioned row "null", which could be a different object', () => {
    expect(versionIdHeader({ version: null, is_versioned: true }, 'SUSPENDED')).toBeUndefined()
  })

  it('returns "null" for a null-version row once versioning is configured', () => {
    const row = { version: VERSION, is_versioned: false }
    expect(versionIdHeader(row, 'SUSPENDED')).toBe(NULL_VERSION_ID)
    expect(versionIdHeader(row, 'ENABLED')).toBe(NULL_VERSION_ID)
  })

  it('returns nothing for a null-version row of a never-versioned bucket or unknown status', () => {
    const row = { version: VERSION, is_versioned: false }
    expect(versionIdHeader(row, 'DISABLED')).toBeUndefined()
    expect(versionIdHeader(row)).toBeUndefined()
    // A row written before objects had a version column.
    expect(versionIdHeader({ version: null, is_versioned: false })).toBeUndefined()
    expect(versionIdHeader(undefined, 'SUSPENDED')).toBeUndefined()
  })
})
