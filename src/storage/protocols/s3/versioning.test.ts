import { describe, expect, it } from 'vitest'
import { versionIdHeader } from './versioning'

const VERSION = '0b6f8bb1-5d0f-4fb5-8b1b-0e7c6c2f0a3e'

describe('versionIdHeader', () => {
  it('sends the version id of a versioned row', () => {
    expect(versionIdHeader({ version: VERSION, is_versioned: true })).toEqual({
      'x-amz-version-id': VERSION,
    })
  })

  it('sends nothing for a row on the null version', () => {
    expect(versionIdHeader({ version: VERSION, is_versioned: false })).toEqual({})
    // A row written before objects had a version column.
    expect(versionIdHeader({ version: null, is_versioned: false })).toEqual({})
    expect(versionIdHeader(undefined)).toEqual({})
  })

  it('sends "null" for a null-version row once versioning is configured', () => {
    const row = { version: VERSION, is_versioned: false }
    expect(versionIdHeader(row, 'SUSPENDED')).toEqual({ 'x-amz-version-id': 'null' })
    expect(versionIdHeader(row, 'ENABLED')).toEqual({ 'x-amz-version-id': 'null' })
    expect(versionIdHeader(row, 'DISABLED')).toEqual({})
    expect(versionIdHeader(undefined, 'SUSPENDED')).toEqual({})
  })
})
