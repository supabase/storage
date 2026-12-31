import { SelectColumnPolicy, selectColumns } from './columns'

describe('selectColumns', () => {
  test.each([
    ['id,version,metadata', '"id", "version", "metadata"'],
    [' id, version, , metadata ', '"id", "version", "metadata"'],
    ['', '"id"'],
    [' , ', '"id"'],
    ['*,id', '*, "id"'],
  ])('compiles %j into a quoted SELECT list', (columns, expected) => {
    expect(selectColumns(columns)).toBe(expected)
  })

  test('caches distinct migration-filtered variants of the same column list', () => {
    const columns = 'id,user_metadata,metadata'

    expect(selectColumns(columns)).toBe('"id", "user_metadata", "metadata"')
    expect(selectColumns(columns, SelectColumnPolicy.objectWithoutUserMetadata)).toBe(
      '"id", "metadata"'
    )
    expect(selectColumns(columns, SelectColumnPolicy.multipartWithoutUserOrMultipartMetadata)).toBe(
      '"id"'
    )
    expect(selectColumns(columns)).toBe('"id", "user_metadata", "metadata"')
  })

  test('falls back to id when every requested bucket column is unavailable', () => {
    expect(selectColumns('type', SelectColumnPolicy.bucketWithoutType)).toBe('"id"')
  })

  test('keeps the existing synthetic bucket type at the end of the SELECT list', () => {
    expect(selectColumns('type,id,name', SelectColumnPolicy.syntheticBucket)).toBe(
      '"id", "name", \'STANDARD\' AS "type"'
    )
    expect(selectColumns('type', SelectColumnPolicy.syntheticBucket)).toBe('\'STANDARD\' AS "type"')
    expect(selectColumns('type,', SelectColumnPolicy.syntheticBucket)).toBe(
      '"id", \'STANDARD\' AS "type"'
    )
  })

  test('synthesizes disabled versioning status for schemas without the column', () => {
    expect(
      selectColumns('id,versioning_status', SelectColumnPolicy.bucketWithoutVersioningStatus)
    ).toBe('"id", \'DISABLED\' AS "versioning_status"')
    expect(
      selectColumns(
        'type,versioning_status',
        SelectColumnPolicy.bucketWithoutTypeOrVersioningStatus
      )
    ).toBe('\'DISABLED\' AS "versioning_status"')
  })

  test('synthesizes unversioned object values for schemas without versioning columns', () => {
    expect(
      selectColumns(
        'id,archived_at,is_delete_marker,is_versioned',
        SelectColumnPolicy.objectWithoutVersioning
      )
    ).toBe(
      '"id", NULL::timestamptz AS "archived_at", false AS "is_delete_marker", false AS "is_versioned"'
    )
    expect(
      selectColumns(
        'id,user_metadata,is_versioned',
        SelectColumnPolicy.objectWithoutUserMetadataOrVersioning
      )
    ).toBe('"id", false AS "is_versioned"')
  })

  test('keeps equal column lists isolated by table and migration state', () => {
    const columns = 'id,user_metadata,metadata'

    expect(selectColumns(columns, SelectColumnPolicy.objectWithoutUserMetadata)).toBe(
      '"id", "metadata"'
    )
    expect(selectColumns(columns, SelectColumnPolicy.multipartWithoutMetadata)).toBe(
      '"id", "user_metadata"'
    )
  })

  test('excludes name_lower from wildcard object selection after backfill', () => {
    expect(selectColumns('*', SelectColumnPolicy.objectWithoutNameLower)).not.toContain(
      '"name_lower"'
    )
    expect(selectColumns('*', SelectColumnPolicy.objectWithoutNameLower)).toContain(
      '"archived_at", "is_delete_marker", "is_versioned"'
    )
    expect(selectColumns('id,name_lower', SelectColumnPolicy.objectWithoutNameLower)).toBe(
      '"id", "name_lower"'
    )
  })

  test('still rejects invalid PostgreSQL identifiers', () => {
    expect(() => selectColumns('id,metadata->>key')).toThrow(
      'Invalid PostgreSQL identifier: metadata->>key'
    )
  })
})
