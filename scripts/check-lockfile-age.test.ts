import { addedNpm, addedPackages, findViolations, MIN_AGE_DAYS } from './check-lockfile-age.mjs'

const NOW = Date.parse('2026-01-10T12:00:00.000Z')
const DAY_MS = 24 * 60 * 60 * 1000
const registryUrl = (name: string) => `https://registry.npmjs.org/${name}/-/tarball.tgz`

function stubRegistry(times: Record<string, Record<string, string>>) {
  const fetchMock = vi.fn(async (url: string) => {
    const name = decodeURIComponent(url.replace('https://registry.npmjs.org/', ''))
    return times[name]
      ? Response.json({ time: times[name] })
      : new Response('not found', { status: 404 })
  })
  vi.stubGlobal('fetch', fetchMock)
  return fetchMock
}

describe('addedPackages', () => {
  it('returns new and changed versions, including nested and scoped packages', () => {
    const base = {
      packages: {
        '': { name: 'root', version: '1.0.0' },
        'node_modules/same': { version: '1.0.0', resolved: registryUrl('same') },
        'node_modules/bumped': { version: '1.0.0', resolved: registryUrl('bumped') },
        'node_modules/removed': { version: '1.0.0', resolved: registryUrl('removed') },
      },
    }
    const head = {
      packages: {
        '': { name: 'root', version: '2.0.0' },
        'node_modules/same': { version: '1.0.0', resolved: registryUrl('same') },
        'node_modules/bumped': { version: '1.0.1', resolved: registryUrl('bumped') },
        'node_modules/same/node_modules/@scope/nested': {
          version: '3.0.0',
          resolved: registryUrl('@scope/nested'),
        },
      },
    }

    expect(addedPackages(base, head)).toEqual([
      { name: 'bumped', version: '1.0.1' },
      { name: '@scope/nested', version: '3.0.0' },
    ])
  })

  it('ignores a version that only moved to another path', () => {
    const entry = { version: '1.0.0', resolved: registryUrl('moved') }

    expect(
      addedPackages(
        { packages: { 'node_modules/moved': entry } },
        { packages: { 'node_modules/parent/node_modules/moved': entry } }
      )
    ).toEqual([])
  })

  it('checks an alias under its real name', () => {
    const head = {
      packages: {
        'node_modules/alias': {
          name: '@scope/real',
          version: '1.0.0',
          resolved: registryUrl('@scope/real'),
        },
      },
    }

    expect(addedPackages({ packages: {} }, head)).toEqual([
      { name: '@scope/real', version: '1.0.0' },
    ])
  })

  it('skips git, tarball, file, linked, workspace, and bundled packages', () => {
    const head = {
      packages: {
        'node_modules/git': { version: '1.0.0', resolved: 'git+ssh://git@github.com/o/r.git#abc' },
        'node_modules/tarball': { version: '1.0.0', resolved: 'https://example.com/a.tgz' },
        'node_modules/file': { version: '1.0.0', resolved: 'file:vendor/a.tgz' },
        'node_modules/linked': { resolved: 'packages/linked', link: true },
        'packages/linked': { version: '1.0.0' },
        'node_modules/bundled': { version: '1.0.0', inBundle: true },
      },
    }

    expect(addedPackages({ packages: {} }, head)).toEqual([])
  })

  it('rejects a lockfile without a packages section', () => {
    expect(() => addedPackages({}, { packages: {} })).toThrow('lockfileVersion 2')
  })
})

describe('addedNpm', () => {
  it('returns the pinned npm version when it changes', () => {
    expect(addedNpm({ packageManager: 'npm@1.0.0' }, { packageManager: 'npm@1.0.1' })).toEqual([
      { name: 'npm', version: '1.0.1' },
    ])
    expect(addedNpm({}, { packageManager: 'npm@1.0.1' })).toEqual([
      { name: 'npm', version: '1.0.1' },
    ])
  })

  it('returns nothing when npm is unchanged or no longer pinned', () => {
    expect(addedNpm({ packageManager: 'npm@1.0.0' }, { packageManager: 'npm@1.0.0' })).toEqual([])
    expect(addedNpm({ packageManager: 'npm@1.0.0' }, {})).toEqual([])
  })
})

describe('findViolations', () => {
  it('reports how long to wait and when a young package becomes allowed', async () => {
    stubRegistry({
      '@scope/young': { '1.0.0': '2026-01-10T00:00:00.000Z' },
      old: { '1.0.0': '2025-01-01T00:00:00.000Z' },
    })

    expect(
      await findViolations(
        [
          { name: '@scope/young', version: '1.0.0' },
          { name: 'old', version: '1.0.0' },
        ],
        { now: NOW }
      )
    ).toEqual(['@scope/young@1.0.0 is too new. Re-run in 12h 0m (after 2026-01-11 00:00 UTC)'])
  })

  it('allows a package exactly at the minimum age and rejects it one millisecond earlier', async () => {
    const publishedAt = NOW - MIN_AGE_DAYS * DAY_MS
    stubRegistry({ pkg: { '1.0.0': new Date(publishedAt).toISOString() } })
    const packages = [{ name: 'pkg', version: '1.0.0' }]

    expect(await findViolations(packages, { now: NOW })).toEqual([])
    expect(await findViolations(packages, { now: NOW - 1 })).toHaveLength(1)
  })

  it('rounds the wait and the time up to the next minute', async () => {
    stubRegistry({ pkg: { '1.0.0': '2026-01-10T11:58:17.569Z' } })

    expect(await findViolations([{ name: 'pkg', version: '1.0.0' }], { now: NOW })).toEqual([
      'pkg@1.0.0 is too new. Re-run in 23h 59m (after 2026-01-11 11:59 UTC)',
    ])
  })

  it('applies a custom minimum age', async () => {
    stubRegistry({ pkg: { '1.0.0': '2026-01-08T12:00:00.000Z' } })
    const packages = [{ name: 'pkg', version: '1.0.0' }]

    expect(await findViolations(packages, { now: NOW, minAgeDays: 3 })).toEqual([
      'pkg@1.0.0 is too new. Re-run in 24h 0m (after 2026-01-11 12:00 UTC)',
    ])
  })

  it('reports a version or package that the registry does not know', async () => {
    stubRegistry({ known: { '1.0.0': '2025-01-01T00:00:00.000Z' } })

    expect(
      await findViolations(
        [
          { name: 'known', version: '9.9.9' },
          { name: 'unknown', version: '1.0.0' },
        ],
        { now: NOW }
      )
    ).toEqual([
      'known@9.9.9: no publish time on the public npm registry',
      'unknown@1.0.0: no publish time on the public npm registry',
    ])
  })

  it('looks each package name up once', async () => {
    const fetchMock = stubRegistry({
      pkg: { '1.0.0': '2025-01-01T00:00:00.000Z', '2.0.0': '2025-01-01T00:00:00.000Z' },
    })

    await findViolations(
      [
        { name: 'pkg', version: '1.0.0' },
        { name: 'pkg', version: '2.0.0' },
      ],
      { now: NOW }
    )

    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('bounds concurrent lookups', async () => {
    let active = 0
    let peak = 0
    vi.stubGlobal('fetch', async () => {
      peak = Math.max(peak, ++active)
      await new Promise((resolve) => setImmediate(resolve))
      active--
      return Response.json({ time: { '1.0.0': '2025-01-01T00:00:00.000Z' } })
    })
    const packages = Array.from({ length: 50 }, (_, i) => ({ name: `pkg-${i}`, version: '1.0.0' }))

    expect(await findViolations(packages, { now: NOW })).toEqual([])
    expect(peak).toBe(10)
  })

  describe('when the registry fails', () => {
    beforeEach(() => {
      vi.useFakeTimers()
    })
    afterEach(() => {
      vi.useRealTimers()
    })

    it('retries and then succeeds', async () => {
      const fetchMock = vi
        .fn()
        .mockResolvedValueOnce(new Response('', { status: 503 }))
        .mockRejectedValueOnce(new Error('socket hang up'))
        .mockResolvedValueOnce(Response.json({ time: { '1.0.0': '2025-01-01T00:00:00.000Z' } }))
      vi.stubGlobal('fetch', fetchMock)

      const result = findViolations([{ name: 'pkg', version: '1.0.0' }], { now: NOW })
      await vi.runAllTimersAsync()

      expect(await result).toEqual([])
      expect(fetchMock).toHaveBeenCalledTimes(3)
    })

    it('fails instead of passing the package', async () => {
      vi.stubGlobal(
        'fetch',
        vi.fn(async () => new Response('', { status: 503 }))
      )

      const result = expect(
        findViolations([{ name: 'pkg', version: '1.0.0' }], { now: NOW })
      ).rejects.toThrow('Could not look up pkg on https://registry.npmjs.org/: HTTP 503')
      await vi.runAllTimersAsync()
      await result
    })
  })
})
