#!/usr/bin/env node

import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'

// Keep in sync with the dependency firewall policy used by the release workflow.
export const MIN_AGE_DAYS = 1

const REGISTRY = 'https://registry.npmjs.org/'
const MINUTE_MS = 60 * 1000
const DAY_MS = 24 * 60 * MINUTE_MS
const CONCURRENCY = 10
const FETCH_ATTEMPTS = 3
const FETCH_TIMEOUT_MS = 30_000

/** @typedef {{ name: string, version: string }} Package */
/** @typedef {{ name?: string, version?: string, resolved?: string, link?: boolean, inBundle?: boolean }} LockfileEntry */

/**
 * @param {{ packages?: Record<string, LockfileEntry> }} lockfile
 * @returns {Map<string, Package>}
 */
export function registryPackages(lockfile) {
  if (!lockfile.packages) {
    throw new Error('Lockfile has no "packages" section; lockfileVersion 2 or later is required')
  }

  const packages = new Map()
  for (const [path, entry] of Object.entries(lockfile.packages)) {
    const marker = path.lastIndexOf('node_modules/')
    // Bundled packages ship inside their parent's tarball and are never fetched.
    if (marker === -1 || entry.link || entry.inBundle || !entry.version) continue
    if (entry.resolved && !entry.resolved.startsWith(REGISTRY)) continue

    // npm records the real name only when it differs from the install path, as for aliases.
    const name = entry.name ?? path.slice(marker + 'node_modules/'.length)
    packages.set(`${name}@${entry.version}`, { name, version: entry.version })
  }
  return packages
}

/** @returns {Package[]} */
export function addedPackages(base, head) {
  const before = registryPackages(base)
  return [...registryPackages(head)].filter(([id]) => !before.has(id)).map(([, pkg]) => pkg)
}

/**
 * The release also installs the pinned npm through the firewall, and it is not in the lockfile.
 *
 * @param {{ packageManager?: string }} base
 * @param {{ packageManager?: string }} head
 * @returns {Package[]}
 */
export function addedNpm(base, head) {
  const version = /^npm@(.+)$/.exec(head.packageManager ?? '')?.[1]
  return version && head.packageManager !== base.packageManager ? [{ name: 'npm', version }] : []
}

/**
 * @param {string} name
 * @returns {Promise<Record<string, string>>} publish time by version, empty if the package is unknown
 */
async function fetchPublishTimes(name) {
  for (let attempt = 1; ; attempt++) {
    try {
      const response = await fetch(`${REGISTRY}${encodeURIComponent(name)}`, {
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      })
      if (response.status === 404) return {}
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      return (await response.json()).time ?? {}
    } catch (error) {
      if (attempt === FETCH_ATTEMPTS) {
        throw new Error(`Could not look up ${name} on ${REGISTRY}: ${error.message}`, {
          cause: error,
        })
      }
      await new Promise((resolve) => setTimeout(resolve, attempt * 1000))
    }
  }
}

/**
 * @param {number} now
 * @param {number} allowedAt
 */
function describeWait(now, allowedAt) {
  // Round up so that a re-run at the printed time always passes.
  const minutes = Math.ceil((allowedAt - now) / MINUTE_MS)
  const time = new Date(Math.ceil(allowedAt / MINUTE_MS) * MINUTE_MS).toISOString()
  const wait = `${Math.floor(minutes / 60)}h ${minutes % 60}m`
  return `Re-run in ${wait} (after ${time.slice(0, 10)} ${time.slice(11, 16)} UTC)`
}

/**
 * @param {Package[]} packages
 * @param {{ now?: number, minAgeDays?: number }} [options]
 * @returns {Promise<string[]>} one message per package that the firewall would reject
 */
export async function findViolations(
  packages,
  { now = Date.now(), minAgeDays = MIN_AGE_DAYS } = {}
) {
  const versionsByName = new Map()
  for (const { name, version } of packages) {
    versionsByName.set(name, [...(versionsByName.get(name) ?? []), version])
  }
  const queue = [...versionsByName.keys()]
  const violations = []

  const worker = async () => {
    for (let name = queue.shift(); name !== undefined; name = queue.shift()) {
      const times = await fetchPublishTimes(name)
      for (const version of versionsByName.get(name)) {
        const publishedAt = Date.parse(times[version])
        if (Number.isNaN(publishedAt)) {
          violations.push(`${name}@${version}: no publish time on the public npm registry`)
          continue
        }
        const allowedAt = publishedAt + minAgeDays * DAY_MS
        if (now < allowedAt) {
          violations.push(`${name}@${version} is too new. ${describeWait(now, allowedAt)}`)
        }
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, queue.length) }, worker))
  return violations.sort()
}

/** @param {string[]} args */
async function main(args) {
  const [baseDir, headDir] = args
  if (!baseDir || !headDir) {
    throw new Error('Usage: check-lockfile-age.mjs <base-directory> <head-directory>')
  }

  const readBoth = (file) =>
    [baseDir, headDir].map((dir) => JSON.parse(readFileSync(join(dir, file), 'utf8')))
  const [baseManifest, headManifest] = readBoth('package.json')
  const [baseLockfile, headLockfile] = readBoth('package-lock.json')
  const added = [
    ...addedNpm(baseManifest, headManifest),
    ...addedPackages(baseLockfile, headLockfile),
  ]
  const violations = await findViolations(added)

  if (violations.length === 0) {
    console.log(`${added.length} new package version(s), all at least ${MIN_AGE_DAYS} day(s) old`)
    return
  }

  for (const violation of violations) {
    console.error(`::error::${violation}`)
  }
  console.error(
    `The release build rejects npm packages published less than ${MIN_AGE_DAYS} day(s) ago. ` +
      'Re-run this job once every package listed above is allowed.'
  )
  process.exitCode = 1
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await main(process.argv.slice(2))
}
