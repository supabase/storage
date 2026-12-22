# Engineering guide for Supabase Storage

This file is the engineering standard for this repository. It is written so that an AI coding agent
can follow it step by step, and it applies in full to code written by hand.

[CONTRIBUTING.md](./CONTRIBUTING.md) covers the process: issues, pull requests, review, and the
rules for AI-assisted work. Read both before you change anything.

The bar: a maintainer can merge the pull request after one round of review, because the change is
correct, small, tested, and already reviewed by its author.

## The project

Supabase Storage is a multi-tenant object storage server. It keeps object metadata in Postgres,
authorizes requests with Postgres Row Level Security (RLS), and stores bytes in an S3-compatible
service or on the local file system. It speaks REST, S3, TUS (resumable uploads), Iceberg REST
Catalog, and a vector API.

It runs single-tenant when self-hosted and multi-tenant on the hosted platform, where one process
serves many projects and streams objects far larger than its heap. Treat every request path as a
hot path until you know otherwise.

Stack: Node.js 26, TypeScript (strict), Fastify 5, `pg`, the AWS SDK v3, Vitest, Biome. A small Rust
workspace lives in `rust/`.

## Layout

| Path                     | What lives there                                                                                              |
| ------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `src/http/routes/`       | Fastify routes by area: `bucket`, `object`, `s3`, `tus`, `render`, `iceberg`, `vector`, `admin`               |
| `src/http/plugins/`      | Request plumbing: auth, tenant resolution, database, abort signals, logging, metrics                          |
| `src/storage/`           | Domain logic: `storage.ts` (buckets), `object.ts`, `uploader.ts`, `lifecycle/`, `versioning/`, `renderer/`    |
| `src/storage/backend/`   | Byte stores behind `StorageBackendAdapter`: `s3/` and `file.ts`                                               |
| `src/storage/database/`  | Metadata queries behind the database adapter (`pg.ts`)                                                        |
| `src/storage/protocols/` | Protocol implementations: `s3`, `tus`, `iceberg`, `vector`                                                    |
| `src/storage/events/`    | Queue jobs and webhooks                                                                                       |
| `src/internal/`          | Shared infrastructure: `auth`, `cache`, `concurrency`, `database`, `errors`, `monitoring`, `queue`, `streams` |
| `src/config.ts`          | Every environment variable, read through `getConfig()`                                                        |
| `migrations/`            | SQL migrations: `tenant/`, `multitenant/`, `vector_store/`                                                    |
| `src/test/`              | Integration tests, run against real Postgres and S3                                                           |
| `acceptance/`            | Black-box tests that talk to a running server over the wire                                                   |

Import shared code through the aliases `@internal/*` and `@storage/*`.

## Setup and commands

Requires Node.js 26 or later, npm 12.2.1 or later, and Docker.

```bash
cp .env.sample .env && cp .env.test.sample .env.test
cp .env.acceptance.sample .env.acceptance   # only needed for the acceptance suite
npm ci

npm run lint                      # Biome: format and lint (code, Markdown, YAML)
npm run build                     # type-check, then bundle
npm run test:unit                 # unit tests, no infrastructure needed
npm run test:unit -- src/storage/range.test.ts

npm run infra:restart             # Postgres, PgBouncer, S3, imgproxy in Docker, then migrations
npm run test:dummy-data           # seed the database the integration tests expect
npm run test:integration          # all integration tests
npm run test:integration -- src/test/bucket.test.ts

npm run acceptance -- --profile smoke   # black-box suite against a managed local server
npm run acceptance:typecheck            # type-check acceptance/, which the build does not cover
```

Integration tests assume a freshly migrated and seeded database. If a suite fails in a way that
looks unrelated to your change, run `npm run infra:restart && npm run test:dummy-data` and try
again before you draw conclusions.

For changes under `rust/`, run from that directory: `cargo fmt --check`,
`cargo clippy --locked --all-targets -- -D warnings`, and `cargo test --locked`.

## Workflow

1. **Start from a defined task.** That is an issue, a ticket, or a direct instruction from the
   person you work for. Read it and restate what done looks like. If the scope is unclear, or a
   feature has no agreed approach, stop and ask that person. Do not invent scope.
   [CONTRIBUTING.md](./CONTRIBUTING.md#before-you-write-code) says when a pull request needs a
   linked issue.
2. **Branch from an up-to-date `master`.**
3. **Read before you write.** Read the code path you will change, its tests, and its siblings: the
   same operation usually exists in another protocol (REST, S3, TUS) and in both backends. Look in
   `src/internal/` for a helper before you write one.
4. **Reproduce first.** For a bug, write the failing test before the fix and check that it fails
   for the reason in the issue.
5. **Make the smallest change that fixes the root cause.** Keep unrelated edits out of the diff.
6. **Test it** as described in [Tests](#tests).
7. **Run the checks** in [Before you hand over](#before-you-hand-over).
8. **Review your own diff**, line by line, as if someone else wrote it.
9. **Hand over to a person.** Report what changed, what you ran and its result, and what you did
   not verify. A person reads and approves the change before a pull request is opened.

## Correctness

- **Fix causes, not symptoms.** Do not special-case an input to make a test pass. If you cannot
  explain why the bug happened, you have not fixed it.
- **Check every variant.** A behavior usually has to hold across protocols (REST, S3, TUS), backends
  (`s3`, `file`), tenancy modes (single, multi-tenant), and databases (PostgreSQL 15 to 18, OrioleDB,
  Multigres). CI runs all of them. When you change one, find and check the others.
- **Authorization is RLS.** Operations on behalf of a caller run through the caller-scoped database.
  `asSuperUser()` bypasses RLS: use it only where the existing code already does for the same
  purpose, and never to make a permission error go away. [SECURITY.md](./SECURITY.md) lists the
  guarantees the service makes; do not weaken any of them.
- **Assume concurrency.** Two requests can hit the same bucket, object, or upload at the same time.
  Keep multi-step state changes in one transaction, and decide what happens if the process dies
  between the database write and the backend write.
- **Propagate cancellation.** Pass an `AbortSignal` down to database queries and backend calls:
  `request.signals.body.signal` for uploads, `request.signals.response.signal` for downloads,
  `request.signals.disconnect.signal` otherwise. Each property of `request.signals` is an
  `AbortController`, so pass its `.signal`. Cleanup and rollback code must not use the request
  signal, because it is already aborted when cleanup runs.
- **Use the error types.** Throw `ERRORS.*` from `@internal/errors`, and add a new `ErrorCode` and
  factory when none fits. S3 routes must return the error code and status that AWS S3 documents. Do
  not swallow errors, and do not put internal details or secrets in messages.
- **Keep public APIs compatible.** Client libraries and S3 SDKs depend on response shapes, status
  codes, headers, and error codes. Changing any of them needs agreement from the maintainers first.
  For S3 behavior, follow the AWS S3 API reference and link the page you relied on.
- **Keep stored and in-flight data compatible.** A release rolls out progressively and can be
  rolled back, so old and new versions run side by side. Anything one version writes and another
  reads has to work in both directions: queue job payloads, pub/sub messages, pagination cursors
  and continuation tokens already handed to clients, and JSON stored in the database such as
  metadata and configuration. Add fields as optional, keep reading the old shape, and remove a
  field only once no running version reads it.
- **Validate at the boundary.** Routes declare JSON schemas and derive types with `FromSchema`. New
  settings go through `getConfig()` in `src/config.ts` with validation (reject `NaN`, negative, and
  out-of-range values), a default that keeps current behavior, and an entry in `.env.sample`.
- **Keep the types honest.** No `any`, no `@ts-ignore`, no non-null assertion or cast to silence the
  compiler. Lint rejects floating promises and non-exhaustive `switch` statements; fix the code,
  not the rule.

## Tests

Every behavior change ships with tests. A bug fix ships with a regression test that fails without
the fix.

| Layer       | Where                               | Use it for                                                             |
| ----------- | ----------------------------------- | ---------------------------------------------------------------------- |
| Unit        | `*.test.ts` next to the source file | Logic you can exercise without infrastructure: parsers, limits, caches |
| Integration | `src/test/*.test.ts`                | Routes through `app.inject` against real Postgres and S3: SQL, RLS     |
| Acceptance  | `acceptance/specs/*.test.ts`        | Public contracts over HTTP, S3, and TUS against a running server       |

Pick the lowest layer that can prove the behavior, and add an acceptance spec when a public API
changes. Update `acceptance/API_COVERAGE.md` when you do.

Acceptance specs are grouped into profiles, and `smoke` covers only health and the basic REST and
S3 lifecycle. Run the profile that contains the contract you changed, and check that the spec ran
and was not skipped by a capability gate:

- `core`: TUS, extended REST and S3 behavior, and database behavior.
- `wire`: raw S3 requests such as `aws-chunked` bodies.
- `full`: everything, including render, RLS, object versioning, bucket lifecycle, CDN, Iceberg,
  vectors, and admin. CI runs this one.

What to cover:

- The success path, and each error branch you added or changed.
- Boundaries: empty, one, the limit, one past the limit, zero-byte and multi-part bodies.
- Hostile and awkward input: keys with Unicode, spaces, `?`, `%`, `..`, and very long keys.
- Authorization: anonymous, the wrong user, a policy that denies, and a policy that allows.
- Failure mid-flight: the client aborts, the backend errors, the database times out. Assert that
  nothing leaks and no partial state is left behind.
- Concurrent callers, where ordering can change the result.
- Both backends, when the change touches backend code.

How to write them:

- Assert on outcomes: status, body, headers, database rows, and the calls made to the backend. A
  test that only checks that nothing threw proves nothing.
- Make tests deterministic. No sleeps: use fake timers and `Promise.withResolvers()` to control
  ordering. No dependence on test order. Use unique resource names and clean up.
- Unit tests make no network calls. Integration and acceptance tests talk to the local Docker
  services and the server under test, and to nothing else. Do not replace those real calls with
  mocks: they are what the layer is there to check.
- Reuse the helpers in `src/test/common.ts`, `src/test/utils/`, and `src/internal/testing/`.
- Do not delete, skip, or loosen an existing test to get a green run. Lint rejects `.only` and
  `.skip`. If an existing test is wrong, say so in the pull request and explain why.
- Coverage is reported on every pull request. New and changed lines are expected to be covered.

## Memory

The service moves objects of many gigabytes through a process with a small heap, for many tenants
at once. One unbounded allocation on a request path is an outage. For everything you allocate, know
the largest it can get and what enforces that.

- **Stream, never buffer, object data.** Do not collect a request or object body into a `Buffer`,
  string, or array. Connect streams with `pipeline` from `node:stream/promises` so that backpressure
  and errors propagate. Do not attach a `data` listener that ignores backpressure.
- **Cap everything that accumulates.** Buffers, arrays, maps, queues, and parser state need an
  explicit limit that is enforced before the allocation, and a defined error when it is exceeded
  (for example `EntityTooLarge`). Input that never sends its terminator must not grow memory.
- **Bound every cache.** Use `createLruCache` from `@internal/cache` with a maximum size and a TTL. A
  module-level `Map` keyed by tenant, bucket, object, or any caller-supplied value is a leak.
- **Page through data.** Never load all objects of a bucket or all rows of a table. Use limits and
  cursors, and process in batches.
- **Bound concurrency.** Do not run `Promise.all` over a list whose length a caller controls. Use
  `createConcurrencyLimiter` from `@internal/concurrency`.
- **Release what you take.** Destroy streams on error and abort. Remove listeners, clear timers,
  release database connections, and close file handles in `finally`.
- **Allocate lazily on hot paths.** Do not create objects, closures, controllers, or listeners per
  request that most requests never use (`RequestSignals` in `src/http/plugins/signals.ts` shows the
  pattern). Avoid spread inside loops, chained `map`/`filter` over large lists, and
  `JSON.parse`/`JSON.stringify` of large payloads. Do not micro-optimize cold paths.

## Performance

- **Count round trips.** Database queries and backend calls dominate request time. Do not add one to
  a hot path when the data is already loaded. Select only the columns you need. No N+1 queries.
- **Every query uses an index.** Check new and changed queries with `explain` against a table of
  realistic size. Keep transactions short, and do not call the backend or the network while holding
  a transaction or a row lock unless the existing design already requires it.
- **Connections are scarce.** They are pooled per tenant. Do not hold one while streaming a body or
  waiting on something slow.
- **Deduplicate identical concurrent work** with `createSingleFlightByKey` from
  `@internal/concurrency`.
- **Do not block the event loop.** No synchronous file system, crypto, or compression calls on a
  request path, no CPU-heavy loops over caller-sized input, and no regular expression that can
  backtrack catastrophically on caller input.
- **Measure.** A `perf` change, or any change to a hot path, comes with before and after numbers and
  the method used to get them (a CPU or heap profile, see `src/scripts/README.md`, or a benchmark).
  Do not claim an improvement you did not measure.
- **Keep telemetry cheap.** Metric labels must have bounded cardinality: no tenant IDs, keys, or
  paths. Do not log per chunk or per row on a hot path.

## Logging

Logs are structured and are queried by field, so the shape matters more than the wording.

```ts
import { logger, logSchema } from '@internal/monitoring'

logSchema.warning(logger, '[LifecycleRule] Missing or invalid object sizes counted as zero bytes', {
  type: 'lifecycle-rule',
  tenantId,
  project: tenantId,
  metadata: JSON.stringify({ bucketId, invalidSizeCount }),
})
```

- Log through `logSchema` (`info`, `warning`, `error`, `event`, `request`), not `console` and not
  the logger directly.
- `type` names the subsystem in kebab-case: `lifecycle-rule`, `migrations`, `queue`, `db`. Reuse an
  existing value before you add one, and start the message with the matching bracketed prefix, such
  as `[Migrations]`.
- Set `tenantId` and `project` whenever the work belongs to a tenant, and `reqId` inside a request.
- Put everything else in `metadata` as a JSON string. Do not add top-level fields.
- Pass the caught value as `error` to `logSchema.error`. Do not format it into the message.
- A route sets `config.operation` to an entry of `ROUTE_OPERATIONS` in
  `src/http/routes/operations.ts`. Request logs and traces carry it. Name a new operation
  `storage.<entity>.<action>`, for example `storage.bucket.create`, and remember that the list is
  linked from the public docs.
- Never log tokens, keys, signed URLs, or object contents.

## Database migrations

Migrations run against a very large number of tenant databases while they serve traffic, and they
roll out progressively.

- Add a new numbered file in `migrations/tenant/` (or `multitenant/`, `vector_store/`). Never edit a
  migration that has shipped: databases that already applied it will not run it again.
- Run `npm run migrations:types` and commit the regenerated file.
- Make it safe to replay: `if not exists`, `create or replace`, `drop ... if exists`. CI resets,
  replays, and compares the schema.
- Make it safe online: no table rewrites and no long locks. Create indexes with
  `create index concurrently if not exists` in their own file that starts with
  `-- postgres-migrations disable-transaction`. Each new concurrent index in `migrations/tenant/`
  also raises the expected query count (`toHaveBeenCalledTimes`) in
  `src/internal/database/migrations/concurrent-index-guard.test.ts`; update it.
- When a migration replaces an existing function, commit the current definition unchanged in the
  new file first, and make your change in a second commit. Point reviewers at that second commit:
  it shows the real diff.
- It must pass on PostgreSQL 15 to 18, OrioleDB, and Multigres.
- Code must work on tenants that have not run the migration yet: gate on `db.hasMigration('<name>')`.
  The previous release must also keep working after the migration runs, so do not drop or rename
  anything it still reads.

## Code style

- Biome formats and lints. Fix only the files you touched (`npx biome check --write <files>`); do
  not reformat anything else. A `biome-ignore` needs a stated reason and is rare in this codebase.
- Match the surrounding code: naming, file layout, how functions take their parameters, and
  colocated tests.
- Keep the diff minimal. No drive-by refactors, renames, or reordering. No speculative options,
  abstractions, or feature flags.
- No new dependency without agreement from the maintainers. Do not edit `package-lock.json` by
  hand.
- Comments explain why, not what. No commented-out code, no debug logging, no `TODO` without an
  issue, and no comments that narrate the change.
- Remove dead code and unused exports that your change leaves behind.

## Before you hand over

- [ ] `npm run lint`, `npm run build`, and `npm run test:unit` pass, and so does
      `npm run acceptance:typecheck` when you changed `acceptance/`.
- [ ] The integration tests for the area you touched pass. For a public API change, so does the
      acceptance profile that covers it, for example `npm run acceptance -- --profile core`.
- [ ] Each new test fails without your change.
- [ ] You read the whole diff. Every line is needed, and nothing unrelated is in it.
- [ ] You can state the largest input each new code path accepts, what bounds its memory, and how
      many queries and backend calls it adds per request.
- [ ] You checked the other protocols, both backends, and both tenancy modes.
- [ ] `.env.sample`, `acceptance/API_COVERAGE.md`, and the README are updated where they apply.
- [ ] The diff contains no secrets, `.env` files, local paths, scratch scripts, or generated notes.

## Pull requests

[Opening a pull request](./CONTRIBUTING.md#opening-a-pull-request) has the rules for the title, the
description, and the size of the change. Follow them.

In the description, list the commands you ran and report honestly. If you could not run something,
say so: "Integration tests not run: Docker was not available." Do not describe a check as passing
unless you saw it pass.

## Do not

- Open issues, pull requests, or comments unless the person you work for asked you to.
- Change lint rules, `tsconfig.json`, CI workflows, or tests to get a green run.
- Touch `.github/`, `Dockerfile`, or the release configuration unless that is the task.
- Report a security problem in a public issue or pull request. Follow [SECURITY.md](./SECURITY.md).
