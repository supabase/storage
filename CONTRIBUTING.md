# Contributing to Supabase Storage

Thank you for helping improve Supabase Storage. This service stores other people's data and sits on
the request path of a lot of applications, so the bar for changes is high: correct, tested, small,
and careful with memory and performance.

This page is the contribution policy. It applies to everyone, including maintainers, and to code
written with or by AI tools. The engineering standard that changes are reviewed against is in
[AGENTS.md](./AGENTS.md).

Please also follow the Supabase
[code of conduct](https://github.com/supabase/.github/blob/main/CODE_OF_CONDUCT.md).

## The short version

1. Open or find an issue before you write code.
2. Make one focused change, with tests.
3. Run the checks locally.
4. Review your own diff before you ask anyone else to.
5. Open a pull request that links the issue and says how you tested it.

## Before you write code

**Security problems do not go in issues or pull requests.** Report them privately as described in
[SECURITY.md](./SECURITY.md).

**Search first.** Look through open and closed
[issues](https://github.com/supabase/storage/issues) and
[pull requests](https://github.com/supabase/storage/pulls). If someone already opened a pull request
for the same problem, review or test theirs instead of opening another. Duplicates are closed in
favor of the earliest one that can be merged.

**Every pull request starts from an issue.** Issues are how work reaches the team's planning, so a
pull request without one may not get picked up.

- For a bug, the issue describes what you did, what you expected, what happened, and the Storage
  version and backend (S3 or file). A reproduction is the fastest way to a fix.
- For a feature, a behavior change, a new endpoint or setting, a schema migration, or a new
  dependency, wait for a maintainer to agree on the approach in the issue before you start. We
  would rather say no to an idea than to a finished pull request.
- Typo and documentation fixes do not need an issue.

Comment on the issue when you start, so that two people do not do the same work.

## What a good change looks like

- **It does one thing.** One bug or one feature per pull request. Aim for under about 400 changed
  lines, not counting generated files and fixtures. If the work is larger, agree in the issue on how
  to split it into a series of pull requests that can each be reviewed and reverted alone. When
  they have to merge in a set order, open them as stacked pull requests, each one based on the
  branch before it, so that every diff shows only its own change.
- **It contains nothing else.** No refactors, renames, reformatting, or dependency updates that the
  change does not need. Dependabot handles dependency updates.
- **It is tested.** Every behavior change has tests, and every bug fix has a test that fails without
  the fix. [AGENTS.md](./AGENTS.md#tests) describes which kind of test goes where and what to cover.
- **It is safe under load.** Object data is streamed and never buffered, everything that accumulates
  has a limit, and database queries on the request path are counted and indexed. See
  [Memory](./AGENTS.md#memory) and [Performance](./AGENTS.md#performance).
- **It keeps public behavior compatible.** REST, S3, and TUS clients depend on status codes, headers,
  response shapes, and error codes.

Please keep the number of pull requests you have open small, and see them through review before
you open more.

## AI-assisted contributions

You are welcome to use AI tools. Using one changes nothing about the quality bar, and nothing about
who is responsible: if it is in your pull request, you wrote it.

- **Give your agent the rules.** Most coding agents read [AGENTS.md](./AGENTS.md) on their own. If
  yours does not, tell it to.
- **Understand every line.** Before you request review, read the whole diff, run it, and make sure
  you could explain to a maintainer what it does, why it has this shape, and how it was tested. If
  you could not, it is not ready.
- **Verify what the tool tells you.** Reproduce the bug yourself. Run the tests yourself. Do not
  submit benchmark numbers, reproduction steps, or claims about S3 behavior that you did not check.
- **Write to people yourself.** Issue reports, pull request descriptions, and replies to review
  comments should be in your own words and brief. If you include generated material such as a
  file-by-file summary, put it in a collapsed `<details>` section and label it as generated.
- **No unattended agents.** Do not point an agent at this repository to open issues, pull requests,
  or comments by itself. An automated account must be clearly labeled as a bot and name the person
  who owns it.

## Opening a pull request

Run the checks before you push. CI runs them too, but on a pull request from a fork it may wait
for a maintainer to approve the run.

```bash
npm run lint
npm run build
npm run test:unit
npm run infra:restart && npm run test:dummy-data && npm run test:integration
```

Then:

- **Title.** Use [Conventional Commits](https://www.conventionalcommits.org), for example
  `fix(s3): return 411 for MissingContentLength`. CI checks it. Pull requests are squash-merged, so
  the title becomes the commit message and decides the next release version.
- **Description.** Fill in the template: what the current behavior is, what the new behavior is,
  the issue it closes (`Fixes #123`), and how you tested it. Mention anything you could not test
  and anything risky.
- **Draft first.** Keep the pull request in draft until CI is green and you have reviewed it
  yourself. Marking it ready means you have read the change and stand behind it.
- **Let us help.** Leave "Allow edits from maintainers" turned on.

CI must pass before review: lint and build, unit tests, integration tests on PostgreSQL 15 to 18,
OrioleDB, and Multigres, migration replay checks, and the acceptance suite across backends and
tenancy modes.

## Review

- Maintainers on the `@supabase/storage` team review every change, and at least one approval is
  required to merge.
- Reply to every review comment, even if only to say it is done or why you disagree. Resolve a
  thread once you have addressed it; leave other people's threads for them to resolve.
- Once review has started, add commits instead of force-pushing, so reviewers can see what changed.
  Everything is squashed on merge.
- Do not close a reviewed pull request and open a new one for the same change. If you have to start
  over, explain why and link the two pull requests to each other.
- A pull request that waits on its author for two weeks may be closed. You can reopen it when you
  pick it up again.

## Pull requests we close

To keep review time for changes that can be merged, we close pull requests that:

- have no linked issue (typo and documentation fixes excepted), or implement a feature that was
  not agreed in one,
- duplicate an existing pull request,
- have no tests, or leave CI failing without a follow-up,
- were not reviewed by their author: the description does not match the diff, the code calls things
  that do not exist, or the author cannot answer questions about it,
- make bulk mechanical changes such as reformatting, renaming, or typo sweeps through code.

A closed pull request is not a judgment of you. Fix what was missing and open it again.

## License

By contributing, you agree that your contributions are licensed under the
[license](./LICENSE) of this repository.
