---
name: prosody-promote-clients
description: Upgrade Prosody language clients to a published core release or validate an unreleased core commit. Use only on explicit request.
---

# Upgrade Prosody clients

Give users of each requested client the same capabilities as core.
Default to all four clients in `prosody-events`. Track the work in the
release milestone with **Scope** set to **Release**. Record the **Core version**.
Never approve, merge, enable auto-merge or publish packages.
Follow [Decisions and blockers](../../../DELIVERY.md#decisions-and-blockers)
for each client. Continue other upgrades while one client needs a decision.

## Choose one target for the run

- **Release** (default). Use the requested version or the latest stable,
  non-yanked `prosody` on crates.io. Verify that crates.io has both
  `prosody` and `prosody-macros` at that version. Use the core tag
  `prosody-v<version>`. The latest GitHub release can belong to the macros.
- **Validation** (only on request). Resolve the requested commit or core
  `main` to one full SHA. Read its crate version. Compare the commit with
  the last released core tag. Stop if there are no unreleased changes.
  Equal version numbers alone do not prove that a client tested this commit.

Read each client's instructions and CI configuration on its default branch.
Check open PRs and the resolved core dependency before you edit anything.
Use the dependency graph and `Cargo.lock` to identify the source and version.
Client package versions follow a separate release schedule. Ruby also has
a local package named `prosody`. Ignore it when you identify core.

Skip clients that already use the requested registry release. Reuse a
matching PR. Resume incomplete work on its branch. Do not duplicate a
completed change or downgrade a client without a request. Report conflicts.
Use isolated worktrees or clones. Check local branches for relevant fixes.
Preserve other work.

## Plan once per version gap

Compare each distinct starting tag with the target. Read the intervening
release notes and relevant PRs. Check the code for changes the notes omit.
Inspect `Dyn*State`, `Erased*Reader`, `DynEventContext`, query builders,
handler inputs, return types and configuration. Check prior API decisions.

Make a short matrix with one row per changed capability and one column
per requested client. Include both handler and reader APIs where applicable.
Choose idiomatic names, types, errors, async calls and iteration for each
language. A missing or weaker capability blocks that client's upgrade.

For each changed option, trace its name, environment variable, type and
default through the Rust builder and client. Remove obsolete options.
Do not keep a shim that silently ignores an option.

## Update independent clients in parallel

Apply the [ownership checks](../../../DELIVERY.md#ownership) to each client issue and PR.

Keep existing features and unrelated patches. Change the core requirement
only if it excludes the target. Use a compatible minimum. Edit the root
`Cargo.toml` under `[workspace.dependencies]` for Ruby and C#.
Use `[dependencies]` for JavaScript and Python.

**Release.** Convert a matching validation draft in place after publication.
Remove only the temporary core patch. Reconcile the draft with the released
API. For new PRs, use `chore/upgrade-prosody-<version>`. Run `cargo update`
to refresh compatible dependencies. Leave unrelated manifest requirements
alone. Use a targeted `--precise` update if needed to select the target.

**Validation.** Create or reuse `chore/validate-prosody-main`. Add only
this entry under `[patch.crates-io]` in the root manifest.

```toml
prosody = { git = "https://github.com/prosody-events/prosody", rev = "<full SHA>" }
```

Let core resolve its macros. Update only core and its required dependencies.
Use `cargo update -p prosody@<current-core-version>` to disambiguate Ruby.
Never run a full dependency refresh during validation.

**Verify the source before tests and after the final edit.** Inspect
`cargo metadata --locked` and the lockfile. Follow the binding's dependency
to core and its macros. Require the target crates.io version for release
and the exact Git SHA for validation. Treat an unused core patch or a second
core version as a failure.

## Prove each capability in the client

Trace an existing sibling through the FFI, public API, types, documentation,
examples and tests. Update each applicable location. Regenerate bindings
before checks. Keep ignored output out of commits.

| Client | Where to check |
| --- | --- |
| `prosody-js` | Regenerate `bindings.js` and `bindings.d.ts` with `npm run build:debug`. Edit the wrappers and declarations in `lib/`. Check exports in `index.js` and `index.d.ts`. |
| `prosody-py` | Rebuild the extension with development extras. Check `python/prosody/`, its `.pyi` files, docstrings and `tests/typecheck/`. |
| `prosody-rb` | Check `ext/prosody`, Ruby wrappers, YARD in `lib/prosody/native_stubs/` and RBS in `sig/`. |
| `prosody-cs` | Run `make bindgen` after FFI changes. Check the wrappers and XML documentation in `src/Prosody/`. |

Run the client's build, lint, type checks and tests. Use `cargo nextest run`
for Rust tests. Test conversions and defaults through the public client API.
Reuse core tests for core behavior.
Check the matrix against the final diff. Verify the client base before push.
If core `main` moved during validation, report the tested SHA and the new head.
Never switch targets partway through a run.

## Hand off each PR

Use `feat(deps)` for a new user capability and `fix(deps)` otherwise.
Name the target in the commit and PR title. Avoid `!` and breaking footers.
Start validation drafts with **Do not merge** and the SHA. Replace this
warning and the SHA when you convert the draft to a release PR.

Write `## Summary` and `## Changes in this release` for client users.
For validation, use `## Unreleased changes on prosody main` instead of the release heading.
Put `## Breaking changes` immediately after the summary only when users must
change code. Give exact migration steps. List telemetry renames as ordinary
changes. Describe user impact newest first. Keep each paragraph on one line.
Omit test plans.

Follow [Automated review](../../../DELIVERY.md#automated-review) in draft.
Run [Decomplect](../../../DELIVERY.md#decomplect-review) on nontrivial code
while CI runs. Verify required checks on the exact head. Diagnose failures.
After four unsuccessful repair cycles per client, report the blocker.
Keep validation PRs in draft even after successful checks.

[Verify acceptance](../../../DELIVERY.md#verify-acceptance) for each client.
Confirm the saved checklist before [Human review](../../../DELIVERY.md#human-review).
Send only verified release PRs for review.
Respond to feedback there. Report each client's previous and resolved core
versions, source or SHA, PR link, checks, gaps and status. The maintainer
owns approval and merge.
