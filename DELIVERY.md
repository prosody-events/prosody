# Prosody delivery

The review standards apply to Prosody code. Contributors can use their
own tools. No skill installation or project access is necessary.

## Maintainer workflows

Choose a workflow explicitly when you want help with a feature or release.
Use the linked instructions directly or invoke a skill in a trusted checkout.

| Task | Claude Code | Codex |
| --- | --- | --- |
| [Plan or coordinate a feature](.agents/skills/prosody-feature-delivery/SKILL.md) | `/prosody-feature-delivery` | `$prosody-feature-delivery` |
| [Promote a core release to clients](#client-promotion) | `/prosody-promote-clients` | `$prosody-promote-clients` |
| [Review nontrivial code](#decomplect-review) | `/prosody-decomplect` | `$prosody-decomplect` |

The review skill can also run during a code review. The other two skills
require explicit invocation. No skill grants permission to publish changes.

## Automated review

For authorized delivery work, keep the PR in draft until the maintainer
can review it. Update the existing project item when you have access.
Use the issue if it tracks the PR. Otherwise use the standalone PR.

1. Use **In progress** for implementation and fixes.
2. Move the item to [Automated review](https://github.com/orgs/prosody-events/projects/1/views/10)
   when the change is ready for checks. Verify the status after you link a PR.
   A link alone never signals readiness for human review.
3. Run [Decomplect](#decomplect-review) on nontrivial code while CI runs.
   Record the reviewed commit. Check required jobs in GitHub Checks on the same commit.
4. For confirmed findings or failed checks that need fixes, return to **In progress**.
   Resolve the cause. Repeat Automated review on the new head.
   Use **Blocked** for an external dependency that prevents progress.
5. Proceed to [Human review](#human-review) only after the applicable review
   and required checks pass on the current head. Preserve explicit draft holds,
   including validation against unreleased core.

## Human review

The maintainer owns approval and merge for every Prosody delivery PR.
Never submit an approving review, enable auto-merge or merge the PR.
Passing CI and an agent review cannot replace maintainer approval.
Include this rule in each handoff.

1. After [Automated review](#automated-review), mark the PR ready for review.
   Move the item to [Human review](https://github.com/orgs/prosody-events/projects/1/views/4)
   and send the maintainer the PR link.
2. Leave the PR open. Check the latest reviews, inline threads and general
   comments when feedback arrives or work resumes.
3. Respond in each original thread. Answer questions directly. Check proposed
   changes against the code. Explain disagreements and ask for a decision
   when necessary.
4. For requested fixes, return the PR to draft and the item to **In progress**.
   Push a new commit to the same branch. Reply with the fix and its evidence.
   Leave approval and final resolution to the maintainer.
5. Repeat Automated review, including Decomplect on nontrivial fixes.
   Request another human review only after the new head passes.
   Keep the issue open until its completion criteria hold.

Use **Integrated** for reviewed work on a held branch. Keep it out of
both review queues. Confirm inclusion on `main` before you mark code **Done**.

## Decomplect review

Run this review whenever a change affects behavior, APIs, invariants,
data layout, concurrency, persistence or resource use. Include test logic
that determines whether a defect can escape. A small diff can qualify.
Skip this pass for prose, formatting and purely mechanical edits.

### Review the exact change

1. Identify the revision and the intended behavior.
2. Read the design, issue and previous findings when available.
3. Inspect the diff and its callers. Check failure paths, compatibility and tests for each invariant.
4. Verify each finding against the code. Explain the failure and its effect.

### Simplify the code

Examine the changed code and the code it directly affects.

- Separate identity from state, policy from mechanism, and data from interpretation.
- Use plain values and small functions. Use types to exclude invalid states.
- Keep a change only if it reduces concepts or coupling and preserves clarity.
- Check whether a shared helper needs extra flags, traits or type parameters.
  Keep separate cases when they are easier to read.
- Explain a rejected simplification where a maintainer might repeat it.
  Follow the [repository rules](AGENTS.md#critical-rules) when you edit the code.

### Check the cost

Trace the common path and the largest supported input. Name the bound or
measurement that justifies each performance change.

- Check allocation, copies, data layout and pointer access. Keep data that the code reads together close together.
- Use stack arrays for fixed sizes and inline storage for small variable sizes.
  Size large buffers once. Check the removal path for every keyed cache.
- Inspect locks and borrows across waits. Explain any guard that must protect an invariant across an await.
- Run independent I/O concurrently within a bound. Preserve order where one result depends on another.

### Return the result

For a review request, report findings. A request for review alone grants
no permission to edit, push, comment or change review state.

For an authorized repair, fix confirmed defects on the PR branch.
Follow [the checks](AGENTS.md#definition-of-done) and [testing rules](TESTING.md).
Prove each new or changed test can fail. Restore the correct implementation.
Check the same invariant on each affected backend and caller.

Preserve draft holds. Use new commits and a normal push. Update the branch
from the base when necessary. Never force-push. Inspect failed jobs before
a retry. Follow required checks to completion on the new head.
Report external failures and decisions that need the owner.

Report the reviewed revision, confirmed findings and remaining risks.
Summarize important cost and simplicity decisions. Link fixes and CI
when applicable. Recheck affected findings when the head changes.

## Client promotion

Use this procedure only for a requested client upgrade or validation.
Track client updates in the release milestone. A core feature can finish
before a package ships. Keep core publication, client PRs and client
publication separate. Promotion ends with open PRs for human review.
Do not merge, enable automatic merge, push to `main` or publish a package.

| Client | Repository | Core dependency in the root Cargo.toml |
| --- | --- | --- |
| JavaScript and TypeScript | [prosody-js](https://github.com/prosody-events/prosody-js) | `[dependencies]` |
| Python | [prosody-py](https://github.com/prosody-events/prosody-py) | `[dependencies]` |
| Ruby | [prosody-rb](https://github.com/prosody-events/prosody-rb) | `[workspace.dependencies]` |
| .NET | [prosody-cs](https://github.com/prosody-events/prosody-cs) | `[workspace.dependencies]` |

### Prepare one release plan

1. Confirm the requested stable version on [crates.io](https://crates.io/crates/prosody).
   Use the latest stable version if the request gives no version.
   Verify the matching `prosody-macros` and `prosody` publications.
2. Read the current default branch of each client. Record the manifest constraint
   and the resolved version and source in the root `Cargo.lock`.
   Ruby has a local package named `prosody`. Identify the core package by its source.
3. Find open upgrade PRs and validation drafts. Reuse matching work.
   Skip clients already on the target after you check for temporary patches.
   Report conflicting targets before edits. Do not downgrade a client.
4. For each distinct version gap, read every intervening core release and its PRs.
   Start after the current version and include the target. Summarize changes
   for each language, newest first. Omit internal changes with no user impact.
5. Compare the APIs at both revisions. Check the [state traits](src/state/erased/mod.rs),
   [reader traits](src/state_reader/erased/mod.rs), [event context](src/consumer/event_context/erased.rs)
   and [queries](src/state/query/). Include builders, signatures, return types and handler inputs.
6. List each added, removed, renamed or changed setting. Record the environment
   variable, type, default, effect, Rust method and a similar option to search for.
7. Make a table with one row per capability and one column per client.
   Specify names, types, options, asynchronous calls and iteration in each language.
   Cover both handlers and readers where applicable. Treat missing functionality as a defect.

Give each client owner the target, version gap, change summary, settings,
capability table and release constraint. Run independent clients in parallel
when delegation is available. Use the same instructions for each client.

### Update each client

1. Use a fresh checkout and the public GitHub identity for the repository.
   Verify the remote and commit identity. Read that repository's instructions.
2. Reuse the validation branch if it exists. Remove the temporary core patch
   and its empty table. Preserve other patches and compatibility fixes.
   Otherwise use `chore/upgrade-prosody-<version>` from the current default branch.
3. Change the core requirement only if it excludes the target. Keep existing
   features and other keys. Leave unrelated manifest constraints unchanged.
4. Run `cargo update -p prosody`. For Ruby use `cargo update -p prosody@<current-core-version>`.
   Run `cargo update` to refresh compatible dependencies for a release.
   Verify the exact target and registry source in the lockfile.
   Resolve any drift before you continue.
5. Build all targets from the root. Adapt calls to the new API.
   Search for each similar setting or method throughout the repository.
6. Update the Rust bridge, language wrapper, configuration, public types,
   generated bindings, examples and documentation. Regenerate derived files.
   Remove obsolete options. Repeat the search and explain any omissions.
7. Test conversions and behavior at the language boundary. Run the native client
   suite and required checks. Run `cargo build --all-targets`,
   `cargo clippy --all-targets`, `cargo clippy --tests` and `cargo nextest run`
   where tests exist. Use `cargo check --all-targets` if no Rust suite exists.
   Resolve warnings.

### Open the release PR

Use `feat(deps)` for new capabilities. Use `fix(deps)` otherwise.
Use the same conventional title for the commit and PR. Omit the breaking
change marker and footer. State the old and new versions in the summary.
Include the effect of the dependency refresh.

Add a “Breaking changes” section after “Summary” only when users must
change code. List each required action. Describe telemetry renames in
“Changes in this release”. Include the user impact of each release there.
Use one line per paragraph. Verify the rendered PR. Omit test plans.

Push to the client branch. Update the existing draft or open one draft PR.
Verify the registry source. Follow [Automated review](#automated-review).
Check CI on the final SHA. Diagnose failures
from the logs. Use new commits for fixes. Report unresolved failures
with their evidence. If the repository has no CI, record local
checks on the final SHA. Missing required coverage blocks completion.
Follow the [human review procedure](#human-review) to mark the PR ready.

For each client, report the PR, previous and target versions, lockfile
source, manifest changes, migration steps, CI and blockers. Distinguish
ready, skipped and blocked work. Link the results to the release issue.
Leave the PR open for review.

### Validate unreleased core on request

Use the same plan with these changes.

- Resolve one exact core commit. Compare it with the released source.
  Read the intervening PRs. Stop if there are no unreleased changes.
- Check all four clients even if the version string matches the release.
  Reuse `chore/validate-prosody-main` and existing compatibility commits.
  Confirm the target SHA and client base before each push.
- Add a temporary `prosody` entry under `[patch.crates-io]` in the root manifest.
  Use the public core Git URL and the full SHA as `rev`. Leave the macros dependency alone.
  Adjust the core requirement only if necessary.
- Update only the core dependency. Skip the general dependency refresh.
  Verify the Git source and exact SHA in the lockfile. An unused patch fails validation.
- Open or update a draft PR. State the SHA, temporary patch and merge hold at the top.
  Report CI for the exact commit. Keep the draft open until the published release replaces the patch.
