---
name: upgrade-prosody-clients
description: >
  Upgrade the prosody language bindings (prosody-py, prosody-js, prosody-rb, prosody-cs)
  to the latest version of the core prosody Rust crate published on crates.io.
  Checks crates.io for the latest version, determines how far behind each binding is,
  reads and synthesizes every release's changes from a user perspective, then fans out
  one agent per binding to upgrade the dep, update transitive deps, fix any API
  breaks, run clippy, open a PR with an accurate changelog-informed description, and
  loop on CI until all checks are green.

  Invoke this skill whenever the user says "upgrade prosody clients", "update the
  prosody bindings", "bump prosody in the client libs", "update prosody-py/js/rb/cs",
  or anything similar asking to propagate a prosody core release into the language
  bindings. Trigger proactively when you notice prosody just shipped a new release
  and the user asks about updating the clients.

  Also has a validate-main mode: point the bindings at an unreleased commit on
  prosody main through a `[patch.crates-io]` git patch, fix any breaks, and open
  DRAFT PRs that prove main works before a prosody release. Use it when the user
  says "validate main against the clients", "point the clients at prosody main",
  "test unreleased prosody in the bindings", or similar.
---

# upgrade-prosody-clients

End-to-end automated upgrade of the four prosody language bindings
(prosody-py, prosody-js, prosody-rb, prosody-cs) to the latest prosody
core release. Reads every release between the current pin and the latest,
synthesizes the changes from a user perspective, fans out one agent per
binding to do the mechanical upgrade work and open a PR, then reports back
with PR links.

> **This skill never merges.** Every PR it opens is left open for human
> review. The per-agent prompt contains the same rule and the agents must
> not violate it.

## Modes

| Mode | Target | PR | Use when |
|------|--------|----|----------|
| **Release** (default) | Latest version on crates.io | Ready for review | A prosody release is out |
| **Validate main** | One commit on prosody `main`, as a git `rev` | Draft, do not merge | Before a prosody release, to prove `main` works in all four bindings |

Validate-main mode follows the release workflow below with the overrides in
[Validate-main mode](#validate-main-mode). Read that section before Step 1
when the user asks for it.

After the prosody release, run release mode. Each release-mode agent finds
the open validate-main draft PR and converts it into the real upgrade PR, so
the API fixes carry over.

## Repo map

All binding repos live under the **prosody-events** GitHub org (public repos,
github.com proper):

| Binding | Repo | Cargo.toml layout |
|---------|------|-------------------|
| Python  | `prosody-events/prosody-py` | Single crate |
| JS/TS   | `prosody-events/prosody-js` | Single crate |
| Ruby    | `prosody-events/prosody-rb` | Workspace root with `ext/prosody` member; `prosody` dep is in `[workspace.dependencies]` |
| C#      | `prosody-events/prosody-cs` | Workspace root with `ffi` member; `prosody` dep is in `[workspace.dependencies]` |

The core crate lives at `prosody-events/prosody` (also public).

## Auth

These are **public repos on github.com proper** — the <organization> EMU token
(`$GITHUB_TOKEN_ENTERPRISE`) is **not valid here** and must not be set. Always
unset `GITHUB_TOKEN` before any `gh` or git call targeting these repos:

```bash
( unset GITHUB_TOKEN && gh ... )
```

Never use `curl` for GitHub API calls — use `gh` with the unset pattern.

---

## Workflow

### Step 1 — Fetch the latest prosody version

```bash
LATEST=$(curl -sf https://crates.io/api/v1/crates/prosody \
    -H 'User-Agent: upgrade-prosody-clients/1.0' \
    | jq -r .crate.max_stable_version)
echo "Latest: $LATEST"
```

Always re-fetch — never rely on memory.

### Step 2 — Check each binding's current version

For each of the four bindings, read the Cargo.lock to find the currently
resolved prosody version:

```bash
for BIND in prosody-py prosody-js prosody-rb prosody-cs; do
  echo -n "$BIND: "
  ( unset GITHUB_TOKEN && gh api \
      /repos/prosody-events/$BIND/contents/Cargo.lock \
      -H 'Accept: application/vnd.github.raw' ) \
    | awk '/^name = "prosody"$/{getline v; print v}'
done
```

The `awk` pattern matches only the exact package name `"prosody"` — not
`"prosody-py"`, `"prosody-rb"`, etc. — then extracts the next line
(the `version = "..."` line).

For workspace repos (prosody-rb, prosody-cs) the Cargo.lock is in the root.

Record for each binding:
- `CURRENT_VER` — resolved version in Cargo.lock (e.g. `0.1.0`)
- `CONSTRAINT` — the version string in `[dependencies]` / `[workspace.dependencies]`

### Step 3 — Identify the version gap

For each binding, compare `$CURRENT_VER` to `$LATEST`:
- If equal → skip (already up to date).
- If behind → note how many releases behind (use the GitHub release list).

```bash
( unset GITHUB_TOKEN && gh release list \
    --repo prosody-events/prosody --limit 20 \
    --json tagName,publishedAt,name \
    --jq '.[] | [.tagName, .publishedAt, .name] | @tsv' )
```

Build an ordered list of releases between `CURRENT_VER` and `LATEST` (exclusive
of current, inclusive of latest).

### Step 4 — Synthesize changes from a user perspective

For each release in the gap, fetch its release notes and the PRs it contains:

```bash
# Release body (contains the auto-generated changelog):
( unset GITHUB_TOKEN && gh release view prosody-v$VER \
    --repo prosody-events/prosody --json body,name -q '.name + "\n" + .body' )

# Individual PR details for any PR numbers mentioned in the changelog:
( unset GITHUB_TOKEN && gh pr view $PR_NUM \
    --repo prosody-events/prosody \
    --json title,body,labels -q '.' )
```

Read the changelog entries. For each change, answer: **what does this mean
for someone using the binding?** Ignore internal refactors that have no
observable effect (e.g., perf improvements that change no API). Focus on:

- New features exposed in the binding API
- Bug fixes that affect user-observable behaviour
- Breaking changes (renamed / removed / changed signature)
- Performance improvements visible at the application layer (latency,
  throughput, memory)
- Operational changes (new config options, changed defaults)

Synthesize this into a short, readable changelog section per release — this
goes verbatim into each PR description. Write it for the binding consumer
(Python/JS/Ruby/C# developer), not for a Rust internals reader. Technical
Rust details (slab scans, tombstone elimination, etc.) are only relevant
if they produce observable outcomes like "timers now fire up to 3× faster".

If a binding is multiple releases behind, combine all the changes into one
synthesized section ordered newest-first.

**Prose formatting rules for the synthesized changelog** (these prevent
GitHub rendering artifacts):
- Write each paragraph as a **single unbroken line** — no hard line wraps
  at column limits. Let GitHub reflow the text in the PR view. Hard wraps
  inside a paragraph can render as `<br>` in GitHub's Markdown renderer.
- Put a **blank line between a bold section header and its paragraph body**:
  ```
  **Bug fix — title**

  Paragraph text here on one long line.
  ```
  Without the blank line, the bold header and the first sentence of the
  paragraph merge into one run-on visual block.

**What to skip:** CI config changes, test-only commits, code style/refactor
that doesn't touch public API or documented behaviour, version bumps to
transitive dependencies that have no user-facing effect.

**Derive the conventional commit type.** After synthesizing, pick the
single highest-severity type across all changes in the gap and record it
as `COMMIT_TYPE`. The priority order (first match wins):

| Condition | COMMIT_TYPE |
|-----------|-------------|
| Any change adds new user-visible functionality (new API, new config option that expands capability) | `feat` |
| Any change is a bug fix OR a performance improvement with observable user impact | `fix` |
| Only internal/invisible changes (test-only, CI, pure refactor with no behaviour change) | `fix` (default — this shouldn't happen for a real release; treat conservatively) |

**Never use `!`** in a commit title or a PR title. The bindings are
pre-1.0, and release-please turns a `!` into a 1.0.0 release. Prefer
additive shapes that need no user code change. When users must change
their code, add a `## Breaking changes` section to the PR body after
`## Summary`. List exactly what users must change, and state which calls
need no change. Telemetry renames (metric names and attributes) are never
breaking; list them under "Change" in the changelog. When core removes an
option, remove it from the binding too (no deprecated no-op shim) and list
the removal under `## Breaking changes`.

Never use `chore`, `build`, `ci`, `docs`, `test`, or `style` as `COMMIT_TYPE`
— none of those trigger release-please. The dep upgrade PR must produce a
release to propagate the prosody version to the binding's own consumers.

**Extract configuration changes.** As you read each release's PRs, build a
`CONFIG_CHANGES` list. For each item record:
- `name`: the env var name (e.g. `PROSODY_DEFER_STORE_CACHE_SIZE`)
- `kind`: `added` | `removed` | `renamed` | `default_changed`
- `type`: the value type (e.g. `usize / uint / int`)
- `default`: the new default (or old default if removed)
- `description`: one sentence, user-facing
- `rust_builder_method`: the Rust `DeferConfigurationBuilder` method name (e.g. `store_cache_size`)
- `existing_analog`: the name of an existing config option that lives in the same location in the binding code (use as the search anchor — e.g. `PROSODY_DEFER_CACHE_SIZE` / `defer_cache_size`)

Pass `CONFIG_CHANGES` to each per-binding agent alongside `SYNTHESIZED_CHANGELOG` and `COMMIT_TYPE`.

**Inventory new features.** Users reach prosody only through the bindings,
so a core feature that a binding does not expose does not exist for users.
Build a `NEW_FEATURES` list from the erased FFI surface, not from the
changelog. Compare the trait methods of every `Dyn*State`, `Erased*Reader`,
and `DynEventContext` trait between the last release tag and the target:

```bash
cd ~/code/prosody && git fetch -q --tags origin && python3 - "$FROM" "$TO" <<'EOF'
import re, subprocess, sys
def traits(rev):
    res = {}
    names = subprocess.run(["git", "ls-tree", "-r", "--name-only", rev, "src"],
                           capture_output=True, text=True).stdout.split()
    for f in (n for n in names if n.endswith(".rs")):
        src = subprocess.run(["git", "show", f"{rev}:{f}"], capture_output=True, text=True).stdout
        for m in re.finditer(r"pub trait (Dyn\w+State|Erased\w+Reader|DynEventContext)\b[^{]*\{", src):
            depth, i = 1, m.end()
            while depth and i < len(src):
                depth += {"{": 1, "}": -1}.get(src[i], 0); i += 1
            res[m.group(1)] = set(re.findall(r"\bfn (\w+)", src[m.end():i]))
    return res
old, new = traits(sys.argv[1]), traits(sys.argv[2])
for t in sorted(set(old) | set(new)):
    print(t, "added:", sorted(new.get(t, set()) - old.get(t, set())),
          "removed:", sorted(old.get(t, set()) - new.get(t, set())))
EOF
```

Set `FROM` to the release tag (e.g. `prosody-v0.6.0`) and `TO` to the target
tag or SHA. Also inventory new query builder settings (`src/state/query/`),
changed return types (e.g. `StoreOutcome`), and new handler inputs such as
`DemandType` fields. Check memory for pending client rulings on any of them.

For each item record:
- `feature`: what a user can now do, in one sentence
- `core_api`: the erased trait method or builder setting
- `surfaces`: handler context, published reader, or both
- `existing_analog`: an exposed sibling that lives in the same places (e.g.
  map `keys` for set `keys`)

Every client exposes each feature idiomatically for its language, and all
clients provide equal power. Write the design as a capability matrix: one
row per core capability (for example, "read one keyset page after key K,
limit N, in reverse order"), one column per client with its idiomatic
spelling. No cell may be empty or weaker than core.

The orchestrator designs the idiomatic surface for each item in each
language before the fan-out: names, async shape, iteration idiom, option
shape, and types. Write the design to a scratch file and pass it to each
agent with `NEW_FEATURES`. "Not exposed yet" is never an acceptable
changelog line. It is a defect in the upgrade.

### Step 5 — Build the work list

For each binding that is behind `$LATEST`, decide if the version constraint
in Cargo.toml needs updating:

- If `$LATEST` satisfies the existing constraint (e.g., constraint is `"0.1"`
  and `$LATEST` is `0.1.2`) → **no Cargo.toml edit needed**; a
  `cargo update -p prosody` will update the lock file.
- If `$LATEST` is outside the existing constraint (e.g., constraint is `"0.1"`
  and `$LATEST` is `0.2.0`) → **update the constraint** in Cargo.toml to
  `"0.2"` (or the appropriate minimum), then run `cargo update -p prosody`.

Record `NEEDS_TOML_EDIT` (true/false) per binding.

### Step 6 — Spawn all per-binding agents in ONE message

Emit every `Agent` tool call in a single assistant turn — that is the only
way the runtime runs them concurrently. Do not serialize across turns. Four
bindings = four `Agent` tool_use blocks in one message.

Pass `SYNTHESIZED_CHANGELOG` and `COMMIT_TYPE` (both from Step 4) as part of
each agent prompt so the agent doesn't need to re-derive them.

Use the template below, substituting every `{{placeholder}}`:

---

[Per-agent prompt template](agent.md)

### Step 7 — Synthesize and report

Once every agent returns, build the final report:

```
# prosody client upgrade — {{CURRENT_VER}} → {{LATEST}}

## PRs opened

| Binding | PR | Status |
|---------|-----|--------|
| prosody-py | <url> | ready / blocked |
| prosody-js | <url> | ready / blocked |
| prosody-rb | <url> | ready / blocked |
| prosody-cs | <url> | ready / blocked |

## Changes shipped in this upgrade

{{SYNTHESIZED_CHANGELOG}}

## Skipped / blocked

- <binding>: <reason>
```

---

## Validate-main mode

Validate-main mode proves that one commit on prosody `main` works in all four
bindings before a release. Each binding gets a `[patch.crates-io]` git patch
pinned to that commit. The prosody version requirement stays as it is. Each
agent fixes any API breaks and opens a **draft** PR that must not merge.

Never merge a validate-main PR. A merge makes release-please publish a
binding that builds from unreleased core code. The PR becomes mergeable only
after release mode converts it (see release-mode agent step 2).

Run the release workflow with these overrides. Steps not named here are
unchanged.

### Step 1 — Resolve the target commit

Use a commit SHA, never a branch name. A branch moves, so two CI runs could
build different code.

```bash
TARGET_SHA=$( ( unset GITHUB_TOKEN && gh api \
    /repos/prosody-events/prosody/commits/main -q .sha ) )
SHORT_SHA=${TARGET_SHA:0:8}
MAIN_VER=$( ( unset GITHUB_TOKEN && gh api \
    "/repos/prosody-events/prosody/contents/Cargo.toml?ref=$TARGET_SHA" \
    -H 'Accept: application/vnd.github.raw' ) \
  | sed -n 's/^version = "\(.*\)"$/\1/p' | head -1 )
echo "Target: main@$SHORT_SHA (version $MAIN_VER)"
```

If the user names a different commit, use that SHA instead of `main`.
`MAIN_VER` is the `[package]` version on that commit. It usually equals the
last release, because release-please bumps it only in the release PR.

### Step 2 — Check each binding's current version

Same as release mode. Do not skip a binding because `CURRENT_VER` equals
the crates.io version. That is the normal case here.

### Step 3 — Identify the gap

The gap is the commits between the last release tag and the target:

```bash
( unset GITHUB_TOKEN && gh api --paginate \
    "/repos/prosody-events/prosody/compare/prosody-v$CURRENT_VER...$TARGET_SHA" \
    --jq '.commits[] | .commit.message | split("\n")[0]' )
```

If the list is empty, main has nothing unreleased. Stop and tell the user.

### Step 4 — Synthesize changes

There are no release notes. Take the PR numbers from the `(#NN)` suffixes
of the commit subjects, then read each PR with `gh pr view` as in release
mode. Apply the same synthesis rules, `COMMIT_TYPE` table, and
`CONFIG_CHANGES` extraction. Title the section "Unreleased changes on
prosody main".

### Step 5 — Build the work list

All four bindings are in the work list. Check that `MAIN_VER` satisfies
each binding's `CONSTRAINT` under Cargo caret rules. If it does not, cargo
ignores the patch and only prints a warning. In that case set
`NEEDS_TOML_EDIT` to true and bump the constraint as in release mode. Cargo
accepts a patch version that is not on crates.io yet.

### Step 6 — Per-agent prompt overrides

Use the release template with `{{LATEST}}` replaced by `main@{{SHORT_SHA}}`.
Pass `TARGET_SHA`, `SHORT_SHA`, and `MAIN_VER` too. Add these overrides to
the prompt text:

- **Opening.** State that this is validate-main mode, that the PR is a
  draft, and that a merge is forbidden.
- **Step 2.** Look for an open PR with head `chore/validate-prosody-main`.
  If one exists, reuse it. Check out that branch and move the patch `rev` to
  the new SHA in step 4. If the PR already pins `TARGET_SHA`, return
  "status: skipped — existing PR: <url>". Do not skip because of a
  `chore/upgrade-prosody-*` PR.
- **Step 3.** Branch name: `chore/validate-prosody-main`. Before the push,
  confirm that the branch contains the latest binding `main`
  (`git merge-base --is-ancestor origin/main HEAD`) and that prosody `main`
  still points at `TARGET_SHA`.
- **Local compatibility commits.** Before Step 6, look in `~/code/prosody-*`
  for unpushed commits that adapt a binding to the changes on main. Tell each
  agent to cherry-pick its commit into the fresh clone instead of writing the
  fix again. The local checkout is read-only for the agent.
- **Step 4.** Leave the `prosody` entry as it is unless `NEEDS_TOML_EDIT`
  is true. Add this table to the **root** `Cargo.toml`. That is the
  workspace root for prosody-rb and prosody-cs. Cargo reads `[patch]` only
  from the root.

  ```toml
  # Temporary: build against unreleased prosody main. Remove after release.
  [patch.crates-io]
  prosody = { git = "https://github.com/prosody-events/prosody", rev = "{{TARGET_SHA}}" }
  ```

  Do not patch `prosody-macros`. Cargo resolves it from the same git
  checkout. Then run `cargo update -p prosody` and treat a "patch was not
  used in the crate graph" warning as a failure. Confirm the lock:

      awk '/^name = "prosody"$/{getline; getline; print}' Cargo.lock

  The core crate's line must be
  `source = "git+https://github.com/prosody-events/prosody?rev={{TARGET_SHA}}#{{TARGET_SHA}}"`.
  In prosody-rb, ignore the line for the local `ext/prosody` package.
- **Step 5.** Skip the full `cargo update`. A failure must come from prosody
  main, not from other dependency drift. Release mode runs it at conversion.
- **Step 10.** Commit message:
  `{{COMMIT_TYPE}}(deps): build against prosody main at {{SHORT_SHA}}`.
  On a reused branch, add a new commit. Do not amend.
- **Step 11.** Open the PR with `gh pr create --draft`. Title:
  `{{COMMIT_TYPE}}(deps): upgrade prosody to main ({{SHORT_SHA}})`. On a
  reused PR, update the title and body with `gh pr edit`. Start the body
  with this paragraph, then keep `## Summary` and the changelog:

  ```
  **Do not merge.** This draft builds against unreleased prosody main at `{{SHORT_SHA}}` through a temporary `[patch.crates-io]` git patch. After the prosody release, the upgrade removes the patch and marks this PR ready for review.
  ```

  The `## Summary` bullets name the pinned commit and state that no other
  dependency changed.
- **Step 12.** Unchanged. CI must pass against the pinned commit.
- **Step 13.** Report `target: main@{{SHORT_SHA}}` and add
  `lock_source: git` once step 4 confirmed it.

### Step 7 — Report

Title the report `# prosody client validation — main@{{SHORT_SHA}}`. Add a
closing line that tells the user to run release mode after the prosody
release, so the drafts convert.

[Gotchas](gotchas.md)
