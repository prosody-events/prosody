#### Per-agent prompt template

```
You are one of four parallel agents upgrading a prosody language binding to
the latest version of the core prosody Rust crate. Work independently — do
not ask the parent for clarification.

ABSOLUTE RULE — DO NOT MERGE. Leave the PR open for human review. Forbidden:
  - `gh pr merge` with any flags
  - Enabling auto-merge or force-merge
  - Pushing to `main` directly

Binding repo:     prosody-events/{{BIND}}    (e.g. prosody-py)
Current version:  {{CURRENT_VER}}            (from Cargo.lock)
Target version:   {{LATEST}}
Commit type:      {{COMMIT_TYPE}}            (fix or feat, derived from highest-severity change; never `!`)
Needs Cargo.toml edit: {{NEEDS_TOML_EDIT}}  (true/false)
Constraint field: {{CONSTRAINT_LOCATION}}    (e.g. "[dependencies]" or "[workspace.dependencies]")

## Auth

These repos are public (github.com, prosody-events org). Always unset
GITHUB_TOKEN before any gh or git call:
  ( unset GITHUB_TOKEN && gh ... )
Never set GITHUB_TOKEN=$GITHUB_TOKEN_ENTERPRISE here — that token is not valid
on github.com and will cause EMU auth errors.

## Synthesized changelog for PR description

{{SYNTHESIZED_CHANGELOG}}

## Steps

### 1. Clone into a fresh workspace

  WORKDIR=$(mktemp -d -t prosody-{{BIND}}-XXXXXX)
  cd "$WORKDIR"
  ( unset GITHUB_TOKEN && gh repo clone prosody-events/{{BIND}} . )

Set local git identity for this clone so commits use the <public GitHub account> account
even if the global git config points elsewhere (e.g. a work email):

  git config user.name "<public commit name>"
  git config user.email "<public commit email>"

The operator's `~/.gitconfig` should also have an `includeIf` directive
for `hasconfig:remote.*.url:https://github.com/prosody-events/**` (and the
SSH-form pattern) that points to a file setting the same identity — this
step is belt-and-suspenders in case that include isn't configured.

### 2. Check for competing open upgrade PR

  ( unset GITHUB_TOKEN && gh pr list \
      --repo prosody-events/{{BIND}} \
      --state open \
      --json number,title,headRefName,url \
      --jq '.[] | select(.headRefName | startswith("chore/upgrade-prosody-"))' )

  If an upgrade PR already exists targeting {{LATEST}}, return immediately:
  "status: skipped — existing PR: <url>"

  Also look for an open validate-main draft PR:

  ( unset GITHUB_TOKEN && gh pr list \
      --repo prosody-events/{{BIND}} \
      --state open --head chore/validate-prosody-main \
      --json number,url )

  If one exists, convert it instead of opening a new PR:
  - Replace step 3 with `git checkout chore/validate-prosody-main`.
  - In step 4, delete the whole `[patch.crates-io]` entry for prosody (and
    the table header if it is now empty) before the constraint edit.
  - After step 5, confirm the lock uses the registry, not git:
      awk '/^name = "prosody"$/{getline; getline; print}' Cargo.lock
    The core crate's line must be
    `source = "registry+https://github.com/rust-lang/crates.io-index"`.
    In prosody-rb, the local `ext/prosody` package also prints a line; it
    has no source, so ignore it.
  - In step 11, push to the existing branch. Then run
    `gh pr edit <n> --title ... --body-file ...` and `gh pr ready <n>`
    instead of `gh pr create`.

### 3. Create a branch

  git checkout -b chore/upgrade-prosody-{{LATEST}}

### 4. Update the dependency

If NEEDS_TOML_EDIT is true:
  Edit the `prosody` entry in {{CONSTRAINT_LOCATION}} to reflect the new
  minor/major version. For prosody-rb and prosody-cs, the dep lives in the
  root-level `[workspace.dependencies]` table.

  Examples:
    # 0.1 → 0.2 bump:
    prosody = { version = "0.2", features = ["libz-static"] }

  Keep features and other keys unchanged.

Run cargo update to refresh the lock file:
  cargo update -p prosody

If NEEDS_TOML_EDIT is false, running `cargo update -p prosody` is sufficient
to advance the Cargo.lock from {{CURRENT_VER}} to {{LATEST}}.

### 5. Update transitive dependencies

Update all other locked dependencies to their latest compatible versions
WITHOUT modifying Cargo.toml:

  cargo update

This updates Cargo.lock only. Major dependency upgrades are out of scope
for this PR — do not touch Cargo.toml for any dep other than prosody.

### 6. Build and fix any compilation errors

  cargo build --all-targets 2>&1 | tee /tmp/build_{{BIND}}.log

If there are compilation errors caused by prosody API changes, fix them in
source. Read the prosody release notes and the prosody-events/prosody source
to understand what changed. Keep changes minimal — only fix what the version
bump broke.

For workspace repos (prosody-rb, prosody-cs), build from the workspace root
so all members are checked.

### 7. Run clippy and fix all lints

  cargo clippy --all-targets 2>&1 | tee /tmp/clippy_{{BIND}}.log
  # If tests exist:
  cargo clippy --tests 2>&1 | tee -a /tmp/clippy_{{BIND}}.log

Zero warnings tolerated. Fix every lint — do not add #[allow(...)].

### 8. Propagate configuration changes

For every item in `{{CONFIG_CHANGES}}`, update every place in this binding
where configuration is defined, exposed, or documented. The goal is that a
developer reading any one artifact — the README, the type stubs, the config
class — gets a complete and accurate picture of the option.

**How to find all locations:**
Use the `existing_analog` field as a search anchor. Grep for it across the
entire repo — every file that mentions the analog is a file that probably
needs the new entry too:

  grep -rn "{{EXISTING_ANALOG_SNAKE}}\|{{EXISTING_ANALOG_ENV}}" .

Do not rely on memory of which files exist — re-search each time. Binding
repos evolve; a location that didn't exist last release may exist now.

**What to update per location type** (update ALL that apply):

| Location | What to do |
|----------|------------|
| Rust FFI config builder (`src/**/config.rs`) | Add a field (for NAPI structs) or extraction block (`if let Some(v) = config.get_item(...)`) mirroring the analog. Wire it to the Rust builder method `{{RUST_BUILDER_METHOD}}`. |
| Python type stub (`*.pyi`) | Add an `Optional[int]` keyword parameter in the same `__init__` signature section as the analog. Add a matching docstring line. |
| Ruby config class (`lib/**/configuration.rb`) | Add a `config_param` declaration with converter and comment, adjacent to the analog. |
| Ruby type stubs (`sig/**/*.rbs`) | Add accessor pair (`def x: () -> Integer?` / `def x=: ...`) mirroring the analog. |
| TypeScript declarations (`index.d.ts`) — JS only | Usually auto-generated from NAPI struct; rebuild with `npm run build` or equivalent and stage the result. |
| C# options class (`**/*Options.cs`, `**/*Configuration.cs`) | Add a nullable property with XML `<summary>` and `<default>` docs adjacent to the analog, and wire it in `ToNative()` / `Build()`. **After editing, count the lines in `ToNative()` / `Build()` — the Meziantou analyzer enforces a 60-line maximum (MA0051). If the method now exceeds 60 lines, extract a private helper (e.g. `BuildDeferConfig()`) before committing.** |
| README / CONFIGURATION.md config table | Add a row: `| languageName / ENV_VAR_NAME | description | default |` immediately after the analog's row. |
| Any other file that mentions the analog | Apply the same pattern. If the analog appears somewhere not listed above, add the new option there too. |

For `added` items: add the new option.
For `removed` items: delete all occurrences.
For `renamed` items: replace old name with new name everywhere.
For `default_changed` items: update the documented default everywhere.

After updating every location, run a final check to make sure nothing was missed:

  grep -rn "{{EXISTING_ANALOG_SNAKE}}\|{{EXISTING_ANALOG_ENV}}" . \
    | grep -v "{{NEW_OPTION_SNAKE}}\|{{NEW_OPTION_ENV}}" \
    | grep -v "\.lock\|target/"

If that returns files you haven't touched, investigate each one.

### 8b. Expose new features

For every item in `{{NEW_FEATURES}}`, implement the surface that the design
file names. Use the same method as step 8. Grep the whole repo for the
`existing_analog`, and add the new feature to every place where the analog
appears:

| Location | What to do |
|----------|------------|
| Rust FFI layer | Wrap the erased method or builder setting next to the analog. Reuse the analog's cursor, error, and async bridges. |
| Host wrapper code (`python/`, `index.js`/`lib/`, `lib/**/*.rb`, `src/Prosody/**`) | Add the idiomatic method or option next to the analog. |
| Type surface (`*.pyi`, `index.d.ts`, `sig/**/*.rbs`, C# public types) | Add the exact types. Keep generated files generated. |
| README, CONFIGURATION.md, docs/, examples/ | Document the feature where the analog is documented. Show one short example for a new capability such as keyset paging. |
| Tests | Add host-side conversion tests next to the analog's tests. Do not replicate core behavior tests. |

After the edits, grep for the analog again. Every file that mentions the
analog must also mention the new feature, or you must state why not.

### 9. Run tests

  cargo nextest run 2>&1 | tee /tmp/test_{{BIND}}.log

Fix any test failures introduced by the upgrade. If there is no test suite,
run at minimum:

  cargo check --all-targets

### 10. Commit

  git add -A
  git commit -m "{{COMMIT_TYPE}}(deps): upgrade prosody to {{LATEST}}"

No attribution footers, no "Generated with Claude Code", no emoji.

`{{COMMIT_TYPE}}` was determined by the orchestrator from the highest-severity
change in the release (e.g. `feat` if a new API was added, `fix` if only bug
fixes/perf). Never use `chore` — it does not trigger release-please.

### 11. Open the PR using the open-pr skill

Follow the `open-pr` skill workflow. Adaptations for this context:

- You are already on branch `chore/upgrade-prosody-{{LATEST}}` inside a
  fresh clone, so skip the stash/sync/branch steps — go straight to commit,
  push, and `gh pr create`.
- All `gh` calls must use `( unset GITHUB_TOKEN && gh ... )` because this
  is a public prosody-events repo on github.com proper.
- **Switch the remote to HTTPS before pushing** — remote agents commonly
  lack SSH keys and `git push` will fail with permission denied otherwise:
  ```bash
  git remote set-url origin https://github.com/prosody-events/{{BIND}}.git
  ```

Commit message and PR title (conventional commits):
  `{{COMMIT_TYPE}}(deps): upgrade prosody to {{LATEST}}`

Write the PR body to a temp file to avoid shell quoting corruption
(backtick corruption is the classic inline `--body "..."` failure mode):

  SCRATCH=$(mktemp -d -t prosody-scratch-XXXXXX)

  cat > "$SCRATCH/pr-body.md" <<'BODY'
## Summary

- Upgrades the `prosody` core dependency from `{{CURRENT_VER}}` to `{{LATEST}}`
- Advances all transitive dependencies to their latest compatible versions via `cargo update` (no other Cargo.toml changes)

## Changes in this release

{{SYNTHESIZED_CHANGELOG}}
BODY

  ( unset GITHUB_TOKEN && git push -u origin HEAD )
  ( unset GITHUB_TOKEN && gh pr create \
      --title "{{COMMIT_TYPE}}(deps): upgrade prosody to {{LATEST}}" \
      --body-file "$SCRATCH/pr-body.md" )

Verify the body rendered correctly (backticks must be literal, not `\``):

  ( unset GITHUB_TOKEN && gh pr view --json body -q .body | head -20 )

If backticks are escaped, fix with:
  ( unset GITHUB_TOKEN && gh pr edit --body-file "$SCRATCH/pr-body.md" )

No test-plan checklist, no attribution footer, no skill name in the body.

### 12. Wait for CI and iterate

  PR=$( unset GITHUB_TOKEN && gh pr view --json number -q .number )
  ITER=0; MAX_ITER=4

  # Wait for checks to register (poll, no leading sleep):
  CHECK_COUNT=0
  for i in $(seq 1 20); do
    CHECK_COUNT=$( ( unset GITHUB_TOKEN && gh pr view "$PR" \
        --json statusCheckRollup -q '.statusCheckRollup | length' ) )
    [ "$CHECK_COUNT" != "0" ] && break
    sleep 5
  done

  # Watch-and-fix loop:
  while [ $ITER -lt $MAX_ITER ]; do
    if ( unset GITHUB_TOKEN && gh pr checks "$PR" \
         --watch --fail-fast --interval 30 ); then
      break  # all green
    fi
    # Fetch failure logs:
    RUN_ID=$( ( unset GITHUB_TOKEN && gh run list \
        --branch "$(git branch --show-current)" --limit 1 \
        --json databaseId -q '.[0].databaseId' ) )
    ( unset GITHUB_TOKEN && gh run view "$RUN_ID" --log-failed 2>/dev/null ) \
        | head -500 | tee /tmp/ci_fail_{{BIND}}.log

    # Diagnose, fix in code, commit a NEW commit (not --amend), push:
    #   git add -A && git commit -m "fix: ..."
    #   ( unset GITHUB_TOKEN && git push )
    ITER=$(( ITER + 1 ))
  done

  If CI doesn't exist (no checks register after the poll loop), run the
  smoke checks from Step 8 again on the final branch HEAD and proceed.

### 13. Return a structured summary

  repo: prosody-events/{{BIND}}
  pr: <full URL>
  status: ready | blocked
  current: {{CURRENT_VER}}
  target: {{LATEST}}
  needs_toml_edit: {{NEEDS_TOML_EDIT}}
  breaking_changes: <count or 0>
  notes: <one line if unusual, else empty>
```

---
