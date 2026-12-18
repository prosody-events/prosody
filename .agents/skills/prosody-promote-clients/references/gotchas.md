## Gotchas

- **Fan-out must be one message.** All four `Agent` tool calls in a single
  turn — the only way to run them concurrently.
- **Auth direction.** prosody-events is github.com proper, not a GHE org.
  Never set `GITHUB_TOKEN=$GITHUB_TOKEN_ENTERPRISE`. Always `( unset GITHUB_TOKEN && gh ... )`.
- **Workspace repos.** prosody-rb and prosody-cs have the prosody dep in
  `[workspace.dependencies]` in the root Cargo.toml, not in a member
  Cargo.toml. Edit the root; cargo propagates it to members.
- **prosody-rb dual awk hit.** `ext/prosody` is a local workspace member also
  named `"prosody"` in Cargo.lock. The awk in Step 2 returns two lines for
  prosody-rb — the local package version first, the crates.io dep second.
  For the same reason, `cargo update -p prosody` fails as ambiguous in
  prosody-rb; use `cargo update -p prosody@<core version>`.
  Use the last line as `CURRENT_VER`:
  ```bash
  ( unset GITHUB_TOKEN && gh api /repos/prosody-events/prosody-rb/contents/Cargo.lock \
      -H 'Accept: application/vnd.github.raw' ) \
    | awk '/^name = "prosody"$/{getline v; print v}' | tail -1
  ```
- **SSH push failures.** Remote agents commonly lack SSH keys for
  github.com and will see `git push` fail with permission denied. Before
  pushing, switch the remote to HTTPS:
  ```bash
  git remote set-url origin https://github.com/prosody-events/{{BIND}}.git
  ```
  Then push normally — `gh`'s stored token handles HTTPS auth without extra
  configuration.
- **cargo update scope.** `cargo update -p prosody` advances only prosody
  in the lock file. `cargo update` (no `-p`) advances everything that fits
  existing constraints — this is safe and intentional (locked deps drift
  silently without it). Do NOT modify Cargo.toml for other deps.
- **Test runner.** Use `cargo nextest run`, not `cargo test`.
- **No Cargo.toml edits for patch upgrades.** If the constraint is `"0.1"`
  and the new version is `0.1.2`, the constraint is already satisfied —
  `cargo update -p prosody` alone is correct; editing the constraint would
  be unnecessary churn.
- **Version constraint bump only for minor/major.** If the gap crosses a
  minor or major boundary (e.g. `"0.1"` → `0.2.x`), update the constraint
  to the new minimum. Don't over-pin to an exact version like `"=0.1.2"` —
  the idiomatic Cargo convention is a minimum (`"0.1"`, `"0.2"`).
- **Synthesize, don't just paste.** The per-release changelogs contain
  internal Rust implementation notes. Translate these to user impact before
  putting them in the PR body.
- **No test plans in PR body.** The PR body has `## Summary`, an optional
  `## Breaking changes` (only when users must change code), and
  `## Changes in this release`. No "Test plan" checklist.
- **Commit identity.** Each per-binding agent sets `user.name`/`user.email`
  locally in its temp clone (Step 1) so commits come from the <public GitHub account>
  account regardless of the operator's global git config. Without this,
  a global default that points at a work email (e.g. `*@example.com`) would
  bleed into commits on public prosody-events PRs. The `~/.gitconfig`
  should also include the `prosody-events` identity via `hasconfig:remote.*.url`
  `includeIf` directives, but the explicit local config is the load-bearing
  guarantee.
- **Validate-main patches apply only at the root.** Cargo ignores
  `[patch]` in a workspace member. For prosody-rb and prosody-cs, put it in
  the workspace root `Cargo.toml`.
- **An unused patch is silent.** If the patched version does not satisfy
  the requirement, cargo prints a warning and keeps the crates.io build. CI
  then passes without testing main. Always confirm the lock `source`.
- **Validate-main builds fetch from github.com.** CI and Docker builds with
  `--locked` still work, because the lock pins the commit and the repo is
  public.
- **No positional shell variables in this file.** The skill loader
  replaces `$0`, `$1`, `$2`, and so on with words from the skill arguments.
  Use `sed` or named variables, not `awk '{print $2}'`.
- **CI retry budget (`MAX_ITER=4`) is intentional.** The skill caps the
  watch-and-fix loop at 4 iterations to prevent runaway agents. If a binding
  genuinely needs more cycles (rare), the operator can re-invoke the skill
  targeting just that binding. This is a deliberate safety bound, not an
  instruction to give up early — fix real failures on each iteration before
  giving up.
