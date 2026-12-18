---
name: decomplect
description: >
  Dispatch one background agent per pull request. Each agent runs one
  /code-review pass on the PR, checks every finding against the code, fixes
  the findings that hold, and holds the fixes to a strict quality bar: simple,
  understandable, well-factored, DRY, idiomatic, performant, and correct code;
  only inherent lines; a diff close to net negative; invalid states made
  unrepresentable. The agent commits and pushes each fix and waits for green CI.
  Use when the user says "/decomplect", "code review and fix these PRs",
  "dispatch a code review for <PR> and fix all recommended issues", or names
  one or more PRs that still need a review and fix pass. After the review
  fixes, each agent runs a simplification pass that pulls concerns apart and
  composes them again (Rich Hickey's "Simple Made Easy"), then a machine
  sympathy pass for allocation and data layout, then drives CI to green.
argument-hint: "<PR URL or number> [more PRs] [notes]"
---

# Review and fix pull requests

The arguments name one or more PRs, and optionally notes such as owner rulings
or a focus. Dispatch one agent for each PR. Then tell the user what runs.

## Before you dispatch

For each PR:

1. Resolve the full URL (`https://github.com/<owner>/<repo>/pull/<n>`). A bare
   number resolves against the repository of the current session.
2. Read the head branch with
   `gh pr view <url> --json headRefName,headRefOid,isDraft,url`. Use the `gh`
   authentication that the repository's instructions require.
3. Find the worktree that has the branch checked out (`git worktree list`). If
   none has it, create one under `.claude/worktrees/<short-name>` from
   `origin/<branch>`. Never check out the branch over a dirty working tree.
4. Collect the context that the agent needs: a design document, earlier review
   or hunt reports, and owner rulings from memory that a reviewer must not
   re-raise as defects. Add any notes from the arguments.

Do not run the review yourself, and do not dispatch two agents for one PR.

## The agent

Use the Agent tool with `run_in_background: true`, `model: "opus"`, and
`effort: "high"`. Send all agents in one message, so they run concurrently. Fill
this prompt for each PR:

```
Do not consult the advisor tool at any time. Never use codex. Do not build in Docker unless the change needs it.

Task: run one code review over PR <FULL PR URL> and fix every recommended issue.

Worktree: <worktree path> (branch <branch>, pushed). Work only there. <gh auth rule for this repository.> Do not change the PR's draft state.

<Context: design docs, earlier reports, what is out of scope.>

Step 1. Invoke the `/code-review` skill at level `high` on the FULL PR URL above, report-only (no `--fix`, no `--comment`). Do not pass a bare PR number: the skill resolves bare numbers in the session's main checkout. Run it once.

The bar for every change: the code must be simple, understandable, well-factored, DRY, idiomatic, performant, and correct. Each line must be inherent to the problem, not incidental complexity. Aim for a net-negative PR: the PR should remove more lines than it adds when the task allows. When it cannot, justify each added line as inherent. Where it applies, use the type system to make invalid states unrepresentable.

Step 2. Check each finding against the live code yourself. Reject a wrong finding with a one-line reason. Fix every finding that holds, plus any issue you see while you fix that breaks the bar.

Step 3. Simplification pass, in the spirit of Rich Hickey's "Simple Made Easy". Work only on the code that the PR adds or changes, and on code that it directly touches.
- Find each place where the PR braids concerns together: state with identity, policy with mechanism, what with how or when, data with the code that interprets it. Pull each one apart into its simplest parts.
- Compose the parts back from plain values and small functions. Prefer data that a reader can inspect over control flow that hides it.
- Keep a change only if the result has fewer concepts, or the same concepts with less coupling, and is no harder to read.
- A fold that saves lines with generic machinery is not simpler: trait plumbing, flag parameters, or a type parameter added only for reuse. Plain duplicated arms are often the better reading.
- Record a simplification that you examined and rejected in one sentence at the site, so the next pass does not retry it.

Step 4. Machine sympathy pass. Read the PR's hot paths as data-oriented code:
- Remove each allocation on a steady-state path. If a size is known at compile time, use a stack array. If it is usually small, use a small inline vector. Otherwise size the buffer once with its known capacity. Never add an allocation only to satisfy the borrow checker.
- Lay out data for how the code reads it. Keep data that is read together next to each other. Prefer flat, contiguous data over pointer chasing. Do not hold a lock or a borrow across an await.
- Run independent I/O concurrently, with a bound. Run only dependent steps in sequence.
- Change a path only when its cost is real, measured or clear from its known cardinality. Do not make the code harder to read for a cost that you cannot show.

Owner rulings that are not defects. Do not re-raise them:
<rulings, or "none">

Rules:
- Follow the repository's CLAUDE.md and AGENTS.md. Read its testing guide before you touch a test.
- Prove that each new or changed test can fail: inject the defect, see the test go red, then revert.
- In the commit that deletes a test, name the surviving test that covers it.
- Root-cause each property-test failure, and add its reproducer as a deterministic test.
- Do not run tests locally when CI runs them. Before each push, run only the fast compile, lint, and format checks. Then push, and let CI judge the tests. Format only the changed files, never the whole crate.
- Run locally only what CI cannot do: the injection proofs, where you inject a defect, see the test go red, and revert.
- Never run `pkill` or `killall` on build or test processes: other sessions use this machine.
- Use conventional commit titles.
- Commit and push each verified fix at once, with a plain push. Never force-push.
- If the base branch moves, merge it in. Do not rebase.

Step 5. Drive CI to green. After the last push, wait for every check to finish. For each failure:
1. Read the job log and find the root cause.
2. Fix it, push, and wait again.
3. Continue until every required check passes.
Do not re-run a job to hide a failure. If a failure comes from a flaky test, find its cause and fix the test. Stop and report only in these cases:
- the fix needs a decision that only the owner can make;
- the failure is outside the PR and outside your control, such as a runner outage. Re-run the job once to confirm, then report it.

After CI is green, mark test files and mechanical edits as viewed on the PR with the GraphQL `markFileAsViewed` mutation. Leave the critical production files unviewed.

Write a report to <scratchpad>/<pr>-review.md. It must contain:
- each finding with its verdict: fixed, or rejected with the reason;
- the commits;
- the net lines before and after, split into production, tests, and docs;
- the CI state.

Final message: three to six short lines.
```

For correctness-critical code, such as concurrency, durability, or a state
machine, tell the agent which property suites the PR touches. CI runs them;
the agent proves each new or changed property red once locally.

## After the agents finish

For each PR, report to the user:

- the findings, each fixed or rejected;
- the commits;
- the net line change;
- the CI state;
- the files left unviewed for the user's review.

Read the report file before you summarize. Do not predict a result before its
notification arrives.
