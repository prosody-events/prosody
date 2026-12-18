# Review and fix pull requests

Use the PR or diff provided for review. Identify the repository, base and
head commit. Read the design, earlier findings, review focus and owner
rulings. Do not raise settled decisions as defects.

If you need a checkout, verify that it matches the reviewed commit.
Never check out the branch over a dirty working tree.
Do not build in Docker unless the change needs it.

Step 1. Run your tool’s native code review once in report-only mode.
Use high review effort when available. Check the diff against the actual
base of the PR, including for a stacked PR.
Do not apply fixes or post comments during this pass.
If you are the native reviewer, return findings without starting another review.
If the command is unavailable, report that gap and inspect the diff directly.

For review alone, report the recommendations from steps 2 through 4
without editing, pushing or changing review state.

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

## Authorized fixes

Follow the repository's instructions. Read its testing guide before you touch a test.
For correctness-critical code, such as concurrency, durability, or a state
machine, identify the property suites the PR touches.

- Prove that each new or changed test can fail: inject the defect, see the test go red, then revert.
- In the commit that deletes a test, name the surviving test that covers it.
- Root-cause each property-test failure, and add its reproducer as a deterministic test.
- Follow the repository’s required checks. When it permits CI-only testing, use these rules.
  Do not run tests locally when CI runs them. Before each push, run only the fast compile, lint, and format checks. Then push, and let CI judge the tests. Format only the changed files, never the whole crate.
  Run locally only what CI cannot do: the injection proofs, where you inject a defect, see the test go red, and revert.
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

After CI is green, mark test files and mechanical edits as viewed only
when authorized. Leave the critical production files unviewed.

## Report

For each PR, report the reviewed commit and the following results.

- each finding with its verdict: fixed, or rejected with the reason;
- the commits;
- the net lines before and after, split into production, tests, and docs;
- the CI state;
- the files left unviewed for the user's review.

For a review alone, give the confirmed findings and the reasons for
rejections. Omit fields that do not apply.
