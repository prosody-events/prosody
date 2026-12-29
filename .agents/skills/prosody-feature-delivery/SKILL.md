---
name: prosody-feature-delivery
description: Plan, set up or supervise a Prosody feature across GitHub issues and PRs. Use for dependencies, work assignments, verification and handoff to the maintainer.
---

# Deliver a Prosody feature

Read [AGENTS.md](../../../AGENTS.md) and the [delivery guide](../../../DELIVERY.md).
Use the [Prosody project](https://github.com/orgs/prosody-events/projects/1).
These instructions work without a personal skill installation.

## Establish the scope

Distinguish planning, project updates, implementation, review and release.
Do only the requested work. A request for a plan or a supervisor prompt
ends at handoff. Preserve explicit holds and existing assignments.
Never approve a PR, enable auto-merge or merge a PR.

Read the design and the latest issue comments. Check the default branch,
open and merged PRs, current reviews, CI selection and project views.
Reuse existing work. Identify the first useful outcome, exclusions,
compatibility limits and the last safe rollback point.

## Plan and track

Follow the [issue policy](../../../DELIVERY.md#issue-policy).
Track each reviewable change on its PR. Reuse existing trackers and
verification issues when they apply. Link the design, work order,
verification and release conditions. Assign the earliest relevant milestone.
Keep client upgrades in the release milestone.

1. Record the outcome, first deliverable, lane, start condition,
   merge prerequisites and proof in a table. Name the integration owner.
2. Link only immediate completion blockers. Check direction and cycles.
   Mark work **Ready** if it can start with a fixture.
3. Check project membership, fields and dependencies. Count each change once.
4. Name the final integration PR in the work order.
   Schedule one independent [composition review](../../../DELIVERY.md#feature-composition)
   for the complete feature alongside final CI.

## Direct the work

Give each active task one owner. Follow the [ownership checks](../../../DELIVERY.md#ownership)
when you start or resume work and before each review handoff.
Verify the assignee on each PR and any linked issue.

Include the exact base, paths, invariant,
first deliverable, acceptance checks and permitted actions in each handoff.
Identify shared files and their owner. Include the review rules and
[decisions and blockers](../../../DELIVERY.md#decisions-and-blockers)
in every supervisor prompt and worker handoff. Delegate only when authorized.

Start independent work in parallel. Deliver one real operation through
the system early. Stack only true dependencies. Keep partial work open.
Use `Refs` for an existing parent issue. Use `Closes` only when the final
PR to `main` resolves the issue.

Check the repository principles and design before you escalate a decision.
Record maintainer decisions on the PR or its issue. Never ask a blocking
question unless the maintainer explicitly requests one. Before you stop,
check active workers, CI, reviews and ready work. Continue every safe
task in scope while a decision or review is pending.

Choose proof by risk. Check existing coverage for mechanical changes.
For behavior changes, test an observable result. Control the schedule
for races. Interrupt recovery for persistence changes. Record a baseline
and resource bounds for performance claims. Follow the repository checks
and prove each new or changed test can fail.

## Review and verify

Keep the PR in draft during [Automated review](../../../DELIVERY.md#automated-review).
Run [Decomplect](../../../DELIVERY.md#decomplect-review) on nontrivial code.
Verify CI on the exact head. Investigate failures
before retries. Preserve the reproducer and link the defect to the first
affected check. For a released defect, set the bug label and severity on its issue.

Include [acceptance verification](../../../DELIVERY.md#verify-acceptance)
in every PR review. Check off proven criteria on the original PR or issue.
Confirm the saved checklists before [Human review](../../../DELIVERY.md#human-review).
Require all current criteria, reviews and checks to pass. For the final feature PR, also verify
the composition result on the current commit. Keep explicit draft holds.
Respond to feedback. Return fixes to **In progress** and repeat Automated
review before you request another human review. Never count a
reviewed stack as merged. After the maintainer merges, verify inclusion,
closure, project status and newly available work.

Record the candidate, environment, expected and observed results and
evidence on the final PR or an existing verification issue. Mark each check PASS, FAIL or BLOCKED.
Repeat affected checks when the candidate changes. Close verification
only when its evidence holds. Separate verified, published, deployed
and enabled outcomes.

For a client upgrade, follow [client promotion](../../../DELIVERY.md#client-promotion).
Report the next outcome, completed work, remaining risks and next action
by owner. Link the project, PRs, verification evidence and any parent issue.
