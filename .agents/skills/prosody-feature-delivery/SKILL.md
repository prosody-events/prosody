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

1. Use one parent issue with **Scope** set to **Tracker**.
   Link the design, work order, verification and release conditions.
2. Use one native sub-issue per reviewable change. Set **Scope** to
   **Code** or **Verification**. Assign the earliest relevant milestone.
   Keep client upgrades in the release milestone.
3. Record the outcome, issue, first deliverable, lane, start condition,
   merge prerequisites and proof in a table. Name the integration owner.
4. Link only immediate completion blockers. Check direction and cycles.
   Mark work **Ready** if it can start with a fixture.
5. Use a project view filtered by the parent issue. Check the saved
   membership, fields and dependencies. Count each leaf once.
6. Name the final integration PR and the verification issue in the work order.
   Schedule one independent [composition review](../../../DELIVERY.md#feature-composition)
   for the complete feature alongside final CI.

## Direct the work

Give each active task one owner. Follow the [ownership checks](../../../DELIVERY.md#ownership)
when you start or resume work and before each review handoff.
Verify the assignee on the issue and each PR.

Include the exact base, paths, invariant,
first deliverable, acceptance checks and permitted actions in each handoff.
Identify shared files and their owner. Include the review rules and
[decisions and blockers](../../../DELIVERY.md#decisions-and-blockers)
in every supervisor prompt and worker handoff. Delegate only when authorized.

Start independent work in parallel. Deliver one real operation through
the system early. Stack only true dependencies. Keep partial work open.
Reference the parent with `Refs`. Use `Closes` only for complete code
issues on the final PR to `main`.

Check the repository principles and design before you escalate a decision.
Use the affected issue for maintainer decisions. Never ask a blocking
question unless the maintainer explicitly requests one. Before you stop,
check active workers, CI, reviews and ready issues. Continue every safe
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
affected check. Set the bug label and severity.

Include [acceptance verification](../../../DELIVERY.md#verify-acceptance)
in every PR review. Check off proven criteria on the original issues.
Confirm the saved checklists before [Human review](../../../DELIVERY.md#human-review).
Require all current criteria, reviews and checks to pass. For the final feature PR, also verify
the composition result on the current commit. Keep explicit draft holds.
Respond to feedback. Return fixes to **In progress** and repeat Automated
review before you request another human review. Never count a
reviewed stack as merged. After the maintainer merges, verify inclusion,
closure, project status and newly available work.

Record the candidate, environment, expected and observed results and
evidence on the verification issue. Mark each check PASS, FAIL or BLOCKED.
Repeat affected checks when the candidate changes. Close verification
only when its evidence holds. Separate verified, published, deployed
and enabled outcomes.

For a client upgrade, follow [client promotion](../../../DELIVERY.md#client-promotion).
Report the next outcome, completed work, remaining risks and next action
by owner. Link the parent, project, PRs and verification evidence.
