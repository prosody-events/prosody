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

## Issue policy

Create a GitHub issue only for a defect that affects a released version.
Verify the defect in a published artifact or its exact release source first.
Name the affected version and include the evidence in the issue.
Reuse an existing issue for the same defect.

Do not create issues to track branches or unreleased work.
Track changes and review findings on the PR.
Use the PR for ownership, project status, acceptance criteria and review evidence.
For a stack, record shared verification on the final integration PR.

## Ownership

For maintainer delivery, follow the [issue policy](#issue-policy).
Assign an existing issue when work starts. Assign the same owner to each
PR as soon as you open or resume it. Assign standalone PRs directly.
Use the designated owner or the authenticated maintainer for work that
you perform on their behalf. Preserve existing
assignments. Report conflicting ownership or missing permissions.

Read back the assignees on each issue and PR after assignment and before
each review handoff. Correct omissions before you advance the status.
Check [Missing owners](https://github.com/orgs/prosody-events/projects/1/views/11)
for active project items. A linked PR can be absent from the project.

## Decisions and blockers

Never ask a blocking question unless the maintainer explicitly requests one.
Use the project to request a decision. Keep routine review in its review queue.

1. Read the repository principles and the design first. Check prior decisions,
   callers and tests. Choose the simplest reversible option that preserves
   the guarantees and stays within your authority.
2. Workers report unresolved decisions to the delivery lead. The lead pauses
   only the action that needs a maintainer decision, permission or external
   dependency. Never infer consent from silence.
3. As the lead, record the blocker, evidence, recommendation, owner and
   condition to resume on the affected issue. State why the work cannot proceed.
   Use the PR if it stands alone. Set only that item's project status to
   **Blocked** and verify it.
   If access fails, save the details for handoff and retry when access returns.
4. Continue all safe work in scope, including independent parts of that issue.
   Put a time limit on waits. Check for decisions at each handoff and before
   stopping. Resume the affected work and update its status when the blocker clears.

## Automated review

For authorized delivery work, keep the PR in draft until the maintainer
can review it. Update the existing project item when you have access.
Use the issue if it tracks the PR. Otherwise use the standalone PR.

1. Verify [ownership](#ownership). Use **In progress** for implementation and fixes.
2. Move the item to [Automated review](https://github.com/orgs/prosody-events/projects/1/views/10)
   when the change is ready for checks. Verify the status after you link a PR.
   A link alone never signals readiness for human review.
3. Run [Decomplect](#decomplect-review) on nontrivial code while CI runs.
   Record the reviewed commit. Check required jobs in GitHub Checks on the same commit.
   On the final integration PR, also require a [feature composition](#feature-composition) check.
4. For confirmed findings or failed checks that need fixes, return to **In progress**.
   Resolve the cause. Repeat Automated review on the new head.
   Follow [Decisions and blockers](#decisions-and-blockers) for external dependencies.
5. [Verify acceptance](#verify-acceptance) on the current head before
   [Human review](#human-review). Require all applicable reviews and checks
   to pass. Preserve explicit draft holds, including validation against unreleased core.

## Verify acceptance

Read the PR and each issue it implements. Check every acceptance criterion,
including checked boxes and requirements in prose. Use the PR's stated
outcome if it stands alone.

1. During review, compare each criterion with the actual behavior at the
   reviewed commit. Cite the relevant code, test result or measurement.
   Check which cases ran. A green CI summary alone is insufficient.
2. Separate requirements due now from work explicitly assigned to a later
   PR, merge or release. If one box covers both, split it without changing
   the requirements. Leave future boxes open. Name the owner and next
   check. Never defer a failed check to make a PR ready.
3. The delivery owner records the reviewed commit and evidence on the
   original item. Read the latest text before editing. Check off each
   fully verified criterion. Clear invalid checks with a reason. Preserve
   unrelated edits and confirm the saved boxes on GitHub.
4. Keep the PR in draft if any current criterion fails, lacks proof or
   has an incomplete checklist update. After a change, recheck affected
   criteria and confirm the other evidence still applies.

After merge or release, verify the criteria due at that point.
Update the original checklist before you close the issue.

## Feature composition

During **Automated review**, ask one reviewer independent of the authors
to challenge the complete feature. Start alongside final CI. Keep component
PRs on their usual schedule. Use the final integration PR or an existing
verification issue.

Give the reviewer the design, the complete change and the integration commit.
Include earlier PRs that already reached `main`. Ask for a concrete sequence
that breaks a guarantee when components interact. Trace the actual callers,
state changes and recovery paths. Check which tests would detect the failure.
Use existing evidence. Do not edit code, run builds or repeat PR reviews.

The integration owner records the reviewer, commit, paths examined and result.
Use **PASS** when the evidence supports the guarantees. Use **FAIL** for a
confirmed defect and **BLOCKED** for missing evidence or an unresolved material risk.
For each finding, record the code location, sequence, expected and observed
behavior, and the decision. Explain rejected findings.

Route confirmed defects through the usual fix and regression checks.
Escalate only a material question that remains open. On a new commit,
check the diff and repeat only affected traces. Record which evidence still applies.
Require **PASS** on the current commit before **Human review**.
If a verification issue exists, keep it open for the separate checks on `main`.

## Human review

The maintainer owns approval and merge for every Prosody delivery PR.
Never submit an approving review, enable auto-merge or merge the PR.
Passing CI and an agent review cannot replace maintainer approval.
Include this rule in each handoff.

1. After [Automated review](#automated-review), confirm [acceptance](#verify-acceptance)
   and [ownership](#ownership).
   Mark the PR ready for review.
   Move the item to [Human review](https://github.com/orgs/prosody-events/projects/1/views/4)
   and send the maintainer the PR link.
2. Leave the PR open. Check the latest reviews, inline threads and general
   comments when feedback arrives or work resumes.
3. Respond in each original thread. Answer questions directly. Check proposed
   changes against the code. Explain disagreements. Record any required
   [maintainer decision](#decisions-and-blockers) on the affected item.
4. For requested fixes, return the PR to draft and the item to **In progress**.
   Push a new commit to the same branch. Reply with the fix and its evidence.
   Leave approval and final resolution to the maintainer.
5. Repeat Automated review, including Decomplect on nontrivial fixes.
   Request another human review only after the new head passes.
   If an issue exists, keep it open until its completion criteria hold.

Use **Integrated** for reviewed work on a held branch. Keep it out of
both review queues. Confirm inclusion on `main` before you mark code **Done**.

## Decomplect review

Run this review whenever a change affects behavior, APIs, invariants,
data layout, concurrency, persistence or resource use. Include test logic
that determines whether a defect can escape. A small diff can qualify.
Skip this pass for prose, formatting and purely mechanical edits.

Follow the [shared Decomplect skill](.agents/skills/prosody-decomplect/SKILL.md).
For a review request, report findings. A review alone grants no permission
to edit, push, comment or change review state.

## Client promotion

Use the [shared client upgrade skill](.agents/skills/prosody-promote-clients/SKILL.md)
only for a requested upgrade or validation. Track client updates in the
release milestone. Keep core publication, client PRs and client publication
separate. Leave PRs open for the maintainer. Never publish a package as
part of this workflow.
