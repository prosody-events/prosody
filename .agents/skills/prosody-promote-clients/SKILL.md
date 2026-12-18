---
name: prosody-promote-clients
description: Promote a published Prosody core release to the four language clients or validate an unreleased commit on request. Use for client upgrades across the release milestone.
---

Read [Upgrade Prosody clients](references/upgrade-prosody-clients.md)
and its [Gotchas](references/gotchas.md). Follow the [binding procedure](references/agent.md)
for each client. Apply the validation overrides only on request.

Keep PRs in draft during [Automated review](../../../DELIVERY.md#automated-review).
For release PRs, verify the registry source and required checks before
[Human review](../../../DELIVERY.md#human-review). Keep validation PRs in draft.
Never approve, merge or publish. Record results in the release milestone.
