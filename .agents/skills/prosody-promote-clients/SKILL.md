---
name: prosody-promote-clients
description: Promote a published Prosody core release to the four language clients or validate an unreleased commit on request. Use for client upgrades across the release milestone.
---

Read and follow [Upgrade Prosody clients](references/upgrade-prosody-clients.md)
and its [Gotchas](references/gotchas.md). Use the [per-agent prompt](references/agent.md)
for each binding. Include the applicable validation overrides and these
Prosody rules in each handoff. These rules take precedence over the template.

- Run only the requested mode. Use the available tools for delegation,
  review and PR creation. If delegation is unavailable, follow the same
  prompt for each client.
- Use the authorized public GitHub account and commit identity.
  Never copy an identity placeholder into Git configuration.
- Open or update a draft PR. Defer `gh pr ready` until the registry
  source is correct and [Automated review](../../../DELIVERY.md#automated-review)
  passes on the current revision. Missing required checks block handoff.
  Keep validation PRs in draft.
- Follow [Human review](../../../DELIVERY.md#human-review) for release PRs.
  Never approve, merge or publish. Record results in the release milestone.
