---
name: prosody-decomplect
description: Review nontrivial Prosody code for correctness, coupling, allocation, data layout and concurrency. Use during PR reviews and authorized repairs.
---

Read and follow [Decomplect](references/decomplect.md), including the
reviewer prompt and report. Pass these Prosody rules to the reviewer.
They take precedence over the template.

- For review alone, report findings. Only make authorized changes.
  Do not mark files as viewed on the maintainer's behalf without permission.
- Use the repository's required checks, including local tests.
- The Claude tool, model and delegation instructions apply to Claude.
  In Codex, use the available review tools for the same steps.
  If delegation is unavailable, review directly.
- Keep the PR in draft during [Automated review](../../../DELIVERY.md#automated-review).
  Follow [Human review](../../../DELIVERY.md#human-review) after the checks pass.
  Never approve or merge a PR.
