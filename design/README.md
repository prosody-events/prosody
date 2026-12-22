# Prosody designs

Read the [architecture overview](../ARCHITECTURE.md) for current behavior.
Each design describes a change, its guarantees and its limits.
The linked issue tracks implementation and verification.

| Design | Status | Issue |
| --- | --- | --- |
| [Deferred key runs](deferred-key-runs.md) | Proposed | [#179](https://github.com/prosody-events/prosody/issues/179) |
| [One schedule for application timers](deferred-timer-replacement.md) | Proposed | [#242](https://github.com/prosody-events/prosody/issues/242) |
| [Transactional sends](transactional-sends.md) | Proposed | [#161](https://github.com/prosody-events/prosody/issues/161) |

## Add a design

1. Give the Markdown file a short name that describes the change.
2. Describe the user problem and the guarantee first.
3. State the costs, failure behavior and compatibility limits.
4. Link the design and its issue in this table.
5. Update the status when the decision changes.
