---
"@eriicafes/workflow-world-remote": minor
---

Event writes send every option the server takes and return `maxEvents`, lock and rate limit events carry `Date`s, `events.createBatch` is offered only by a World that has it, and a hook resume that requires deduplication is refused on a World without it.
