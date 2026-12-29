---
"@eriicafes/workflow-world-remote": minor
---

A stream write whose answer is lost is sent again only when the server stores it once, and otherwise fails with `StreamWriteOutcomeUnknownError` instead of possibly being stored twice.
