---
"workflow-sdk-native": minor
---

A remote stream write whose answer is lost is sent again and stored once on a World whose sessions implement the new `StreamWriteDeduper`, and fails with `StreamWriteOutcomeUnknownError` on others.
