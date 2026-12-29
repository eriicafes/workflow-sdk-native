---
"workflow-sdk-native": minor
---

A remote stream write whose answer is lost is sent again only on a World whose sessions implement the new `StreamWriteDeduper`, and otherwise fails with `StreamWriteOutcomeUnknownError`.
