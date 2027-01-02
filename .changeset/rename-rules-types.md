---
"workflow-sdk-native": minor
---

Renamed the protocol's `RulesRead` to `Lookup`, `RulesRecord` to `Match`, `RulesWrite` to `Write` and `StoreCommit` to `Changes`, whose `expire` and `reclaim` are now `expiry` and `releasePending`.
