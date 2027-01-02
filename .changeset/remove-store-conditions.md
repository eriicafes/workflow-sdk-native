---
"workflow-sdk-native": minor
---

Removed `StoreConfig.conditions`, `StoreCommit.conditions` and `StoreCondition`: a delivery reads a run again before each write, so attributes set while it runs are kept.
