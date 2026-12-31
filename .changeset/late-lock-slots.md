---
"workflow-sdk-native": patch
---

Runs in progress may replay differently: a lock slot that arrives after its `lock()` call was dropped counts as held, so the run fails with `LockLostError` once its lease runs out.
