---
"workflow-sdk-native": patch
---

A World may answer a read with a conflict, so a deadlock while the Rust Postgres World reads no longer fails the write.
