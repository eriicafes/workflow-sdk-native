---
"workflow-sdk-native": minor
---

Worlds open with one `Config` that holds the executor and reads its unset fields from the environment, instead of `open_default`, `open_with`, `from_env` and `start`, and `VercelWorld::new` returns a `Result`.
