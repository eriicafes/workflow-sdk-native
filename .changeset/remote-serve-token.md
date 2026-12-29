---
"workflow-sdk-native": minor
---

`remote::serve` refuses every request when `WORKFLOW_REMOTE_TOKEN` is unset, unless `ServeOptions::token` is `None`.
