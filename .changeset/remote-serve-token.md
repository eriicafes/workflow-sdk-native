---
"workflow-sdk-native": minor
---

`worlds::remote::serve` refuses every request when `WORKFLOW_REMOTE_TOKEN` is unset, unless `ServeOptions::token` is `None`.
