---
"workflow-sdk-native": patch
---

`withWorkflow` accepts any Vercel config, and refuses a `framework` with no `buildCommand` or `build` script.
