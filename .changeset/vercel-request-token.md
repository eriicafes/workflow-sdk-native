---
"workflow-sdk-native": minor
---

Add `use_request`, which gives the Vercel World the OIDC token of a request, as its webhook handler and the RPC server do. The World also reads `VERCEL_OIDC_TOKEN_FILE`.
