---
"workflow-sdk-native": minor
---

Add `use_request` and `Client::use_request`, which give the Vercel World the OIDC token of a request, as its RPC, webhook and stream handlers do. The World also reads `VERCEL_OIDC_TOKEN_FILE`.
