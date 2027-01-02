---
"workflow-sdk-native": minor
---

The Rust Postgres World runs on tokio-postgres instead of SQLx: `Config::pool` is a `deadpool_postgres::Pool` and needs a `direct_connection_string`.
