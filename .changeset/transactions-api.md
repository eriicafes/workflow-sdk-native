---
"workflow-sdk-native": minor
---

Replaced the Rust `Store` trait with `Transactions` and `World::store` with `World::transactions`: a World answers its clients' writes with `worlds::worldkit` instead of `worlds::store::call`.
