---
"workflow-sdk-native": minor
---

Renamed the protocol's `StoreConfig` to `TransactionsOptions`, `RulesLimits` to `TransactionsLimits`, `StoreRequest` to `TransactionRequest` and `StoreAnswer` to `TransactionAnswer`, along with the message fields that hold them: reads carry `lookups`, answers carry `matches` and commits carry `changes`.
