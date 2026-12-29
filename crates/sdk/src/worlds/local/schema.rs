//! The World's SQLite schema: world-local's tables, as its `db/schema.ts`
//! makes them, and `stream_writers`, which counts the chunks each writer of a
//! stream has stored. `PRAGMA user_version` records how many of the
//! migrations have run. world-local counts its own there, so the two don't
//! open each other's databases.

/// The migrations, in order.
pub const MIGRATIONS: &[&str] = &[include_str!("migrations/0001_initial.sql")];

/// The schema version the migrations reach.
pub const SCHEMA_VERSION: usize = MIGRATIONS.len();
