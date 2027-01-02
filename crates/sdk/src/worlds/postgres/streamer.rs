//! Streams, as world-postgres's streamer keeps them: chunks in
//! `workflow_stream_chunks` with increasing `chnk_` IDs, a stream ending
//! at its first EOF row, and each chunk announced with `NOTIFY` on
//! [`STREAM_TOPIC`], which readers that wait listen to.
//!
//! A write takes the stream's advisory lock, so writers in every process
//! append in order, and reads its run's row `FOR SHARE`, so it waits for a
//! purge of the run's data or a deletion of the run. A deletion leaves no row
//! to read but a tombstone, which a statement of its own looks for: the one
//! that waited doesn't see it. Writes to a run whose data was deleted, or that
//! the retention sweep deleted, are dropped, as world-postgres drops them.
//! Nothing is appended after a stream's end. What each writer has stored is
//! kept in `workflow_stream_writers`, so a write sent again stores nothing
//! twice.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tokio::sync::broadcast;
use workflow_sdk_rs_protocol::client::{
    StreamChunk, StreamChunksResponse, StreamInfoResponse, StreamsGetChunksInput,
};
use workflow_sdk_rs_protocol::payload::Payload;

use super::db::{Db, Fail};
use super::notify::{Note, Notifications};
use super::queries::Transaction;
use super::retention::STREAM_TOPIC;
use super::sql::Columns;
use super::statement::Sql;
use super::world::Storage;
use crate::worlds::streamer::{WriterPosition, deduping_write_session};
use crate::worlds::{
    BoxFuture, StreamWriteSession, Streamer, Streams, StreamsCloseInput,
    StreamsCreateWriteSessionInput, StreamsGetInfoInput, StreamsListInput, StreamsWriteMultiInput,
    WorldError,
};

/// The page size of `streams.getChunks` when the call names none.
const CHUNKS_PAGE_LIMIT: u32 = 100;

/// The longest a read of a stream's chunks waits for one.
pub(super) const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiting read reads again without a notification, in case
/// the listening connection missed one.
const STREAM_POLL_INTERVAL: Duration = Duration::from_secs(1);

impl Streamer for Storage {
    fn streams(&self) -> &dyn Streams {
        self
    }
}

impl Streams for Storage {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            append(
                &self.db,
                &input.run_id.0,
                &input.name,
                &input.chunks,
                false,
                None,
            )
            .await
            .map_err(Fail::into_world)?;
            Ok(())
        })
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            append(&self.db, &input.run_id.0, &input.name, &[], true, None)
                .await
                .map_err(Fail::into_world)?;
            Ok(())
        })
    }

    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        Box::pin(async move {
            let page = if input.wait.is_some() {
                read_waiting(&self.db, &self.notifications, &input).await
            } else {
                read(&self.db, &input).await
            };
            page.map_err(Fail::into_world)
        })
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        Box::pin(async move { info(&self.db, &input.name).await.map_err(Fail::into_world) })
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        Box::pin(async move {
            list(&self.db, &input.run_id.0)
                .await
                .map_err(Fail::into_world)
        })
    }

    /// A writer whose writes sent again store nothing twice.
    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        Box::pin(async move {
            let (db, stream) = (self.db.clone(), input.clone());
            let write = move |chunk_seq, chunks: Vec<Payload>| -> BoxFuture<'static, _> {
                let (db, stream) = (db.clone(), stream.clone());
                Box::pin(async move {
                    let writer = WriterPosition {
                        writer_id: &stream.writer_id,
                        chunk_seq,
                    };
                    append(
                        &db,
                        &stream.run_id.0,
                        &stream.name,
                        &chunks,
                        false,
                        Some(writer),
                    )
                    .await
                    .map_err(Fail::into_world)
                })
            };
            Ok(Some(deduping_write_session(
                Arc::new(self.clone()),
                input,
                Box::new(write),
            )))
        })
    }
}

/// Appends chunks to a stream, and its end when `eof`. Of a writer's
/// chunks, only those it has not stored are appended. Reports whether it had
/// stored them all.
pub(super) async fn append(
    db: &Db,
    run_id: &str,
    name: &str,
    chunks: &[Payload],
    eof: bool,
    writer: Option<WriterPosition<'_>>,
) -> Result<bool, Fail> {
    if chunks.is_empty() && !eof {
        return Ok(false);
    }
    let mut session = db.queries.begin().await?;
    let result = append_in(db, &mut session, run_id, name, chunks, eof, writer).await;
    match result {
        Ok(Append::Commit(sql)) => {
            session.commit(sql).await?;
            Ok(false)
        }
        Ok(append) => {
            session.abort().await;
            Ok(matches!(append, Append::Duplicate))
        }
        Err(fail) => {
            session.abort().await;
            Err(fail)
        }
    }
}

/// What an append does once the stream is locked and read.
enum Append {
    /// Commits with these statements.
    Commit(Sql),
    /// Writes nothing: the stream takes no more chunks.
    Dropped,
    /// Writes nothing: the writer has stored every chunk.
    Duplicate,
}

async fn append_in(
    db: &Db,
    session: &mut Transaction,
    run_id: &str,
    name: &str,
    mut chunks: &[Payload],
    eof: bool,
    writer: Option<WriterPosition<'_>>,
) -> Result<Append, Fail> {
    let mut sql = db.sql();
    sql.push("SELECT pg_advisory_xact_lock(hashtextextended(")
        .text(&format!("{}:s:{name}", db.schema))
        .push(", 0));\nSELECT (SELECT max(id) FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push("), EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(" AND eof), COALESCE((SELECT expired_at IS NOT NULL FROM workflow.workflow_runs WHERE id = ")
        .text(run_id)
        .push(" FOR SHARE), false), COALESCE((SELECT stored FROM workflow.workflow_stream_writers WHERE stream_id = ")
        .text(name)
        .push(" AND writer_id = ")
        .text(writer.map_or("", |writer| writer.writer_id))
        .push("), 0);\nSELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = ")
        .text(run_id)
        .push(")");
    let rows = session.run(sql).await?;
    let [_, row, swept] = rows.as_slice() else {
        return Err(Fail::Data("the stream's head was not read".into()));
    };
    let (Some(row), Some(swept)) = (row.first(), swept.first()) else {
        return Err(Fail::Data("the stream's head was not read".into()));
    };
    let mut row = Columns::new(row);
    let head: Option<String> = row.read()?;
    let ended: bool = row.read()?;
    let purged: bool = row.read()?;
    let stored: i64 = row.read()?;
    let swept: bool = Columns::new(swept).read()?;
    if ended || purged || swept {
        if purged || swept {
            tracing::debug!(
                run_id,
                "[world-postgres] dropped stream chunks written after the run's data was deleted"
            );
        }
        return Ok(Append::Dropped);
    }
    let mut sql = db.sql();
    if let Some(writer) = writer {
        let duplicates = writer.duplicates(stored, chunks.len());
        if duplicates == chunks.len() {
            return Ok(Append::Duplicate);
        }
        sql.push("INSERT INTO workflow.workflow_stream_writers (stream_id, writer_id, run_id, stored) VALUES (")
            .text(name)
            .push(", ")
            .text(writer.writer_id)
            .push(", ")
            .text(run_id)
            .push(", ")
            .int((writer.chunk_seq + chunks.len()) as i128)
            .push(") ON CONFLICT (stream_id, writer_id) DO UPDATE SET stored = excluded.stored;\n");
        chunks = &chunks[duplicates..];
    }
    let count = chunks.len() + usize::from(eof);
    let ids = chunk_ids(head.as_deref(), count);
    for (index, id) in ids.iter().enumerate() {
        let (data, end) = match chunks.get(index) {
            Some(chunk) => (chunk.as_bytes(), false),
            None => (&[][..], true),
        };
        sql.push("INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES (")
            .text(id)
            .push(", ")
            .text(name)
            .push(", ")
            .text(run_id)
            .push(", ")
            .bytes(data)
            .push(", ")
            .bool(end)
            .push(");\n");
    }
    sql.push("SELECT pg_notify(")
        .text(STREAM_TOPIC)
        .push(", ")
        .text(
            &serde_json::json!({
                "streamId": name,
                "chunkId": ids.last().cloned().unwrap_or_default(),
                "firstChunkId": ids.first().cloned().unwrap_or_default(),
            })
            .to_string(),
        )
        .push(")");
    Ok(Append::Commit(sql))
}

/// `count` increasing chunk IDs above `head`: fresh ones when the clock is
/// past it, otherwise `head`'s time with its random part incremented, as a
/// monotonic ULID generator does within one millisecond.
fn chunk_ids(head: Option<&str>, count: usize) -> Vec<String> {
    let mut last = head.map(str::to_owned);
    let mut ids = Vec::with_capacity(count);
    for _ in 0..count {
        let fresh = format!("chnk_{}", crate::client::ulid());
        let id = match &last {
            Some(last) if fresh.as_str() <= last.as_str() => increment(last),
            _ => fresh,
        };
        last = Some(id.clone());
        ids.push(id);
    }
    ids
}

/// The ID after `id` in Crockford's base32.
fn increment(id: &str) -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut bytes = id.as_bytes().to_vec();
    for index in (5..bytes.len()).rev() {
        let digit = ALPHABET
            .iter()
            .position(|c| *c == bytes[index])
            .unwrap_or(0);
        if digit + 1 < ALPHABET.len() {
            bytes[index] = ALPHABET[digit + 1];
            return String::from_utf8(bytes).unwrap_or_default();
        }
        bytes[index] = ALPHABET[0];
    }
    format!("{id}0")
}

/// The ID of the first EOF row, the end, of the stream that a statement's
/// first value names.
const END: &str =
    "(SELECT min(id) FROM workflow.workflow_stream_chunks WHERE eof AND stream_id = $1)";

/// `streams.getInfo`: the index of the stream's last chunk and whether it
/// ended.
async fn info(db: &Db, name: &str) -> Result<StreamInfoResponse, Fail> {
    let mut sql = db.sql();
    sql.push("SELECT (SELECT count(*) FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(&format!(
            " AND NOT eof AND ({END} IS NULL OR id < {END})), {END} IS NOT NULL"
        ));
    let rows = db.fetch(sql).await?;
    let Some(row) = rows.first() else {
        return Err(Fail::Data("the stream's end was not read".into()));
    };
    let mut row = Columns::new(row);
    Ok(StreamInfoResponse {
        tail_index: row.read::<i64>()? - 1,
        done: row.read()?,
    })
}

/// `streams.getChunks`: the chunks after the cursor, or from `startIndex`
/// without one, a negative index counting from the stream's end.
async fn read(db: &Db, input: &StreamsGetChunksInput) -> Result<StreamChunksResponse, Fail> {
    let limit = i64::from(input.limit.unwrap_or(CHUNKS_PAGE_LIMIT).max(1));
    let cursor = input
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
        .and_then(|cursor| STANDARD.decode(cursor).ok())
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let after = cursor
        .as_ref()
        .and_then(|cursor| cursor.get("c")?.as_str().map(str::to_owned));
    let mut base = cursor
        .as_ref()
        .and_then(|cursor| cursor.get("i")?.as_i64())
        .unwrap_or(0);
    let mut skip = 0;
    if cursor.is_none() {
        base = match input.start_index.unwrap_or(0) {
            start if start < 0 => (info(db, &input.name).await?.tail_index + 1 + start).max(0),
            start => start,
        };
        skip = base;
    }
    let mut sql = db.sql();
    // One statement reads the chunks and whether the stream ended, so an end
    // is never seen without the chunks written before it.
    sql.push("SELECT ended.done, chunks.id, chunks.data FROM (SELECT EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE eof AND stream_id = ")
        .text(&input.name)
        .push(&format!(
            ") AS done) ended LEFT JOIN (SELECT id, data FROM workflow.workflow_stream_chunks WHERE NOT eof AND stream_id = $1 AND ({END} IS NULL OR id < {END})"
        ));
    if let Some(after) = &after {
        sql.push(" AND id > ").text(after);
    }
    sql.push(" ORDER BY id OFFSET ")
        .int(skip)
        .push(" LIMIT ")
        .int(limit + 1)
        .push(") chunks ON true ORDER BY chunks.id");
    let rows = db.fetch(sql).await?;
    let has_more = rows.len() as i64 > limit;
    let mut done = false;
    let mut data = Vec::new();
    let mut last_id = None;
    for row in rows.iter().take(limit as usize) {
        let mut row = Columns::new(row);
        done = row.read()?;
        // A stream with no chunks to read has one row, without any.
        let Some(id) = row.read::<Option<String>>()? else {
            break;
        };
        data.push(StreamChunk {
            index: (base + data.len() as i64) as u64,
            data: Payload::from(row.read::<Vec<u8>>()?),
        });
        last_id = Some(id);
    }
    let done = done && !has_more;
    let cursor = match (has_more, last_id) {
        (true, Some(id)) => Some(
            STANDARD
                .encode(serde_json::json!({"c": id, "i": base + data.len() as i64}).to_string()),
        ),
        _ => None,
    };
    Ok(StreamChunksResponse {
        data,
        cursor,
        has_more,
        done,
    })
}

/// `streams.getChunks` that waits up to the call's `wait` while the stream
/// has no chunk past the cursor and hasn't ended, woken by its chunks'
/// notifications.
async fn read_waiting(
    db: &Db,
    notifications: &Notifications,
    input: &StreamsGetChunksInput,
) -> Result<StreamChunksResponse, Fail> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_STREAM_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    let mut receiver = notifications.subscribe();
    loop {
        let page = read(db, input).await?;
        let now = tokio::time::Instant::now();
        if !page.data.is_empty() || page.done || now >= deadline {
            return Ok(page);
        }
        let until = (now + STREAM_POLL_INTERVAL).min(deadline);
        loop {
            match tokio::time::timeout_at(until, receiver.recv()).await {
                Ok(Ok(Note::Chunk(stream))) if stream == input.name => break,
                Ok(Ok(Note::Lost)) => break,
                Ok(Ok(_)) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    tokio::time::sleep_until(until).await;
                    break;
                }
                _ => break,
            }
        }
    }
}

/// `streams.list`: the names of a run's streams.
async fn list(db: &Db, run_id: &str) -> Result<Vec<String>, Fail> {
    let mut sql = db.sql();
    sql.push("SELECT DISTINCT stream_id FROM workflow.workflow_stream_chunks WHERE run_id = ")
        .text(run_id)
        .push(" ORDER BY stream_id");
    let rows = db.fetch(sql).await?;
    rows.iter()
        .map(|row| Columns::new(row).read().map_err(Fail::from))
        .collect()
}

#[cfg(test)]
#[path = "streamer_tests.rs"]
mod tests;
