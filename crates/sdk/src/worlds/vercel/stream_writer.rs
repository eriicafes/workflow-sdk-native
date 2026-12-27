//! The writer of one stream through HTTP, which settles the writes whose
//! outcome is unknown, as the write session of `@workflow/world-vercel` does.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_protocol::world::WorldError;

use super::storage::{Fault, MAX_CHUNKS_PER_STREAM_WRITE};
use super::{VercelWorld, errors};
use crate::stream_socket::ResendingSession;
use crate::worlds::{
    BoxFuture, STREAM_UNWRITABLE, StreamWriteSession, StreamsCreateWriteSessionInput,
};

/// The most times a write whose outcome is unknown is sent again.
const RESEND_MAX_ATTEMPTS: u32 = 4;

/// The wait before the second resend, which each later one doubles. The
/// first goes out at once.
const RESEND_BASE: Duration = Duration::from_millis(500);

/// How long after the first a resend may still start, so a step blocked on
/// the write fails while it still has time to be retried.
const RESEND_DEADLINE: Duration = Duration::from_secs(15);

/// Writes a stream through HTTP for one writer. Each write names the writer
/// and the position of its first chunk among the writer's chunks. Once the
/// backend has answered one of the writer's writes with how it deduplicated
/// it, a write whose outcome is unknown is sent again unchanged: the backend
/// stores it if the earlier attempt never landed, and only acknowledges it if
/// it did.
pub(super) struct StreamWriter {
    world: VercelWorld,
    input: StreamsCreateWriteSessionInput,
    /// Closes the stream and gives up the writer.
    direct: Box<dyn StreamWriteSession>,
    /// Whether the backend has shown that it deduplicates the writer's
    /// writes.
    dedupes: bool,
}

impl StreamWriter {
    pub(super) fn new(world: VercelWorld, input: StreamsCreateWriteSessionInput) -> StreamWriter {
        StreamWriter {
            direct: crate::worlds::direct_write_session(Arc::new(world.clone()), input.clone()),
            world,
            input,
            dedupes: false,
        }
    }

    /// Sends one write and returns how the backend deduplicated it.
    async fn put(
        &mut self,
        chunk_seq: usize,
        chunks: &[Payload],
        resend: bool,
    ) -> Result<Option<String>, Box<Fault>> {
        let mut headers = vec![
            ("X-Stream-Writer-Id", self.input.writer_id.clone()),
            ("X-Stream-Chunk-Seq", chunk_seq.to_string()),
        ];
        if resend {
            headers.push(("X-Stream-Write-Resend", "true".to_owned()));
        }
        let response = self
            .world
            .stream_put(&self.input.run_id, &self.input.name, chunks, &headers)
            .await
            .map_err(|mut fault| {
                if fault.status == Some(409) {
                    fault.error.sentinel = STREAM_UNWRITABLE.to_owned();
                }
                fault
            })?;
        let dedupe = response.header("x-stream-write-dedupe").map(str::to_owned);
        self.acknowledged(dedupe.as_deref());
        Ok(dedupe)
    }

    /// Sends a write again until the backend acknowledges it, within the
    /// resend bounds. It is sent again after no answer, a 5xx or a 429. Any
    /// other answer is the backend's last word.
    async fn settle(
        &mut self,
        reason: &str,
        chunk_seq: usize,
        chunks: &[Payload],
    ) -> Result<(), WorldError> {
        let (run_id, stream) = (self.input.run_id.0.clone(), self.input.name.clone());
        let (writer_id, count) = (self.input.writer_id.clone(), chunks.len());
        if !self.dedupes {
            tracing::warn!(
                %run_id, %stream, %writer_id, chunk_seq, chunks = count, %reason,
                "[world-vercel] stream write outcome unknown, unsupported"
            );
            return Err(unknown_outcome(format!(
                "Stream write outcome unknown ({reason}); the backend has not confirmed it can deduplicate a resend, so the write was not resent"
            )));
        }
        let started = Instant::now();
        let mut resends = 0;
        let failure = loop {
            resends += 1;
            let fault = match self.put(chunk_seq, chunks, true).await {
                Ok(dedupe) => {
                    let outcome = match dedupe.as_deref() {
                        Some("duplicate") => "resent-duplicate-acked",
                        _ => "resent-acked",
                    };
                    tracing::info!(
                        %run_id, %stream, %writer_id, chunk_seq, chunks = count, %reason, resends,
                        "[world-vercel] stream write outcome unknown, {outcome}"
                    );
                    return Ok(());
                }
                Err(fault) => fault,
            };
            let again = fault
                .status
                .is_none_or(|status| status >= 500 || status == 429);
            let wait = RESEND_BASE * (1 << (resends - 1));
            if !again
                || resends == RESEND_MAX_ATTEMPTS
                || started.elapsed() + wait > RESEND_DEADLINE
            {
                break fault;
            }
            tokio::time::sleep(wait).await;
        };
        let error = &failure.error.message;
        tracing::warn!(
            %run_id, %stream, %writer_id, chunk_seq, chunks = count, %reason, resends, %error,
            "[world-vercel] stream write outcome unknown, failed"
        );
        if failure.status == Some(409) {
            return Err(failure.error);
        }
        Err(unknown_outcome(format!(
            "Stream write outcome unknown ({reason}); {resends} resend(s) did not settle it: {error}"
        )))
    }
}

/// The SDK's `StreamWriteOutcomeUnknownError`.
fn unknown_outcome(message: String) -> WorldError {
    WorldError {
        name: Some("StreamWriteOutcomeUnknownError".to_owned()),
        ..errors::stream_error(500, message)
    }
}

impl ResendingSession for StreamWriter {
    fn writer_id(&self) -> &str {
        &self.input.writer_id
    }

    /// Sends the chunks in requests of at most
    /// [`MAX_CHUNKS_PER_STREAM_WRITE`], so a failed one is sent again alone.
    fn write_at(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            for (index, page) in chunks.chunks(MAX_CHUNKS_PER_STREAM_WRITE).enumerate() {
                let seq = chunk_seq + index * MAX_CHUNKS_PER_STREAM_WRITE;
                let Err(fault) = self.put(seq, page, false).await else {
                    continue;
                };
                if !fault.outcome_unknown() {
                    return Err(fault.error);
                }
                self.settle(&fault.error.message, seq, page).await?;
            }
            Ok(())
        })
    }

    fn acknowledged(&mut self, dedupe: Option<&str>) {
        self.dedupes |= matches!(dedupe, Some("applied" | "duplicate"));
    }

    fn resend(
        &mut self,
        reason: String,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move { self.settle(&reason, chunk_seq, &chunks).await })
    }
}

impl StreamWriteSession for StreamWriter {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.write(chunks)
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.release()
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.close()
    }
}

#[cfg(test)]
mod tests;
