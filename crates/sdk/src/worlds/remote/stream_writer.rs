//! The writer of one stream through the RPC, which settles the writes whose
//! outcome is unknown.

use std::sync::Arc;

use ciborium::value::Value;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::{WorldError, WorldErrorCode};

use super::RemoteWorld;
use crate::rpc::{CallFailure, Client};
use crate::stream_socket::{ResendingSession, Resends};
use crate::wire::{int, map, text};
use crate::worlds::{
    BoxFuture, STREAM_UNWRITABLE, StreamWriteSession, StreamsCreateWriteSessionInput, world_error,
};

/// Writes a stream through `streams.writeMulti` for one writer. It sends a
/// write whose outcome is unknown again only once the server has answered one
/// with a `dedupe`. Until then the write fails, since sending it again could
/// store it twice.
pub(super) struct StreamWriter {
    client: Client,
    input: StreamsCreateWriteSessionInput,
    /// Closes the stream and gives up the writer.
    direct: Box<dyn StreamWriteSession>,
    dedupes: bool,
}

impl StreamWriter {
    pub(super) fn new(
        world: RemoteWorld,
        client: Client,
        input: StreamsCreateWriteSessionInput,
    ) -> StreamWriter {
        StreamWriter {
            client,
            direct: crate::worlds::direct_write_session(Arc::new(world), input.clone()),
            input,
            dedupes: false,
        }
    }

    async fn send(&mut self, chunk_seq: usize, chunks: &[Payload]) -> Result<(), CallFailure> {
        let chunks = chunks
            .iter()
            .map(|chunk| Value::Bytes(chunk.0.to_vec()))
            .collect();
        let input = map(vec![
            ("runId", Value::Text(self.input.run_id.0.clone())),
            ("name", Value::Text(self.input.name.clone())),
            ("writerId", Value::Text(self.input.writer_id.clone())),
            ("chunkSeq", int(chunk_seq as i64)),
            ("chunks", Value::Array(chunks)),
        ]);
        let output = self
            .client
            .send("streams.writeMulti", input)
            .await
            .map_err(|mut failure| {
                // The stream takes no more chunks, so retrying the step can't
                // help.
                if failure.error.sentinel == "stream_closed" {
                    failure.error.sentinel = STREAM_UNWRITABLE.to_owned();
                }
                failure
            })?;
        self.acknowledged(text(&output, "dedupe"));
        Ok(())
    }

    async fn settle(
        &mut self,
        reason: &str,
        chunk_seq: usize,
        chunks: &[Payload],
    ) -> Result<(), WorldError> {
        if !self.dedupes {
            return Err(unknown_outcome(format!(
                "stream write outcome unknown ({reason}); the server has not shown that it stores a write sent again once, so it was not sent again"
            )));
        }
        let mut resends = Resends::start();
        loop {
            let Err(failure) = self.send(chunk_seq, chunks).await else {
                return Ok(());
            };
            if failure.error.sentinel == STREAM_UNWRITABLE {
                return Err(*failure.error);
            }
            let Some(wait) = resends.next(failure.status) else {
                return Err(unknown_outcome(format!(
                    "stream write outcome unknown ({reason}); sending it again {} time(s) did not settle it: {}",
                    resends.count, failure.error.message
                )));
            };
            tokio::time::sleep(wait).await;
        }
    }
}

/// The SDK's `StreamWriteOutcomeUnknownError`.
fn unknown_outcome(message: String) -> WorldError {
    WorldError {
        name: Some("StreamWriteOutcomeUnknownError".to_owned()),
        ..world_error(WorldErrorCode::Internal, message)
    }
}

impl ResendingSession for StreamWriter {
    fn writer_id(&self) -> &str {
        &self.input.writer_id
    }

    fn write_at(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            match self.send(chunk_seq, &chunks).await {
                Err(failure) if failure.status.is_none_or(|status| status >= 500) => {
                    self.settle(&failure.error.message, chunk_seq, &chunks)
                        .await
                }
                result => result.map_err(|failure| *failure.error),
            }
        })
    }

    fn acknowledged(&mut self, dedupe: Option<&str>) {
        self.dedupes |= dedupe.is_some_and(|dedupe| !dedupe.is_empty());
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

    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.dispose()
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.direct.close()
    }
}
