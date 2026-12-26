//! Stream reads on `http` types.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use ciborium::value::Value;
use http::{StatusCode, Uri, header};
use tokio::sync::mpsc;
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::ids::RunId;

use crate::reader::Pager;
use crate::wire::{self, Failure, Frame, int, join_chunks, map};
use crate::worlds::World;

/// How long a stream read waits for a chunk before it sends a ping.
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// Answers `GET <prefix>/runs/{runId}/streams/{name}?startIndex=N`: the
/// stream's chunks from `startIndex`, negative to count back from its end,
/// in frames as they arrive, until the stream ends or the reader goes.
pub(crate) fn read(
    world: Arc<dyn World>,
    run_id: &str,
    name: &str,
    uri: &Uri,
) -> http::Response<StreamReadBody> {
    let start_index = match query(uri, "startIndex") {
        None => 0,
        Some(value) => match value.parse::<i64>() {
            Ok(index) => index,
            Err(_) => {
                return http::Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                    .body(StreamReadBody::once(Bytes::from_static(
                        b"workflow: startIndex must be an integer",
                    )))
                    .expect("a valid response");
            }
        },
    };
    let (sender, receiver) = mpsc::channel::<Bytes>(16);
    tokio::spawn(send_stream(
        world,
        RunId(run_id.to_owned()),
        name.to_owned(),
        start_index,
        sender,
    ));
    http::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-accel-buffering", "no")
        .body(StreamReadBody::new(receiver))
        .expect("a valid response")
}

/// The body of a stream read or an event feed: a stream of its frames'
/// bytes, which ends with the read. Dropping it stops the read.
pub struct StreamReadBody {
    receiver: mpsc::Receiver<Bytes>,
}

impl StreamReadBody {
    /// Returns the body of the frames `receiver` gets.
    pub(crate) fn new(receiver: mpsc::Receiver<Bytes>) -> Self {
        StreamReadBody { receiver }
    }

    pub(crate) fn once(bytes: Bytes) -> Self {
        let (sender, receiver) = mpsc::channel(1);
        sender.try_send(bytes).expect("an empty channel");
        StreamReadBody { receiver }
    }
}

impl futures_util::Stream for StreamReadBody {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx).map(|frame| frame.map(Ok))
    }
}

/// Sends a stream's frames until it ends, the read fails or the reader
/// goes.
async fn send_stream(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    start_index: i64,
    sender: mpsc::Sender<Bytes>,
) {
    let mut pager = Pager::new(world, run_id, name, start_index);
    loop {
        let data = match pager.next_page(PING_INTERVAL).await {
            Ok(data) => data,
            Err(error) => {
                let meta = map(vec![
                    ("type", Value::Text("error".into())),
                    ("error", wire::rpc_error(&Failure::from(error))),
                ]);
                let _ = sender.send(Frame::meta(meta).encode().into()).await;
                return;
            }
        };
        let mut frames = chunk_frames(&data);
        let ended = pager.ended();
        if ended {
            frames.push(Frame::meta(map(vec![("type", Value::Text("end".into()))])));
        } else if data.is_empty() {
            frames.push(Frame::meta(map(vec![("type", Value::Text("ping".into()))])));
        }
        // A page's frames go in one write, so a reader sees the end with
        // the last chunks.
        let bytes: Vec<u8> = frames.iter().flat_map(Frame::encode).collect();
        if sender.send(bytes.into()).await.is_err() || ended {
            return;
        }
    }
}

/// The chunks frames of a page: one for each run of consecutive indexes.
fn chunk_frames(chunks: &[StreamChunk]) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut start = 0;
    while start < chunks.len() {
        let mut end = start + 1;
        while end < chunks.len() && chunks[end].index == chunks[end - 1].index + 1 {
            end += 1;
        }
        let run = &chunks[start..end];
        frames.push(Frame {
            meta: map(vec![
                ("type", Value::Text("chunks".into())),
                ("index", int(run[0].index as i64)),
                ("numChunks", int(run.len() as i64)),
            ]),
            body: join_chunks(run.iter().map(|chunk| chunk.data.as_bytes())),
        });
        start = end;
    }
    frames
}

/// Returns a query parameter, percent-decoded.
pub(crate) fn query(uri: &Uri, key: &str) -> Option<String> {
    uri.query()?.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (decode_component(name) == key).then(|| decode_component(value))
    })
}

/// Percent-decodes a URL component, reading `+` as a space.
fn decode_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                match u8::from_str_radix(&text[index + 1..index + 3], 16) {
                    Ok(byte) => {
                        out.push(byte);
                        index += 3;
                        continue;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            b'+' => out.push(b' '),
            byte => out.push(byte),
        }
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
