//! Streams of a run: values and bytes its steps write and anyone reads
//! while the run goes on, as the Workflow SDK's streams are.
//!
//! - In step code, [`writer`] writes a stream of the step's run and
//!   [`reader`] reads one; [`readable_stream`] makes a new stream the step
//!   returns for others to read.
//! - In workflow code, [`get_writable`] names a stream of the run as a
//!   [`WritableStream`] handle for a step to write or a child run to fill.
//! - Outside the run, [`Run::get_readable`](crate::Run::get_readable)
//!   reads a run's stream and [`Run::writer`](crate::Run::writer) writes
//!   one.
//!
//! A [`StreamWriter`] writes, a [`StreamReader`] reads, one value at a
//! time or as a [`Stream`](futures_util::Stream), and a [`ReadableStream`]
//! is a handle of a stream that passes between workflow code, steps and
//! runs. The crate root re-exports the types and [`get_writable`].

pub use crate::reader::{
    ReadChunk, ReadOptions, ReadableStream, StreamReader, readable_stream, reader,
};
pub use crate::writer::{StreamWriter, WritableStream, get_writable, writer};
