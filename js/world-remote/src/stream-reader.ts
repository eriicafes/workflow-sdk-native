import { decode } from "cbor-x";
import { RemoteWorldError, remoteError, type RPC, type RPCClient } from "./rpc.js";
import { durationMilliseconds, durationNanoseconds } from "./utils.js";

/** The waits between reconnects of a stream read that lost its body. */
export const streamReadRetry = { initialMs: 100, maxMs: 2_000, attempts: 10 };

/**
 * Reads a stream from `GET {url}/runs/{runId}/streams/{name}`, whose body is a
 * sequence of frames: `u32_be(meta_len) || cbor(meta) || u32_be(body_len) ||
 * body`. A chunks frame carries chunks from its index, each a u32_be length
 * and its bytes; an end frame closes the stream; an error frame carries an
 * RPC error; a ping frame keeps the connection open. A body that ends without
 * an end or error frame is read again from the index after the last chunk.
 */
export function readStream(client: RPCClient, input: { runId: string; name: string; startIndex: number }): ReadableStream<Uint8Array> {
	const abort = new AbortController();
	let nextIndex = input.startIndex;
	let body: ReadableStreamDefaultReader<Uint8Array> | undefined;
	let buffer: Uint8Array = new Uint8Array();
	let failures = 0;

	const connect = async (): Promise<ReadableStreamDefaultReader<Uint8Array>> => {
		const url = `${client.url}/runs/${encodeURIComponent(input.runId)}/streams/${encodeURIComponent(input.name)}?startIndex=${nextIndex}`;
		const response = await client.fetch(url, { method: "GET", headers: client.headers, signal: abort.signal });
		if (!response.ok || !response.body) {
			await response.body?.cancel().catch(() => {});
			throw new RemoteWorldError("http_error", `world-remote: stream read failed with ${response.status}`, response.status);
		}
		return response.body.getReader();
	};

	return new ReadableStream<Uint8Array>({
		async pull(controller) {
			// A pull that enqueues nothing is not called again, so it reads
			// until it has a chunk or the stream ends.
			while (!abort.signal.aborted) {
				const frame = takeFrame(buffer);
				if (frame) {
					buffer = frame.rest;
					failures = 0;
					const meta = frame.meta as { type?: string; index?: number; numChunks?: number; error?: RPC.Error };
					switch (meta.type) {
						case "chunks": {
							const chunks = splitChunks(frame.body);
							for (const chunk of chunks) controller.enqueue(chunk);
							nextIndex = Number(meta.index ?? nextIndex) + chunks.length;
							if (chunks.length > 0) return;
							continue;
						}
						case "end":
							abort.abort();
							controller.close();
							return;
						case "error":
							abort.abort();
							controller.error(meta.error ? remoteError(meta.error) : new RemoteWorldError("invalid_response", "world-remote: stream read failed without an error"));
							return;
						default:
							continue;
					}
				}
				try {
					body ??= await connect();
					const { done, value } = await body.read();
					if (!done) {
						buffer = concat(buffer, value);
						continue;
					}
				} catch (error) {
					if (abort.signal.aborted) return;
					if (error instanceof RemoteWorldError) {
						controller.error(error);
						return;
					}
				}
				// The body ended without an end or error frame, so the stream
				// is read again from the chunk after the last one received.
				body = undefined;
				buffer = new Uint8Array();
				if (++failures > streamReadRetry.attempts) {
					controller.error(new RemoteWorldError("stream_read_failed", "world-remote: stream read kept losing its connection"));
					return;
				}
				await sleep(Math.min(streamReadRetry.initialMs * 2 ** (failures - 1), streamReadRetry.maxMs), abort.signal);
			}
		},
		cancel() {
			abort.abort();
		},
	});
}

// createReadableStream reads a stream's chunks as they arrive, polling the
// World, which holds each request until a chunk arrives or the poll interval
// passes.
export function createReadableStream(client: RPCClient, input: RPC.GetStreamChunksInput & { pollIntervalMs?: number }): ReadableStream<Uint8Array> {
	const { pollIntervalMs = 100, ...request } = input;
	let cursor = request.cursor ?? "";
	let cancelled = false;
	return new ReadableStream({
		cancel() {
			cancelled = true;
		},
		async pull(controller) {
			try {
				// A pull that enqueues nothing is not called again, so it reads
				// until it has a chunk or the stream is closed.
				while (!cancelled) {
					const result = await getStreamChunks(client, { ...request, cursor, waitMs: pollIntervalMs });
					// Once a page returns a cursor, it replaces startIndex.
					if (result.cursor !== null) {
						cursor = result.cursor;
					}
					if (cancelled) {
						return;
					}
					for (const chunk of result.data) {
						controller.enqueue(chunk.data);
					}
					if (result.done && !result.hasMore) {
						controller.close();
						return;
					}
					if (result.data.length > 0) {
						return;
					}
				}
			} catch (error) {
				controller.error(error);
			}
		},
	});
}

// getStreamChunks returns a page of a stream's chunks, waiting up to waitMs
// for one when none is available yet.
export async function getStreamChunks(client: RPCClient, input: RPC.GetStreamChunksInput): Promise<RPC.StreamChunksResult> {
	const { waitMs, ...request } = input;
	const result = await client.call<RPC.WireStreamChunksResult>("streams.getChunks", {
		...request,
		wait: durationNanoseconds(waitMs),
	});
	return {
		// A page without chunks may come as null.
		data: result.data ?? [],
		cursor: result.cursor || null,
		hasMore: result.hasMore,
		done: result.done,
		retryAfterMs: durationMilliseconds(result.retryAfter),
	};
}

// takeFrame returns the first whole frame of buffer and what follows it, or
// undefined when buffer does not hold a whole frame yet.
export function takeFrame(buffer: Uint8Array): { meta: unknown; body: Uint8Array; rest: Uint8Array } | undefined {
	if (buffer.byteLength < 4) return undefined;
	const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength);
	const metaEnd = 4 + view.getUint32(0);
	if (buffer.byteLength < metaEnd + 4) return undefined;
	const bodyEnd = metaEnd + 4 + view.getUint32(metaEnd);
	if (buffer.byteLength < bodyEnd) return undefined;
	return { meta: decode(buffer.subarray(4, metaEnd)), body: buffer.subarray(metaEnd + 4, bodyEnd), rest: buffer.subarray(bodyEnd) };
}

// splitChunks returns the chunks of a chunks frame's body, each a u32_be
// length and its bytes.
function splitChunks(body: Uint8Array): Uint8Array[] {
	const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
	const chunks: Uint8Array[] = [];
	for (let offset = 0; offset + 4 <= body.byteLength; ) {
		const end = offset + 4 + view.getUint32(offset);
		chunks.push(body.slice(offset + 4, end));
		offset = end;
	}
	return chunks;
}

export function concat(head: Uint8Array, tail: Uint8Array): Uint8Array {
	if (head.byteLength === 0) return tail;
	const joined = new Uint8Array(head.byteLength + tail.byteLength);
	joined.set(head);
	joined.set(tail, head.byteLength);
	return joined;
}

function sleep(milliseconds: number, signal: AbortSignal): Promise<void> {
	return new Promise((resolve) => {
		const timer = setTimeout(done, milliseconds);
		signal.addEventListener("abort", done, { once: true });
		function done() {
			clearTimeout(timer);
			signal.removeEventListener("abort", done);
			resolve();
		}
	});
}
