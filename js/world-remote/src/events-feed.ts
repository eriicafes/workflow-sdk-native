import type { Event } from "@workflow/world";
import { decode } from "cbor-x";
import { withEventData } from "./events.js";
import { fromWire, RemoteWorldError, remoteError, type RPC, type RPCClient } from "./rpc.js";
import { concat, takeFrame } from "./stream-reader.js";

/**
 * Follows a run's events after `afterSlot` from `GET {url}/runs/{runId}/events`,
 * whose body is a sequence of frames in the stream read's encoding: an events
 * frame carries a CBOR array of the run's next events, a ping frame keeps the
 * connection open, and an end or error frame ends the feed. It calls `onError`
 * once when the feed ends, fails or is cut off, and does not connect again:
 * the runtime reads the run's log for what the feed did not carry. Nothing is
 * called after the returned function returns.
 */
export function subscribeEvents(client: RPCClient, runId: string, afterSlot: number, onEvent: (event: Event) => void, onError?: (error: unknown) => void): () => void {
	const abort = new AbortController();
	const read = async () => {
		const url = `${client.url}/runs/${encodeURIComponent(runId)}/events?afterSlot=${afterSlot}`;
		const response = await client.fetch(url, { method: "GET", headers: client.headers, signal: abort.signal });
		if (!response.ok || !response.body) {
			await response.body?.cancel().catch(() => {});
			throw new RemoteWorldError("http_error", `world-remote: event feed failed with ${response.status}`, response.status);
		}
		const body = response.body.getReader();
		const feed = new FeedReader();
		try {
			while (!abort.signal.aborted) {
				const { done, value } = await body.read();
				if (done) {
					throw new RemoteWorldError("feed_cut_off", "world-remote: the event feed was cut off");
				}
				for (const event of feed.push(value)) {
					if (abort.signal.aborted) return;
					onEvent(event);
				}
				if (feed.error) throw feed.error;
				if (feed.ended) throw new RemoteWorldError("feed_ended", "world-remote: the server ended the event feed");
			}
		} finally {
			await body.cancel().catch(() => {});
		}
	};
	read().catch((error: unknown) => {
		if (!abort.signal.aborted) {
			abort.abort();
			onError?.(error);
		}
	});
	return () => abort.abort();
}

/**
 * Reads an event feed's body, which may be split across or packed into
 * network reads: it returns the events of each read, and sets `ended` at an
 * end frame and `error` at an error frame.
 */
export class FeedReader {
	/** Whether an end frame was read. */
	ended = false;
	/** The error of an error frame. */
	error: RemoteWorldError | undefined;
	private buffer: Uint8Array = new Uint8Array();

	push(bytes: Uint8Array): Event[] {
		this.buffer = concat(this.buffer, bytes);
		const events: Event[] = [];
		for (let frame = takeFrame(this.buffer); frame && !this.ended && !this.error; frame = takeFrame(this.buffer)) {
			this.buffer = frame.rest;
			const meta = frame.meta as { type?: string; error?: RPC.Error };
			switch (meta.type) {
				case "events":
					for (const event of (fromWire(decode(frame.body)) as RPC.Event[] | null) ?? []) {
						events.push(withEventData(event));
					}
					break;
				case "end":
					this.ended = true;
					break;
				case "error":
					this.error = meta.error ? remoteError(meta.error) : new RemoteWorldError("invalid_response", "world-remote: the event feed failed without an error");
					break;
			}
		}
		return events;
	}
}
