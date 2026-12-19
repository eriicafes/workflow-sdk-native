import { decode, encode } from "cbor-x";
import { RemoteWorldError, type RPCClient, type RPC } from "./rpc.js";
import { bytes } from "./utils.js";

// Stream writes travel over a WebSocket held for a writer's lifetime, in the
// Workflow SDK's v1 stream socket protocol, which the server serves at
// <url>/websockets/v1/runs/{runId}/streams/{name}. Every message is a frame:
// u32 meta length, CBOR meta, u32 body length, body. Writes go through RPC
// while the socket opens, when the server declines it, and after it fails or
// drains.

/** How long a session waits for its socket to open before giving up on it. */
const CONNECT_TIMEOUT_MS = 10_000;
/**
 * A request the server refuses with 429 did not apply, so it is sent again
 * under a new request ID after the wait the refusal names: at least
 * `minWaitMs`, which is also the wait for a refusal that names none. One
 * request waits `budgetMs` in all. Past it, the socket is given up and the
 * request goes through RPC.
 */
export const streamSocketThrottle = { minWaitMs: 1_000, budgetMs: 30_000 };
/** The most chunks, and chunk bytes, one write message carries. */
const MAX_CHUNKS_PER_WRITE = 1_000;
const MAX_MESSAGE_BYTES = 1 << 20;

type Reply = {
	type: "write_ack" | "close_ack" | "error" | "drain";
	reqId?: number;
	status?: number;
	message?: string;
	retryAfter?: string;
};

type Pending = { resolve: (reply: Reply) => void; reject: (error: Error) => void };

/** The socket failed before the server answered a request. */
class SocketFailed extends Error {}

/** The server refused a request without applying it, and it is not sent on the socket again. */
class SocketNotSent extends Error {}

/** Returns the socket URL of a writer of the stream name of runId. */
export function streamSocketURL(base: string, runId: string, name: string, writerId: string): string {
	const url = new URL(base.replace(/\/+$/, ""));
	url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
	url.pathname = `${url.pathname.replace(/\/+$/, "")}/websockets/v1/runs/${encodeURIComponent(runId)}/streams/${encodeURIComponent(name)}`;
	url.search = new URLSearchParams({ writerId }).toString();
	return url.toString();
}

/**
 * A Workflow SDK stream write session over the server's stream socket,
 * falling back to RPC writes.
 */
export class RemoteStreamWriteSession {
	readonly client: RPCClient;
	readonly input: RPC.StreamWriteSessionInput;
	private socket?: Socket;
	private ready: Promise<Socket | undefined>;
	private pending = new Map<number, Pending>();
	private reqId = 0;
	private draining = false;
	private done = false;

	constructor(client: RPCClient, input: RPC.StreamWriteSessionInput) {
		this.client = client;
		this.input = input;
		this.ready = this.connect();
	}

	private connect(): Promise<Socket | undefined> {
		return new Promise((resolve) => {
			let url: string;
			try {
				url = streamSocketURL(this.client.url, this.input.runId, this.input.name, this.input.writerId);
			} catch {
				resolve(undefined);
				return;
			}
			const headers: Record<string, string> = {};
			new Headers(this.client.headers).forEach((value, key) => {
				headers[key] = value;
			});
			let opened = false;
			let settled = false;
			const settle = (socket: Socket | undefined) => {
				if (settled) return;
				settled = true;
				clearTimeout(timeout);
				resolve(socket);
			};
			const timeout = setTimeout(() => {
				settle(undefined);
				socket?.close();
			}, CONNECT_TIMEOUT_MS);
			let socket: Socket | undefined;
			const attach = (opening: Socket) => {
				socket = opening;
				opening.binaryType = "arraybuffer";
				const open = () => {
					if (settled) {
						opening.close();
						return;
					}
					opened = true;
					this.socket = opening;
					settle(opening);
				};
				opening.addEventListener("open", open);
				opening.addEventListener("error", () => {
					if (!opened) settle(undefined);
				});
				opening.addEventListener("message", (event) => {
					const data = (event as MessageEvent).data;
					if (data instanceof ArrayBuffer) this.receive(new Uint8Array(data));
					else if (data instanceof Uint8Array) this.receive(data);
				});
				opening.addEventListener("close", () => {
					settle(undefined);
					if (this.socket === opening) this.socket = undefined;
					for (const pending of this.pending.values()) {
						pending.reject(new SocketFailed("world-remote: stream socket closed"));
					}
					this.pending.clear();
				});
				// A socket accepted from a fetch upgrade is already open.
				if (opening.readyState === 1) open();
			};
			openSocket(url, headers).then(
				(opening) => {
					if (!opening) settle(undefined);
					else if (settled) opening.close();
					else attach(opening);
				},
				() => settle(undefined),
			);
		});
	}

	private receive(data: Uint8Array): void {
		let reply: Reply;
		try {
			reply = decodeReply(data);
		} catch {
			return;
		}
		if (reply.type === "drain") {
			this.draining = true;
			return;
		}
		if (reply.reqId === undefined) {
			this.socket?.close();
			return;
		}
		const pending = this.pending.get(reply.reqId);
		if (pending) {
			this.pending.delete(reply.reqId);
			pending.resolve(reply);
		}
	}

	/** The open socket, or undefined while it opens or after it was given up. */
	private async currentSocket(): Promise<Socket | undefined> {
		const opened = await Promise.race([this.ready, Promise.resolve(undefined)]);
		return opened && this.socket === opened ? opened : undefined;
	}

	private request(socket: Socket, meta: object, body: Uint8Array): Promise<Reply> {
		const reqId = ++this.reqId;
		return new Promise<Reply>((resolve, reject) => {
			this.pending.set(reqId, { resolve, reject });
			try {
				socket.send(encodeFrame({ ...meta, reqId }, body));
			} catch (error) {
				this.pending.delete(reqId);
				reject(new SocketFailed(error instanceof Error ? error.message : String(error)));
			}
		});
	}

	private async send(socket: Socket, meta: object, body: Uint8Array, ack: Reply["type"]): Promise<void> {
		let waitedMs = 0;
		while (true) {
			const reply = await this.request(socket, meta, body);
			if (reply.type === ack) return;
			if (reply.status === 429) {
				// The request did not apply. It is sent again, under a new
				// request ID, unless the server is draining the socket or
				// the waits would pass the budget.
				const waitMs = Math.max(retryAfterMs(reply.retryAfter), streamSocketThrottle.minWaitMs);
				if (this.draining || waitedMs + waitMs > streamSocketThrottle.budgetMs) {
					throw new SocketNotSent("world-remote: stream socket throttled");
				}
				waitedMs += waitMs;
				await new Promise((resolve) => setTimeout(resolve, waitMs));
				continue;
			}
			// A close is idempotent, so one the server failed is closed again
			// through RPC.
			if (ack === "close_ack" && reply.status !== undefined && reply.status >= 500) {
				throw new SocketFailed(reply.message ?? `world-remote: stream socket close failed with ${reply.status}`);
			}
			const code = reply.status === 409 || reply.status === 410 ? "stream_closed" : "stream_socket_error";
			throw new RemoteWorldError(code, reply.message ?? `world-remote: stream socket refused with ${reply.status}`, reply.status);
		}
	}

	private giveUp(): void {
		this.socket?.close(1000);
		this.socket = undefined;
	}

	async write(chunkSeq: number, chunks: RPC.StreamChunk[]): Promise<void> {
		if (this.done) {
			throw new RemoteWorldError("stream_session_closed", "world-remote: stream write session is closed");
		}
		const binary = chunks.map(bytes);
		for (let start = 0; start < binary.length; ) {
			let end = start + 1;
			let size = binary[start].byteLength;
			while (end < binary.length && end - start < MAX_CHUNKS_PER_WRITE && size + binary[end].byteLength <= MAX_MESSAGE_BYTES) {
				size += binary[end].byteLength;
				end++;
			}
			await this.writeBatch(chunkSeq + start, binary.slice(start, end));
			start = end;
		}
	}

	private async writeBatch(chunkSeq: number, chunks: Uint8Array[]): Promise<void> {
		const socket = await this.currentSocket();
		if (socket) {
			try {
				await this.send(socket, { type: "write", chunkSeq, numChunks: chunks.length }, encodeChunks(chunks), "write_ack");
				if (this.draining) this.giveUp();
				return;
			} catch (error) {
				if (!(error instanceof SocketFailed) && !(error instanceof SocketNotSent)) throw error;
				// A write the server kept refusing for its rate limit did not
				// apply. One on a failed socket may have landed; storing it
				// again keeps the chunks, at the cost of a possible duplicate.
				this.giveUp();
			}
		}
		await this.client.call<RPC.Empty>("streams.writeMulti", { runId: this.input.runId, name: this.input.name, chunks });
	}

	async close(): Promise<void> {
		if (this.done) return;
		const socket = await this.currentSocket();
		if (socket) {
			try {
				await this.send(socket, { type: "close" }, new Uint8Array(), "close_ack");
				this.done = true;
				this.giveUp();
				return;
			} catch (error) {
				if (!(error instanceof SocketFailed) && !(error instanceof SocketNotSent)) throw error;
				this.giveUp();
			}
		}
		await this.client.call<RPC.Empty>("streams.close", { runId: this.input.runId, name: this.input.name });
		this.done = true;
	}

	async release(): Promise<void> {
		this.dispose();
	}

	dispose(): void {
		this.done = true;
		void this.ready.then((socket) => socket?.close(1000));
		this.socket = undefined;
	}
}

/** The part of a WebSocket the session uses, from the runtime or from ws. */
type Socket = Pick<WebSocket, "binaryType" | "readyState" | "send" | "close" | "addEventListener">;

/**
 * Opens a socket to url with headers. workerd opens one through a fetch
 * upgrade, a runtime whose WebSocket takes headers, such as Node.js 22 or
 * Bun, with its own, and any other with ws.
 */
async function openSocket(url: string, headers: Record<string, string>): Promise<Socket | undefined> {
	if (typeof (globalThis as { WebSocketPair?: unknown }).WebSocketPair === "function") {
		const target = new URL(url);
		target.protocol = target.protocol === "wss:" ? "https:" : "http:";
		const response = await fetch(target, { headers: { ...headers, Upgrade: "websocket" } });
		const socket = (response as Response & { webSocket?: WebSocket & { accept(): void } }).webSocket;
		if (!socket) return undefined;
		socket.accept();
		return socket;
	}
	if (typeof globalThis.WebSocket === "function" && runtimeSocketTakesHeaders()) {
		const Runtime = globalThis.WebSocket as unknown as new (url: string, init: { headers: Record<string, string> }) => WebSocket;
		return new Runtime(url, { headers });
	}
	const { default: WS } = await import("ws");
	return new WS(url, { headers, handshakeTimeout: CONNECT_TIMEOUT_MS }) as unknown as Socket;
}

/** Reports whether the runtime's WebSocket takes headers, as Node.js's and Bun's do. */
function runtimeSocketTakesHeaders(): boolean {
	const versions = typeof process === "undefined" ? undefined : (process.versions as Record<string, string | undefined> | undefined);
	return Boolean(versions?.bun || versions?.deno || versions?.node);
}

/** A 429's retryAfter in milliseconds: seconds, or an HTTP date. Zero when it names no wait. */
function retryAfterMs(value: string | undefined): number {
	if (!value) return 0;
	const seconds = Number.parseInt(value, 10);
	if (!Number.isNaN(seconds)) return Math.max(seconds, 0) * 1_000;
	const date = Date.parse(value);
	return Number.isNaN(date) ? 0 : Math.max(date - Date.now(), 0);
}

function encodeFrame(meta: object, body: Uint8Array): Uint8Array {
	const encoded = encode(meta);
	const frame = new Uint8Array(4 + encoded.byteLength + 4 + body.byteLength);
	const view = new DataView(frame.buffer);
	view.setUint32(0, encoded.byteLength);
	frame.set(encoded, 4);
	view.setUint32(4 + encoded.byteLength, body.byteLength);
	frame.set(body, 8 + encoded.byteLength);
	return frame;
}

function decodeReply(data: Uint8Array): Reply {
	const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
	const metaEnd = 4 + view.getUint32(0);
	return decode(data.subarray(4, metaEnd)) as Reply;
}

function encodeChunks(chunks: Uint8Array[]): Uint8Array {
	const size = chunks.reduce((total, chunk) => total + 4 + chunk.byteLength, 0);
	const body = new Uint8Array(size);
	const view = new DataView(body.buffer);
	let offset = 0;
	for (const chunk of chunks) {
		view.setUint32(offset, chunk.byteLength);
		body.set(chunk, offset + 4);
		offset += 4 + chunk.byteLength;
	}
	return body;
}
