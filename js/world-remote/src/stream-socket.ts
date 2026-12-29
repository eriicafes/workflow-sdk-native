import { decode, encode } from "cbor-x";
import { RemoteWorldError, type RPCClient, type RPC } from "./rpc.js";
import { bytes } from "./utils.js";

// Stream writes travel over a WebSocket held for a writer's lifetime, in the
// Workflow SDK's v1 stream socket protocol, which the server serves at
// {url}/rpc/streams.writeSession. Every message is a frame:
// u32 meta length, CBOR meta, u32 body length, body. Writes go through RPC
// while the socket opens, when the server declines it, and when it can't be
// opened again after it fails, closes or drains.

/** How long a session waits for its socket to open before giving up on it. */
const CONNECT_TIMEOUT_MS = 10_000;
/** How long opening a socket again may take, which a write waits for. */
const REOPEN_TIMEOUT_MS = 250;
/** How many times in a row a writer opens its socket again without a write acknowledged in between. */
const MAX_REOPENS = 3;
/** How long writers use RPC alone after a socket was refused. */
const DECLINED_PAUSE_MS = 5 * 60_000;
/**
 * A request the server refuses with 429 did not apply, so it is sent again
 * under a new request ID after the wait the refusal names: at least
 * `minWaitMs`, which is also the wait for a refusal that names none. One
 * request waits `budgetMs` in all. Past it, the socket is given up and the
 * request goes through RPC.
 */
export const streamSocketThrottle = { minWaitMs: 1_000, budgetMs: 30_000 };
/**
 * Bounds how often a write whose outcome is unknown is sent again. The first
 * resend goes out at once, and each later one waits `baseMs`, doubling. None
 * starts once `deadlineMs` has passed.
 */
export const streamResend = { attempts: 4, baseMs: 500, deadlineMs: 15_000 };
/** The most chunks, and chunk bytes, one write message carries. */
const MAX_CHUNKS_PER_WRITE = 1_000;
const MAX_MESSAGE_BYTES = 1 << 20;

type Reply = {
	type: "write_ack" | "close_ack" | "error" | "drain";
	reqId?: number;
	status?: number;
	message?: string;
	retryAfter?: string;
	/** Set by a server that stores a write sent again once. */
	dedupe?: string;
	/** Why the server drains the socket. */
	reason?: string;
};

type Pending = { resolve: (reply: Reply) => void; reject: (error: Error) => void };

/** The socket failed before the server answered a request. */
class SocketFailed extends Error {}

/** The server refused a request without applying it, and it is not sent on the socket again. */
class SocketNotSent extends Error {}

/**
 * A stream write that may or may not be stored, which ends its writer. Named
 * as the Workflow SDK's error class, which callers recognize by name.
 */
class StreamWriteOutcomeUnknownError extends RemoteWorldError {
	constructor(message: string, cause: unknown) {
		super("STREAM_ERROR", message);
		this.name = "StreamWriteOutcomeUnknownError";
		this.cause = cause;
	}
}

/**
 * A Workflow SDK stream write session over the server's stream socket,
 * falling back to RPC writes. A write whose outcome is unknown is sent again
 * only once the server has answered one with a `dedupe`. Until then it fails,
 * since sending it again could store it twice.
 */
export class RemoteStreamWriteSession {
	readonly client: RPCClient;
	readonly input: RPC.StreamWriteSessionInput;
	private socket?: Socket;
	private ready: Promise<Socket | undefined>;
	private pending = new Map<number, Pending>();
	private reqId = 0;
	/** The reason of the socket's drain notice, once it sent one. */
	private draining?: string;
	/** The authorization the socket was opened with. */
	private authorization?: string;
	/** Set when the server ended the socket, so that the next request opens another. */
	private lost = false;
	/** Set while `ready` opens a socket again, which a request waits for. */
	private reopening = false;
	private reopens = 0;
	private done = false;
	/** Set once the writer is released, after which it writes through RPC. */
	private released = false;
	private dedupes = false;
	/** Why the writer can't go on: after a failed write it can't tell its position. */
	private failed?: { error: unknown };

	constructor(client: RPCClient, input: RPC.StreamWriteSessionInput) {
		this.client = client;
		this.input = input;
		this.ready = Date.now() < client.socketDeclinedUntil ? Promise.resolve(undefined) : this.connect(CONNECT_TIMEOUT_MS);
	}

	private connect(timeoutMs: number): Promise<Socket | undefined> {
		return new Promise((resolve) => {
			const { runId, name, writerId } = this.input;
			const url = this.client.route("streams.writeSession", { runId, name, writerId }).replace(/^http/i, "ws");
			const headers: Record<string, string> = {};
			new Headers(this.client.headers).forEach((value, key) => {
				headers[key] = value;
			});
			this.authorization = headers.authorization;
			const reopening = this.reopening;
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
			}, timeoutMs);
			// A WebSocket does not say why it failed to open, so any failure
			// but a timeout counts as the server declining it, unless the
			// server has served this writer a socket before.
			const decline = () => {
				if (!settled && !reopening) this.client.socketDeclinedUntil = Date.now() + DECLINED_PAUSE_MS;
				settle(undefined);
			};
			let socket: Socket | undefined;
			const attach = (opening: Socket) => {
				socket = opening;
				opening.binaryType = "arraybuffer";
				const open = () => {
					if (settled || this.released) {
						settle(undefined);
						opening.close();
						return;
					}
					opened = true;
					this.socket = opening;
					settle(opening);
				};
				opening.addEventListener("open", open);
				opening.addEventListener("error", () => {
					if (!opened) decline();
				});
				opening.addEventListener("message", (event) => {
					if (this.socket !== opening) return;
					const data = (event as MessageEvent).data;
					if (data instanceof ArrayBuffer) this.receive(new Uint8Array(data));
					else if (data instanceof Uint8Array) this.receive(data);
				});
				opening.addEventListener("close", () => {
					settle(undefined);
					// Any pending request is on the socket that replaced it.
					if (this.socket && this.socket !== opening) return;
					if (this.socket) this.lost = true;
					this.socket = undefined;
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
					if (!opening) decline();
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
			this.draining = reply.reason ?? "";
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

	/**
	 * The open socket, or undefined while the first one opens or after it was
	 * given up. It opens one the server drained or closed again.
	 */
	private async currentSocket(): Promise<Socket | undefined> {
		while (true) {
			if (this.reopening) {
				await this.ready;
				this.reopening = false;
			} else {
				await Promise.race([this.ready, Promise.resolve(undefined)]);
			}
			const ended = this.lost || (this.socket && (this.draining !== undefined || this.socket.readyState !== 1));
			if (!ended) return this.socket;
			if (!this.reopen()) return undefined;
		}
	}

	/** Gives up the socket and starts opening another, or returns false when the writer is to use RPC from then on. */
	private reopen(): boolean {
		// The server refuses the authorization it drained the socket for.
		const expired = this.draining === "auth_expiry" ? this.authorization : undefined;
		this.giveUp();
		this.draining = undefined;
		if (this.done || this.released || this.reopens >= MAX_REOPENS) return false;
		if (expired !== undefined && expired === new Headers(this.client.headers).get("authorization")) return false;
		this.reopens++;
		this.reopening = true;
		this.ready = this.connect(REOPEN_TIMEOUT_MS);
		return true;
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

	private async send(socket: Socket, meta: object, body: Uint8Array, ack: Reply["type"]): Promise<Reply> {
		let waitedMs = 0;
		while (true) {
			const reply = await this.request(socket, meta, body);
			if (reply.type === ack) return reply;
			if (reply.status === 429) {
				// The request did not apply. It is sent again, under a new
				// request ID, unless the server is draining the socket or
				// the waits would pass the budget.
				const waitMs = Math.max(retryAfterMs(reply.retryAfter), streamSocketThrottle.minWaitMs);
				if (this.draining !== undefined || waitedMs + waitMs > streamSocketThrottle.budgetMs) {
					throw new SocketNotSent("world-remote: stream socket throttled");
				}
				waitedMs += waitMs;
				await new Promise((resolve) => setTimeout(resolve, waitMs));
				continue;
			}
			// A request the server failed may have applied.
			if (reply.status !== undefined && reply.status >= 500) {
				throw new SocketFailed(reply.message ?? `world-remote: stream socket request failed with ${reply.status}`);
			}
			const closed = reply.status === 409 || reply.status === 410;
			const error = new RemoteWorldError(
				closed ? "stream_closed" : "stream_socket_error",
				reply.message ?? `world-remote: stream socket refused with ${reply.status}`,
				reply.status,
			);
			throw closed && ack === "write_ack" ? unwritable(error) : error;
		}
	}

	private giveUp(): void {
		const socket = this.socket;
		this.socket = undefined;
		this.lost = false;
		socket?.close(1000);
	}

	async write(chunkSeq: number, chunks: RPC.StreamChunk[]): Promise<void> {
		if (this.done) {
			throw new RemoteWorldError("stream_session_closed", "world-remote: stream write session is closed");
		}
		if (this.failed) throw this.failed.error;
		const binary = chunks.map(bytes);
		for (let start = 0; start < binary.length; ) {
			let end = start + 1;
			let size = binary[start].byteLength;
			while (end < binary.length && end - start < MAX_CHUNKS_PER_WRITE && size + binary[end].byteLength <= MAX_MESSAGE_BYTES) {
				size += binary[end].byteLength;
				end++;
			}
			try {
				await this.writeBatch(chunkSeq + start, binary.slice(start, end));
			} catch (error) {
				this.failed = { error };
				this.giveUp();
				throw error;
			}
			start = end;
		}
	}

	private async writeBatch(chunkSeq: number, chunks: Uint8Array[]): Promise<void> {
		const socket = await this.currentSocket();
		if (socket) {
			try {
				const meta = { type: "write", chunkSeq, numChunks: chunks.length, writerId: this.input.writerId };
				const reply = await this.send(socket, meta, encodeChunks(chunks), "write_ack");
				if (reply.dedupe) this.dedupes = true;
				this.reopens = 0;
				return;
			} catch (error) {
				if (error instanceof SocketFailed) {
					this.giveUp();
					await this.resend(error, chunkSeq, chunks);
					this.lost = true;
					return;
				}
				if (!(error instanceof SocketNotSent)) throw error;
				this.giveUp();
			}
		}
		try {
			await this.writeRPC(chunkSeq, chunks);
		} catch (error) {
			if (!outcomeUnknown(error)) throw error;
			await this.resend(error, chunkSeq, chunks);
		}
	}

	private async writeRPC(chunkSeq: number, chunks: Uint8Array[]): Promise<void> {
		const { runId, name, writerId } = this.input;
		const input = { runId, name, writerId, chunkSeq, chunks };
		const output = await this.client.call<{ dedupe?: string } | undefined>("streams.writeMulti", input).catch((error) => {
			throw error instanceof RemoteWorldError && error.is("stream_closed") ? unwritable(error) : error;
		});
		if (output?.dedupe) this.dedupes = true;
	}

	/** Settles a write that may or may not be stored because of reason. */
	private async resend(reason: unknown, chunkSeq: number, chunks: Uint8Array[]): Promise<void> {
		const unknown = `world-remote: stream write outcome unknown (${errorMessage(reason)})`;
		if (!this.dedupes) {
			throw new StreamWriteOutcomeUnknownError(`${unknown}; the server has not shown that it stores a write sent again once, so it was not sent again`, reason);
		}
		const deadline = Date.now() + streamResend.deadlineMs;
		let failure = reason;
		let resends = 0;
		while (resends < streamResend.attempts) {
			if (resends > 0) {
				const waitMs = streamResend.baseMs * 2 ** (resends - 1);
				if (Date.now() + waitMs > deadline) break;
				await new Promise((resolve) => setTimeout(resolve, waitMs));
				if (this.done) break;
			}
			resends++;
			try {
				await this.writeRPC(chunkSeq, chunks);
				return;
			} catch (error) {
				if (error instanceof RemoteWorldError && error.is("stream_closed")) throw error;
				failure = error;
				if (!outcomeUnknown(error) && (error as RemoteWorldError).status !== 429) break;
			}
		}
		throw new StreamWriteOutcomeUnknownError(`${unknown}; sending it again ${resends} time(s) did not settle it: ${errorMessage(failure)}`, failure);
	}

	async close(): Promise<void> {
		if (this.done) return;
		if (this.failed) throw this.failed.error;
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

	/** Gives up the socket of an idle writer, whose later writes and close go through RPC. */
	async release(): Promise<void> {
		this.released = true;
		this.giveUp();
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

/** Marks the error of a write whose stream takes no more chunks as the Workflow SDK's fatal errors are, since retrying the step can't help. */
function unwritable(error: RemoteWorldError): RemoteWorldError {
	return Object.assign(error, { fatal: true });
}

/** Reports whether an RPC write that failed may be stored: the server gave no answer that can be read, or a 5xx. */
function outcomeUnknown(error: unknown): boolean {
	if (!(error instanceof RemoteWorldError) || error.code === "invalid_response") return true;
	return error.status === undefined || error.status >= 500;
}

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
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
