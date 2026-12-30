import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { decode, encode } from "cbor-x";
import { afterEach, expect, test, vi } from "vitest";
import { type WebSocket, WebSocketServer } from "ws";
import { RPCClient } from "../src/rpc.js";
import { RemoteStreamWriteSession, streamResend, streamSocketThrottle } from "../src/stream-socket.js";

type Frame = { meta: Record<string, unknown>; chunks: string[] };

function decodeFrame(data: Uint8Array): Frame {
	const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
	const metaEnd = 4 + view.getUint32(0);
	const meta = decode(data.subarray(4, metaEnd)) as Record<string, unknown>;
	let offset = metaEnd + 4;
	const chunks: string[] = [];
	while (offset < data.byteLength) {
		const size = view.getUint32(offset);
		chunks.push(new TextDecoder().decode(data.subarray(offset + 4, offset + 4 + size)));
		offset += 4 + size;
	}
	return { meta, chunks };
}

function reply(meta: object): Uint8Array {
	const encoded = encode(meta);
	const frame = new Uint8Array(8 + encoded.byteLength);
	const view = new DataView(frame.buffer);
	view.setUint32(0, encoded.byteLength);
	frame.set(encoded, 4);
	return frame;
}

// A socket opened again has 250 ms, which a slow machine can outlast.
const sessions = RemoteStreamWriteSession.prototype as unknown as { connect(timeoutMs: number): Promise<unknown> };
const { connect } = sessions;
sessions.connect = function () {
	return connect.call(this, 30_000);
};

let servers: Server[] = [];

afterEach(async () => {
	await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
	servers = [];
});

// listen serves upgrades with onSocket, or declines them when it is unset,
// and records RPC calls, answering its stream writes with onWrite.
async function listen(
	onSocket?: WebSocketServer,
	onWrite?: (input: Record<string, unknown>, response: ServerResponse) => void,
): Promise<{ url: string; calls: { method: string; input: Record<string, unknown> }[]; paths: string[] }> {
	const calls: { method: string; input: Record<string, unknown> }[] = [];
	const paths: string[] = [];
	const server = createServer(async (request, response) => {
		const body: Buffer[] = [];
		for await (const chunk of request) body.push(chunk as Buffer);
		const call = { method: request.url?.split("/rpc/")[1] ?? "", input: decode(Buffer.concat(body)) as Record<string, unknown> };
		calls.push(call);
		response.setHeader("Content-Type", "application/cbor");
		if (onWrite && call.method === "streams.writeMulti") {
			onWrite(call.input, response);
			return;
		}
		response.end(encode({ output: {} }));
	});
	server.on("upgrade", (request, socket, head) => {
		paths.push(request.url ?? "");
		if (!onSocket || request.headers.authorization !== "Bearer secret") {
			socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
			return;
		}
		onSocket.handleUpgrade(request, socket, head, (ws) => onSocket.emit("connection", ws, request));
	});
	servers.push(server);
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	const { port } = server.address() as AddressInfo;
	return { url: `http://127.0.0.1:${port}/v1/workflow`, calls, paths };
}

function rpcClient(url: string): RPCClient {
	return new RPCClient({ url, headers: { Authorization: "Bearer secret" } });
}

test("puts a GET route's input in its query, escaped", () => {
	expect(rpcClient("https://example.com/v1/workflow/").route("streams.writeSession", { runId: "wrun_1", name: "a b&c", writerId: "wrtr_1" })).toBe(
		"https://example.com/v1/workflow/rpc/streams.writeSession?runId=wrun_1&name=a+b%26c&writerId=wrtr_1",
	);
	expect(rpcClient("http://localhost:8080").route("streams.writeSession", { runId: "wrun_1", name: "" })).toBe(
		"http://localhost:8080/rpc/streams.writeSession?runId=wrun_1&name=",
	);
});

test("writes and closes a stream over the socket", async () => {
	const frames: Frame[] = [];
	const wss = new WebSocketServer({ noServer: true });
	wss.on("connection", (ws) => {
		ws.on("message", (data: Buffer) => {
			const frame = decodeFrame(new Uint8Array(data));
			frames.push(frame);
			ws.send(reply({ type: frame.meta.type === "close" ? "close_ack" : "write_ack", reqId: frame.meta.reqId }));
		});
	});
	const { url, calls, paths } = await listen(wss);
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await session.write(0, ["a", "b"]);
	await session.write(2, [new TextEncoder().encode("c")]);
	await session.close();
	expect(paths).toEqual(["/v1/workflow/rpc/streams.writeSession?runId=wrun_1&name=out&writerId=wrtr_1"]);
	expect(calls).toEqual([]);
	expect(frames.map((frame) => [frame.meta.type, frame.meta.chunkSeq, frame.chunks])).toEqual([
		["write", 0, ["a", "b"]],
		["write", 2, ["c"]],
		["close", undefined, []],
	]);
	await expect(session.write(3, ["late"])).rejects.toThrow(/closed/);
	wss.close();
});

test("writes and closes through RPC after a release", async () => {
	const wss = new WebSocketServer({ noServer: true });
	const closed: Promise<unknown>[] = [];
	const socketWrites: string[][] = [];
	wss.on("connection", (ws) => {
		closed.push(new Promise((resolve) => ws.on("close", resolve)));
		ws.on("message", (data: Buffer) => {
			const frame = decodeFrame(new Uint8Array(data));
			socketWrites.push(frame.chunks);
			ws.send(reply({ type: "write_ack", reqId: frame.meta.reqId }));
		});
	});
	const { url, calls, paths } = await listen(wss);
	const input = { runId: "wrun_1", name: "out", writerId: "wrtr_1" };
	const session = new RemoteStreamWriteSession(rpcClient(url), input);
	await connected(session);
	await session.write(0, ["a"]);
	await session.release();
	await closed[0];
	await session.write(1, ["b"]);
	await session.release();
	await session.close();
	expect(socketWrites).toEqual([["a"]]);
	expect(calls.map((call) => call.method)).toEqual(["streams.writeMulti", "streams.close"]);
	expect(calls[0].input).toMatchObject({ writerId: "wrtr_1", chunkSeq: 1 });

	// A socket still opening when its writer is released is closed.
	const opening = new RemoteStreamWriteSession(rpcClient(url), input);
	await opening.release();
	await opening.write(0, ["c"]);
	await connected(opening);
	await vi.waitFor(() => expect(closed).toHaveLength(2), { timeout: 30_000 });
	await closed[1];
	await opening.write(1, ["d"]);
	expect(socketWrites).toEqual([["a"]]);
	expect(paths).toHaveLength(2);
	wss.close();
});

test("writes through RPC when the server declines the socket", async () => {
	const { url, calls } = await listen();
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await session.write(0, ["a"]);
	await session.close();
	expect(calls.map((call) => call.method)).toEqual(["streams.writeMulti", "streams.close"]);
});

test("opens no socket for a while after the server declines one", async () => {
	const { url, paths } = await listen();
	const client = rpcClient(url);
	const open = async () => {
		const session = new RemoteStreamWriteSession(client, { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
		await connected(session);
	};
	await open();
	await open();
	expect(paths).toHaveLength(1);
	client.socketDeclinedUntil = Date.now();
	await open();
	expect(paths).toHaveLength(2);
});

test("reports a closed stream from the socket", async () => {
	const wss = new WebSocketServer({ noServer: true });
	wss.on("connection", (ws) => {
		ws.on("message", (data: Buffer) => {
			const frame = decodeFrame(new Uint8Array(data));
			ws.send(reply({ type: "error", reqId: frame.meta.reqId, status: 409, message: "workflow: stream is closed" }));
		});
	});
	const { url } = await listen(wss);
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await expect(session.write(0, ["a"])).rejects.toMatchObject({ code: "stream_closed", fatal: true });
	session.dispose();
	wss.close();
});

test("reports a closed stream from RPC as fatal", async () => {
	const { url } = await listen(undefined, (_, response) => {
		response.end(encode({ error: { code: "conflict", message: "workflow: stream is closed", sentinel: "stream_closed" } }));
	});
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await expect(session.write(0, ["a"])).rejects.toMatchObject({ sentinel: "stream_closed", fatal: true });
});

// serveEnding serves sockets that end after `perSocket` writes as `end` has
// them, and records each write as its socket's number and its chunks.
async function serveEnding(end: (ws: WebSocket) => void, perSocket = 1) {
	const writes: string[] = [];
	let sockets = 0;
	const wss = new WebSocketServer({ noServer: true });
	wss.on("connection", (ws) => {
		const socket = ++sockets;
		let left = perSocket;
		if (left === 0) end(ws);
		ws.on("message", (data: Buffer) => {
			const { meta, chunks } = decodeFrame(new Uint8Array(data));
			writes.push(`${socket} ${chunks.join("")}`);
			ws.send(reply({ type: "write_ack", reqId: meta.reqId }));
			if (--left === 0) end(ws);
		});
	});
	const { url, calls, paths } = await listen(wss);
	const client = rpcClient(url);
	const session = new RemoteStreamWriteSession(client, { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	const write = async (chunkSeq: number, chunk: string) => {
		await session.write(chunkSeq, [chunk]);
		await socketEnded(session);
	};
	return { writes, calls, paths, client, session, write };
}

const drain = (reason: string) => (ws: WebSocket) => ws.send(reply({ type: "drain", reason, graceMs: 1000 }));

test.each([
	["drains", drain("shutdown")],
	["closes", (ws: WebSocket) => ws.close()],
	["drops", (ws: WebSocket) => ws.terminate()],
])("opens another socket after the server %s one while idle", async (_, end) => {
	const { writes, calls, session, write } = await serveEnding(end);
	for (const [index, chunk] of ["a", "b", "c", "d", "e", "f"].entries()) await write(index, chunk);
	session.dispose();
	expect(writes).toEqual(["1 a", "2 b", "3 c", "4 d", "5 e", "6 f"]);
	expect(calls).toEqual([]);
});

test("opens no socket again with the authorization it was drained for", async () => {
	const { writes, calls, paths, client, session, write } = await serveEnding(drain("auth_expiry"));
	await write(0, "a");
	await write(1, "b");
	session.dispose();
	expect(writes).toEqual(["1 a"]);
	expect(calls).toHaveLength(1);
	expect(paths).toHaveLength(1);
	// The server did not decline the socket.
	expect(client.socketDeclinedUntil).toBe(0);
});

test("gives up on sockets that end before a write", async () => {
	const { writes, calls, paths, session, write } = await serveEnding(drain("shutdown"), 0);
	// Each notice arrives before the next write.
	await socketEnded(session);
	const ready = session as unknown as { currentSocket(): Promise<unknown> };
	for (let i = 0; i < 4; i++) {
		await ready.currentSocket();
		await socketEnded(session);
	}
	await write(0, "a");
	expect(paths).toHaveLength(4);
	expect(writes).toEqual([]);
	expect(calls).toHaveLength(1);
});

test("waits out a rate limit on the socket and falls back to RPC past its budget", async () => {
	const throttle = { ...streamSocketThrottle };
	Object.assign(streamSocketThrottle, { minWaitMs: 1, budgetMs: 20 });
	try {
		const requests: string[] = [];
		let refuse = 2;
		const wss = new WebSocketServer({ noServer: true });
		wss.on("connection", (ws) => {
			ws.on("message", (data: Buffer) => {
				const frame = decodeFrame(new Uint8Array(data));
				requests.push(`${frame.meta.type} ${frame.meta.reqId}`);
				if (refuse > 0) {
					refuse--;
					ws.send(reply({ type: "error", reqId: frame.meta.reqId, status: 429, message: "busy", retryAfter: "0" }));
					return;
				}
				ws.send(reply({ type: "write_ack", reqId: frame.meta.reqId }));
			});
		});
		const { url, calls } = await listen(wss);
		const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
		await connected(session);
		// A refused write did not apply: it is sent again under a new
		// request ID, and never through RPC.
		await session.write(0, ["a"]);
		expect(requests).toEqual(["write 1", "write 2", "write 3"]);
		expect(calls).toEqual([]);

		// A server that keeps refusing is given up once the waits pass the
		// budget, and the write and what follows go through RPC.
		refuse = Number.POSITIVE_INFINITY;
		await session.write(1, ["b"]);
		const sent = requests.length;
		expect(sent).toBeGreaterThan(4);
		await session.write(2, ["c"]);
		await session.close();
		expect(requests.length).toBe(sent);
		expect(calls.map((call) => call.method)).toEqual(["streams.writeMulti", "streams.writeMulti", "streams.close"]);
		wss.close();
	} finally {
		Object.assign(streamSocketThrottle, throttle);
	}
});

// serveWriter serves a World that stores a write and then loses its answer for
// the next `lose` writes, over the socket when `sockets` is set. It records
// what the writer has stored unless `dedupes` is false.
async function serveWriter({ sockets = false, dedupes = true } = {}) {
	const state = { lose: 0, status: 0, writes: 0, socketWrites: 0, stored: [] as string[] };
	const store = (chunkSeq: number, chunks: string[]) => {
		state.writes++;
		const fresh = dedupes ? chunks.slice(Math.max(state.stored.length - chunkSeq, 0)) : chunks;
		state.stored.push(...fresh);
		return dedupes ? { dedupe: fresh.length === 0 ? "duplicate" : "applied" } : {};
	};
	const wss = new WebSocketServer({ noServer: true });
	wss.on("connection", (ws) => {
		ws.on("message", (data: Buffer) => {
			const { meta, chunks } = decodeFrame(new Uint8Array(data));
			expect(meta.writerId).toBe("wrtr_1");
			state.socketWrites++;
			const result = store(meta.chunkSeq as number, chunks);
			if (state.lose-- > 0) {
				if (state.status) ws.send(reply({ type: "error", reqId: meta.reqId, status: state.status, message: "lost" }));
				else ws.terminate();
				return;
			}
			ws.send(reply({ type: "write_ack", reqId: meta.reqId, ...result }));
		});
	});
	const { url } = await listen(sockets ? wss : undefined, (input, response) => {
		expect(input.writerId).toBe("wrtr_1");
		const result = store(
			input.chunkSeq as number,
			(input.chunks as Uint8Array[]).map((chunk) => new TextDecoder().decode(chunk)),
		);
		if (state.lose-- > 0) response.destroy();
		else response.end(encode({ output: result }));
	});
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	return { state, session };
}

test.each([
	["the socket drops", true, 0],
	["the socket answers 503", true, 503],
	["the RPC drops", false, 0],
])("stores once a write whose answer %s", async (_, sockets, status) => {
	const { state, session } = await serveWriter({ sockets });
	await session.write(0, ["a", "b"]);
	Object.assign(state, { lose: 2, status });
	await session.write(2, ["c"]);
	await session.write(3, ["d"]);
	session.dispose();
	expect(state.stored).toEqual(["a", "b", "c", "d"]);
	expect(state.writes).toBe(5);
	// The writer went back to a socket after the lost write.
	expect(state.socketWrites).toBe(sockets ? 3 : 0);
});

test("fails the writer when resends do not settle a write", async () => {
	const { baseMs } = streamResend;
	streamResend.baseMs = 1;
	try {
		const { state, session } = await serveWriter();
		await session.write(0, ["a"]);
		state.lose = Number.POSITIVE_INFINITY;
		const error = await session.write(1, ["b"]).catch((error) => error);
		expect(error.name).toBe("StreamWriteOutcomeUnknownError");
		expect(state.writes).toBe(2 + streamResend.attempts);
		await expect(session.write(2, ["c"])).rejects.toBe(error);
		await expect(session.close()).rejects.toBe(error);
		expect(state.stored).toEqual(["a", "b"]);
	} finally {
		streamResend.baseMs = baseMs;
	}
});

test.each([
	["the first write", true, []],
	["a server that does not dedupe", false, ["a"]],
])("sends no lost write again on %s", async (_, dedupes, before) => {
	for (const sockets of [true, false]) {
		const { state, session } = await serveWriter({ sockets, dedupes });
		for (const chunk of before) await session.write(0, [chunk]);
		state.lose = 1;
		await expect(session.write(before.length, ["b"])).rejects.toMatchObject({ name: "StreamWriteOutcomeUnknownError" });
		expect(state.stored).toEqual([...before, "b"]);
		session.dispose();
	}
});

test("closes through RPC a stream whose close the socket failed", async () => {
	const wss = new WebSocketServer({ noServer: true });
	wss.on("connection", (ws) => {
		ws.on("message", (data: Buffer) => {
			const frame = decodeFrame(new Uint8Array(data));
			ws.send(reply({ type: "error", reqId: frame.meta.reqId, status: 503, message: "reconciling" }));
		});
	});
	const { url, calls } = await listen(wss);
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await session.close();
	expect(calls.map((call) => call.method)).toEqual(["streams.close"]);
	wss.close();
});

test("opens the socket with ws where the runtime has no WebSocket", async () => {
	vi.stubGlobal("WebSocket", undefined);
	try {
		const frames: Frame[] = [];
		const wss = new WebSocketServer({ noServer: true });
		wss.on("connection", (ws) => {
			ws.on("message", (data: Buffer) => {
				const frame = decodeFrame(new Uint8Array(data));
				frames.push(frame);
				ws.send(reply({ type: frame.meta.type === "close" ? "close_ack" : "write_ack", reqId: frame.meta.reqId }));
			});
		});
		const { url, calls } = await listen(wss);
		const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
		await connected(session);
		await session.write(0, ["a"]);
		await session.close();
		expect(calls).toEqual([]);
		expect(frames.map((frame) => frame.meta.type)).toEqual(["write", "close"]);
		wss.close();
	} finally {
		vi.unstubAllGlobals();
	}
});

// connected waits until session has opened its socket or given up on it, so
// its first write takes the path the test means.
function connected(session: RemoteStreamWriteSession): Promise<unknown> {
	return (session as unknown as { ready: Promise<unknown> }).ready;
}

// socketEnded waits until the server's end of session's socket has arrived, or
// returns at once when session has none.
async function socketEnded(session: RemoteStreamWriteSession): Promise<void> {
	const state = session as unknown as { socket?: { readyState: number }; draining?: string };
	await vi.waitFor(() => expect(!state.socket || state.draining !== undefined || state.socket.readyState !== 1).toBe(true), { timeout: 30_000, interval: 5 });
}
