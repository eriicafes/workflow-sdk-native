import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { decode, encode } from "cbor-x";
import { afterEach, expect, test, vi } from "vitest";
import { WebSocketServer } from "ws";
import { RPCClient } from "../src/rpc.js";
import { RemoteStreamWriteSession, streamSocketThrottle } from "../src/stream-socket.js";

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

let servers: Server[] = [];

afterEach(async () => {
	await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
	servers = [];
});

// listen serves upgrades with onSocket, or declines them when it is unset,
// and records RPC calls.
async function listen(onSocket?: WebSocketServer): Promise<{ url: string; calls: { method: string; input: Record<string, unknown> }[]; paths: string[] }> {
	const calls: { method: string; input: Record<string, unknown> }[] = [];
	const paths: string[] = [];
	const server = createServer(async (request, response) => {
		const body: Buffer[] = [];
		for await (const chunk of request) body.push(chunk as Buffer);
		calls.push({ method: request.url?.split("/rpc/")[1] ?? "", input: decode(Buffer.concat(body)) as Record<string, unknown> });
		response.setHeader("Content-Type", "application/cbor");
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

test("writes through RPC when the server declines the socket", async () => {
	const { url, calls } = await listen();
	const session = new RemoteStreamWriteSession(rpcClient(url), { runId: "wrun_1", name: "out", writerId: "wrtr_1" });
	await connected(session);
	await session.write(0, ["a"]);
	await session.close();
	expect(calls.map((call) => call.method)).toEqual(["streams.writeMulti", "streams.close"]);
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
	await expect(session.write(0, ["a"])).rejects.toMatchObject({ code: "stream_closed" });
	session.dispose();
	wss.close();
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
