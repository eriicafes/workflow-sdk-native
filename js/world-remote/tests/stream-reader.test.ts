import { decode, encode } from "cbor-x";
import { afterEach, beforeEach, expect, test } from "vitest";
import { createWorld, type RemoteWorld } from "../src/index.js";
import { streamReadRetry } from "../src/stream-reader.js";
import { fakeWorld, handshake, rpcResponse, text, url } from "./helpers.js";

const retry = { ...streamReadRetry };
beforeEach(() => {
	Object.assign(streamReadRetry, { initialMs: 1, maxMs: 5 });
});
afterEach(() => {
	Object.assign(streamReadRetry, retry);
});

test("pulls stream chunks through bounded RPC polling without the stream read feature", async () => {
	const { world, calls } = await fakeWorld(({ method, input }) => {
		expect(method).toBe("streams.getChunks");
		expect(input).toMatchObject({ wait: 100_000_000 });
		return { data: [{ index: 0, data: new Uint8Array([1, 2, 3]) }], cursor: "1", hasMore: false, done: true, retryAfter: 50_000_000 };
	});

	const reader = (await world.streams.get("wrun_01", "strm_progress")).getReader();
	expect((await reader.read()).value).toEqual(new Uint8Array([1, 2, 3]));
	expect((await reader.read()).done).toBe(true);
	expect(calls).toHaveLength(1);
});

test("reads a stream from a chunk index, then follows the cursor", async () => {
	const { world, calls } = await fakeWorld(({ input }) =>
		input.cursor === ""
			? { data: [{ index: 3, data: new Uint8Array([3]) }], cursor: "4", hasMore: false, done: false }
			: { data: [{ index: 4, data: new Uint8Array([4]) }], cursor: "5", hasMore: false, done: true },
	);

	const reader = (await world.streams.get("wrun_01", "strm_progress", -2)).getReader();
	expect((await reader.read()).value).toEqual(new Uint8Array([3]));
	expect((await reader.read()).value).toEqual(new Uint8Array([4]));
	expect((await reader.read()).done).toBe(true);
	expect(calls[0]?.input).toMatchObject({ startIndex: -2, cursor: "" });
	expect(calls[1]?.input).toMatchObject({ cursor: "4" });
});

test("waits through empty stream pages, and ends getChunks pagination with a null cursor", async () => {
	const pages = [
		{ data: null, cursor: "0", hasMore: false, done: false },
		{ data: null, cursor: "0", hasMore: false, done: false },
		{ data: [{ index: 0, data: new Uint8Array([7]) }], cursor: "1", hasMore: false, done: true },
		{ data: null, cursor: "0", hasMore: false, done: false },
		{ data: [{ index: 0, data: new Uint8Array([7]) }], cursor: "1", hasMore: true, done: true },
		{ data: [{ index: 1, data: new Uint8Array([8]) }], cursor: "2", hasMore: false, done: true },
	];
	const { world } = await fakeWorld(() => pages.shift());

	const reader = (await world.streams.get("wrun_01", "strm_progress")).getReader();
	expect((await reader.read()).value).toEqual(new Uint8Array([7]));
	expect((await reader.read()).done).toBe(true);

	expect(await world.streams.getChunks("wrun_01", "strm_progress")).toEqual({ data: [], cursor: null, hasMore: false, done: false });
	expect(await world.streams.getChunks("wrun_01", "strm_progress", { limit: 1 })).toMatchObject({ cursor: "1", hasMore: true });
	expect(await world.streams.getChunks("wrun_01", "strm_progress", { cursor: "1" })).toMatchObject({ cursor: null, hasMore: false, done: true });
});

test("reads a stream's frames however the network splits or packs them", async () => {
	const body = concat(chunksFrame(0, ["a", "bc"]), frame({ type: "ping" }), chunksFrame(2, ["d"]), frame({ type: "end" }));
	// One byte at a time, then the rest in one read.
	const reads = [...Array.from(body.subarray(0, 40), (byte) => new Uint8Array([byte])), body.subarray(40)];
	const { world, requests } = await streamWorld([reads]);
	expect(await readAll(await world.streams.get("wrun_01", "a b/c", 0))).toEqual(["a", "bc", "d"]);
	expect(requests).toHaveLength(1);
	expect(requests[0]?.url).toBe(`${url}/runs/wrun_01/streams/a%20b%2Fc?startIndex=0`);
	expect(requests[0]?.authorization).toBe("Bearer secret");
});

test("ends a stream read with the error of an error frame", async () => {
	const { world } = await streamWorld([[concat(chunksFrame(0, ["a"]), frame({ type: "error", error: { code: "not_found", message: "workflow: stream expired", sentinel: "stream_expired", details: { runId: "wrun_01", streamId: "s" } } }))]]);
	const reader = (await world.streams.get("wrun_01", "s")).getReader();
	expect(new TextDecoder().decode((await reader.read()).value)).toBe("a");
	await expect(reader.read()).rejects.toMatchObject({ name: "StreamExpiredError", code: "not_found", status: 404, sentinel: "stream_expired", runId: "wrun_01", streamId: "s" });
});

test("reads a cut off stream again from the chunk after the last one received", async () => {
	const first = concat(chunksFrame(5, ["a", "b"]), chunksFrame(7, ["c"]).subarray(0, 6));
	const { world, requests } = await streamWorld([[first], [], [concat(chunksFrame(7, ["c"]), frame({ type: "end" }))]]);
	expect(await readAll(await world.streams.get("wrun_01", "s", 5))).toEqual(["a", "b", "c"]);
	expect(requests.map((request) => new URL(request.url).searchParams.get("startIndex"))).toEqual(["5", "7", "7"]);
});

test("cancelling a stream read aborts its request", async () => {
	let signal: AbortSignal | undefined;
	const world = await createWorld({
		url,
		fetch: async (input, init) => {
			if (init?.method === "POST") return rpcResponse(handshake({ features: { streamRead: true } }));
			signal = init?.signal ?? undefined;
			// A body that never ends until the request is aborted.
			const body = new ReadableStream<Uint8Array>({
				start(controller) {
					controller.enqueue(chunksFrame(0, ["a"]));
					signal?.addEventListener("abort", () => controller.error(signal?.reason));
				},
			});
			expect(String(input)).toContain("/runs/wrun_01/streams/s");
			return new Response(body);
		},
	});
	const stream = await world.streams.get("wrun_01", "s");
	const reader = stream.getReader();
	expect(new TextDecoder().decode((await reader.read()).value)).toBe("a");
	await reader.cancel();
	expect(signal?.aborted).toBe(true);
});

test("gives up a stream read the server refuses", async () => {
	const world = await createWorld({
		url,
		fetch: async (_input, init) => (init?.method === "POST" ? rpcResponse(handshake({ features: { streamRead: true } })) : new Response("no", { status: 404 })),
	});
	await expect((await world.streams.get("wrun_01", "s")).getReader().read()).rejects.toMatchObject({ code: "http_error", status: 404 });
});

// streamWorld creates a World with stream reads whose server answers the nth
// read with the network reads in bodies[n].
async function streamWorld(bodies: Uint8Array[][]): Promise<{ world: RemoteWorld; requests: { url: string; authorization: string | null }[] }> {
	const requests: { url: string; authorization: string | null }[] = [];
	const world = await createWorld({
		url,
		token: "secret",
		fetch: async (input, init) => {
			if (init?.method === "POST") {
				expect((decode(init.body as Uint8Array) as { method: string }).method).toBe("world.spec");
				return rpcResponse(handshake({ features: { streamRead: true } }));
			}
			requests.push({ url: String(input), authorization: new Headers(init?.headers).get("Authorization") });
			const reads = bodies.shift() ?? [];
			return new Response(
				new ReadableStream<Uint8Array>({
					pull(controller) {
						const next = reads.shift();
						if (next) controller.enqueue(next);
						else controller.close();
					},
				}),
			);
		},
	});
	return { world, requests };
}

async function readAll(stream: ReadableStream<Uint8Array>): Promise<string[]> {
	const chunks: string[] = [];
	for await (const chunk of stream) chunks.push(new TextDecoder().decode(chunk));
	return chunks;
}

function frame(meta: object, body: Uint8Array = new Uint8Array()): Uint8Array {
	const encoded = encode(meta);
	const result = new Uint8Array(8 + encoded.byteLength + body.byteLength);
	const view = new DataView(result.buffer);
	view.setUint32(0, encoded.byteLength);
	result.set(encoded, 4);
	view.setUint32(4 + encoded.byteLength, body.byteLength);
	result.set(body, 8 + encoded.byteLength);
	return result;
}

function chunksFrame(index: number, chunks: string[]): Uint8Array {
	const body = concat(
		...chunks.flatMap((chunk) => {
			const length = new Uint8Array(4);
			new DataView(length.buffer).setUint32(0, text(chunk).byteLength);
			return [length, text(chunk)];
		}),
	);
	return frame({ type: "chunks", index, numChunks: chunks.length }, body);
}

function concat(...parts: Uint8Array[]): Uint8Array<ArrayBuffer> {
	const result = new Uint8Array(parts.reduce((total, part) => total + part.byteLength, 0));
	let offset = 0;
	for (const part of parts) {
		result.set(part, offset);
		offset += part.byteLength;
	}
	return result;
}
