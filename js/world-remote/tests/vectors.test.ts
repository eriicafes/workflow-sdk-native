// Runs the World Remote vectors in spec/vectors/world-remote against the
// client: the wire encodings, the errors, the stream reads and the
// deliveries.
import { readdirSync, readFileSync } from "node:fs";
import { decode, encode } from "cbor-x";
import { describe, expect, test } from "vitest";
import { encodeEventData } from "../src/events.js";
import { createWorld } from "../src/index.js";
import { fromWire, toWire } from "../src/rpc.js";
import { base64Decode } from "../src/utils.js";
import { fakeWorld, handshake, rpcResponse, url } from "./helpers.js";

// A vector's fields other than its name and kind depend on its kind.
type Vector = { file: string; name: string; kind: string } & Record<string, any>;

const dir = new URL("../../../spec/vectors/world-remote/", import.meta.url);
const vectors = readdirSync(dir)
	.filter((name) => name.endsWith(".json"))
	.map((name) => ({ file: name, ...JSON.parse(readFileSync(new URL(name, dir), "utf8")) }) as Vector);
const ofKind = (kind: string) => vectors.filter((vector) => vector.kind === kind).map((vector) => [vector.file, vector] as const);

test("every kind the client runs has vectors", () => {
	for (const kind of ["remoteWire", "remoteError", "remoteStreamRead", "remoteEventsFeed", "remoteDelivery", "remoteDeliveryRefused"]) {
		expect(ofKind(kind).length, kind).toBeGreaterThan(0);
	}
});

describe("remoteWire", () => {
	test.each(ofKind("remoteWire"))("%s", (_file, vector) => {
		const value = vector.value;
		// The client reads the CBOR as the value.
		expectMarked(fromWire(decode(hex(vector.cbor as string))), value);
		// The client's encoding of the value reads back as it too.
		expectMarked(fromWire(decode(encode(toWire(unmark(value))))), value, { untaggedTimes: true });
	});
});

describe("remoteError", () => {
	test.each(ofKind("remoteError"))("%s", async (_file, vector) => {
		const expected = vector.expect as { name?: string; code: string; status: number; fields?: Record<string, unknown> };
		const envelope = hex(vector.cbor as string);
		expect(decode(envelope)).toEqual({ error: decode(encode(unmark(vector.error))) });
		const respond = () => new Response(envelope, { headers: { "Content-Type": "application/cbor" } });
		const { world } = await fakeWorld(respond, { features: { analytics: true } });
		// A usage failure is reported by the usage read, and any other by
		// every call.
		const usage = expected.code.startsWith("USAGE_");
		const error = (await (usage ? world.analytics!.usage!.getRun("wrun_1") : world.runs.get("wrun_1")).then(
			() => undefined,
			(failure: unknown) => failure,
		)) as Record<string, unknown>;
		expect(error).toBeInstanceOf(Error);
		if (expected.name) expect(error.name).toBe(expected.name);
		expect(error.code).toBe(expected.code);
		expect(error.status).toBe(expected.status);
		for (const [key, value] of Object.entries(expected.fields ?? {})) {
			const actual = error[key] instanceof Date ? (error[key] as Date).toISOString() : error[key];
			expect(actual, key).toEqual(value);
		}
	});
});

describe("remoteEventsFeed", () => {
	test.each(ofKind("remoteEventsFeed"))("%s", async (_file, vector) => {
		const expected = vector.expect as { events: { eventId: string; eventType: string }[]; end: "end" | "error" | "cutOff"; error?: { code: string; sentinel: string } };
		const afterSlots: string[] = [];
		const world = await createWorld({
			url,
			fetch: async (input, init) => {
				if (init?.method === "POST") return rpcResponse(handshake({ features: { eventsFeed: true } }));
				const target = new URL(String(input));
				expect(target.pathname).toBe("/v1/workflow/rpc/events.subscribe");
				expect(target.searchParams.get("runId")).toBe("wrun_1");
				afterSlots.push(target.searchParams.get("afterSlot") ?? "");
				const reads = (vector.reads as string[]).map(hex);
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
		const events: { eventId: string; eventType: string }[] = [];
		const failure = await new Promise<unknown>((resolve) => {
			world.events.subscribe?.("wrun_1", vector.afterSlot as number, (event) => events.push({ eventId: event.eventId, eventType: event.eventType }), { onError: resolve });
		});
		expect(afterSlots).toEqual([String(vector.afterSlot)]);
		expect(events).toEqual(expected.events);
		switch (expected.end) {
			case "end":
				expect(failure).toMatchObject({ code: "feed_ended" });
				break;
			case "cutOff":
				expect(failure).toMatchObject({ code: "feed_cut_off" });
				break;
			case "error":
				expect(failure).toMatchObject({ sentinel: expected.error?.sentinel });
				break;
		}
	});
});

describe("remoteStreamRead", () => {
	test.each(ofKind("remoteStreamRead"))("%s", async (_file, vector) => {
		const expected = vector.expect as { chunks: { index: number; data: string }[]; end: "end" | "error"; error?: Record<string, unknown> };
		const reconnect = vector.reconnect as { startIndex: number; reads: string[] } | undefined;
		const bodies = [vector.reads as string[], ...(reconnect ? [reconnect.reads] : [])];
		const startIndexes: string[] = [];
		const world = await createWorld({
			url,
			fetch: async (input, init) => {
				if (init?.method === "POST") return rpcResponse(handshake());
				startIndexes.push(new URL(String(input)).searchParams.get("startIndex") ?? "");
				const reads = (bodies.shift() ?? []).map(hex);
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
		const chunks: string[] = [];
		let failure: unknown;
		try {
			for await (const chunk of await world.streams.get("wrun_1", "out", vector.startIndex as number)) {
				chunks.push(new TextDecoder().decode(chunk));
			}
		} catch (error) {
			failure = error;
		}
		expect(chunks).toEqual(expected.chunks.map((chunk) => chunk.data));
		expect(startIndexes).toEqual([String(vector.startIndex), ...(reconnect ? [String(reconnect.startIndex)] : [])]);
		if (expected.end === "error") {
			const { sdkCode, ...error } = expected.error ?? {};
			expect(failure).toMatchObject({ ...error, ...(sdkCode ? { code: sdkCode } : {}) });
		} else {
			expect(failure).toBeUndefined();
		}
	});
});

describe("remoteDelivery", () => {
	test.each(ofKind("remoteDelivery"))("%s", async (_file, vector) => {
		const request = vector.request as { method: string; headers: Record<string, string>; body: string };
		const expected = vector.expect as { message: unknown; metadata: Record<string, unknown> };
		const { world } = await fakeWorld(() => undefined, {}, { token: vector.token as string });
		for (const outcome of vector.outcomes as { handler?: unknown; throws?: boolean; status: number; body?: unknown }[]) {
			const received: { message: unknown; meta: Record<string, unknown> }[] = [];
			const route = world.createQueueHandler(vector.prefix as string, async (message, meta) => {
				received.push({ message, meta: meta as Record<string, unknown> });
				if (outcome.throws) throw new Error("handler failed");
				return (outcome.handler ?? undefined) as never;
			});
			const response = await route(new Request("http://app/.well-known/workflow/v1/flow", request));
			expect(response.status).toBe(outcome.status);
			if (outcome.body !== undefined) expect(await response.json()).toEqual(outcome.body);
			expectMarked(received[0]?.message, expected.message);
			expect(received[0]?.meta).toMatchObject(expected.metadata);
		}
	});
});

describe("remoteDeliveryRefused", () => {
	test.each(ofKind("remoteDeliveryRefused"))("%s", async (_file, vector) => {
		const { world } = await fakeWorld(() => undefined, {}, { token: vector.token as string });
		let handled = 0;
		const route = world.createQueueHandler(vector.prefix as string, async () => {
			handled++;
			return undefined;
		});
		for (const refusal of vector.cases as { method: string; headers: Record<string, string>; status: number }[]) {
			const response = await route(new Request("http://app/.well-known/workflow/v1/flow", { method: refusal.method, headers: refusal.headers, ...(refusal.method === "GET" ? {} : { body: "{}" }) }));
			expect(response.status, JSON.stringify(refusal)).toBe(refusal.status);
		}
		expect(handled).toBe(0);
	});
});

// expectMarked checks actual against a vector's value, whose markers stand
// for bytes, event data and times.
function expectMarked(actual: unknown, expected: unknown, options: { untaggedTimes?: boolean } = {}, path = "value"): void {
	if (Array.isArray(expected)) {
		expect(Array.isArray(actual), path).toBe(true);
		expect((actual as unknown[]).length, path).toBe(expected.length);
		expected.forEach((item, index) => expectMarked((actual as unknown[])[index], item, options, `${path}[${index}]`));
		return;
	}
	if (expected && typeof expected === "object") {
		const marked = expected as Record<string, unknown>;
		if ("$bytes" in marked) {
			expect(actual, path).toBeInstanceOf(Uint8Array);
			expect(Array.from(actual as Uint8Array), path).toEqual(Array.from(base64Decode(marked.$bytes as string)));
			return;
		}
		if ("$data" in marked) {
			expect(actual, path).toBeInstanceOf(Uint8Array);
			expectMarked(decode(actual as Uint8Array), marked.$data, options, path);
			return;
		}
		if ("$time" in marked) {
			const time = options.untaggedTimes && typeof actual === "string" ? new Date(actual) : actual;
			expect(time, path).toBeInstanceOf(Date);
			expect((time as Date).getTime(), path).toBe(Date.parse(marked.$time as string));
			return;
		}
		expect(actual && typeof actual === "object", path).toBe(true);
		expect(Object.keys(actual as object).sort(), path).toEqual(Object.keys(marked).sort());
		for (const [key, item] of Object.entries(marked)) {
			expectMarked((actual as Record<string, unknown>)[key], item, options, `${path}.${key}`);
		}
		return;
	}
	expect(actual, path).toEqual(expected);
}

// unmark returns the value a vector's marked value stands for.
function unmark(value: unknown): unknown {
	if (Array.isArray(value)) return value.map(unmark);
	if (value && typeof value === "object") {
		const marked = value as Record<string, unknown>;
		if ("$bytes" in marked) return base64Decode(marked.$bytes as string);
		if ("$data" in marked) return encodeEventData(unmark(marked.$data));
		if ("$time" in marked) return new Date(marked.$time as string);
		return Object.fromEntries(Object.entries(marked).map(([key, item]) => [key, unmark(item)]));
	}
	return value;
}

function hex(text: string): Uint8Array<ArrayBuffer> {
	const bytes = new Uint8Array(text.length / 2);
	for (let index = 0; index < bytes.length; index++) bytes[index] = Number.parseInt(text.slice(index * 2, index * 2 + 2), 16);
	return bytes;
}
