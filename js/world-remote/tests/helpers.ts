// Shared helpers of world-remote's tests.
import { decode, encode } from "cbor-x";
import { createWorld, type RemoteWorld, type RemoteWorldOptions } from "../src/index.js";

export const rpcContentType = "application/cbor";
export const url = "https://workflow.example/v1/workflow";

/** An RPC call the fake server received. */
export type Call = { method: string; input: Record<string, unknown> };

/** A handshake's features and capabilities, as a server sends them. */
export type Handshake = { specVersion?: number; environment?: string; capabilities?: Record<string, unknown>; features?: Record<string, unknown> };

// readCall returns the call a request to the fake server makes, whose input
// is {} when it has no body.
export function readCall(input: RequestInfo | URL, init: RequestInit | undefined): Call {
	const { pathname } = new URL(String(input));
	return {
		method: pathname.slice(pathname.lastIndexOf("/rpc/") + "/rpc/".length),
		input: init?.body ? (decode(init.body as Uint8Array) as Record<string, unknown>) : {},
	};
}

// rpcResponse returns an RPC response whose output is output.
export function rpcResponse(output: unknown): Response {
	return cborResponse({ output });
}

// rpcFailure returns an RPC response that fails with error.
export function rpcFailure(error: Record<string, unknown>): Response {
	return cborResponse({ error });
}

// handshake returns the output of world.spec for spec.
export function handshake(spec: Handshake = {}): Record<string, unknown> {
	return {
		rpcVersion: 1,
		specVersion: spec.specVersion ?? 9,
		deploymentId: "dpl_1",
		environment: spec.environment ?? "",
		capabilities: spec.capabilities ?? {},
		features: spec.features ?? {},
	};
}

// fakeWorld creates a World whose server answers world.spec with spec and
// every other call with answer, which returns an output or a Response. It
// returns the World and the calls answer was asked for.
export async function fakeWorld(
	answer: (call: Call) => unknown,
	spec: Handshake = {},
	options: RemoteWorldOptions = {},
): Promise<{ world: RemoteWorld; calls: Call[] }> {
	const calls: Call[] = [];
	const world = await createWorld({
		url,
		...options,
		fetch: async (requestURL, init) => {
			const call = readCall(requestURL, init);
			if (call.method === "world.spec") {
				return rpcResponse(handshake(spec));
			}
			calls.push(call);
			const output = await answer(call);
			return output instanceof Response ? output : rpcResponse(output);
		},
	});
	return { world, calls };
}

export function text(value: string): Uint8Array {
	return new TextEncoder().encode(value);
}

// eventData returns the event data an events.create call sent, decoded from
// its JSON text.
export function eventData(call: Call | undefined): Record<string, unknown> {
	const event = call?.input.event as { data: Uint8Array };
	return JSON.parse(new TextDecoder().decode(event.data)) as Record<string, unknown>;
}

function cborResponse(value: unknown): Response {
	const encoded = encode(value);
	const body = new Uint8Array(encoded.byteLength);
	body.set(encoded);
	return new Response(body, { headers: { "Content-Type": rpcContentType } });
}
