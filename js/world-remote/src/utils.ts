import type { PaginatedResponse } from "@workflow/world";
import type { RPC } from "./rpc.js";

// environment returns the environment variable name, or undefined where the
// runtime has no process environment.
export function environment(name: string): string | undefined {
	return typeof process === "undefined" ? undefined : process.env?.[name];
}

// bytes returns a stream chunk as bytes, with a string encoded as UTF-8.
export function bytes(value: RPC.StreamChunk): Uint8Array {
	return typeof value === "string" ? new TextEncoder().encode(value) : value;
}

// durationNanoseconds converts milliseconds to the nanoseconds of a duration
// on the wire. Undefined is zero.
export function durationNanoseconds(milliseconds: number | undefined): number {
	if (milliseconds == null) return 0;
	if (!Number.isFinite(milliseconds) || milliseconds < 0) {
		throw new RangeError("world-remote: duration must be a non-negative finite millisecond value");
	}
	return Math.round(milliseconds * 1_000_000);
}

// durationMilliseconds converts the nanoseconds of a duration on the wire to
// milliseconds. Undefined is zero.
export function durationMilliseconds(nanoseconds: number | undefined): number {
	if (nanoseconds == null) {
		return 0;
	}
	return Number(nanoseconds) / 1_000_000;
}

// page returns a page of a list with no items as empty data, which a server
// may send as null.
export function page<T>(value: PaginatedResponse<T>): PaginatedResponse<T> {
	return { ...value, data: value.data ?? [] };
}

// base64Encode returns data as standard base64.
export function base64Encode(data: Uint8Array): string {
	let binary = "";
	for (let offset = 0; offset < data.byteLength; offset += 0x8000) {
		binary += String.fromCharCode(...data.subarray(offset, offset + 0x8000));
	}
	return btoa(binary);
}

// base64Decode returns the bytes of standard base64 text.
export function base64Decode(text: string): Uint8Array {
	const binary = atob(text);
	const data = new Uint8Array(binary.length);
	for (let index = 0; index < binary.length; index++) {
		data[index] = binary.charCodeAt(index);
	}
	return data;
}
