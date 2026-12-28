import type { Counter } from "@opentelemetry/api";
import type { MessageId, World } from "@workflow/world";
import { base64Decode, base64Encode, environment } from "./utils.js";

// queueHandler returns the route handler createQueueHandler returns, which
// accepts only the deliveries authorize accepts.
export function queueHandler(
	prefix: string,
	handler: Parameters<World["createQueueHandler"]>[1],
	authorize: (request: Request) => boolean | Promise<boolean>,
): (request: Request) => Promise<Response> {
	return async (request) => {
		if (request.method !== "POST") {
			return Response.json({ error: "world-remote: deliveries are POST requests" }, { status: 405 });
		}
		if (!(await authorize(request))) {
			const presented = request.headers.get("Authorization");
			// Counted, not awaited: the 401 does not wait on a meter, and a failure
			// to count is dropped.
			recordDeliveryRefused(presented ? "wrong-key" : "no-key").catch(() => {});
			return Response.json({ error: "world-remote: the delivery is not authorized" }, { status: 401 });
		}
		const queueName = request.headers.get("x-vqs-queue-name");
		const messageId = request.headers.get("x-vqs-message-id");
		if (!queueName || !messageId) {
			return Response.json({ error: "world-remote: the delivery has no x-vqs-queue-name or x-vqs-message-id" }, { status: 400 });
		}
		if (!queueName.startsWith(prefix)) {
			return Response.json({ error: `world-remote: queue ${queueName} is not served by this route, which serves ${prefix}` }, { status: 400 });
		}
		let message: unknown;
		try {
			message = JSON.parse(await request.text(), typedJsonReviver);
		} catch (error) {
			return Response.json({ error: `world-remote: could not decode the delivery: ${error instanceof Error ? error.message : String(error)}` }, { status: 400 });
		}
		const attempt = Number(request.headers.get("x-vqs-message-attempt")) || 1;
		const deliveryCount = Number(request.headers.get("x-vqs-message-delivery-count")) || attempt;
		const createdAt = request.headers.get("x-vqs-message-created-at");
		let result: unknown;
		try {
			result = await handler(message, {
				attempt,
				deliveryCount,
				...(createdAt ? { createdAt: new Date(createdAt) } : {}),
				queueName: queueName as Parameters<typeof handler>[1]["queueName"],
				messageId: messageId as MessageId,
			});
		} catch (error) {
			return Response.json(String(error), { status: 500 });
		}
		const timeoutSeconds = result && typeof result === "object" ? (result as { timeoutSeconds?: unknown }).timeoutSeconds : undefined;
		// JSON has no Infinity, which the World caps at its longest delay.
		return Response.json(typeof timeoutSeconds === "number" ? { timeoutSeconds: Number.isFinite(timeoutSeconds) ? timeoutSeconds : 1e9 } : { ok: true });
	};
}

// queueItem returns a queued message and its options as the queue calls
// take them. The World stores the message and delivers it back unchanged.
export function queueItem(message: Parameters<World["queue"]>[1], opts: Parameters<World["queue"]>[2]): Record<string, unknown> {
	return opts && Object.keys(opts).length > 0 ? { message, opts } : { message };
}

// typedJsonReplacer writes a Uint8Array as {"__type":"Uint8Array","data":
// "<base64>"}, and typedJsonReviver reads one back.
function typedJsonReplacer(_key: string, value: unknown): unknown {
	return value instanceof Uint8Array ? { __type: "Uint8Array", data: base64Encode(value) } : value;
}

function typedJsonReviver(_key: string, value: unknown): unknown {
	if (value !== null && typeof value === "object" && (value as { __type?: unknown }).__type === "Uint8Array" && typeof (value as { data?: unknown }).data === "string") {
		return base64Decode((value as { data: string }).data);
	}
	return value;
}

// sameSecret compares two strings in time that depends only on their lengths.
function sameSecret(actual: string, expected: string): boolean {
	if (actual.length !== expected.length) {
		return false;
	}
	let difference = 0;
	for (let index = 0; index < actual.length; index++) {
		difference |= actual.charCodeAt(index) ^ expected.charCodeAt(index);
	}
	return difference === 0;
}

// flowRoute is the route of the Workflow SDK's flow deliveries.
const flowRoute = "/.well-known/workflow/v1/flow";

let refusedCounter: Promise<Counter | undefined> | undefined;

// bearerAuthorizer returns an authorize function that accepts the requests
// that carry token, and none when token is not set, since nothing then vouches
// for a delivery.
export function bearerAuthorizer(token: string | undefined): (request: Request) => boolean {
	if (!token) {
		return () => false;
	}
	const expected = `Bearer ${token}`;
	return (request) => sameSecret(request.headers.get("Authorization") ?? "", expected);
}

// recordDeliveryRefused counts a delivery refused for not carrying the World's
// token in the Workflow SDK's workflow.queue.delivery.refused counter, with
// the same attributes as the SDK's queue key refusals. It does nothing when
// @opentelemetry/api, an optional peer dependency, is not installed.
async function recordDeliveryRefused(reason: "no-key" | "wrong-key"): Promise<void> {
	refusedCounter ??= import("@opentelemetry/api").then(
		(api) =>
			api.metrics.getMeter("workflow").createCounter("workflow.queue.delivery.refused", {
				description: "Queue deliveries a route refused because they did not carry the process queue key",
				unit: "{delivery}",
			}),
		() => undefined,
	);
	const counter = await refusedCounter;
	counter?.add(1, {
		"workflow.world": environment("WORKFLOW_TARGET_WORLD") || (environment("VERCEL_DEPLOYMENT_ID") ? "vercel" : "local"),
		"http.route": flowRoute,
		"workflow.queue.refusal_reason": reason,
	});
}
