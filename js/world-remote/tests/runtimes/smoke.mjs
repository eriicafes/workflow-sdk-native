// Constructs a RemoteWorld from the built package against a fake server and
// makes a call and a delivery through it, as each runtime test does.
import { decode, encode } from "cbor-x";
import { createWorld } from "../../dist/index.mjs";

export async function smoke() {
  const world = await createWorld({
    url: "https://workflow.example/v1/workflow",
    token: "secret",
    fetch: async (_url, init) => {
      const { method } = decode(new Uint8Array(init.body));
      const output =
        method === "world.spec"
          ? { rpcVersion: 1, specVersion: 9, deploymentId: "dpl_1", capabilities: { inBandFence: true }, features: { streamRead: true } }
          : { runId: "wrun_1", status: "completed", input: new Uint8Array([1]), createdAt: new Date(0), updatedAt: new Date(0) };
      return new Response(encode({ output }), { headers: { "Content-Type": "application/cbor" } });
    },
  });
  const run = await world.runs.get("wrun_1");
  if (run.status !== "completed" || world.specVersion !== 9 || !world.capabilities.inBandFence) {
    throw new Error(`unexpected run ${JSON.stringify(run)}`);
  }
  let received;
  const route = world.createQueueHandler("__wkf_workflow_", async (message) => {
    received = message;
  });
  const response = await route(
    new Request("http://app/.well-known/workflow/v1/flow", {
      method: "POST",
      headers: { Authorization: "Bearer secret", "x-vqs-queue-name": "__wkf_workflow_a", "x-vqs-message-id": "msg_1" },
      body: JSON.stringify({ runId: "wrun_1", input: { __type: "Uint8Array", data: "AQID" } }),
    }),
  );
  if (response.status !== 200 || !(received?.input instanceof Uint8Array) || received.input.length !== 3) {
    throw new Error(`unexpected delivery ${response.status}`);
  }
  return "ok";
}
