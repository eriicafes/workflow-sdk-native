// The Workflow SDK's World conformance suites, on a World served at
// WORLD_REMOTE_SERVER. They come from its source, as its packages don't
// include them.
import { ulid } from "ulid";
import { atomicStartHookConformance } from "workflow-sdk/atomic-start-hook-conformance.js";
import { inBandFenceConformance } from "workflow-sdk/in-band-fence-conformance.js";
import { streamsConformance } from "workflow-sdk/streams-conformance.js";
import { createWorld } from "../../src/index.js";

const url = process.env.WORLD_REMOTE_SERVER;
if (!url) {
	throw new Error("WORLD_REMOTE_SERVER must be the URL of a served World");
}
const options = { url, token: process.env.WORKFLOW_REMOTE_TOKEN };
// The suites write from two processes, which two clients stand for.
const [world, second] = await Promise.all([createWorld(options), createWorld(options)]);
const name = "world-remote";
const newRunId = () => `wrun_${ulid()}`;

streamsConformance({ name, streams: () => world.streams, secondStreams: () => second.streams });
inBandFenceConformance({
	name,
	events: () => world.events,
	secondEvents: () => second.events,
	capabilities: () => world.capabilities,
	newRunId,
	atRunCreation: 1,
});
atomicStartHookConformance({
	name,
	storage: () => world,
	secondEvents: () => second.events,
	capabilities: () => world.capabilities,
	newRunId,
});
