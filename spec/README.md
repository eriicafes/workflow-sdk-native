# Spec

- [`data-model.md`](data-model.md): the World data a run is recorded in:
  events, IDs, the run's seed, payloads, the wire encoding and the client
  calls that read it.
- [`worker-protocol.md`](worker-protocol.md): how one delivery executes
  between the core, its host and the language SDK.
- [`world-rules.md`](world-rules.md): how a World decides the writes of
  `events.create`, `events.createBatch` and `locks.tick`, and the release
  of an ended run, with the core's World rules.
- [`world-remote.md`](world-remote.md): the protocol that serves a World to
  another process, such as the Workflow SDK's web UI.
- [`world-remote-upstream.md`](world-remote-upstream.md): the changes the
  Workflow SDK could make for remote Worlds.
- [`conformance.md`](conformance.md): the test vectors every core build and
  binding runs, in [`vectors/`](vectors/).
