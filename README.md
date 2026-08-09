# Temporal SDK for Lean

A native [Temporal](https://temporal.io/) SDK for Lean 4. The project is in
early development; its initial architecture is described in
[SDK_CONCEPTS.md](SDK_CONCEPTS.md).

## Build

Bazel is the canonical build system:

```console
bazel build //lean:temporal
```

Lake provides a project model for Lean language servers and editor tooling.

### Development prerequisites

The Bazel build provisions its Lean toolchain through the build rules' Nix
integration, so `nix` must be available on the host.  Dependencies
(`rules_lean`, `rules_lean_grpc`, the protobuf runtime modules, and
`tls13-lean`) are currently resolved from local source checkouts next to this
repository via `local_path_override` in `MODULE.bazel`; this is a
development configuration, and a standalone clone will not build until those
modules are published or vendored.

## Implemented so far

The layers present today are the transport stack (endpoint refinement, DNS
resolution, trust anchors, and the certified shared gRPC channel with typed
unary calls), the hand-pinned WorkflowService wire subsets, the typed workflow
and worker service clients with exactly-once start ownership, payload
conversion (the JSON/null payload envelopes and the typed codec seam), and the
activity worker runtime: the dual poll loops, the proof-carrying activity
ownership supervisor, activity heartbeat liveness with the exact cancellation
settlement contract, the activity registry/router, and reconnect supervision
of worker connection generations with exponential backoff.  The non-sticky
Workflow foundation validates and chunks complete histories, constructs typed
activations, checks ordered command replay, and models Activity, Timer, Child
Workflow, external-operation, and terminal lifecycles with explicit state
machines.  An offline replayer and keyed-query completion boundary exercise
that layer.  The deterministic Lean Workflow frontend and its live
workflow-task-handler adapter are still under development.

## Error taxonomy

Each layer surfaces its own error type, named for where it sits in one worker
start.  Acquiring the connection returns `Temporal.Worker.Connection.Error`
(provider/validation/initialization failures); closing it settles a
`Temporal.Worker.Connection.ConnectionCloseError`, which wraps the
lower-level `Temporal.Transport.CloseError` of whichever shared channel
failed (the generic channel owner beneath the transport has its own
`Temporal.Transport.ChannelOwner.OwnerCloseError`).  Individual RPCs fail
with `Temporal.Transport.CallError` — note the two distinct constructors
`actionFailed` (a leased channel action threw) and `callActionFailed` (a
call-level action failed after cleanup, mapped from
`Temporal.Transport.Call.Error.actionFailed`) — which the worker client
wraps as `Temporal.WorkerClient.Error`.  The running worker reports
`Temporal.Worker.Runtime.Error` (phase plus optional client error), activity
payload decoding reports `Temporal.Payloads.Error`, activity bodies fail
with `Temporal.Payloads.ActivityError`, and the heartbeat supervisor reports
`Temporal.Worker.Liveness.Error`.  Recursive Temporal failure conversion and
its resource/provenance checks report `Temporal.Failure.Error`; individual
Workflow history, replay, command, activation, query, and operation-machine
boundaries retain their own typed error channels.
