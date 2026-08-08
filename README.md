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

## Implemented so far

The layers present today are the transport stack (endpoint refinement, DNS
resolution, trust anchors, and the certified shared gRPC channel with typed
unary calls), the hand-pinned WorkflowService wire subsets, the typed workflow
and worker service clients with exactly-once start ownership, payload
conversion (the JSON/null payload envelopes and the typed codec seam), and the
activity worker runtime: the dual poll loops, the proof-carrying activity
ownership supervisor, activity heartbeat liveness with the exact cancellation
settlement contract, the activity registry/router, and reconnect supervision
of worker connection generations with exponential backoff.  The workflow
replay engine is not yet implemented; the runtime exposes the workflow-task
handler seam it will implement.

