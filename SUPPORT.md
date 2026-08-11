# Support policy

Temporal SDK for Lean 0.1.x is experimental. There is currently no
production-support or compatibility commitment, and only the latest repository
state receives fixes.

## Verified experimental milestone

The initial milestone is the repository's compiled public library and
quickstart on Linux with Bazel 8.5, the repository-pinned Lean toolchain, and
the canonical pinned Temporal API schema. Its verification boundary is the
checked-in unit, cross-layer, protocol, and deterministic replay tests. The
implemented Client, Worker, Workflow, Activity, and Nexus paths described in
the README include the default payload codecs, conservative bounded RPC retry,
structured Worker configuration, application failures, and replay-aware
logging.

That evidence is a development checkpoint, not a production qualification.
Other operating systems, server releases and persistence configurations,
large-scale workloads, failure schedules, and upgrade combinations may work,
but they are outside the 0.1.x verification claim unless a release note says
otherwise.

## Deferred boundary

The experimental cutoff deliberately defers the long tail:

- full behavioral and surface parity with every official Temporal SDK and
  every upstream conformance suite;
- APIs, data shapes, and advanced configuration not explicitly documented as
  implemented and covered by repository tests;
- broad automatic payload-codec derivation, an exhaustive RPC retry allow-list,
  and convenience layers that would weaken the current explicit ownership and
  ambiguity boundaries;
- prepared-wire custody across repeated exact-Start reconciliation attempts;
  until that boundary is implemented, external-storage drivers used by Start
  must make duplicate stores of the same logical payload harmless;
- durable, connection-independent Start-reconciliation custody and rich
  external-storage failure provenance beyond the current transport-level
  request-encoding/response-decoding classification;
- broader platform/server matrices, sustained load and soak testing,
  adversarial fault injection, performance tuning, and migration guarantees
  for persisted histories across SDK releases; and
- production operations such as long-term maintenance, release backports,
  response-time commitments, and incident support.

The repository also does not claim a machine-checked proof of end-to-end
determinism, replay equivalence, protocol safety or liveness, exactly-once
effects, crash consistency, or security. Its typed boundaries, pure replay
engine, validation, and focused invariance tests are engineering evidence, not
formal verification. Independent security review and a substantially broader
compatibility campaign would be required before making production-readiness or
full-SDK-parity claims.

Use the repository issue tracker for reproducible defects and feature requests.
For a suspected vulnerability, avoid a public issue and contact the
maintainers through the hosting platform's private security-reporting channel.
See [SECURITY.md](SECURITY.md) for the current security policy.
