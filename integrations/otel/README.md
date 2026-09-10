# Optional OpenTelemetry integration

`Temporal.OpenTelemetry` provides OpenTelemetry adapters for the SDK:

- `propagator`: canonical JSON string Payloads and existing Header collision
  policies; pure extraction and Workflow interception remain replay-safe.
- `loggingSink`: explicit trace correlation, structured metadata and fields,
  unconditional suppression of replay-tagged events.
- `telemetrySink`: existing client/worker interceptors feed bounded OTel counters.
  Labels use the finite SDK operation vocabulary, never workflow/run IDs.
- `hostOperation`: traces a real host-side invocation, preserving typed errors
  and explicit parent context. Do not invoke it inside deterministic Workflows.

Existing telemetry callbacks do not identify individual concurrent invocations;
this adapter does not infer false start/end pairs. Use the invocation wrapper
for duration spans and the existing callbacks for operation counters.

From any directory run `bash path/to/temporal-sdk-lean/integrations/otel/test.sh`.
This optional Bazel module builds against sibling SDK and OTel source checkouts.
The runner prints checkout paths and commits, selects those sources, and checks
the lockfile. Applications should pin immutable dependency revisions.
