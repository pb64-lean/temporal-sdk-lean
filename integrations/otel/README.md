# Optional OpenTelemetry integration

`Temporal.OpenTelemetry` composes the existing SDK boundaries:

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
The separate module leaves the core SDK dependency graph and CI unchanged. Its
portable sibling overrides validate the exact new unpublished OTel API; the
runner prints checkout paths/commits, forces exact Temporal/OTel sources, and
checks the lockfile. Replace these workspace overrides with immutable release
pins only after the new API is published.
