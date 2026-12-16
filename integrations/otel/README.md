# Optional OpenTelemetry integration

`Temporal.OpenTelemetry` provides OpenTelemetry adapters for the SDK:

- `propagator`: canonical JSON string Payloads and existing Header collision
  policies; pure extraction and Workflow interception remain replay-safe.
- `loggingSink`: explicit trace correlation, structured metadata and fields,
  unconditional suppression of replay-tagged events.
- `telemetrySink`: existing client/worker interceptors feed bounded OTel counters.
  Labels use the finite SDK operation vocabulary, never workflow/run IDs.
- `activityInterceptor`: extracts the Workflow parent from the Activity Header,
  gives the handler a child context, and records failed or canceled replies as errors.
- `hostOperation`: traces a real host-side invocation, preserving typed errors
  and explicit parent context. Do not invoke it inside deterministic Workflows.

Existing telemetry callbacks do not identify individual concurrent invocations;
this adapter does not infer false start/end pairs. Use the invocation wrapper
for duration spans and the existing callbacks for operation counters.

From any directory run `bash path/to/temporal-sdk-lean/integrations/otel/test.sh`.
The integration builds against the enclosing Temporal SDK checkout and the public
`otel-lean` archive pinned in `MODULE.bazel`. The runner prints the SDK checkout
path and commit, checks the lockfile, and runs the integration tests.
Applications should pin immutable dependency revisions.
