# Temporal SDK for Lean

A native [Temporal](https://temporal.io/) SDK for Lean 4. The project is in
early development; its initial architecture is described in
[SDK_CONCEPTS.md](SDK_CONCEPTS.md).

> [!WARNING]
> Version 0.1.0 is an experimental release line. Its APIs, persisted
> compatibility surface, and support policy may change before 1.0. Do not
> treat it as production-supported software.
> References below to a production path distinguish real transport/runtime
> code from test seams; they are not claims of production readiness.

## Build

Bazel is the canonical build system:

```console
bazel build //lean:temporal
```

Lake builds the JSON and identifier modules for editor tooling. Run `lake build`
with the Lean 4.35.0 toolchain selected by `lean-toolchain`.

### Development prerequisites

Bazel provisions Lean 4.35.0 through the shared `rules_lean` Nix toolchain.
The build requires Bazel 8.5 (normally through Bazelisk) and Nix on the host.
It uses `grpc-lean` v0.2.0 to generate Lean structures and gRPC methods from
the pinned Temporal schemas. All non-registry source dependencies, including
the canonical Temporal API schema, are immutable integrity-checked archives.
A standalone checkout contains the dependency declarations and lockfile.

Run the complete local verification suite with:

```console
bazel test //... --nocache_test_results --jobs=8 --test_timeout=180
```

Dependency updates are deliberate: update the relevant archive revision and
integrity in `MODULE.bazel`, then regenerate `MODULE.bazel.lock` explicitly
with `bazel mod deps --lockfile_mode=update`. Ordinary builds treat lockfile
drift as an error.

## Quickstart

The compiled [Worker and Client quickstart](examples/quickstart/README.md)
registers a typed Workflow and Activity, then exercises a durable Timer,
Query, Update, Signal, and typed result against an existing Temporal server:

```console
TEMPORAL_ADDRESS=http://localhost:7233 bazel run //examples/quickstart
```

Its README documents the optional namespace, Task Queue, and Workflow ID
environment variables.

## Implemented so far

The layers present today build on the `Grpc` managed-channel runtime (endpoint
refinement, DNS resolution, trust anchors, and the invariant-checked shared
channel with typed unary calls), adding generated canonical WorkflowService
bindings, payload and recursive Failure conversion, and typed clients with
exact-start ownership. The
high-level Client and Workflow handles cover start, result polling across
linked runs, atomic Signal-With-Start, Signals, Queries, Workflow Update
start/poll/execute, cancellation, termination, pause/unpause, exact-run
deletion, describe, and cancellable Workflow visibility
listing/counting. Handles can reset an addressed execution at a positive
Workflow Task boundary Event ID while preserving canonical event-reapply
exclusions and post-reset operations; the result is a capability pinned to the
exact new run returned by Temporal. Start-derived handles anchor results at the
exact reconciled run while lifecycle calls use the service's current-run selector; Update,
cancellation, and termination also carry the immutable first-run fence.
Explicitly acquired handles remain exact-run capabilities. The service has no
first-run fence on Signal, Query, or Describe, so their current-run selector has
the canonical Workflow-ID reuse race. Callers that know only a Workflow ID can
use `getCurrentWorkflowHandle` (or its `DataConverter` variant): one validated
Describe resolves the current execution and first-run fence, result and History
traversal stay anchored to that exact resolved run, and later lifecycle calls
use the same current-chain routing as a Start-derived handle. No Start or
request-ID generation occurs during acquisition.
The Client can also start namespace-scoped standalone Activities from the
same shared `Activity.Definition`. `StandaloneActivityOptions` carries the
canonical timeout, Retry Policy, Header, Search Attribute, callback, Link,
Priority, delay, and ID-policy fields; ambiguous starts retain their exact
request for explicit idempotent replay. A successful response yields an
exact-run typed handle for Describe, result polling, cancellation,
termination, deletion, pause, unpause, and reset. The handle also updates
mutable execution options through canonical typed field masks or atomically
restores the original options. Standalone Activity visibility supports direct
pages, bounded collection, grouped counts, and opaque cursor preservation.
Workflow handles pause and unpause exact or current-chain addressed runs with
caller-owned idempotency request IDs. These canonical requests have no
first-run fence, so chain-aware current-run routing retains the documented
Workflow-ID reuse race; pin the handle first when exact-run control is required.
Running Workflow options can be updated through a typed selector for canonical
versioning override, Priority, and time-skipping fields. The generated options
and response records remain intact, selected absent values explicitly clear a
field, and empty or duplicate masks fail before transport. This request also
has no first-run fence or idempotency key and follows exact/current handle
routing honestly.
Workflow handles can also long-poll a configured time-skipping fast-forward on
the exact result run. The caller owns cancellation; unset results, mismatched
fast-forward identity, and malformed failure reasons are rejected before the
outcome is published.
Client-side asynchronous Activity handles target either one exact Workflow Run
and Activity ID or the opaque task token transferred from an Activity Worker
for out-of-band heartbeat, completion, failure, and cancellation reporting.
Typed details/results use the shared payload-converter pipeline; heartbeat
cancel/pause/reset flags and canonical server validation failures are preserved
instead of collapsed into success. Token handles accept an optional validated
resource-routing hint and never fabricate Worker deployment ownership.
Client and Worker payload boundaries can apply claim-check external storage
through registered drivers. Oversized payloads are replaced with Temporal's
canonical upstream `ExternalStorageReference` envelope; no API schema or
generated binding is duplicated in this repository. Storage calls are batched
per selected driver, independent driver batches run concurrently, and retrieval
restores original payload order and cardinality. Placement policy receives the
available Workflow or standalone-Activity identity. References fail closed when
their driver is absent, including on Workers configured without storage, and
settlement maps failures to the corresponding Workflow Task, Activity, or Nexus
failure boundary. Ordinary exact-Start reconciliation can submit the same
logical payload to storage more than once, so Start-facing drivers must make
duplicate stores harmless. Durable prepared Starts deliberately reject an
external-storage configuration: their deterministically encoded canonical
request must remain byte-identical across process recovery.
`Temporal.Client.Connection` acquires and exactly owns the
single reconnecting transport beneath an ordinary high-level Client, including
the initial namespace-identity probe and compensating cleanup if that probe
fails. Typed Start options carry execution/run/task timeouts, retry
policy, cron or start delay, Header, Memo, Search Attributes, completion
callbacks, user metadata, Links, versioning override, and Priority into the
immutable exact-start request. Exact ownership deliberately pins Workflow-ID
reuse to `REJECT_DUPLICATE` and conflicts to `FAIL`. Ordinary Start keeps eager
execution off; `startWorkflowEager` requires a namespace/task-queue-matched
Worker handoff before setting the flag. The canonical response retains its
link and exact Workflow Task token, validates the acknowledged run, and
synchronously transfers or terminally contains that token before publishing
the result-anchored handle. `Runtime.eagerWorkflowTaskHandoff` runs transferred
work through the ordinary supervised Workflow engine and settlement path.
Retry Policies accept a nonnegative maximum-attempt count. Zero means
unlimited attempts. A positive count includes the initial attempt.
`Connection.Access.rpcRetryPolicy` separately controls bounded host-side RPC
retry. It retries only an explicit allow-list of reviewed safe reads and
mutations whose frozen canonical request contains a validated deduplication key
and, where identifier reuse could retarget the operation, an exact-run or
first-run fence. Unknown methods, unfenced mutations, and exact-generation
operations remain single-attempt even when their names look read-only. This
is an intentional ambiguity boundary: a transport failure can leave the
server outcome unknown, so operation-specific reconciliation APIs retain
frozen typed evidence where available instead of expanding retry eligibility
heuristically.
`prepareWorkflowStart` freezes the canonical request and typed input without an
RPC, allocating its request ID exactly once. `PreparedWorkflowStart.encode`
provides deterministic durable bytes; `restoreWorkflowStart` applies a
caller-selected byte bound, canonical re-encoding, namespace/type checks, and
typed input decoding before returning an opaque capability. Initial submission
and recovery replay always use those exact bytes and return a fenced typed
handle only after exact-start reconciliation confirms the chain.
An uncertain ordinary Workflow Start returns opaque `WorkflowStartUncertainty`
custody. Its `replay` method closes over the exact validated request, originating
service owner, and result converter; the result is an exact typed handle, a
current observation that no execution is recoverable, or an unresolved error
that rearms the same evidence for prompt retry. A terminal observation consumes
the capability. Custody is in-memory and bound to the originating open
connection; it is not serializable crash-recovery state. Reconcile before the
execution can close and be deleted, because request IDs do not fence a later
Workflow-ID reuse.
RPC retry is distinct from Temporal's durable Workflow and Activity Retry
Policy.
`Temporal.SearchAttributes` supplies typed Text, Keyword, Bool, signed Int,
finite Double, ISO-8601 Datetime, and KeywordList keys. Values encode directly
to Temporal's generated `SearchAttributes` message with canonical JSON and
registered-type metadata, and typed reads reject mismatched envelopes. Initial
attributes exclude unsets by construction; `Workflow.upsertTypedSearchAttributes`
supports explicit canonical null-envelope removal as well as typed sets.
`Temporal.Memo` similarly binds safe field names to application codecs while
enforcing Memo's one-Payload boundary. `Workflow.upsertMemo` emits canonical
property-modification commands for typed sets and protobuf-default-Payload
deletions. The engine retains the resulting current Memo across Workflow Tasks,
and omitted Continue-As-New Memo inherits that post-upsert state rather than
the original event-1 snapshot.
Typed Signal-With-Start uses the canonical single RPC with independently
converted Workflow and Signal inputs. It fixes running-ID conflicts to `USE_EXISTING`,
closed-ID reuse to `ALLOW_DUPLICATE`, and returns an exact-run handle; ambiguous
transport outcomes retain the complete canonical request as reconciliation
evidence instead of splitting the operation into separate Start and Signal
calls. Its request ID is not a lifecycle-wide replay fence after execution
closure or Workflow-ID reuse.
Typed Update-With-Start likewise issues exactly one canonical
`ExecuteMultiOperation` request containing Start followed by Update. Callers
choose an explicit current conflict policy and a nondeprecated closed-ID reuse
policy; cron, delayed, and eager Starts are unrepresentable. The generated
Start request ID and both caller-owned Update IDs are frozen once, and a valid
response yields Workflow and Update handles pinned to the same acknowledged
run. Update Headers, completion callbacks, and Links cross both the ordinary
Update and compound paths unchanged. An early valid response returns pending
exact handles together with its raw outcome and frozen request; terminal
decoding or handle-refinement failures retain the raw committed outcome and
every capability already constructed. Canonical
all-operation rich failures are returned as typed errors; partial, malformed,
canceled, or otherwise ambiguous evidence retains the complete compound
request and any decoded response evidence without falling back to separate
RPCs or replaying it across a possible Workflow lifecycle boundary.
Visibility callers can fetch one canonical page directly or
use the bounded collector; opaque continuation tokens are preserved exactly,
and grouped Count responses retain their canonical Payload values. Archived
Workflow visibility has its own one-page and bounded collection APIs because
Temporal stores and queries archived executions through a distinct service
operation; it retains the generated execution records and opaque page tokens.
Workflow deletion always sends the handle's exact result Run ID, including for
chain-aware handles. The canonical Delete request has neither a first-run fence
nor an idempotency key, so the SDK never substitutes a mutable current-run
selector; callers can resolve a current handle immediately before deletion
when that behavior is intended. Workflow handles likewise expose one-page and
bounded full-History retrieval in both forward and newest-to-oldest order for
their exact result run. The caller's cancellation capability owns every page
RPC, canonical event order and opaque continuation tokens are preserved, and
forward protobuf `raw_history` batches pass through the same strict normalizer
used by Worker recovery; mixed or unsupported encodings fail rather than
degrading to a lossy SDK-owned representation. Reverse retrieval reflects its
distinct canonical API, which has neither raw-history nor archival controls.
Client construction accepts ordered `ClientInterceptor.Interceptor` values.
They wrap the complete WorkflowService capability used by Workflow and
Schedule handles, visibility pagination, Update polling, reconciliation, and
generation-pinned exact Starts. Before-hooks nest in declaration order and may
reject before transport ownership; after-hooks unwind in reverse order and are
failure-isolated so an observability sink cannot replace an existing SDK result.
Schedule clients can create, describe, conflict-token-fenced update, pause,
unpause, trigger, backfill, delete, and list durable Schedules. Handles retain
the configured namespace and client identity, every mutation receives one
stable generated request ID, canonical Schedule/Memo/Search Attribute values
cross without SDK-owned schema copies, and bounded listing preserves opaque
continuation tokens across one caller-owned cancellation capability.
Typed Schedule actions reuse `Workflow.Definition` input codecs and the same
timeout, Retry Policy, Memo, Search Attribute, versioning, and Priority
validation/defaulting as ordinary typed Starts. Matching-time calculation and
canonical visibility counts round out the Schedule read surface.
Modern Worker Deployment management uses the generated Temporal messages
without duplicating their schema. The Client can create, describe, and page
deployments; create, describe, and delete versions; atomically move current or
ramping routing with the server conflict token; and delete drained versions or
deployments. Mutating creation calls receive one SDK-generated request ID,
every operation retains the configured namespace and identity, and deployment
RPCs participate in the same ordered Client interceptor chain.
Deployment management also supports conflict-token-fenced manager ownership,
canonical version metadata mutations, and server-scaled compute configuration.
Compute configuration can be validated without mutation or applied with one
SDK-generated idempotency key; both paths preserve generated scaling-group
updates and removals.
Batch Operations expose a typed union covering the canonical bulk Workflow
termination, Signal, cancellation, deletion, reset, and option-update variants,
plus Activity unpause, reset, option update, cancellation, termination, and
deletion. A target is either one visibility query or a nonempty array of
canonical Workflow/Activity executions, making the server's exclusivity rule
explicit. Successful Start returns a durable job handle for exact Describe and
Stop; direct pages and bounded collection preserve opaque listing tokens.
Workflow Rules use the generated canonical specification and rule records.
Validated Create assigns one SDK request ID and returns a namespace-pinned
handle plus any force-scan Batch job ID. Handles Describe, Trigger against an
exact Workflow execution, and Delete the stored rule; callers can also trigger
an inline specification without creating it. Listing preserves opaque tokens
and enforces a caller-selected page bound, and every RPC is intercepted.
Worker observability uses the generated heartbeat and visibility records.
Clients can publish explicit heartbeat snapshots under a caller-selected
resource grouping with the configured namespace and identity, Describe an
exact Worker instance, Count by visibility query, and fetch either one page or
a bounded sequence of pages. Listing preserves opaque continuation tokens and
supports the server's system-Worker inclusion option; all four RPCs are
intercepted.
Each production Worker allocates one namespace-unique UUIDv4 instance key
before its first connection generation and retains it across reconnects. That
key is propagated through every task poll, Workflow Task completion, heartbeat,
and shutdown notification; it remains distinct from the caller-configurable
Worker identity and from the resource-group routing key.
Namespace administration preserves Temporal's generated configuration,
replication, archival, filter, and security-token records. Register, strongly
or weakly consistent Describe by name, Describe by immutable ID, Update, and
the server's legacy Deprecate operation are available with caller-owned
cancellation. Namespace listing supports one-page access and bounded
collection while preserving opaque continuation tokens.
Cluster discovery exposes the generated cluster identity, server/storage
metadata, system capability flags, and Search Attribute name/type catalog.
These read-only calls retain caller cancellation and traverse the same Client
interceptor chain, allowing applications to negotiate optional features and
validate visibility configuration against the connected server.
Task Queue operations expose canonical Describe diagnostics for Workflow,
Activity, and Nexus queues, including optional backlog/rate statistics and
effective configuration. Partition listing retains server ownership metadata,
while configuration updates preserve generated queue-wide and fairness-key
rate-limit mutations and inject the Client's namespace and identity. These
operations share caller cancellation and Client interception.
Remote Worker configuration targets one exact generated Worker selector and
resource grouping. Fetch returns the canonical WorkerConfig; Update applies a
nonempty generated FieldMask and returns the server-observed configuration.
The Client owns namespace and operator identity, preserves an explicit audit
reason, validates fixed/autoscaling poller bounds before transport, and routes
both calls through cancellation and interception.

`PayloadCodec.Chain` provides the raw envelope layer required by compression,
encryption, and external codec implementations. Encoding applies named stages
in declaration order and decoding reverses them; stages may change payload
cardinality and report failures with direction and stage provenance. Every
input and stage output is bounded by configurable payload-count, individual
protobuf-wire-size, and aggregate-wire-size limits. `PayloadCodec.DataConverter`
lifts an existing typed `Payloads.Codec` into this fallible pipeline without
changing identity behavior when the chain is empty.
`Payloads.Default` supplies the intentionally small interoperable baseline:
one canonical `json/plain` Payload for JSON-backed strings, booleans, bounded
integer types, options, lists, arrays, and pairs; exact empty `binary/null` for
JSON null; and zero Payloads for top-level `Unit`. Raw Payload and Payloads
identity codecs remain available when the application owns the envelope.
Full-width `Int64` values use exact JSON integer tokens, but peer languages may
have a narrower lossless numeric range; string-backed application codecs are
recommended across such boundaries. Nexus success requires one Payload, so
the zero-Payload `Unit` codec is not a Nexus result codec.
Arbitrary automatic derivation and integer types that cannot be range-checked
by the pure encoder are deliberately outside this default vocabulary.
Shared `Workflow.Definition` and `Activity.Definition` values can select that
chain once for both arguments and successful results. Workflow selection is
honored by Client Start, Schedule actions, atomic starting operations, result
handles, Worker registration/completion, Child Workflows, and Continue-As-New.
Activity selection is honored by server and Local Activity scheduling, Worker
registration/execution, and deterministic result decoding. Conversion failures
remain typed at Client boundaries, become bounded Activity failures in Workers,
or fail the deterministic Workflow Task before emitting an invalid command.
Typed Signal, Query, and Update definitions can select the same chain. Their
ordinary Client operations and atomic Signal-With-Start or Update-With-Start
paths apply it to request payloads and successful typed results. Typed outbound
Signals use the same contract for external executions and successfully started
Child Workflows; Child routing is pinned to its recorded Run ID and canonical
child-only command flag. A typed Child handle can wait for that start capability
and Signal in one operation, returning start failure or cancellation without
allocating external work. External Workflow cancellation has the matching
validated execution/namespace/child-only/reason facade while retaining raw
generated command access. The contracts
live in the transport-independent Workflow definition layer, so stateless and
stateful Worker Query adapters use the identical name and converter; malformed
arguments or answers become isolated Query failures with codec-stage provenance.
Deterministic
asynchronous Update handlers can encode retained completions through a full
`DataConverter`; a stage failure fails the Workflow Task with stage provenance
before any invalid protocol completion is emitted. Definition-backed Update
adapters also decode requests for synchronous and asynchronous stateless or
stateful handlers. Live validation receives the typed input, while accepted
replay reconstructs the typed handler without rerunning validation.
Workflow code can likewise wait on a shared `SignalDefinition`; buffered and
future deliveries decode through its complete converter while retaining
headers, sender identity, and external-execution metadata. Malformed Signal
payloads fail deterministic task processing before user code observes a value.
`Workflow.ApplicationFailure` constructs canonical generated Failures with an
application type, explicit non-retryable flag, recursive typed cause, optional
next-retry delay, and already-encoded details. `withDetails` applies a complete
`PayloadCodec.DataConverter` and preserves codec-stage errors; `toFailure` and
`Workflow.failApplication` retain validation errors rather than silently
falling back to a message-only failure.

Workflow registrations may select an ordered array of pure deterministic
interceptors. The chain transforms inbound starts, Signal delivery, Queries,
Update validation and handling, outbound machine actions, and terminal
commands. The same chain
runs during replay; a rejection becomes an attributed Query/Update failure or
fails Workflow Task processing before a rejected outbound action is emitted.
`ContextPropagation.Propagator.workflowInterceptor` turns a typed context into
that deterministic chain, automatically merging canonical Headers for server
and Local Activities, Child Workflows, external Signals, and both forms of
Continue-As-New. The configured preserve, overwrite, or reject collision policy
is applied identically during live execution and replay.

`Telemetry.Sink` receives one structured event envelope for Client RPC and
Worker execution operations, with typed operation scope, start/completion
phase, and terminal success or failure. Sink exceptions are isolated from SDK
results. Deterministic Workflow instrumentation stays in the pure interceptor
chain so replay never performs an external telemetry side effect.

`Logging.Logger` emits severity-filtered structured records with stable
namespace, task queue, worker, Workflow, Activity, Nexus, and Update metadata;
all sink exceptions are isolated. Client and Worker interceptor adapters cover
their complete operation capabilities, while runtime Activity and Nexus
contexts expose execution-scoped loggers. `Workflow.log` and its severity
helpers produce pure non-durable observations: records are carried separately
from commands and protocol messages and are not themselves persisted to
History. Each call is one deterministic, non-yielding scheduler observation
and consumes one step from the registration's per-turn budget.
Workflow replay records are suppressed by default. Set a registration's
`enableReplayLogging` only for an explicit diagnostic session; emitted replay
records remain tagged with `replaying := true` and deterministic Workflow time.

Standalone Client connections accept ordered, uniquely named plugins. Each
plugin immutably refines the acquired endpoint and Client options before any
transport allocation, sees every earlier refinement, and contributes ordered
RPC interceptors to the resulting Client. Invalid names, duplicate names, and
configuration rejection are owner-free; successful owners retain the ordered
plugin identities for diagnostics.

Worker plugins may also declare a version. Capability-gated periodic and final
Worker heartbeat snapshots publish every active plugin through Temporal's
canonical `PluginInfo` records in declaration order, so Worker visibility
matches the extensions owned by the runtime.

`Telemetry.Prometheus.Exporter` adapts the same sink into concurrency-safe,
bounded-cardinality Client/Worker operation counters and renders Prometheus
text exposition for an embedder's existing HTTP endpoint. It deliberately
owns no listener, thread, or network shutdown lifecycle.

The Activity Worker owns configurable bounded polling, concurrency
backpressure, user-driven heartbeat aggregation, cancellation settlement,
registration and dispatch, graceful shutdown, and reconnect supervision. The
same worker accepts canonical standalone Activity tasks, which intentionally
omit Workflow execution/type fields, and routes heartbeats and terminal
settlement by Activity resource ID without fabricating Workflow identity. The
preferred application constructor is `Runtime.ofConnectionWithOptions`.
Its single `WorkerOptions` value groups concurrency and poller bounds, sticky
execution, heartbeat and Local Activity timing, rate and slot controls,
deployment, plugins, external storage, and structured logging; startup applies
the existing cross-field validation. The original named-argument
`Runtime.ofConnection` remains available for source compatibility. The
public `Worker.Interceptor.intercept` decorator wraps Workflow Tasks, retained
sticky-session starts and advancements, direct Queries, Activities, and Nexus
start/cancellation handlers. Its
before-hooks can reject before application code runs; after-hooks use nested
reverse ordering and isolate observability failures. Runtime-owned polling,
cache publication/disposal, and task settlement remain outside user-code
interception. `Worker.Interceptor.interceptLocalActivities` applies the same
ordered chain to a Local Activity registry before constructing its
`BatchExecutor`; each physical handler attempt is reported as `localActivity`,
including retries, while codec conversion and execution ownership remain at
the registry boundary.
first explicit heartbeat is sent immediately, rapid successors coalesce to the
latest details, and a handler which never heartbeats receives no artificial
liveness. A `Temporal.Activity.Definition` gives Workflow callers and Worker
registration one shared Activity name plus input/output codecs.
`Registry.registerAsyncDefinition?` closes the asynchronous-completion loop:
the handler may transfer its exact opaque task token from `ActivityContext`
and return `willCompleteAsync`. The Worker then releases local capacity,
continues polling without fabricating a heartbeat, and sends no terminal
response; an `AsyncActivityHandle` must later settle that token through
Temporal.
`Workflow.Activity.startTyped` and `executeTyped` require a close-timeout
choice, inherit the Workflow's original normal Task Queue when none is
specified, encode the input through that definition, and expose completed,
failed, timed-out, and canceled results without collapsing their Failure
metadata. The `OrFail` variants propagate non-success results as Workflow
failures. Generated Activity IDs are decimal global operation sequences;
explicit IDs may be reused, as Temporal permits.
Server Activity cancellation uses SDK Core's generated policy type: the
language default is `TRY_CANCEL`, while `WAIT_CANCELLATION_COMPLETED` waits for
the recorded terminal Activity event and `ABANDON` sends no cancellation.

Combined Workflow/Activity Workers also reserve shared Activity capacity
before requesting same-queue eager execution. The per-Workflow-Task
`maxEagerActivityReservationsPerWorkflowTask` limit defaults to three and can
be set to zero to disable eager requests; unavailable capacity clears the
request without delaying Workflow Task completion. Returned tasks execute only
after their namespace, exact Workflow run, Workflow type, Activity ID, and
Activity type match the reservation, while unused reservations and unexpected
tokens are settled without leaking Worker ownership. Duplicate Activity IDs
remain valid but make that Workflow Task's matching eager requests ineligible.
Workflow Task polling
and execution support a configurable bounded set of task owners.  With multiple
slots, one slow Workflow Task does not monopolize the worker; all accepted tasks
are still joined before shutdown completes.
Worker admission can also be configured as one `SlotSupplier.Tuner` containing
independent Workflow, Activity, Local Activity, and Nexus suppliers. Fixed,
resource-backed, and custom suppliers share cancellable reservation,
nonblocking eager reservation, mark-used, and exactly-once release semantics;
the runtime rejects mixing a tuner with loose per-kind supplier overrides.
`resourceBasedTuner` applies one CPU/memory probe and the standard distinct
Workflow-class and Activity-class minimum, maximum, and ramp defaults.
Worker plugins provide process-lifecycle extensions around an otherwise ready
Worker. They start in declaration order; shutdown stops acquired instances
exactly once in reverse order. Invalid names fail before polling, and a partial
start failure closes the Worker before unwinding already-acquired plugins. Each
start receives the immutable SDK-owned Worker instance key, namespace, task
queue, and worker identity.
When the namespace advertises server-assisted Worker poll completion, graceful
close sends one canonical `ShutdownWorker` notification before joining
outstanding Workflow, Activity, and Nexus long polls and does not cancel their
client contexts. A rejected notification falls back to local poll cancellation;
servers without the capability retain the legacy local-cancellation path. The
notification includes the active Task Queue types and, when Worker heartbeats
are supported, the final `SHUTTING_DOWN` snapshot.

Nexus operations use `Temporal.Nexus.Definition` as the shared service,
operation, input, output, and payload-codec contract. Register one with
`Temporal.Worker.Nexus.Registry.registerDefinition?`; typed start handlers may
return a synchronous value, a validated asynchronous operation token, or an
application/cancellation Failure, and may install a typed cancellation
handler. Nexus carries one Payload rather than the general Payloads envelope,
so the adapter requires converters to produce exactly one result payload.
Malformed input is a non-retryable `bad_request`; local conversion and invalid
token failures are retryable handler errors. Raw canonical handlers remain
available through `register?` when protocol-level control is required.
The Client service surface uses the generated Temporal API messages for
namespace-scoped Nexus operation Start, Describe, Poll, List, Count, Cancel,
Terminate, and Delete, preserves caller cancellation on every RPC, and routes
all eight operations through the client interceptor chain.
`startStandaloneNexusOperation` pairs that transport with the shared typed
`Nexus.Definition`, enforces Nexus's one-Payload boundary, and retains an exact
immutable request after ambiguous Start outcomes. Confirmed Starts return an
exact-run handle for correlated Describe, typed terminal result polling,
idempotent cancellation and termination, and deletion. Visibility offers both
opaque-token pages and bounded collection.

Workflow Task completions are measured against the connection's exact outbound
message ceiling. When the namespace advertises completion pagination, oversized
replies are planned completely before transmission, sent as intermediate pages
carrying command output plus the required routing/version envelope followed by
one final page, and constrained by the namespace's cumulative buffered-Command
limit. Ordinary transport retries resend one frozen page; Temporal's canonical
typed buffer-loss response restarts the same frozen plan at page zero without
rerunning Workflow code or releasing eager Activity reservations. Capability
absence is fail-closed, and an unrepresentable reply settles its accepted
Workflow Task as a task-local failure before polling continues. Configure the
transport ceilings through
`Temporal.Worker.Connection.Access.maxSendMessageBytes` and
`maxReceiveMessageBytes`; both default to 4 MiB.

Deterministic execution also enforces explicit scheduler-step and local-turn
budgets. Exhaustion is reported as a structured cooperative Workflow Task stall,
not as a Workflow application failure. These budgets bound code which continues
to yield through the deterministic runtime; they are not wall-clock preemption
of arbitrary blocking Lean code.

Workers keep independent versioned poller-group routing state for normal
Workflow, sticky Workflow, and Activity polls. They seed it from namespace
capabilities, retain the highest version across connection generations, and
honor the deprecated unversioned response as a fallback. Routing updates are
applied atomically with long-poll ownership, and the configured poller count
fails closed if it cannot cover every advised group.
Explicit Workflow, Activity, and Nexus poller-scaling minima enable bounded
server-advised scaling from that minimum to the corresponding configured
maximum. When those settings are absent and the namespace advertises poller
autoscaling auto-enrollment, each enabled normal poll stream instead starts at
five pollers (clamped to its maximum), retains a minimum of one, and applies
canonical signed scaling decisions. Explicit settings always win; reserved
sticky Workflow pollers remain independently fixed. Empty long polls reclaim
one autoscaled poller down to its minimum when the namespace advertises native
poller autoscaling. On older servers this scale-down is enabled only after the
stream has observed a server scaling decision, preserving a proven path back
up.

Workers can also opt into modern Worker Deployment routing with
`Temporal.Worker.Runtime.WorkerDeploymentConfig`. Its canonical generated
`WorkerDeploymentOptions` are propagated unchanged on every applicable poll
and Workflow or Activity task settlement, including all completion pages.
Versioned workers may choose a default `PINNED` or `AUTO_UPGRADE` Workflow
behavior and override it per `Registered`, `StatefulRegistered`, or custom
frontend registration; omitting the default requires every Workflow type to
choose one. Unversioned mode keeps Workflow behavior unspecified. Invalid or
unknown combinations fail closed, while deprecated Build-ID capability,
version-stamp, and deployment fields remain unset.

The Worker's current full-history path validates and chunks complete histories,
constructs typed activations, runs a deterministic Lean Workflow scheduler, and
checks ordered command replay. Activation jobs are applied in the canonical
stable phases—initialization, patches, random-seed changes, Signals and Updates,
ordinary resolutions, then Local Activity resolutions—before runnable code is
driven; Queries are answered only from the settled snapshot. Existing accepted
Update routines retain admission priority, new Update routines run before
ordinary Workflow fibers, and main Workflow code cannot run ahead of its first
activation. Its opaque retained sessions can
advance the same typed state through validated incremental History, including
failed physical attempts and replay catch-up,
without rerunning a cached activation. The Worker can opt into canonical
sticky queue polling with a bounded, per-run LRU session cache. Candidate
sessions publish only after Temporal accepts the corresponding completion;
cache misses fetch History from event 1 and settle the original task token,
evictions reset server routing, direct legacy Queries use immutable cached
snapshots, and shutdown drains and resets retained runs. Shutdown-aware cache
acquisition wakes same-run contenders without transferring session ownership;
their already-accepted task tokens are settled as failures without starting
user code, while active owners finish before cache disposal. Its
explicit state machines cover Activities, Timers, Child Workflows, external
operations, markers, and terminal lifecycles; its canonical protocol boundary
covers retained Workflow Update admission, rejection, acceptance, and
completion across Workflow Tasks.  The public Workflow layer provides
deterministic time, run-seeded `UInt64` randomness and UUIDv4 generation,
suspension, duration-based durable sleep with SDK-owned replay-stable Timer
identities and pre-allocation duration validation, typed operation handles,
Signals, Queries, synchronous and
asynchronous Updates, and typed application state whose atomic transitions are
scheduled and replayed with Workflow fibers. Workflow reset histories replace
the random stream from the canonical new-run seed before later jobs resume.
Typed-state condition waits park without spinning or forcing a Workflow Task,
recheck after same-turn atomic mutations, and re-arm across activation and
replay boundaries. Bounded waits race that predicate against one durable Timer,
distinguish timeout from cancellation, and deterministically retire whichever
waiter loses.
Typed child fibers can be spawned and joined individually or raced in pairs.
`Fiber.joinFirst` selects the first completed child, uses left-argument order
when both are already complete, preserves failures as typed exit values, and
leaves the unselected handle independently joinable.
`Fiber.isFinished` probes readiness without consuming either a successful or
failed result and remains true after the handle is joined.
`Fiber.joinAny` extends stable first-completion selection to ordered
homogeneous handle lists, reports the winning index, and leaves every loser
joinable.
Typed deterministic `Promise` values separate reusable `Future` readers from
an exactly-once `Resolver`; settlement wakes every parked reader and remains
available to later readiness checks and awaits. `Promise.awaitFirst` selects
between heterogeneous futures, uses left-argument order for ready ties, and
leaves the unselected future reusable. `Promise.awaitAny` extends the same
contract to an ordered homogeneous list and reports the winning index.
Scheduler-owned `Mutex` values provide Workflow-safe mutual exclusion without
host threads or locks. Acquisitions queue FIFO, `tryLock` never parks, misuse
fails deterministic task processing, `isLocked` observes current ownership,
and a terminating owner hands the mutex
to its oldest waiter so failed child fibers cannot orphan it.
Weighted `Semaphore` values provide deterministic bounded concurrency. Permit
requests are positive and capacity-bounded, queued requests cannot be bypassed
by later smaller requests, `tryAcquire` never parks, releases are owner-checked,
and fiber termination reclaims every permit owned by that fiber.
Scheduler-owned `WaitGroup` values coordinate dynamically sized fan-out and
fan-in. Any number of fibers can wait for zero, completed groups can be reused,
and `WaitGroup.spawn` registers and settles a child even when it fails. Zero
deltas, counter underflow, or manually double-settling a managed child fail
deterministic task processing.
Codec-backed `Channel` values carry typed streams between Workflow fibers.
Capacity zero uses synchronous rendezvous; positive capacities provide bounded
FIFO buffering and sender backpressure. `trySend` and `tryReceive` expose the
same ordering without parking, while `length` counts buffered values plus
blocked sends. Malformed values fail task processing.
`Channel.receiveFirst` waits on two heterogeneous channels, removes the losing
registration when one becomes readable, and uses left argument order when both
are already ready without consuming the loser.
`Channel.receiveAny` applies the same stable rule to an ordered homogeneous
list, reports the winning index, and consumes only the selected channel.
Closing a channel preserves and drains buffered values, wakes parked receivers
with an explicit closed result, and resumes blocked senders with a joinable
application failure. Close-aware `poll`, `receiveOrClosed`, and `trySendStatus`
distinguish temporary backpressure from terminal closure.
`Channel.receiveFor` races an empty open channel against one durable Timer,
returns distinct value, closed, timeout, and cancellation outcomes, and
deterministically cancels and consumes the losing Timer when delivery wins.
`Selector.select` composes typed Promise, channel receive, channel send, and
default branches in one ordered deterministic choice. Registration is atomic;
the first ready case wins by declaration order and every cross-resource loser
is retired before its branch runs.
Queries and Update validators receive read-only snapshots; accepted Update
handlers and ordinary Workflow code can change the live state through
deterministic instructions.
`Workflow.allHandlersFinished` exposes the settled snapshot of retained
asynchronous handlers, while `Workflow.waitAllHandlersFinished` parks the root
until those accepted handler lineages finish across later Workflow Tasks. This
lets a Workflow deliberately drain concurrent Update work before returning.
Async Update handlers default to `HandlerUnfinishedPolicy.warnAndAbandon`: if
the root exits first, the worker emits a non-durable warning naming the Update
ID and abandons the handler. Set the handler's `unfinishedPolicy` to `.abandon`
when that interruption is intentional and should be silent.
`AsyncSignalHandler` and `StatefulAsyncSignalHandler` provide the same retained
concurrency model for registered Signal handling. Typed adapters decode through
the Signal definition's complete Data Converter and can retain sender, Header,
and external-execution metadata. Signal and Update handlers share delivery
ordering, structured child ownership, handler draining, and unfinished-policy
reporting; buffered `Workflow.waitSignalTyped` remains available independently.
Retained asynchronous Update handlers can read their validated canonical ID
and name through `Workflow.currentUpdateInfo`; this fiber-local context follows child
fibers, remains stable on replay, and is absent from ordinary Workflow code.
The synchronous, stateful, retained, and validator adapter families also offer
`typedWithInfo` forms carrying the same ID and name for phases that run outside
a Workflow fiber.

Persisted `WorkflowTaskCompleted` SDK metadata is preflighted before any
Workflow frontend runs or opaque handler is dispatched. Full-history,
paginated Worker, sticky-session, direct-Query, production closed-history, and
scripted replay paths accept Core flags 1 (ID/type determinism checks) and 2
(patch visibility upserts) with cumulative set semantics, including duplicate
or out-of-order occurrences. Unsupported Core flags and every language flag fail
closed as unsupported Workflow Task features while retaining the completion
Event ID and offending flag in the typed error.
The SDK name and version are recorded on the first successful Workflow Task
completion and thereafter only when the corresponding value changes. This
decision is reconstructed from full History or retained with the sticky
session and remains fixed across completion pagination and retries.

`Workflow.context` exposes the current namespace, execution and Workflow type,
normal Task Queue, immutable original/first/continued run-chain identities and
Workflow retry attempt, History frontier and size, and canonical
Continue-As-New advisories. These replay-stable values refresh across sticky
tasks, full replay, direct Query snapshots, and Local Activity heartbeat
continuations. Its `isReplaying` field is diagnostic only and must not control
durable Workflow decisions.
`Workflow.continueAsNewTyped` takes the next `Workflow.Definition`, encodes its
fresh input with that definition's codec, and accepts typed Task Queue, timeout,
backoff, Header, Memo, Search Attribute, RetryPolicy, and initial-versioning
overrides, including SDK Core-compatible build-routing intent. Omitted Memo and
RetryPolicy values inherit this run's canonical start properties; omitted
Search Attributes inherit the current set after
deterministic upserts. The raw `Workflow.continueAsNew` command API remains an
exact advanced escape hatch without implicit defaulting.
A shared `Workflow.Definition` supplies one authoritative Workflow type name and
input/result codecs to Client starts, Worker registration, and typed Child
invocation. Codec-backed `Registered` and `StatefulRegistered` Workflow
registrations may additionally select `workflowWithStart?` to receive the
canonical replayed `WorkflowStart`, including its persisted Header. The
`ContextPropagation.Propagator` API converts typed application context to and
from those canonical Header payload fields, validates field identities, and
requires an explicit preserve/overwrite choice when propagated fields collide
with caller-supplied values; rejection is the default.
completion follows Temporal's singular result contract: zero encoded payloads
become an absent result, one is preserved, and more than one fails the Workflow
Task before emitting a completion command.
Root Workflow cancellation is retained as a level-triggered request: every
registered or later waiter observes the same reason, and inherited Activities,
Local Activities, Timers, Child Workflows, and not-yet-sent external Signals are
canceled in global operation order. These operations accept an explicit
`CancellationScope.detached` when they must remain live; user-created external
cancellation requests are never retracted by root cancellation. Sticky session
advancement and full replay produce byte-identical cancellation commands.
`CancellationScope.create` allocates a replay-stable local scope independently
of the global operation sequence. Canceling it fans out in operation order,
preserves the first reason across repeated cancellation, and immediately binds
later operations in that scope to the same cancellation. Local scopes inherit
root cancellation by default; explicitly detached local scopes remain isolated,
and canceling either variant leaves sibling scopes untouched.
Child Workflow cancellation uses the generated SDK Core policy type.
`WAIT_CANCELLATION_COMPLETED` is the explicit language default and waits for
the actual Child terminal event; `WAIT_CANCELLATION_REQUESTED` resolves when
the server records that the child-only cancellation request was received;
`TRY_CANCEL` sends that request and resolves immediately; and `ABANDON`
resolves immediately without sending it. Child start and terminal outcomes use
the generated SDK Core resolution messages directly. A paired first-outcome
wait preserves Core's immediate-cancellation race, in which a terminal result
can arrive without a user-visible start resolution; only a successful start
creates the capability required to wait for the later result. Child-owned
external cancellation acknowledgments remain internal and never appear as a
second user-visible external-cancellation operation.
`Child.startPreservingControl` preserves the deprecated wire `control` value
exactly, including the empty value recorded by current Go SDK histories, while
ordinary Child starts retain Lean's generated identity for backward replay.
The layer also provides generic marker/Search Attribute/Memo commands,
replay-safe Side Effects, keyed Mutable Side Effects, and durable
`patched`/`deprecatePatch` code-evolution decisions. Mutable Side Effects
record the first value and later changes, reuse equal values without growing
History, and retain exact `id`/`data`/`skipCount` replay state across sticky and
full-history execution. Marker handling preserves current and legacy Temporal
compatibility where applicable. A live
Workflow Task handler adapter, production closed-history replay, and a
lower-level scripted command-matching replayer are available. Offline replay
accepts an explicitly bounded canonical protobuf encoding of
`temporal.api.history.v1.History`; Temporal JSON exports are not decoded.
The replay conformance test consumes eight lossless hexadecimal representations
of canonical persisted Timer, Activity, Child Workflow, external Signal, and
external cancellation and Continue-As-New History. They come
from Temporal's
official SDK Core repository at an exact upstream commit, a provenance-labelled
same-build capture produced by this SDK at commit `df3508b`, and live Go SDK
1.47.0 Timer, Activity, Child, external Signal, external cancellation, and
Continue-As-New captures produced at commit `a8750ab4`. All seven live
histories came from Temporal server 1.31.1 with PostgreSQL persistence and
visibility. The test checks every SHA-256 digest,
replays all eight through the production engine, verifies that
changed Workflow code reports nondeterminism, and confirms the SDK identity
persisted by each live producer. This corpus does not yet establish backward
compatibility with a released Lean SDK version, broad command-family or
cross-version coverage, or compatibility across server versions.

Run the persisted-history check directly with:

```console
bazel test //lean/Temporal/Test:saved_history_replay_test
```

Workflow workers require a Temporal server that advertises Workflow Task SDK
metadata support through `GetSystemInfo`. Worker startup checks that capability
before polling because replay-safe patching and Search Attribute upserts use
Core feature flag 2. Activity-only workers do not require this capability.

Sticky execution is enabled with `Runtime.StickyConfig` through the `sticky`
argument of `Runtime.ofConnection` or `Runtime.createForTest`. Give each Worker
process a distinct safe sticky task-queue name, set a positive cache capacity
and schedule-to-start timeout, and reserve at least one poller for both the
normal and sticky queues (`0 < pollerCount < maxConcurrentWorkflowTasks`).
Sticky mode requires registry-backed typed Workflow Engine handlers; opaque
handlers retain the non-sticky full-replay path and are rejected by sticky
startup validation. A registry configured with Local Activities currently
requires sticky mode so long-running work can retain its exact owner across
heartbeat Workflow Tasks. Its `maxCachedWorkflows` must be at least
`maxConcurrentWorkflowTasks`, preventing cache saturation from falling back to
synchronous full replay.

The same `Temporal.Activity.Definition` used by server Activities is also the
typed Local Activity contract. Workflow code calls
`Workflow.LocalActivity.startTyped`, `executeOnceTyped`, or `executeTyped`;
Workers install that definition with
`Temporal.Worker.LocalActivity.Registry.registerDefinition` and attach its
`BatchExecutor` to the Workflow Engine registry. One-attempt waits preserve a
validated durable-backoff result, while `executeTyped` runs the ordinary Timer
and later attempt sequence to a completed, failed, or canceled typed result.
The one-attempt result is inspect-only; `executeTyped` is the API that retains
the frozen typed request across retries. Typed options reject malformed timeout
and RetryPolicy fields before scheduler allocation, while the raw Worker
boundary retains its Core-compatible field normalization.
Core Local Activity success contains exactly one Payload, so a registered
output codec must encode exactly one; input codecs may encode any number.
`maxConcurrentLocalActivities` on
`Runtime.ofConnection` bounds physical Local Activity attempts across every
normal and sticky Workflow poller (default 100). Waiting for that Worker-wide
permit counts toward Schedule-to-Start; local retry backoff releases the permit
before a later attempt reacquires it. Retained Workflow sessions keep one
run-local streaming owner across physical Workflow Tasks: each Local Activity
sequence is accepted once, completions resume the Engine individually in
publication order, and exact execution tasks remain owned until their
completion is consumed or the retained session is disposed. Every task is
joined before its handle is released. When unresolved work approaches four-fifths
of the Workflow Task timeout, the retained adapter can publish a command-bearing
checkpoint that requests an immediate replacement Workflow Task; the session
checkpoint is installed only after Temporal accepts that completion.

Workflow code can cancel a Local Activity handle before Worker handoff under
all three Core cancellation policies; this records the canonical cancellation
marker without registry lookup, admission, or body execution, and replay
consumes that marker without redispatch. After Worker handoff,
the typed API defaults to `WAIT_CANCELLATION_COMPLETED`, as recommended by SDK
Core. The raw compatibility API retains its prior `TRY_CANCEL` default.
`TRY_CANCEL` signals the exact execution and resolves the Workflow handle
immediately;
`WAIT_CANCELLATION_COMPLETED` signals the exact execution and waits for its
actual physical terminal result (completion, failure, confirmed cancellation,
or timeout), while `ABANDON` resolves immediately without signaling the body.
Late TRY/ABANDON results remain under exact Worker custody but cannot produce a
second marker or resolution.

A typed Local Activity handle and `cancelTyped` address one attempt group. A
durable backoff starts an ordinary Timer and then a new operation sequence;
`executeTyped` composes that logical chain, whose cancellation follows its
inherited or detached root scope. WAIT cancellation is cooperative and can
remain blocked if an arbitrary `IO` handler never observes its cancellation
token. Local Activity markers persist and replay the stable sequence, ID, type,
and result, but do not compare inputs, headers, timeouts, retry settings, or
cancellation policy. Changing those fields can therefore go undetected;
changing the output codec can make a persisted success undecodable. Patch
incompatible Workflow-code changes before histories cross that call site.

Set `maxConcurrentActivityPollers` on `Runtime.ofConnection` to own more than
one Activity long poll. It must be positive and no greater than
`maxConcurrentActivities`; enough pollers must be configured to cover every
server-advised poller group.

Workflow patches require a staged rollout: first deploy the guarded branch
with `patched`; after every relevant execution has advanced through that call,
deploy `deprecatePatch`; only after histories have advanced through the
deprecation may the call be removed. Patch IDs are durable history identities:
choose them uniquely and never reuse an ID for another code change.

For typed application state, define a `StatefulRegistered Input State Result`.
Its `workflow` callback returns the input-derived initial state beside a
`StatefulWorkflow State Result`. Workflow code reads or atomically changes the
live value through `WorkflowState.get`, `set`, `modify`, and `modifyGet`;
state-aware Query callbacks receive the settled typed snapshot, while Update
callbacks receive the stable activation-admission snapshot before runnable
routines are driven.
Install the definition with `WorkflowEngine.Registry.registerStateful?`.
Ordinary `Registered` definitions remain the stateless `Unit` specialization.

## Standalone Client connections

Use `Temporal.Client.Connection.create` when a process needs the high-level
Client without running a Worker. Its `AccessProvider` is consulted once per
acquisition for the endpoint, namespace, default Task Queue, Client identity,
deadline, credentials, and message ceilings. Rotating credentials belong in a
`Grpc.CallCredentials.ofProvider` value supplied through
`Access.credentials`; that provider is consulted for calls, while connection
identity remains pinned.

The returned owner exposes `owner.client` for Workflow operations and owns the
one reconnecting channel underneath it. Call `owner.close` to join every
admitted call and transport generation. `closeWithin` and `closeBounded` are
bounded observations only: `stillClosing` and `needsDriver` leave exact custody
with the same owner, so the process must keep it and eventually call `close`.
If the namespace probe fails and compensating close cannot settle,
`Connection.Error.initializationCleanup` similarly returns the exact
`InitializationCleanupOwner`; do not begin a replacement acquisition until
that capability has closed.

## Error taxonomy

Each layer surfaces its own error type, named for where it sits in acquisition
or execution. Standalone high-level Client acquisition returns
`Temporal.Client.Connection.Error`; its `failedAcquisitionOwnership` method
distinguishes owner-free failures from retained cleanup custody. Acquiring a
Worker connection returns `Temporal.Worker.Connection.Error`
(provider/validation/initialization failures); closing it settles a
`Temporal.Worker.Connection.ConnectionCloseError`, which wraps the
lower-level `Grpc.CloseError` of whichever shared channel
failed (the generic channel owner beneath the transport has its own
`Grpc.ChannelOwner.OwnerCloseError`).  Individual RPCs fail
with `Grpc.CallError` — note the two distinct constructors
`actionFailed` (a leased channel action threw) and `callActionFailed` (a
call-level action failed after cleanup, mapped from
`Grpc.UnaryCall.Error.actionFailed`) — which the worker client
wraps as `Temporal.WorkerClient.Error`.  The running worker reports
`Temporal.Worker.Runtime.Error` (phase plus optional client error), activity
payload decoding reports `Temporal.Payloads.Error`, activity bodies fail
with `Temporal.Payloads.ActivityError`, and the heartbeat supervisor reports
`Temporal.Worker.Liveness.Error`.  Recursive Temporal failure conversion and
its resource/provenance checks report `Temporal.Failure.Error`; individual
Workflow history, replay, command, activation, query, and operation-machine
boundaries retain their own typed error channels.

## Support and license

The initial release line has a deliberately narrow experimental support
boundary; see [SUPPORT.md](SUPPORT.md) and [SECURITY.md](SECURITY.md). The
project is licensed under the [Apache License 2.0](LICENSE).
