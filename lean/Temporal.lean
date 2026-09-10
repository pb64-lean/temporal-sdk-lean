module

public import Temporal.Json
public import Temporal.Logging
public import Temporal.Logging.Interceptors
public import Temporal.Memo
public import Temporal.Nexus
public import Temporal.Activity
public import Temporal.ContextPropagation
public import Temporal.ExternalStorage
public import Temporal.Failure
public import Temporal.Identifiers
public import Temporal.Proto.Wire
public import Temporal.Proto.WorkerWire
public import Temporal.Payloads
public import Temporal.Payloads.Default
public import Temporal.PayloadCodec
public import Temporal.ProtoPayloadVisitor
public import Temporal.SearchAttributes
public import Temporal.Telemetry
public import Temporal.Telemetry.Prometheus
public import Temporal.Client.WorkflowClient
public import Temporal.Client.AsyncActivityHandle
public import Temporal.Client.WorkflowHandle
public import Temporal.Client.ExactStart
public import Temporal.Client.Interceptor
public import Temporal.Client.Client
public import Temporal.Client.Connection
public import Temporal.Worker.Client
public import Temporal.Worker.Capabilities
public import Temporal.Worker.Liveness
public import Temporal.Worker.Nexus
public import Temporal.Worker.Interceptor
public import Temporal.Worker.Connection
public import Temporal.Worker.LocalActivity
public import Temporal.Worker.PollerGroups
public import Temporal.Worker.Runtime
public import Temporal.Worker.SlotSupplier
public import Temporal.Worker.WorkflowCache
public import Temporal.Worker.WorkflowEngine
public import Temporal.Worker.WorkflowTaskCompletion
public import Temporal.Worker.WorkerCommands
public import Temporal.Worker.WorkerCommandPoller
public import Temporal.Workflow.Activation
public import Temporal.Workflow.ActivationBuilder
public import Temporal.Workflow.API
public import Temporal.Workflow.Action
public import Temporal.Workflow.CancellationScope
public import Temporal.Workflow.Command
public import Temporal.Workflow.Deterministic
public import Temporal.Workflow.Definition
public import Temporal.Workflow.Engine
public import Temporal.Workflow.EventJobs
public import Temporal.Workflow.History
public import Temporal.Workflow.LocalActivity
public import Temporal.Workflow.Machine.Activity
public import Temporal.Workflow.Machine.Child
public import Temporal.Workflow.Machine.External
public import Temporal.Workflow.Machine.Nexus
public import Temporal.Workflow.Machine.Store
public import Temporal.Workflow.Machine.Terminal
public import Temporal.Workflow.Machine.Timer
public import Temporal.Workflow.MutableSideEffect
public import Temporal.Workflow.Patch
public import Temporal.Workflow.ProtoReplay
public import Temporal.Workflow.QueryBoundary
public import Temporal.Workflow.Replay
public import Temporal.Workflow.Replayer
public import Temporal.Workflow.Scheduler
public import Temporal.Workflow.SdkMetadata
public import Temporal.Workflow.SemanticHistory
public import Temporal.Workflow.SideEffect
public import Temporal.Workflow.TaskChunk
public import Temporal.Workflow.TaskFailure
public import Temporal.Workflow.UpdateBoundary

/-!
# Temporal

Root module for the Temporal SDK for Lean.  Service transport builds on the
`Grpc` managed-channel runtime — endpoint refinement, bounded cancellation,
DNS resolution and trust-anchor loading, and the invariant-checked shared
channel with typed unary calls — whose types the SDK surface exposes
directly.  On top of that sit strict JSON parsing, generated canonical
Temporal WorkflowService bindings, Worker runtime, and the language-neutral
full-history and retained-session Workflow replay foundation. The Worker supports bounded sticky execution with
incremental replay and full-history cache-miss recovery, plus capacity-reserved
same-queue eager Activity execution with exact response correlation and
capability-gated, exact-size Workflow Task completion pagination.
Eager Workflow Start is gated by an explicit Client-to-Worker task-token
handoff which joins ordinary supervised Workflow settlement before publishing
the exact-run handle.
Persisted Workflow Task SDK metadata is validated before Workflow code runs;
the replay engine accumulates the Core behaviors it implements and fails closed
when History requires an unsupported Core or language behavior.
The high-level Client owns atomic Signal-With-Start and Update-With-Start
operations without decomposing them into weaker RPC sequences; successful
compound updates return same-run Workflow and Update capabilities, while
ambiguous outcomes retain the exact canonical request as reconciliation
evidence.
Deterministic Workflow concurrency includes typed child fibers and pairwise
first-completion selection with stable tie breaking and independently joinable
losers.
Fiber readiness inspection is non-consuming and remains stable after joining.
Typed Workflow promises expose reusable futures and exactly-once resolvers,
waking every reader while retaining successful or failed settlement.
Scheduler-owned Workflow mutexes provide FIFO acquisition, nonblocking probes,
replay-stable ownership inspection, owner validation, and failure-safe handoff
without host synchronization.
Weighted Workflow semaphores provide FIFO non-barging admission, nonblocking
probes, owner-checked release, and failure-safe permit reclamation.
Deterministic Workflow wait groups coordinate dynamically sized fiber work,
wake every zero-count waiter, automatically settle managed child fibers on
success or failure, and reject invalid counter transitions.
Typed Workflow channels provide FIFO rendezvous or bounded buffering with
deterministic backpressure, queue-depth inspection, and nonblocking
send/receive probes.
Pairwise typed channel selection provides stable ready-order ties and removes
the losing receive registration without consuming its channel.
Channel closure drains buffered values and exposes explicit closed status while
waking blocked receivers and converting blocked sends into joinable failures.
Timed channel receive races delivery against a durable Timer and retires both
the losing scheduler waiter and its protocol operation deterministically.
Workflow roots can inspect and await settlement of retained asynchronous
handler lineages before selecting a terminal result.
It also exposes exact-run and opaque-task-token asynchronous Activity handles
for out-of-band typed heartbeats and terminal completion, failure, or
cancellation reporting.
Namespace-scoped standalone Activities use the same typed Activity definition,
return exact-run lifecycle/result handles, preserve uncertain Start requests,
and execute through the ordinary Activity Worker without fabricated Workflow
identity.
Their exact-run handles also expose pause, unpause, reset, and typed mutable
execution-option updates with original-option restoration.
Registered Activity handlers can transfer their opaque task token to such a
handle without automatic Worker settlement.
The generated Client transport exposes the complete namespace-scoped Nexus
operation execution lifecycle through the interceptor-capable service surface.
Typed Nexus Starts enforce the protocol's one-Payload boundary, retain
ambiguous requests, and return exact-run result/lifecycle handles; Client
visibility supports opaque pages and bounded collection.
Workflow visibility also exposes Temporal's distinct archived-execution List
operation with direct pages and bounded opaque-token collection.
Batch Operations provide every canonical Workflow and Activity bulk-operation
variant, exclusive typed target selection, durable Describe/Stop job handles,
and bounded opaque-token listing through the Client interceptor surface.
Workflow Rules use generated specifications for idempotent Create, durable
Describe/Trigger/Delete handles, inline evaluation, force-scan Batch custody,
and bounded opaque-token listing.
Worker observability publishes explicit generated heartbeat snapshots and
provides exact-instance Describe, query-based Count, and bounded opaque-token
listing with optional system-Worker inclusion through the intercepted Client
service surface.
Namespace administration exposes generated Register, name/ID Describe,
Update, legacy Deprecate, and bounded opaque-token List operations without
copying configuration, replication, archival, or filter schemas.
Cluster discovery exposes generated cluster/storage metadata, system
capabilities, and the Search Attribute type catalog through cancellable,
intercepted reads.
Task Queue management exposes generated Describe diagnostics, partition
ownership, and queue/fairness rate-limit configuration updates with Client
namespace and identity ownership.
Remote Worker configuration provides exact-instance Fetch and FieldMask Update
over generated WorkerConfig records, with validated fixed/autoscaling poller
bounds and Client-owned namespace and identity.
The Client also manages modern Worker Deployments and versions with canonical
conflict-token routing and bounded opaque-token pagination.
It also manages fenced deployment ownership, generated version metadata, and
validated/idempotent server-scaled compute configuration.
Workflow handles additionally provide idempotent pause and unpause control with
exact-run or explicitly current-chain routing.
They can update mutable running-execution options through typed canonical field
selection while preserving generated option and response records.
Typed Search Attribute keys cover every indexed value family, canonical
metadata-checked reads, initial values, and deterministic set/unset upserts.
Typed Memo keys provide one-Payload values and deterministic set/delete
upserts; Continue-As-New inherits the merged current Memo state.
Mutable Side Effects retain keyed dynamic values, record only changes, and
replay skipped calls without invoking live capture or equality code.
Duration-based Workflow Timers use SDK-owned replay-stable identities and
validate positive canonical timeouts before allocating durable operations.
Typed-state condition waits park without spinning, wake after same-turn atomic
mutations, and re-arm across activation and replay boundaries. Bounded waits
race one durable Timer and retire the losing waiter without double resumption.
Typed Signal contracts span Client calls, inbound waits, external Workflow
commands, and exact-run signaling of successfully started Child Workflows.
Typed Child handles can await start and Signal in one operation without
allocating external work after start failure or cancellation.
External Workflow cancellation exposes validated execution, namespace,
child-only, and reason options above the generated command escape hatch.
They can long-poll configured time-skipping fast-forward outcomes against the
exact result run with caller cancellation and strict response correlation.
Exact-run History can be paged or boundedly collected in forward or
newest-to-oldest canonical order with caller-owned cancellation.
It also provides durable Schedule handles with optimistic conflict-token
updates, typed Workflow actions, control patches, matching-time calculation,
deletion, counting, and bounded canonical visibility listing.
Modern Worker Deployment options propagate across polls and task settlements,
with worker defaults and per-Workflow pinned or auto-upgrade behavior.
Server Activities share one typed name/input/output contract between Workflow
invocation and Worker registration, with canonical result-failure envelopes.
The Local Activity foundation provides Core-compatible durable markers, shared
typed invocation and registration, bounded local retry execution, and retained
streaming ownership across forced heartbeat Workflow Tasks, including durable
pre-handoff and policy-correct retained in-flight cancellation.
The Workflow boundary includes canonical protocol-message Update delivery and
synchronous acceptance, rejection, and completion handling, plus durable
patch/deprecation decisions for replay-compatible Workflow code evolution.
Workflow context retains canonical run-chain identity and retry-attempt data
from event 1 across replay and retained execution.
Workflow-originated Nexus operations support asynchronous and synchronous
completion, generated Core cancellation policies, and sticky/full replay.
-/
