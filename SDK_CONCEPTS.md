# Temporal SDK Architecture Without Temporal Core

## Scope

This document describes the architecture and implementation milestones for a
Temporal language SDK that does not use Temporal SDK Core. In this design, the
SDK is **an independent Temporal Worker implementation plus a language SDK**,
not merely a language binding around generated Temporal APIs.

Tier names and references to production paths classify architectural scope and
distinguish real transport/runtime code from test seams. They do not assert
that an implementation has reached production readiness.

“Temporal SDK Core” (or “Core” below) refers to the shared Rust implementation
used by several Temporal language SDKs. Excluding Core means that this SDK must
implement the Worker protocol, Workflow replay, deterministic execution, and
the other engine responsibilities described here.

The architectural boundary becomes approximately:

```text
Temporal Service
      │
      │ gRPC / protobuf
      ▼
┌─────────────────────────────────────────────┐
│ Independent SDK                             │
│                                             │
│  Service client / transport                 │
│  Worker polling and lifecycle               │
│  History acquisition and normalization      │
│  Workflow command/event state machines      │
│  Replay engine                              │
│  Sticky execution + workflow cache          │
│  Deterministic language runtime             │
│  Activity runtime                           │
│  Payload / Failure conversion               │
│  Workflow / Activity APIs                   │
│  Testing / replay / telemetry               │
└─────────────────────────────────────────────┘
```

These are essentially the responsibilities that Core normally assumes: gRPC communication, polling, task processing, maintenance of internal Workflow state, and translation between server histories and language-level execution. ([Core architecture])

## 1. The service protocol layer becomes part of the SDK

Generated stubs remain useful, but the SDK needs a Worker-oriented layer above them that understands Temporal's protocols rather than exposing RPCs individually.

A Workflow Worker must poll `PollWorkflowTaskQueue`, acquire complete Workflow history when necessary, process the task, and issue either `RespondWorkflowTaskCompleted` or `RespondWorkflowTaskFailed`. An Activity Worker analogously needs polling, completion, failure, cancellation and heartbeat handling. Workflow histories can be paginated; a `PollWorkflowTaskQueueResponse` can contain only the first part and require subsequent `GetWorkflowExecutionHistory` calls using its continuation token. ([Workflow service API])

This layer should own connection management, retry/backoff for appropriate RPC failures, long-poll management, worker identity, authentication/TLS, metadata, shutdown and cancellation of outstanding polls, task-queue configuration, and concurrency limits. It also needs explicit compatibility/capability handling rather than blindly populating every field present in the current protobuf schema. Current Workflow Task completions, for example, carry SDK capabilities, deployment information, protocol messages, worker-instance information and optional paginated completion metadata. ([Workflow service API])

An important design principle is therefore:

> **The generated API version is not the SDK's supported-feature version.**

The SDK must know exactly which server/SDK protocol features its engine actually implements and advertise only those.

## 2. Workflow-history processing

The fundamental input to the Workflow engine is not “run this Workflow function.” It is a sequence of History Events plus ancillary protocol messages associated with a Workflow Task.

The history processor follows this data flow:

```text
Workflow history
    ↓
identify logical Workflow Task boundaries
    ↓
apply events to operation/state machines
    ↓
derive resumptions/events for Workflow code
    ↓
run deterministic Workflow code
    ↓
collect commands
    ↓
match commands against replayed history
       or send commands to the server
```

Workflow Task boundaries deserve their own abstraction. Histories contain scheduled/started/completed Workflow Task events interleaved with the events caused by previous Commands and external events. There are also legitimate empty Workflow Tasks; furthermore, Updates can arrive as protocol messages associated with a Workflow Task rather than as ordinary new History Events. Temporal Core's architecture documentation calls this “logical Workflow Task” chunking and treats it as a source of substantial engine complexity. ([Workflow Task chunking])

The processor must therefore track at least the distinction between **replay events already persisted in history** and **new events for the current Workflow Task**. That distinction controls whether a Workflow API operation verifies an existing command/event relationship or emits a new Command to the server.

## 3. Command/event state machines are a fundamental requirement

This should be an explicit subsystem rather than logic embedded directly in each language API.

For every supported Temporal operation, the engine should have a state machine that understands its possible lifecycle and races. Examples include:

```text
Activity
schedule
  → scheduled
  → started
  → completed | failed | timed out | canceled

Timer
start
  → started
  → fired | canceled

Child Workflow
start initiated
  → start failed | child started
  → completed | failed | timed out | canceled | terminated

External signal
signal command
  → initiated
  → signaled | failed

External cancellation
request command
  → initiated
  → requested | failed
```

The current protocol command set includes scheduling/canceling Activities, starting/canceling Timers, terminal Workflow Commands, external Workflow cancellation, markers, Continue-As-New, Child Workflows, external Signals, Search Attribute upserts, protocol messages, Workflow-property modification, and Nexus operations. ([Command types]) Corresponding Event History families describe Workflow Tasks, Activities, Timers, cancellation, children, external interactions and other state transitions. ([Event types])

For each supported feature, the SDK needs its complete state machine—not merely the happy path. This includes such cases as cancellation before an Activity starts, Activity completion racing cancellation, child start failure, Workflow Task failures, duplicated replay after Worker failure, and the distinction between initiated and terminal events.

This is one of the places where an independent implementation should probably borrow the *architecture* of Core/Java/Go even if it does not borrow code: **small explicit machines whose transitions are testable independently of user Workflow code**.

## 4. Replay and nondeterminism detection

For an uncached Workflow Task, the engine must be able to instantiate Workflow code from its beginning and replay the Event History to reconstruct exactly the state that existed after the previous Workflow Task.

During replay, Workflow code will attempt operations such as:

```text
sleep(10s)
execute_activity("charge-card", ...)
start_child(...)
```

Those operations must not actually perform new work. They must be matched to the corresponding already-recorded Commands/events. Once history has been consumed, newly requested operations become new Commands.

Thus replay needs a central invariant along the lines of:

```text
Given the same Workflow history,
Workflow code must produce a command sequence
compatible with the command sequence that created that history.
```

A mismatch—e.g. history says “Timer started” but the newly replayed code attempts to schedule an Activity at that point—is nondeterminism and should result in the appropriate Workflow Task failure behavior rather than silently continuing. Temporal's event definitions themselves identify nondeterminism as a common cause of `WORKFLOW_TASK_FAILED`. ([Event types])

This also means that Workflow Task processing failures and Workflow application failures must be modeled separately. A Workflow intentionally failing is represented by `FAIL_WORKFLOW_EXECUTION`; an SDK unable to correctly process a Workflow Task is a different protocol outcome. Conflating those produces incorrect histories and retry semantics.

## 5. Deterministic language runtime

The history engine alone is insufficient. Ordinary language control flow must obey Temporal's deterministic execution model.

The language runtime must provide deterministic equivalents or constraints for:

**Workflow time.** Calls such as `now()` must derive from Workflow time rather than the host wall clock.

**Waiting and timers.** A Workflow sleep needs to suspend Workflow execution, emit or match a Timer Command, and resume when the Timer event occurs. Typed-state condition waits park as scheduler waiters rather than polling: state transitions recheck them in the same deterministic turn, while activation boundaries re-arm unresolved predicates without emitting commands or forcing Workflow Tasks. A bounded condition wait races the predicate against one durable Timer, reports timeout and cancellation separately, cancels and consumes a losing Timer, and removes a losing predicate before it can resume twice.

**Futures/promises/tasks.** Activity and Child Workflow calls need language-native awaitable values whose completion is driven by history.

**Concurrency.** If the language supports coroutines, fibers, green threads, actors or similar constructs, their scheduling within Workflow execution must be deterministic. Host-runtime race scheduling cannot determine Workflow command order.

**External events.** Signals, Updates, Activity resolutions, Child Workflow events and Timer firings must become deterministic resumptions of Workflow code.

**Randomness and nondeterministic I/O.** Direct system randomness, wall-clock reads, network I/O, filesystem state and ordinary threads generally cannot affect Workflow decisions. The SDK can prohibit them, sandbox them, document the restriction, provide deterministic replacements, or perform runtime/static checks; the mechanism is language-specific, but the semantic constraint is not.

A sandbox like Python's is consequently optional. A deterministic Workflow scheduler is not.

## 6. Workflow messaging requires an internal dispatcher

Signals, Queries and Updates should not be bolted onto the RPC layer. They interact with the deterministic Workflow instance.

Signals mutate Workflow state asynchronously and therefore need deterministic ordering with respect to the rest of Workflow execution.

Queries inspect Workflow state and need response handling without causing ordinary Workflow state mutations/Commands.

Updates are more involved: they have admission/acceptance/rejection/completion semantics and use Temporal protocol messages in addition to History Events. The current Workflow Task protocol explicitly carries arbitrary protocol messages separately from ordinary history. ([Workflow service API])

So an independent engine benefits from a generic internal concept such as:

```text
Workflow activation
    ├─ start workflow
    ├─ resolve activity
    ├─ fire timer
    ├─ resolve child
    ├─ deliver signal
    ├─ execute query
    ├─ deliver/update update
    ├─ notify cancellation
    └─ ...
```

Core calls the analogous language-facing objects Workflow Activations and Activation Jobs. An independent SDK does not need to duplicate that API, but the decomposition is valuable because it isolates **history interpretation** from **language-runtime execution**. ([Core architecture])

## 7. Sticky execution and Workflow caching are a separate engine subsystem

A correct Worker can initially be built without sticky execution. This provides a useful implementation sequence.

In non-sticky operation, every Workflow Task can arrive with the Workflow's complete history, and the Worker reconstructs state by replaying from the beginning. Sticky execution is an optimization in which the Worker keeps a live Workflow instance in a cache and asks the service to route subsequent tasks for that execution to a worker-specific sticky task queue. ([Sticky queues])

Supporting stickiness requires substantially more machinery: a Workflow-instance cache keyed by run, incremental-history application, sticky queue creation/polling, cache eviction, cache size/resource management, synchronization so one run is not concurrently mutated, fallback to full replay after eviction, sticky schedule-to-start timeouts, invalidation after certain failures/resets, and graceful worker shutdown behavior. The server's sticky mechanism is explicitly designed so that a task can fall back to a non-sticky queue if the owning Worker disappears. ([Sticky queues])

Sticky execution should therefore **not** be part of the first correctness milestone. Full replay should be correct before caching is introduced as an observationally equivalent optimization.

## 8. Activity execution remains a substantial but conventional subsystem

Activity support requires Activity type registration and dispatch, argument/result conversion, Activity information/context, server timeout/retry metadata, Activity cancellation, successful completion, failure conversion, explicit cancellation completion, heartbeating and heartbeat details, executor/thread/coroutine integration, concurrency controls and graceful shutdown.

The Activity runtime should also expose cancellation through the language's normal cancellation mechanism. Temporal can communicate Activity cancellation in response to heartbeats, so heartbeat management and cancellation propagation are linked concerns. The Event History API explicitly reflects the scheduled → started → completed/failed/timed-out/cancel-requested/canceled lifecycle. ([Event types])

Server-backed Activities and Local Activities should be treated as different implementations.

## 9. Local Activities add worker-owned durability semantics

Local Activities do not use the normal server Activity Task queue. The Workflow Worker executes them locally and subsequently records their result into Workflow history, generally through markers.

That means the Worker must own considerably more of their execution machinery: local queues, retry/backoff, cancellation, result markers, replay-from-marker behavior, and Workflow Task “heartbeating” when a Local Activity lasts too long for the current Workflow Task. The WFT completion protocol contains `force_create_new_workflow_task` specifically for cases such as long-running Local Activities. ([Workflow service API])

Local Activities should therefore be classified as a later feature even though they look superficially simpler than server Activities.

## 10. Markers and Workflow-code evolution need first-class handling

`RECORD_MARKER` is not incidental. SDK-level features such as side effects and Workflow code versioning/patching are naturally implemented through marker state.

The SDK needs a marker subsystem capable of recognizing SDK-owned marker names, decoding their details, replaying them without re-running the associated nondeterministic operation, and preserving compatibility with old marker formats.

The deterministic Workflow API provides both positional Side Effects and keyed
Mutable Side Effects. A Mutable Side Effect records its initial value and only
records again when the caller's equality predicate reports a change. Its
per-ID value and skipped-call count remain scheduler state across Workflow
Tasks; replay consumes canonical `id`, `data`, and `skipCount` marker details
without invoking live capture or equality code.

For a production SDK, code-evolution facilities are particularly important because deployed Workflows may live through multiple application and SDK releases. Without some patch/version facility, ordinary source-code evolution can readily introduce nondeterminism.

## 11. Payloads, failures and headers are protocol semantics, not just ergonomics

The language's data-conversion subsystem must deal with Temporal `Payload` collections consistently across:

Workflow input/output, Activity input/output, Child Workflow arguments/results, Signals, Queries, Updates, Memo/Search Attribute values where applicable, heartbeat details, marker details, and Failure payloads.

At minimum, the SDK needs a stable default converter that interoperates with other Temporal SDKs where intended. Pluggable payload converters and codecs can then support custom serialization, encryption, compression, or external storage.

Failures require a similarly deliberate model: language exceptions/errors need translation into Temporal Failure trees and vice versa, preserving application-failure type, message, details, retryability semantics, causes, cancellation, timeout and Activity/Child-Workflow wrapping as appropriate.

These formats become **long-term persisted compatibility formats**, because values and failures can live in Event History much longer than a single Worker process.

## 12. The high-level Client is still required

Independently of Worker implementation, a normal SDK is expected to expose a Client substantially above raw generated stubs: connection configuration, namespace/defaults, TLS/authentication/API key support, data conversion, Workflow start/execute, Workflow handles, result retrieval, Signals, Queries, Updates, cancellation, termination, describe/listing and eventually Schedules and other service facilities.

Keeping the raw generated service clients publicly accessible is useful for escape hatches, but users should not have to manually construct `StartWorkflowExecutionRequest` for routine usage.

## 13. Worker lifecycle and resource management

The Worker needs coordinated Workflow and Activity pollers, limits on outstanding tasks, limits on concurrent Workflow/Activity execution, backpressure, graceful draining and shutdown, cancellation of outstanding polls, and protection against a single Workflow monopolizing the Worker.

For Workflow execution specifically, production SDKs generally need some form of deadlock/stall detection: user Workflow code that performs a blocking host-language operation must not indefinitely occupy a Workflow Task until the server timeout.

As sophistication increases, resource-based slot allocation, dynamic pollers and poller-routing instructions can be implemented. Current protocol responses contain poller-group information and instructions for subsequent polls, illustrating that even task polling now has compatibility-sensitive behavior beyond simply starting N long polls. ([Workflow service API])

## 14. Server compatibility must be designed, not discovered accidentally

Because the SDK owns the protocol engine, it should maintain a clear capability matrix such as:

```text
SDK feature                     Server requirement     SDK support
------------------------------------------------------------------
Basic workflows                 baseline               yes
Protocol-message Updates        X                      yes/no
Eager activities                X                      yes/no
Sticky execution                baseline               yes/no
WFT completion pagination       capability flag        yes/no
Worker deployments              X                      yes/no
Nexus                           X                      yes/no
...
```

Unknown protobuf fields are naturally handled by protobuf compatibility, but unknown **semantics** are different. The engine needs a deliberate policy for unknown History Events, Commands, protocol messages and namespace capabilities. Some unknown events can legitimately be irrelevant to an older SDK; others make safe replay impossible. “Ignore everything unknown” is therefore not an adequate compatibility policy.

Current Workflow Task completion even has an explicit SDK capability object, so capability negotiation is already part of the worker protocol. ([Workflow service API])

## 15. Replay testing becomes one of the primary conformance suites

For an independent Worker engine, replay testing should be a **release gate**, not merely optional developer tooling.

The conformance suite needs at least three categories:

```text
Same-build replay
One SDK build executes a Workflow → save history → the same build replays it.

Backward replay
Histories stored by every released SDK version → the candidate SDK version must replay them.

Cross-SDK interoperability
Histories/payloads generated by other supported Temporal SDKs →
this SDK behaves compatibly where the feature is shared.
```

Temporal's own `features` project explicitly tests SDK parity, behavior across SDK versions, history compatibility and different server configurations. Its history tests replay recorded histories across SDK versions rather than testing only fresh executions. ([Temporal SDK features])

A fourth category, **state-machine model tests**, should exhaustively exercise valid and invalid event transition sequences independently of language Workflow code.

---

## Implementation roadmap

An independent engine can be developed in the following tiers:

1. **Tier 0 — Protocol bindings.** Generated protobuf/gRPC packages and low-level service access. Useful infrastructure, not an SDK.

2. **Tier 1 — Client SDK.** High-level Client, connection/configuration, Workflow handles, converters/failures, start/result/Signal/Query/Update/reset/pause/unpause/delete/history, mutable execution options, standalone Activity lifecycle and visibility, and asynchronous Activity completion. No Worker capability yet. This SDK's Reset path preserves canonical reapply exclusions and ordered post-reset operations, requires a positive Workflow Task boundary Event ID, and returns a handle pinned to Temporal's exact new run. Destructive deletion always targets the handle's exact result Run ID because its canonical request has no first-run fence or idempotency key. Pause and unpause preserve caller-owned request-ID idempotency and exact/current handle routing; their canonical requests expose no first-run fence, so current-chain selection retains the Workflow-ID reuse race. Running execution-option updates use typed canonical FieldMask selection for versioning override, Priority, and time-skipping configuration while preserving the generated options and response records; the canonical request has neither a first-run fence nor an idempotency key. Exact-run History retrieval supports forward and newest-to-oldest one-page access and bounded collection with caller-owned cancellation and opaque token preservation; forward canonical or protobuf raw-history responses are strictly normalized, while reverse retrieval preserves its distinct message-only contract. Workflow-ID-only handle acquisition resolves one validated current execution and first-run fence through Describe, anchoring result traversal without issuing a Start while retaining ordinary current-chain lifecycle routing. Client-side asynchronous Activity handles support both exact Workflow Run/Activity identity and opaque task-token routing, preserve heartbeat control flags and server validation failures, and use canonical generated messages for heartbeat, completion, failure, and cancellation reporting. Namespace-scoped standalone Activity Start uses the shared typed definition and canonical request, retains ambiguous requests for exact replay, and returns an exact-run handle for Describe, result, cancellation, termination, and deletion; listing and counting preserve canonical visibility records and opaque cursors.

Workflow handles also long-poll time-skipping fast-forward outcomes against the
exact result Run ID. Poll cancellation remains caller-owned, and response
result/failure/fast-forward correlation is validated before publication.
Regular Start, Signal-With-Start, and Update-With-Start accept the canonical
start-time Time Skipping configuration. Fast-forward IDs and durations are
validated before effects, and exact Start ownership retains and compares the
complete configuration as event-1 evidence.

Standalone Activity exact-run handles additionally support pause, unpause,
reset, and typed mutable-option updates or original-option restoration through
the canonical generated requests.

3. **Tier 2 — Activity Worker SDK.** Server Activity polling/execution, completion/failure/cancellation, heartbeats, worker lifecycle and concurrency. This is already useful with Workflows written in other SDK languages. The same registry and supervisor accept standalone Activity tasks without requiring or inventing Workflow identity and route their heartbeat and settlement resource ID from the standalone Activity ID. Registered typed handlers can also transfer the exact opaque task token for asynchronous completion; the Worker releases its capacity without fabricating settlement, and the client-side task-token handle later heartbeats or completes, fails, or cancels it through canonical RPCs.

4. **Tier 3 — Correct non-sticky Workflow engine.** This is the critical milestone. Implement complete-history retrieval and pagination, Workflow Task chunking, explicit command/event state machines, deterministic language execution, replay and nondeterminism detection, Activities, Timers, Workflow completion/failure/cancellation, Signals, Queries, Child Workflows, external Signals/cancellation and Continue-As-New. A replayer should exist at this stage. This is the first tier that constitutes a genuine Temporal Workflow SDK. The duration-based public Timer API accepts positive canonical durations, owns replay-stable protocol Timer identities, and rejects malformed durations before scheduler allocation while retaining the raw command escape hatch for compatibility. External cancellation similarly exposes validated execution, namespace, child-only, and reason options above the generated command attributes.

The deterministic concurrency surface includes typed child fibers, individual
joins, and a two-fiber first-completion selector. Selection is stable when both
children are already complete, application failures remain values, and the
unselected child is neither canceled nor consumed.
Fiber readiness can be inspected without consuming its eventual typed result
and remains observable after a join. Ordered homogeneous-list joins report the
winning index, preserve list-order ties, and leave every loser joinable.
Reusable deterministic promises separate read and settlement authority,
support any number of current or future readers, preserve application failures
as values, and reject a second resolution. Pairwise first-ready selection is
stable by argument order and does not consume the unselected future. Ordered
homogeneous-list selection reports the winning index with the same semantics.
Workflow-safe mutexes are scheduler state rather than host synchronization:
they use deterministic FIFO handoff, support nonblocking acquisition, reject
reentrant or non-owner misuse, expose replay-stable ownership state, and
release ownership when a fiber terminates.
Weighted Workflow semaphores add deterministic bounded admission with strict
FIFO non-barging, nonblocking probes, owner-checked release, and automatic
permit reclamation when an owning fiber terminates.
Scheduler-owned wait groups support dynamically sized fan-out/fan-in without
host synchronization, wake every deterministic waiter at zero, and reject
zero-delta or underflow misuse rather than corrupting the counter. Managed
spawns register atomically and settle exactly once on success or failure.
Typed Workflow channels use scheduler-owned FIFO queues and payload codecs,
with zero-capacity rendezvous, bounded buffering, backpressure, and nonblocking
send/receive probes. Their observable length includes buffered values and
blocked sends. No host queue or thread synchronization participates.
Pairwise typed receive selection parks one fiber on two channels, retires the
losing registration, and resolves already-readable ties by argument order.
Ordered homogeneous-list receive selection applies the same rule to any
nonempty list and reports which channel supplied the consumed value.
Deterministic channel closure drains existing buffered values before publishing
closed status, wakes every parked receiver, and turns blocked or future sends
into ordinary fiber failures rather than scheduler leaks.
Timed channel receive uses one durable Timer and symmetric waiter retirement:
delivery cancels and consumes the Timer, while timeout or cancellation removes
the channel registration before resuming.
Mixed deterministic selectors combine typed Promise, channel receive, channel
send, and default cases. They resolve ready ties by declaration order, park all
resource cases atomically when needed, and remove every losing registration
across resource types before executing the selected branch.
Reusable local cancellation scopes group Activities, Local Activities, Timers,
Child Workflows, Nexus operations, and outbound Signals under one deterministic
capability. Cancellation fans out by global operation order, is level-triggered
for later members, and leaves sibling scopes untouched. Local scopes inherit
root cancellation unless created as detached scopes.
Workflow code can also inspect or await complete settlement of retained
asynchronous handler lineages, allowing root completion to drain accepted
Update work deliberately rather than abandoning it implicitly.
If the root does exit with accepted Update work still running, handlers use a
configurable unfinished policy. The default warns through the Worker's
failure-isolated reporting boundary and abandons the work; explicit `abandon`
suppresses that warning for intentionally interruptible handlers. These
diagnostics are worker-local and never become replay-visible History state.
Registered asynchronous Signal handlers use the same retained lineage model.
They are admitted in exact Signal/Update event order, may suspend and spawn
owned children, participate in `waitAllHandlersFinished`, and apply the same
unfinished policies. Typed Signal adapters preserve canonical delivery
metadata and use the shared Data Converter; Workflows may still consume
buffered Signals explicitly instead of registering a handler.
Retained Update fibers carry their canonical Update ID and name as fiber-local
context. Both propagate to descendants, are reconstructed during accepted
replay, and are unavailable outside the handler lineage. Typed adapter variants
pass the same complete identity explicitly to synchronous handlers, factories,
and validators.

5. **Tier 4 — Production Workflow engine.** Add sticky queues/cache and incremental replay; Updates if not already included; markers/side effects and code-evolution APIs; Search Attributes/Memo; Local Activities; robust Worker shutdown; mature error classification; observability; interceptors; context propagation; stronger testing; resource limits; and backward-history compatibility guarantees. This SDK now includes ordered, failure-isolated client RPC interceptors across the complete high-level service capability; inbound Worker interceptors covering non-sticky and retained Workflow execution, direct Queries, server Activities, and registry-dispatched Local Activity attempts; and ordered pure deterministic Workflow interceptors for inbound starts, Signals, Queries, Update validation/handling, and outbound actions across live execution and replay. It also includes replay-safe typed context conversion over canonical Headers, persisted start Headers at registered Workflow entry points, and a deterministic interceptor that automatically injects typed context into every Workflow outbound operation carrying a canonical Header. Workflow context retains event-1 run-chain identities and the Workflow retry attempt across full replay, sticky continuation, direct Query snapshots, and Local Activity heartbeat tasks. A structured failure-isolated telemetry sink spans Client and Worker interceptor operations while deterministic instrumentation remains pure. A concurrency-safe Prometheus pull exporter aggregates bounded-cardinality operation counters without acquiring a hidden network listener.

6. **Tier 5 — Current-platform feature parity.** Add eager Workflow/Activity execution, Worker Deployments/versioning, Nexus, sophisticated Worker tuning/autoscaling/poller routing, Schedule ergonomics, advanced codecs, WFT completion pagination where relevant, plugins/extensions and the remaining current cross-SDK feature surface. This SDK now supports eager Workflow Start through an explicit namespace/task-queue-matched Client-to-Worker custody transfer: canonical Start links and Workflow Task tokens are retained, exact-run correlation is checked, rejected admission is terminally contained, and accepted work uses the ordinary supervised Worker engine before a handle is published. Eager Activity execution uses bounded same-queue reservations and exact returned-token correlation. The SDK also has a fallible, cardinality-changing payload-codec chain with ordered encode/reverse-decode semantics, exact protobuf wire-size bounds, stage provenance, and typed converter adapters. Shared Workflow, Activity, Signal, Query, Update, and Nexus definitions select the chain across their typed boundaries, including compound Signal-With-Start and Update-With-Start requests. Workflow and Activity conversion also covers their Worker, deterministic child/continue, Schedule, server Activity, and Local Activity paths. Typed Workflow Signal waits share the Client contract and retain canonical delivery metadata. Typed outbound Workflow Signals use that contract for external executions and successfully started Child Workflows, with exact recorded Child Run ID and child-only routing. Handle-level Child signaling waits for successful start and returns typed start failure or cancellation without allocating external work. Stateless and stateful Query adapters share the Client contract and isolate conversion errors as Query failures. Synchronous and retained asynchronous Update adapters share the Client contract across stateless and stateful handlers; live validators receive typed input and accepted replay reconstructs typed work without rerunning validation. Retained completion encoding deterministically fails the Workflow Task before emitting a malformed protocol response. Modern Worker Deployment management covers create/describe/bounded listing, current and ramping conflict-token routing, and version/deployment lifecycle operations through canonical generated messages and the complete Client interceptor chain. Nexus Workers use canonical poll/completion/failure transport and exact service/operation dispatch for start and cancellation requests, preserving the generated request envelope and response variants. Typed Nexus handlers cover converted synchronous results, validated asynchronous tokens, operation failures, and cancellation. Nexus-only and combined Workers own bounded concurrent pollers, poller-group routing, readiness, retry, shutdown cancellation, supervised joining, handler-failure normalization, terminal settlement, and visible reporting when settlement is rejected.

Claim-check external storage uses Temporal's canonical upstream
`ExternalStorageReference` message rather than a repository-owned schema or
generated copy. Client and Worker payload traversal is descriptor-driven across
the generated API graph. Oversized payloads are selected and batched per
driver, independent drivers run concurrently, and retrieval preserves payload
order and cardinality. Driver policy receives available Workflow or standalone
Activity identity. Unknown references fail closed even when no storage driver
is configured, and conversion failures settle at the appropriate Workflow
Task, Activity, or Nexus boundary.

Worker lifecycle plugins are acquired in declaration order only after Worker
readiness. Partial startup closes the Worker and unwinds acquired instances;
ordinary shutdown stops every instance exactly once in reverse order, with
extension failures isolated as Worker supervisor failures. Start callbacks
share the immutable SDK-owned Worker instance key and routing identity.
Capability-gated periodic and final heartbeat snapshots publish each plugin's
name and optional version through the canonical Worker visibility record.

Client connection plugins are validated before access exchange, refine the
immutable acquired configuration in declaration order before transport
allocation, and contribute ordered RPC interceptors. Configuration failure is
owner-free, while successful connection owners retain plugin identity for
diagnostics.

Worker Deployment management additionally covers conflict-token-fenced manager
ownership, canonical version metadata mutation, and server-scaled compute
configuration. Compute groups can be validated without mutation and then
updated under one SDK-generated idempotency key.

The generated Client transport also covers the complete namespace-scoped Nexus
operation execution lifecycle (Start, Describe, Poll, visibility, Cancel,
Terminate, and Delete) with cancellation and interception preserved.
The high-level typed facade uses the shared Nexus definition and its payload
codec chain, rejects cardinality other than one Payload before effects, retains
ambiguous Start requests for exact replay, and returns an exact-run result and
lifecycle handle; visibility collection is bounded and preserves opaque tokens.
Batch Operation support uses the canonical generated operation records behind a
typed exhaustive union, enforces exclusive query-or-execution targeting, and
returns a namespace-pinned job handle for progress and Stop. Its four service
calls are intercepted and bounded listing preserves opaque continuation tokens.
Workflow Rule management retains generated specifications and records, creates
rules idempotently, exposes durable Describe/Trigger/Delete handles, supports
inline one-execution evaluation, and returns force-scan Batch job identity.
Rule listing is cancellation-aware, bounded, and opaque-token preserving.
Worker visibility support publishes explicit canonical heartbeat snapshots
with the Client namespace and identity, and exposes exact-instance Describe,
query-based Count, and single-page or bounded List operations. Pagination
preserves opaque continuation tokens, system Workers can be included
explicitly, and the complete surface participates in Client interception.
Namespace administration retains the canonical generated configuration and
replication records for Register and Update, supports consistent Describe by
name or immutable ID, and exposes the server's legacy Deprecate operation.
Filtered listing is cancellation-aware, bounded, and opaque-token preserving;
all namespace lifecycle calls participate in Client interception.
Cluster discovery preserves canonical cluster/version/storage metadata, system
capability flags, and the Search Attribute name/type catalog. These
cancellation-aware, intercepted reads support feature negotiation and
server-specific visibility validation without a duplicated registry schema.
Archived Workflow visibility remains separate from active visibility, matching
Temporal's canonical service boundary. The Client supports both direct pages
and bounded collection while preserving generated execution records and opaque
continuation tokens.
Typed Search Attribute keys cover every Temporal indexed value family and
produce the generated canonical message used across Client, Schedule,
standalone execution, Child, and Continue-As-New options. Reads verify both
encoding and registered-type metadata; deterministic Workflow upserts support
typed sets and explicit canonical null-envelope unsets.
Typed Memo keys enforce the singular value boundary shared by initial options
and deterministic property updates. Workflow Memo upserts use the canonical
default Payload for deletion, and the engine carries the merged current Memo
into Continue-As-New when no explicit replacement is supplied.
Task Queue discovery uses canonical Describe responses for pollers, backlog
statistics, deployment routing, and effective configuration, and exposes
partition ownership without reconstructing the API schema. Configuration
updates retain generated queue and fairness-key rate-limit mutations while
pinning namespace and operator identity to the Client; each operation is
cancellation-aware and intercepted.
Remote Worker configuration uses the generated exact-instance selector,
WorkerConfig, and FieldMask messages. Fetch and partial Update retain the
server's resource-group routing and caller audit reason while pinning namespace
and operator identity to the Client. Fixed and autoscaling poller bounds are
validated before effects, and malformed or missing server configurations are
rejected.

The central architectural conclusion is that **Tier 3 is an engine project, not primarily an SDK API project**. The language-facing `workflow.sleep()`, `execute_activity()`, decorators/annotations and handles are comparatively thin. The difficult artifact underneath them is:

```text
History
  → logical WFT decomposition
  → command/event state machines
  → deterministic activation of Workflow code
  → command generation
  → replay validation
  → WFT completion
```

The engine should be an internally separable package with no dependency on the public Workflow DSL except through a narrow activation/completion interface. That division makes protocol conformance, state-machine testing, replay testing and the later addition of a second language frontend much easier. Core's architecture provides a useful precedent for this decomposition even though this SDK implements the engine independently. ([Core architecture])

[Core architecture]: https://github.com/temporalio/sdk-rust/blob/main/ARCHITECTURE.md "Temporal SDK Core architecture"
[Workflow service API]: https://github.com/temporalio/api/blob/main/temporal/api/workflowservice/v1/request_response.proto "Temporal Workflow Service request and response API"
[Workflow Task chunking]: https://github.com/temporalio/sdk-rust/blob/main/arch_docs/workflow_task_chunking.md "Temporal SDK Core Workflow Task chunking"
[Command types]: https://github.com/temporalio/api/blob/main/temporal/api/enums/v1/command_type.proto "Temporal command types"
[Event types]: https://github.com/temporalio/api/blob/main/temporal/api/enums/v1/event_type.proto "Temporal event types"
[Sticky queues]: https://github.com/temporalio/sdk-rust/blob/main/arch_docs/sticky_queues.md "Temporal sticky queues"
[Temporal SDK features]: https://github.com/temporalio/features "Temporal SDK behavior and compatibility tests"
