module

public import Temporal.Activity
public import Temporal.Client.Client
public import Temporal.Identifiers
public import Temporal.Logging
public import Temporal.Payloads
public import Temporal.ExternalStorage
public import Temporal.ProtoPayloadVisitor
public import Temporal.Worker.Capabilities
public import Temporal.Worker.ActivityRateLimiter
public import Temporal.Worker.Connection
public import Temporal.Worker.Liveness
public import Temporal.Worker.LocalActivityAdmission
public import Temporal.Worker.Nexus
public import Temporal.Worker.PollerGroups
public import Temporal.Worker.PollerScaling
public import Temporal.Worker.SlotSupplier
public import Temporal.Worker.WorkflowCache
public import Temporal.Worker.WorkflowTaskCompletion
public import Temporal.Worker.WorkerCommands
public import Temporal.Worker.WorkerCommandPoller
public import Temporal.Workflow.QueryBoundary
public import Temporal.Workflow.SdkMetadata
public import Temporal.Workflow.TaskFailure
public import Std.Sync.Mutex
public import Std.Async.System
public import Std.Time

public section

/-!
# Owned Temporal worker poll supervisor

This runtime owns bounded sets of normal and sticky Workflow poll/execute
loops, Activity and Nexus poll loops, and every task token they receive.
The workflow-task handler and activity implementations remain injected: a
workflow task reaches one `WorkflowTaskHandler`, Activity tasks are routed by
activity type, and Nexus requests by service/operation through caller-built
registries. A body is executed once; terminal settlement follows the owning
task kind's retry and abandonment policy without re-running user code.

Production runs the worker beneath a supervised connection generation: a
transport-liveness failure (a dead or unprovable connection) retires the
poisoned generation and rebuilds a fresh one with bounded backoff, matching
the Java Temporal SDK's poller, which retries transport failures indefinitely
and never terminates the process. Successfully settled task-local processing
failures keep polling on that healthy generation; ownership, response
settlement, configuration, and supervisor failures stay fail-closed.
-/

namespace Temporal.Worker.Runtime

abbrev Service := Temporal.WorkerClient.Service
abbrev ClientError := Temporal.WorkerClient.Error
abbrev WorkflowTask := Temporal.WorkerClient.PollWorkflowResponse
abbrev ActivityTask := Temporal.WorkerClient.PollActivityResponse
abbrev NexusTask := Temporal.WorkerClient.PollNexusResponse
abbrev Command := _root_.temporal.api.command.v1.Command
abbrev ProtocolMessage := _root_.temporal.api.protocol.v1.Message
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev Failure := _root_.temporal.api.failure.v1.Failure
abbrev WorkflowExecution :=
  _root_.temporal.api.common.v1.WorkflowExecution
abbrev WorkerDeploymentOptions :=
  _root_.temporal.api.deployment.v1.WorkerDeploymentOptions
abbrev WorkflowVersioningBehavior :=
  _root_.temporal.api.enums.v1.VersioningBehavior
private abbrev PollerGroupRouter :=
  Temporal.Worker.PollerGroups.Router
private abbrev PollerGroupReservation :=
  Temporal.Worker.PollerGroups.Reservation
private abbrev PollerGroupUpdate :=
  Temporal.Worker.PollerGroups.PollResponseUpdate

inductive Phase where
  | configuration
  | workflowPoll
  | workflowHistory
  | workflowStorage
  | workflowHandler
  | workflowResponse
  | activityPoll
  | activityHandler
  | activityResponse
  | nexusPoll
  | supervisor
deriving BEq, DecidableEq, Repr

structure Error where
  phase : Phase
  detail : String
  client : Option ClientError := none
deriving Repr

namespace Error

def localFailure (phase : Phase) (detail : String) : Error :=
  { phase, detail }

def remote (phase : Phase) (detail : String) (client : ClientError) : Error :=
  { phase, detail, client := some client }

def peerStatus? (error : Error) : Option Grpc.Status :=
  error.client.bind (·.peerStatus?)

/--
Transport-liveness classification for one settled worker failure.  The
generation supervisor rebuilds the connection generation exactly for these
failures and fails closed for everything else.  True only for a peer status in
the channel's transport-ambiguous set — the codes the transport can synthesize
for a dead connection (`CANCELLED`, `UNKNOWN`, `DEADLINE_EXCEEDED`,
`RESOURCE_EXHAUSTED`, `INTERNAL`, `UNAVAILABLE`) — and for the local long-poll
deadline.  Worker-authentication and namespace failures
(`invalidNamespaceResponse`, `UNAUTHENTICATED`, `PERMISSION_DENIED`), protocol
violations, configuration errors, channel-lifecycle violations, and every
local supervisor failure remain fatal.
-/
def transportLiveness (error : Error) : Bool :=
  match error.client with
  | some (.transport transport) =>
      match transport with
      | .rpc status _ =>
          Grpc.ManagedChannel.rpcCodeRequiresGenerationRetirement
            status.code
      | .localDeadlineExceeded => true
      | _ => false
  | some .invalidNamespaceResponse => false
  | none => false

end Error

structure WorkflowReply where
  commands : Array Command
  messages : Array ProtocolMessage := #[]
  /-- Core feature flags first used by this Workflow Task. -/
  coreUsedFlags : Array UInt32 := #[]
  /-- Cumulative metadata observed before this completion, when retained. -/
  sdkMetadata : Option Temporal.Workflow.SdkMetadata.Ledger := none
  /-- Results for keyed queries delivered in this exact Workflow Task. -/
  queryResults :
    Std.HashMap String _root_.temporal.api.query.v1.WorkflowQueryResult := {}
  /-- Result for the legacy direct-query RPC, kept out of Workflow completion. -/
  legacyQueryResult :
    Option _root_.temporal.api.query.v1.WorkflowQueryResult := none
  /-- Request an immediate follow-up task, used by long local operations. -/
  forceCreateNewWorkflowTask : Bool := false
  /-- Per-Workflow-type routing behavior for a versioned Worker Deployment. -/
  versioningBehavior : WorkflowVersioningBehavior :=
    .VERSIONING_BEHAVIOR_UNSPECIFIED
  /-- Non-durable worker diagnostics produced by deterministic execution. -/
  warnings : Array String := #[]
  /-- Structured Workflow records which are never sent to Temporal. -/
  logs : Array Temporal.Logging.Event := #[]

/--
The two failure forms accepted at the live workflow-handler seam. String
callbacks retain the original generic worker-failure behavior, while replay
engines can preserve an already classified, structured Workflow Task failure.
-/
inductive WorkflowHandlerError where
  | message (detail : String)
  | taskFailure (failure : Temporal.Workflow.TaskFailure.TaskFailure)

instance : Coe String WorkflowHandlerError := ⟨WorkflowHandlerError.message⟩

instance : Coe Temporal.Workflow.TaskFailure.TaskFailure WorkflowHandlerError :=
  ⟨WorkflowHandlerError.taskFailure⟩

/--
Runtime-owned context supplied to Workflow Task callbacks that need to observe
worker shutdown without taking ownership of the shutdown signal.
-/
structure WorkflowTaskContext where
  task : WorkflowTask
  /-- Namespace authority used by the Worker which owns this task. -/
  temporalNamespace : String := ""
  /-- Normal Task Queue configured for this Worker, including sticky polls. -/
  taskQueue : String := ""
  /-- Identity sent on Workflow Task settlement RPCs. -/
  workerIdentity : String := ""
  shutdown : Grpc.Cancellation
  /--
  Worker-monotonic time captured immediately after this Workflow Task was
  polled. Long Local Activity ownership derives its heartbeat deadline from
  this instant rather than from a later handler-dispatch time.
  -/
  ingestionTimeMilliseconds : Nat := 0
  /-- Worker-lifetime capacity shared by normal and sticky Workflow pollers. -/
  localActivityAdmission :
    Option Temporal.Worker.LocalActivityAdmission.Admission := none
  /-- Modern build ID configured for the Worker handling this task. -/
  workerBuildId : String := ""
  /-- Worker-scoped logger enriched for this Workflow execution, when configured. -/
  logger : Option Temporal.Logging.Logger := none

/--
One candidate retained execution produced by an immutable Workflow Engine
session. `publish` is deliberately separate from interpretation: the runtime
calls it only after Temporal accepts the corresponding Workflow Task
completion without resetting History.
-/
structure RetainedWorkflowAttempt where
  reply : WorkflowReply
  publish : IO Unit := pure ()

/--
Type-erased owner for one exact typed Workflow Engine session. The closure
captures its concrete state and frontend types; callers can advance it but can
neither inspect nor reinterpret the retained value.
-/
structure RetainedWorkflow where
  advance :
    WorkflowTask →
      IO (Except WorkflowHandlerError RetainedWorkflowAttempt)
  /-- Evaluate a direct legacy Query against this immutable cached snapshot. -/
  query : WorkflowTask → IO (Except WorkflowHandlerError WorkflowReply)
  /-- Shutdown-aware retained advancement, preferred when supplied. -/
  advanceWithContext? : Option
    (WorkflowTaskContext →
      IO (Except WorkflowHandlerError RetainedWorkflowAttempt)) := none
  /--
  Release every worker-owned resource retained for this exact run. Runtime
  cache eviction and terminal/error settlement call this hook outside cache
  locks; implementations must make it idempotent.
  -/
  dispose : IO Unit := pure ()

/-- Evidence travels with the exact cached session and is published only
after a successful Workflow Task response. A full replay starts afresh. -/
private structure RecordedUpdates where
  pending : Std.HashMap String Int64 := {}
  completed : Std.HashSet String := {}

private structure CachedWorkflow extends RetainedWorkflow where
  updates : RecordedUpdates := {}

/-- A first retained attempt paired with the session it may publish. -/
structure RetainedWorkflowStart extends RetainedWorkflowAttempt where
  retained : RetainedWorkflow

inductive ActivityReply where
  | completed (result : Option Payloads := none)
  | failed (failure : Failure)
  | canceled (details : Option Payloads := none)
  /-- The task token escaped to an external owner; send no terminal response. -/
  | willCompleteAsync

/-- Primary and full-fidelity cancellation evidence for one Activity body. -/
abbrev ActivityCancellationReason :=
  Temporal.Worker.Liveness.CancellationReason

abbrev ActivityCancellationInfo :=
  Temporal.Worker.Liveness.CancellationInfo

structure ActivityContext where
  /--
  Polled task. Runtime and registry dispatch normalize absent input to an
  explicit empty `Payloads` value before invoking an Activity handler.
  -/
  task : ActivityTask
  /-- Namespace authority used by the Worker which owns this task. -/
  temporalNamespace : String := ""
  /-- Task Queue from which this Worker received the Activity. -/
  taskQueue : String := ""
  /-- Worker identity sent on Activity settlement and heartbeat RPCs. -/
  workerIdentity : String := ""
  shutdown : Grpc.Cancellation
  /-- Fresh cancellation authority owned by this exact Activity execution. -/
  cancellation : Grpc.Cancellation
  /-- First external interruption, including every heartbeat response flag. -/
  cancellationInfo : IO (Option ActivityCancellationInfo)
  /--
  Record user heartbeat details without waiting for the coalesced network RPC.
  An error means this Activity owner has already closed.
  -/
  heartbeat :
    Option Payloads →
      IO (Except Error Unit)
  /-- Activity-scoped structured logger, when configured. -/
  logger : Option Temporal.Logging.Logger := none

namespace ActivityContext

/-- Whether the server supplied heartbeat details from an earlier attempt. -/
def hasHeartbeatDetails (context : ActivityContext) : Bool :=
  context.task.heartbeat_details.isSome

/-- Decode heartbeat details retained by the server for this Activity attempt. -/
def getHeartbeatDetails
    (context : ActivityContext) (codec : Temporal.Payloads.Codec α) :
    Except Temporal.Payloads.Error (Option α) :=
  match context.task.heartbeat_details with
  | none => pure none
  | some details => some <$> codec.decode details

/-- Encode and record one typed heartbeat value through this Activity owner. -/
def recordHeartbeat
    (context : ActivityContext) (codec : Temporal.Payloads.Codec α) (value : α) :
    IO (Except Error Unit) :=
  context.heartbeat (some (codec.encode value))

/-- Emit one Activity record without allowing a sink failure to fail the body. -/
def log
    (context : ActivityContext)
    (level : Temporal.Logging.Level)
    (messageText : String)
    (fields : Array Temporal.Logging.Field := #[]) : IO Unit :=
  match context.logger with
  | none => pure ()
  | some logger => logger.log level messageText fields

end ActivityContext

/-- The poller capabilities enabled for one worker runtime. -/
inductive PollerMode where
  | workflowAndActivity
  | workflowOnly
  | activityOnly
  | nexusOnly
deriving BEq, DecidableEq, Repr

namespace PollerMode

def pollsWorkflow : PollerMode → Bool
  | .workflowAndActivity | .workflowOnly => true
  | .activityOnly | .nexusOnly => false

def pollsActivity : PollerMode → Bool
  | .workflowAndActivity | .activityOnly => true
  | .workflowOnly | .nexusOnly => false

end PollerMode

/--
The runtime's routing seam.  `Handlers.ofRegistry` builds this from the public
workflow-handler and activity-registry surfaces; deterministic tests may
instantiate the raw callbacks directly.
-/
structure Handlers where
  /-- Which Temporal task kinds this worker polls. -/
  pollerMode : PollerMode := .workflowAndActivity
  /--
  Optional workflow-type admission list.  `none` (the default) admits every
  scheduling workflow type — Temporal's standard model, in which tasks are
  routed by task queue and activity type alone — and is what an
  activity-only worker uses.  `some types` keeps closed-world gating: a
  workflow task, or an activity scheduled by a workflow, whose type is
  outside `types` fails its task lease instead of executing.
  -/
  supportedWorkflowTypes : Option (Array String) := none
  workflow : WorkflowTask → IO (Except WorkflowHandlerError WorkflowReply)
  /--
  Optional exact-session entry point. A runtime may advertise sticky routing
  only when every admitted Workflow definition reaches this seam.
  -/
  startRetained? : Option
    (WorkflowTask → IO (Except WorkflowHandlerError RetainedWorkflowStart)) :=
      none
  activity : ActivityContext → IO (Except String ActivityReply)
  /-- Registered Nexus operations; `some` enables Nexus polling. -/
  nexus : Option Temporal.Worker.Nexus.Registry := none
  /-- Clock/timer/reporting seams for runtime-owned Activity supervision. -/
  activityLivenessEffects : Temporal.Worker.Liveness.Effects := {}
  /-- Shutdown-aware Workflow Task callback, preferred when supplied. -/
  workflowWithContext? : Option
    (WorkflowTaskContext →
      IO (Except WorkflowHandlerError WorkflowReply)) := none
  /-- Shutdown-aware exact-session entry point, preferred when supplied. -/
  startRetainedWithContext? : Option
    (WorkflowTaskContext →
      IO (Except WorkflowHandlerError RetainedWorkflowStart)) := none
  /--
  Raw full-history fallback is unsafe because handler-owned work may outlive a
  physical state-mutating Workflow Task. Startup therefore requires
  nonsaturating retained execution for these handlers. Read-only legacy Query
  replay remains independent of this requirement.
  -/
  requiresRetainedWorkflowTasks : Bool := false

/-!
## Workflow-task handler seam

The runtime owns polling, complete history pagination, command validation, and
the task-completion/failure mechanics.  A `WorkflowTaskHandler` is only the
deterministic interpretation step: given one workflow task whose history is
already complete, produce the commands for its completion or a classified
failure that fails the task lease. The SDK's replay engine can preserve typed
failures through `ofTaskFailureCallback`; `ofCallback` retains the original
string-error callback surface.
-/

structure WorkflowTaskHandler where
  handle : WorkflowTask → IO (Except WorkflowHandlerError WorkflowReply)
  startRetained? : Option
    (WorkflowTask → IO (Except WorkflowHandlerError RetainedWorkflowStart)) :=
      none
  /-- Shutdown-aware handler, preferred by the runtime when supplied. -/
  handleWithContext? : Option
    (WorkflowTaskContext →
      IO (Except WorkflowHandlerError WorkflowReply)) := none
  /-- Shutdown-aware retained-session handler, preferred when supplied. -/
  startRetainedWithContext? : Option
    (WorkflowTaskContext →
      IO (Except WorkflowHandlerError RetainedWorkflowStart)) := none
  /-- Whether normal Workflow Tasks must never cross raw full-history fallback. -/
  requiresRetainedWorkflowTasks : Bool := false

namespace WorkflowTaskHandler

/-- Adapt a string-error callback to the generic handler-failure channel. -/
def ofCallback
    (callback : WorkflowTask → IO (Except String WorkflowReply)) :
    WorkflowTaskHandler := {
  handle := fun task => do
    match ← callback task with
    | .ok reply => pure (.ok reply)
    | .error detail => pure (.error (.message detail))
}

/-- Adapt a replay/engine callback that already classifies task failures. -/
def ofTaskFailureCallback
    (callback : WorkflowTask → IO
      (Except Temporal.Workflow.TaskFailure.TaskFailure WorkflowReply)) :
    WorkflowTaskHandler := {
  handle := fun task => do
    match ← callback task with
    | .ok reply => pure (.ok reply)
    | .error failure => pure (.error (.taskFailure failure))
}

end WorkflowTaskHandler

/-!
## Activity registry

Activities register by name with a typed decode/encode pair and a handler
taking the decoded input, the runtime activity context, and a fresh per-body
cancellation token.  Dispatch routes each polled task by its activity type;
execution is runtime-owned. Heartbeats are sent only when the handler records
them, with immediate first delivery and latest-value aggregation thereafter.
Heartbeat control responses cancel the exact body token but do not choose the
body's terminal result. A canceled reply is legal only after server control;
worker-local interruption instead uses Temporal's retryable `WorkerShutdown`
application failure.

Every malformed task, unknown activity type, or body failure becomes a
task-local terminal reply — never a worker-fatal error.
-/

private def failureReply (detail : String) : ActivityReply :=
  .failed (Temporal.Payloads.failureOf detail)

/--
An absent protobuf `Payloads` message is the canonical zero-argument Activity
input, not malformed work. Normalize it at handler-dispatch boundaries so
typed registry codecs and low-level handlers observe the same explicit empty
value; the operation is idempotent for direct registry dispatch.
-/
private def canonicalizeActivityInput (task : ActivityTask) : ActivityTask :=
  { task with input := some task.inputD }

/--
Settlement for a body interrupted locally (worker shutdown) without any
server-side cancellation request.  The Temporal frontend rejects
`RespondActivityTaskCanceled` unless cancellation was requested first
(`unable to mark activity as canceled without activity being request canceled
first`), so this must settle through `RespondActivityTaskFailed`.  The
`WorkerShutdown` application-failure type and retryable flag match the failure
shape emitted by Temporal Core when a worker cannot finish an Activity during
shutdown.
-/
def locallyInterruptedReply : ActivityReply :=
  .failed {
    «message» := "Worker is shutting down and this activity did not complete in time"
    failure_info := some (.application_failure_info {
      «type» := "WorkerShutdown"
      non_retryable := false
    })
  }

/--
Milliseconds of one optional wire duration; non-positive values are treated
as unset, matching the proto convention that a zero duration means
"not configured".
-/
private def durationMilliseconds?
    (duration : Option _root_.google.protobuf.Duration) : Option Nat :=
  duration.bind fun duration =>
    if duration.seconds < 0 || duration.nanos < 0 ||
        duration.nanos >= 1_000_000_000 then
      none
    else
      let milliseconds := duration.seconds.toInt.toNat * 1000 +
        (duration.nanos.toInt.toNat + 999_999) / 1_000_000
      if milliseconds == 0 then none else some milliseconds

private abbrev HeartbeatSender :=
  Option Payloads → IO (Except
    Temporal.Worker.Liveness.HeartbeatFailure
    Temporal.Worker.Liveness.HeartbeatResponse)

private structure ActivityReceipt where
  monotonicMs : Nat
  wallNanos : Int

/-- Sample after registering every transferred token, before supplier callbacks
or payload retrieval. The owner settles a clock failure like any setup failure. -/
private def activityReceipt (effects : Temporal.Worker.Liveness.Effects) :
    IO (Option ActivityReceipt) := do
  try
    let monotonicMs ← effects.nowMilliseconds
    let timestamp ← Std.Time.Timestamp.now
    pure (some { monotonicMs, wallNanos := timestamp.val.toNanoseconds.val })
  catch _ => pure none

/-- Translate server attempt age once. Subsequent checks use monotonic time. -/
private def activityDeadline (task : ActivityTask) (receipt : ActivityReceipt) :
    Option Nat := do
  let timeout ← durationMilliseconds? task.start_to_close_timeout
  let age := match task.started_time with
    | none => 0
    | some started =>
        let nanos := started.seconds.toInt * 1000000000 + started.nanos.toInt
        (receipt.wallNanos - nanos).toNat / 1000000
  pure (receipt.monotonicMs + (timeout - age))

/-- Runtime-private evidence needed before the one terminal Activity RPC. -/
private structure ActivitySettlement where
  reply : ActivityReply
  lastHeartbeatDetails : Option Payloads := none
  suppressSettlement : Bool := false

/-- As with a timeout during execution, the server owns the terminal event. -/
private def expiredBeforeDispatch : ActivitySettlement := {
  reply := failureReply "Activity start-to-close deadline expired before dispatch"
  suppressSettlement := true
}

/-- One provisional turn shared by setup and the single Liveness body.
Expiry belongs to the attempt and survives replacement of the turn. -/
private structure ActivityStart where
  limiter : Option Temporal.Worker.ActivityRateLimiter.Limiter
  deadline : Option Nat
  effects : Temporal.Worker.Liveness.Effects
  pending : IO.Ref (Option Temporal.Worker.ActivityRateLimiter.Reservation)
  observedExpiry : IO.Ref Bool
  dispatched : IO.Ref Bool

private def ActivityStart.deadlineNowMilliseconds (start : ActivityStart) : IO Nat := do
  let now ← start.effects.nowMilliseconds
  if start.deadline.any (now >= ·) then start.observedExpiry.set true
  return now

private def cancellationSettlement? (shutdown serverCancellation : Grpc.Cancellation)
    (bodyCancellation : Option Grpc.Cancellation) :
    IO (Option ActivitySettlement) := do
  if ← serverCancellation.isCancelled then return some { reply := .canceled none }
  if ← shutdown.isCancelled then return some { reply := locallyInterruptedReply }
  if let some token := bodyCancellation then
    if ← token.isCancelled then
      return some { reply := failureReply "Activity canceled before dispatch" }
  pure none

private def ActivityStart.interruption? (start : ActivityStart)
    (shutdown serverCancellation : Grpc.Cancellation)
    (bodyCancellation : Option Grpc.Cancellation := none) :
    IO (Option ActivitySettlement) := do
  if let some early ← cancellationSettlement? shutdown serverCancellation bodyCancellation then
    return some early
  if ← start.observedExpiry.get then return some expiredBeforeDispatch
  pure none

/-- Check cancellation on both sides of the configurable deadline clock.
Only observed expiry lets us suppress settlement for the token. -/
private def ActivityStart.preDispatchSettlement? (start : ActivityStart)
    (shutdown serverCancellation : Grpc.Cancellation)
    (receipt : Option ActivityReceipt := none)
    (bodyCancellation : Option Grpc.Cancellation := none) :
    IO (Option ActivitySettlement) := do
  if let some early ← cancellationSettlement? shutdown serverCancellation bodyCancellation then
    return some early
  let some cutoff := start.deadline | return none
  -- Reject a token that arrived with no time left. For an attempt that
  -- expires later, leave the terminal event to the server timeout.
  if receipt.any (·.monotonicMs >= cutoff) then
    return some { reply := failureReply "Activity start-to-close deadline expired on receipt" }
  let now? ← try some <$> start.deadlineNowMilliseconds catch _ => pure none
  if let some early ← start.interruption? shutdown serverCancellation bodyCancellation then
    return some early
  if now?.isNone then
    return some { reply := failureReply "Could not read the Activity deadline clock" }
  pure none

private def reportHeartbeatFailure
    (effects : Temporal.Worker.Liveness.Effects) (detail : String) : IO Unit := do
  try effects.reportHeartbeatFailure detail catch _ => pure ()

/-- Flush the one latest unsent record before a legal canceled response. -/
private def flushPendingHeartbeat
    (sendHeartbeat : HeartbeatSender)
    (effects : Temporal.Worker.Liveness.Effects)
    (pending : Option (Option Payloads)) : IO Bool := do
  let some details := pending | return false
  let response : Except Temporal.Worker.Liveness.HeartbeatFailure
      Temporal.Worker.Liveness.HeartbeatResponse ← try
    sendHeartbeat details
  catch _ =>
    pure (.error (.other "the Activity heartbeat callback threw"))
  match response with
  | .ok _ => pure false
  | .error .notFound => pure true
  | .error (.other detail) =>
      reportHeartbeatFailure effects
        s!"could not flush Temporal Activity heartbeat: {detail}"
      pure false

private def rateAdmissionFailure : ActivitySettlement :=
  { reply := failureReply "Could not wait for Activity rate admission" }

private def ActivityStart.release (start : ActivityStart) : BaseIO Unit := do
  if let some turn ← start.pending.swap none then turn.releaseUnused

private def ActivityStart.deadlineNowNanos (start : ActivityStart) : IO Nat := do
  pure ((← start.deadlineNowMilliseconds) * 1000000)

private def ActivityStart.reserve (start : ActivityStart)
    (cancellations : Array Grpc.Cancellation) : IO Unit := do
  if let some limiter := start.limiter then
    -- Each attempt uses the original receipt deadline and its clock.
    start.pending.set (← limiter.reserveUntil (deadlineNanos := start.deadline.map (· * 1000000))
      (deadlineNowNanos := some start.deadlineNowNanos) (cancellations := cancellations))

/-- Reacquire superseded turns within this body so its timeout can interrupt
the wait. Only a successful claim authorizes a rate-limited handler call. -/
private def ActivityStart.dispatch (start : ActivityStart)
    (serverCancellation : Grpc.Cancellation) (context : ActivityContext)
    (body : ActivityContext → IO (Except String ActivityReply)) :
    IO (Except ActivitySettlement (Except String ActivityReply)) := do
  let shutdown := context.shutdown
  let cancellations := #[serverCancellation, shutdown, context.cancellation]
  let reject (fallback : ActivitySettlement) := do
    let early ← start.interruption? shutdown serverCancellation (some context.cancellation)
    pure (some (early.getD fallback))
  let prepare : IO (Option ActivitySettlement) := do
    repeat
      if let some early ← start.preDispatchSettlement? shutdown serverCancellation
          (bodyCancellation := some context.cancellation) then return some early
      if start.limiter.isNone then return none
      let some turn ← start.pending.swap none
        | return ← reject { reply := locallyInterruptedReply }
      match ← turn.claim cancellations (deadlineNanos := start.deadline.map (· * 1000000))
          (deadlineNowNanos := some start.deadlineNowNanos) with
      | .claimed => return none
      | .expired => return ← reject expiredBeforeDispatch
      | .cancelled => return ← reject { reply := locallyInterruptedReply }
      | .superseded => start.reserve cancellations
  let rejected ← try prepare catch _ => reject rateAdmissionFailure
  if let some early := rejected then
    start.release
    return .error early
  start.dispatched.set true
  Except.ok <$> body context

/--
Own every Activity handler, including low-level `Handlers.activity` callbacks.
The body receives an asynchronous user-driven heartbeat recorder and one exact
cancellation token. A cancellation notification never fabricates the body's
terminal choice; this boundary only rejects canceled settlement when Temporal
did not authorize it and suppresses replies for tokens known to be gone.
-/
private def superviseActivity
    (task : ActivityTask)
    (temporalNamespace taskQueue workerIdentity : String)
    (shutdown : Grpc.Cancellation)
    (serverCancellation : Grpc.Cancellation)
    (start : ActivityStart)
    (sendHeartbeat : HeartbeatSender)
    (logger : Option Temporal.Logging.Logger)
    (body : ActivityContext → IO (Except String ActivityReply))
    (defaultThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultHeartbeatThrottleMilliseconds)
    (maximumThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.maximumHeartbeatThrottleMilliseconds)
    (localTimeoutBufferMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultLocalActivityTimeoutBufferMilliseconds) :
    IO ActivitySettlement := do
  let effects := start.effects
  let interrupted := start.interruption? shutdown serverCancellation
  let supervise := Temporal.Worker.Liveness.execute shutdown sendHeartbeat
    (fun record cancellationInfo cancellation =>
      start.dispatch serverCancellation {
        task
        temporalNamespace
        taskQueue
        workerIdentity
        shutdown
        cancellation
        cancellationInfo
        logger
        heartbeat := fun details => do
          if ← record details then
            pure (.ok ())
          else
            pure (.error (.localFailure .activityHandler
              "cannot heartbeat a settled Temporal Activity"))
      } body)
    effects
    (serverCancellation := some serverCancellation)
    (heartbeatTimeoutMilliseconds :=
      durationMilliseconds? task.heartbeat_timeout)
    (startToCloseDeadlineMilliseconds := start.deadline)
    (localTimeoutBufferMilliseconds := localTimeoutBufferMilliseconds)
    (defaultThrottleMilliseconds := defaultThrottleMilliseconds)
    (maximumThrottleMilliseconds := maximumThrottleMilliseconds)
  let owned ← try
    try start.reserve #[serverCancellation, shutdown] catch _ =>
      return (← interrupted).getD rateAdmissionFailure
    if let some early ← start.preDispatchSettlement? shutdown serverCancellation then
      return early
    if start.limiter.isSome && (← start.pending.get).isNone then
      return (← interrupted).getD { reply := locallyInterruptedReply }
    supervise
  finally
    -- Also cover clock failures and a Liveness body that never started.
    start.release
  let settled ← match owned with
    | .ok settled => pure settled
    | .error error =>
        if !(← start.dispatched.get) then
          if let some early ← interrupted then return early
        return { reply := failureReply s!"Temporal activity liveness failed: {repr error}" }
  let latest := settled.latest.map fun details => details.getD {}
  let reply ← match settled.body with
    | .error early => return { early with
        suppressSettlement := early.suppressSettlement || settled.suppressSettlement }
    | .ok (.ok reply) => pure reply
    | .ok (.error detail) => pure (failureReply detail)
  let primary? := settled.interruption.map (·.primary)
  if settled.suppressSettlement then
    return {
      reply
      lastHeartbeatDetails := latest
      suppressSettlement := true
    }
  match reply with
  | .willCompleteAsync =>
      pure {
        reply := .willCompleteAsync
        lastHeartbeatDetails := latest
        suppressSettlement := true
      }
  | .canceled details =>
      if primary?.any (fun reason => reason.isServerControl) then
        let suppress ← flushPendingHeartbeat sendHeartbeat effects settled.pending
        pure {
          reply := .canceled details
          lastHeartbeatDetails := latest
          suppressSettlement := suppress
        }
      else if primary? == some .workerShutdown then
        pure {
          reply := locallyInterruptedReply
          lastHeartbeatDetails := latest
        }
      else
        pure {
          reply := .failed
            (Temporal.Payloads.failureOfError (.canceled details))
          lastHeartbeatDetails := latest
        }
  | .failed failure =>
      pure {
        reply := .failed failure
        lastHeartbeatDetails := latest
      }
  | .completed result =>
      pure {
        reply := .completed result
        lastHeartbeatDetails := latest
      }

/--
One registered activity handler: decoded input, the runtime context, and the
fresh liveness-owned cancellation for exactly this body.  The error channel
accepts a plain `String` (message-only failure) or a structured
`Temporal.Payloads.ActivityFailure` carrying failure type, non-retryability,
details, and an optional next-retry delay. An explicit `.canceled` error carries
canceled failure metadata; the liveness supervisor separately ensures that a
server-canceled reply is sent only after Temporal requested cancellation.
-/
abbrev ActivityHandler (Input Output : Type) :=
  Input → ActivityContext → Grpc.Cancellation →
    IO (Except Temporal.Payloads.ActivityError Output)

/-- Result of a handler which may transfer completion to an external owner. -/
inductive AsyncActivityResult (Output : Type) where
  | completed (output : Output)
  /-- The handler transferred `ActivityContext.task.task_token` externally. -/
  | willCompleteAsync

/-- Typed handler that can deliberately suppress automatic Worker settlement. -/
abbrev AsyncActivityHandler (Input Output : Type) :=
  Input → ActivityContext → Grpc.Cancellation →
    IO (Except Temporal.Payloads.ActivityError (AsyncActivityResult Output))

private structure ActivityEntry where
  name : String
  run : ActivityContext → Payloads → IO ActivityReply

structure Registry where
  private mk ::
  private entries : Array ActivityEntry
  private livenessEffects : Temporal.Worker.Liveness.Effects

namespace Registry

/--
An empty registry. `livenessEffects` is a deterministic-test seam consumed by
the runtime owner assembled from this registry.
-/
def empty
    (livenessEffects : Temporal.Worker.Liveness.Effects := {}) : Registry :=
  .mk #[] livenessEffects

def names (registry : Registry) : Array String :=
  registry.entries.map (·.name)

/--
Register one typed activity.  Returns `none` for a blank/unsafe name or a
duplicate registration; routing must stay unambiguous.
-/
private def registerConverted?
    (registry : Registry) (name : String)
    (decode : Payloads → Except String Input)
    (encode : Output → Except String Payloads)
    (handler : ActivityHandler Input Output) : Option Registry :=
  if !Temporal.Identifiers.isSafeNonBlank name ||
      registry.entries.any (·.name == name) then
    none
  else
    some (.mk
      (registry.entries.push {
        name
        run := fun context input => do
          match decode input with
          | .error error =>
              pure (failureReply s!"{name} payload was invalid: {error}")
          | .ok decoded =>
              match ← handler decoded context context.cancellation with
              | .ok output =>
                  match encode output with
                  | .ok encoded => pure (.completed (some encoded))
                  | .error error =>
                      pure (failureReply s!"{name} result encoding failed: {error}")
              | .error (.canceled details) => pure (.canceled details)
              | .error error =>
                  pure (.failed (Temporal.Payloads.failureOfError error))
      })
      registry.livenessEffects)

private def registerAsyncConverted?
    (registry : Registry) (name : String)
    (decode : Payloads → Except String Input)
    (encode : Output → Except String Payloads)
    (handler : AsyncActivityHandler Input Output) : Option Registry :=
  if !Temporal.Identifiers.isSafeNonBlank name ||
      registry.entries.any (·.name == name) then
    none
  else
    some (.mk
      (registry.entries.push {
        name
        run := fun context input => do
          match decode input with
          | .error error =>
              pure (failureReply s!"{name} payload was invalid: {error}")
          | .ok decoded =>
              match ← handler decoded context context.cancellation with
              | .ok (.completed output) =>
                  match encode output with
                  | .ok encoded => pure (.completed (some encoded))
                  | .error error =>
                      pure (failureReply s!"{name} result encoding failed: {error}")
              | .ok .willCompleteAsync => pure .willCompleteAsync
              | .error (.canceled details) => pure (.canceled details)
              | .error error =>
                  pure (.failed (Temporal.Payloads.failureOfError error))
      })
      registry.livenessEffects)

def register?
    (registry : Registry) (name : String)
    (decode : Payloads → Except Temporal.Payloads.Error Input)
    (encode : Output → Payloads)
    (handler : ActivityHandler Input Output) : Option Registry :=
  registry.registerConverted? name
    (fun payloads => decode payloads |>.mapError fun error => toString (repr error))
    (fun output => pure (encode output)) handler

/-- Register a typed Activity whose handler may transfer its task token. -/
def registerAsync?
    (registry : Registry) (name : String)
    (decode : Payloads → Except Temporal.Payloads.Error Input)
    (encode : Output → Payloads)
    (handler : AsyncActivityHandler Input Output) : Option Registry :=
  registry.registerAsyncConverted? name
    (fun payloads => decode payloads |>.mapError fun error => toString (repr error))
    (fun output => pure (encode output)) handler

/--
Register one shared typed Activity definition. Name validation, duplicate
handling, codec dispatch, and result encoding are exactly those of `register?`.
-/
def registerDefinition?
    (registry : Registry)
    (definition : Temporal.Activity.Definition Input Output)
    (handler : ActivityHandler Input Output) : Option Registry :=
  registry.registerConverted? definition.name
    (fun payloads => definition.inputConverter.decode payloads
      |>.mapError fun error => toString (repr error))
    (fun output => definition.outputConverter.encode output
      |>.mapError fun error => toString (repr error))
    handler

/--
Register a shared typed Activity whose handler may transfer the opaque task
token to an external completer. Returning `.willCompleteAsync` releases Worker
capacity without sending a terminal Activity response.
-/
def registerAsyncDefinition?
    (registry : Registry)
    (definition : Temporal.Activity.Definition Input Output)
    (handler : AsyncActivityHandler Input Output) : Option Registry :=
  registry.registerAsyncConverted? definition.name
    (fun payloads => definition.inputConverter.decode payloads
      |>.mapError fun error => toString (repr error))
    (fun output => definition.outputConverter.encode output
      |>.mapError fun error => toString (repr error))
    handler

/--
Route one polled activity task.  This dispatcher is exception-total at the
worker boundary: every malformed task, unroutable activity type, or local body
failure is represented as a terminal task reply.
-/
def dispatch
    (registry : Registry) (context : ActivityContext) :
    IO (Except String ActivityReply) := do
  let reply ← try
    let task := canonicalizeActivityInput context.task
    let context := { context with task }
    let input := task.inputD
    match task.activity_type with
    | none => pure (failureReply "Temporal activity omitted its type")
    | some activity =>
        match registry.entries.find? (·.name == activity.name) with
        | some entry => entry.run context input
        | none =>
            pure (failureReply
              s!"unsupported Temporal activity type '{activity.name}'")
  catch _ =>
    pure (failureReply "the Temporal activity registry failed unexpectedly")
  pure (.ok reply)

end Registry

/-- Assemble a worker with both Workflow and Activity polling enabled. -/
def Handlers.ofRegistry
    (supportedWorkflowTypes : Option (Array String))
    (workflowHandler : WorkflowTaskHandler)
    (registry : Registry) : Handlers := {
  pollerMode := .workflowAndActivity
  supportedWorkflowTypes
  workflow := workflowHandler.handle
  workflowWithContext? := workflowHandler.handleWithContext?
  startRetained? := workflowHandler.startRetained?
  startRetainedWithContext? := workflowHandler.startRetainedWithContext?
  requiresRetainedWorkflowTasks :=
    workflowHandler.requiresRetainedWorkflowTasks
  activity := registry.dispatch
  activityLivenessEffects := registry.livenessEffects
}

/--
Assemble an Activity-only worker. No Workflow handler is required, and the
runtime never creates a Workflow poller for these handlers.
-/
def Handlers.ofActivityRegistry
    (registry : Registry)
    (supportedWorkflowTypes : Option (Array String) := none) : Handlers := {
  pollerMode := .activityOnly
  supportedWorkflowTypes
  workflow := fun _ => pure (.error (.message
    "an Activity-only worker cannot handle Workflow Tasks"))
  activity := registry.dispatch
  activityLivenessEffects := registry.livenessEffects
}

/--
Assemble a Workflow-only worker. No Activity registry is required, and the
runtime never creates an Activity poller for these handlers.
-/
def Handlers.ofWorkflowHandler
    (workflowHandler : WorkflowTaskHandler)
    (supportedWorkflowTypes : Option (Array String) := none) : Handlers := {
  pollerMode := .workflowOnly
  supportedWorkflowTypes
  workflow := workflowHandler.handle
  workflowWithContext? := workflowHandler.handleWithContext?
  startRetained? := workflowHandler.startRetained?
  startRetainedWithContext? := workflowHandler.startRetainedWithContext?
  requiresRetainedWorkflowTasks :=
    workflowHandler.requiresRetainedWorkflowTasks
  activity := fun _ => pure (.error
    "a Workflow-only worker cannot handle Activity Tasks")
}

/-- Add Nexus operation polling and dispatch to an existing Worker topology. -/
def Handlers.withNexus
    (handlers : Handlers)
    (registry : Temporal.Worker.Nexus.Registry) : Handlers :=
  { handlers with nexus := some registry }

/-- Assemble a Nexus-only worker with no Workflow or Activity polling. -/
def Handlers.ofNexusRegistry
    (registry : Temporal.Worker.Nexus.Registry) : Handlers := {
  pollerMode := .nexusOnly
  workflow := fun _ => pure (.error (.message
    "a Nexus-only worker cannot handle Workflow Tasks"))
  activity := fun _ => pure (.error
    "a Nexus-only worker cannot handle Activity Tasks")
  nexus := some registry
}

/-!
## Activity ownership supervision
-/

/--
Read-only evidence about the activity supervisor's exact capacity and sequence
ownership. The production mutex stores the same fields together with a proof
of `Invariant`; this projection is not a detached accounting model.
-/
structure ActivitySupervisorSnapshot where
  configuredCapacity : Nat
  nextSequence : Nat
  owned : Nat
  activeSequences : List Nat
  /-- Capacity held by a poll before it acquires a task token. -/
  reservedSequences : List Nat := []
  pendingSequences : List Nat
  claimedSequences : List Nat
deriving BEq, Repr

namespace ActivitySupervisorSnapshot

def valid (snapshot : ActivitySupervisorSnapshot) : Bool :=
  snapshot.configuredCapacity != 0 &&
  snapshot.nextSequence != 0 &&
  decide snapshot.activeSequences.Nodup &&
  decide snapshot.reservedSequences.Nodup &&
  decide snapshot.pendingSequences.Nodup &&
  decide snapshot.claimedSequences.Nodup &&
  snapshot.reservedSequences.all
    (fun sequence => !snapshot.pendingSequences.contains sequence) &&
  snapshot.reservedSequences.all
    (fun sequence => !snapshot.claimedSequences.contains sequence) &&
  snapshot.pendingSequences.all
    (fun sequence => !snapshot.claimedSequences.contains sequence) &&
  snapshot.reservedSequences.all
    (fun sequence => snapshot.activeSequences.contains sequence) &&
  snapshot.pendingSequences.all
    (fun sequence => snapshot.activeSequences.contains sequence) &&
  snapshot.claimedSequences.all
    (fun sequence => snapshot.activeSequences.contains sequence) &&
  snapshot.activeSequences.all
    (fun sequence =>
      snapshot.reservedSequences.contains sequence ||
        snapshot.pendingSequences.contains sequence ||
        snapshot.claimedSequences.contains sequence) &&
  snapshot.activeSequences.length == snapshot.owned &&
  decide (snapshot.owned ≤ snapshot.configuredCapacity) &&
  snapshot.activeSequences.all
    (fun sequence => sequence < snapshot.nextSequence) &&
  snapshot.reservedSequences.all
    (fun sequence => sequence < snapshot.nextSequence) &&
  snapshot.pendingSequences.all
    (fun sequence => sequence < snapshot.nextSequence) &&
  snapshot.claimedSequences.all
    (fun sequence => sequence < snapshot.nextSequence)

/--
Every active owner maps to exactly one reserved, pending, or reaper-claimed
slot. Reserved slots prove capacity before task-token transfer but are invisible
to the reaper; promotion to pending makes the concrete publication joinable.
Those custody sets are unique and pairwise disjoint; active ownership is
capacity bounded and drawn strictly below the next fresh sequence.
`nextSequence` starts positive and can only advance across checked state
publications.
-/
def Invariant (snapshot : ActivitySupervisorSnapshot) : Prop :=
  snapshot.valid = true

/--
A checked successor preserves configured capacity and the fresh-sequence
frontier. New capacity enters reserved at or above the previous frontier;
reserved owners may remain reserved, promote to pending, or release before a
task token is acquired. Pending owners may only remain pending or move to
claimed, claimed owners cannot move backward, and a published active owner may
retire only if the previous state already carried its claimed concrete slot.
-/
def validSuccessor
    (previous candidate : ActivitySupervisorSnapshot) : Bool :=
  previous.valid &&
  candidate.valid &&
  candidate.configuredCapacity == previous.configuredCapacity &&
  decide (previous.nextSequence ≤ candidate.nextSequence) &&
  candidate.activeSequences.all
    (fun sequence =>
      previous.activeSequences.contains sequence ||
        decide (previous.nextSequence ≤ sequence)) &&
  candidate.reservedSequences.all
    (fun sequence =>
      previous.reservedSequences.contains sequence ||
        decide (previous.nextSequence ≤ sequence)) &&
  candidate.pendingSequences.all
    (fun sequence =>
      previous.pendingSequences.contains sequence ||
        previous.reservedSequences.contains sequence) &&
  candidate.claimedSequences.all
    (fun sequence =>
      previous.claimedSequences.contains sequence ||
        previous.pendingSequences.contains sequence) &&
  previous.activeSequences.all
    (fun sequence =>
      candidate.activeSequences.contains sequence ||
        previous.reservedSequences.contains sequence ||
        previous.claimedSequences.contains sequence)

end ActivitySupervisorSnapshot

structure Effects where
  sleepMs : Nat → IO Unit := fun milliseconds =>
    IO.sleep (UInt32.ofNat milliseconds)
  /-- Host identity sampled for canonical Worker heartbeat visibility. -/
  workerHostName : IO String := Std.Async.System.getHostName
  /-- Process identity sampled for canonical Worker heartbeat visibility. -/
  workerProcessId : IO UInt32 := do pure (← IO.Process.getPID)
  /-- Operating-system identity sampled for canonical Worker environment visibility. -/
  workerSystemInfo : IO Std.Async.System.OSInfo :=
    Std.Async.System.getSystemInfo
  /-- Read one hosting-environment marker for Worker visibility. -/
  workerEnvironmentVariable : String → IO (Option String) :=
    Std.Async.System.getEnvVar
  /-- Detect the conventional Docker filesystem marker. -/
  workerDockerEnvironment : IO Bool :=
    System.FilePath.pathExists "/.dockerenv"
  /-- Current host memory utilization normalized to the canonical [0, 1] range. -/
  workerHostMemoryUsage : IO Float32 := do
    let total := UInt64.toNat (← Std.Internal.UV.System.totalMemory)
    let free := UInt64.toNat (← Std.Internal.UV.System.freeMemory)
    if total == 0 then return 0.0
    let used := total - min total free
    pure (used.toFloat32 / total.toFloat32)
  /-- Cumulative per-core CPU times used to derive canonical host utilization. -/
  workerCPUInfo : IO (Array Std.Async.System.CPUInfo) :=
    Std.Async.System.getCPUInfo
  /--
  Observation before a configured Workflow poller publishes its readiness.
  Production is inert; deterministic ownership tests may gate one indexed
  poller to prove that aggregate readiness waits for every loop.
  -/
  beforeWorkflowPollerStart : Nat → IO Unit := fun _ => pure ()
  /-- Allocate one indexed Workflow poller behind the worker publication gate. -/
  spawnWorkflowPoller :
      Nat → IO (Except Error Unit) →
        IO (Task (Except IO.Error (Except Error Unit))) :=
    fun _ action => IO.asTask action Task.Priority.dedicated
  /-- Observation before one configured Activity poller publishes readiness. -/
  beforeActivityPollerStart : Nat → IO Unit := fun _ => pure ()
  /-- Allocate one indexed Activity poller behind the worker publication gate. -/
  spawnActivityPoller :
      Nat → IO (Except Error Unit) →
        IO (Task (Except IO.Error (Except Error Unit))) :=
    fun _ action => IO.asTask action Task.Priority.dedicated
  /-- Observation before one configured Nexus poller publishes readiness. -/
  beforeNexusPollerStart : Nat → IO Unit := fun _ => pure ()
  /-- Allocate one indexed Nexus poller behind the worker publication gate. -/
  spawnNexusPoller :
      Nat → IO (Except Error Unit) →
        IO (Task (Except IO.Error (Except Error Unit))) :=
    fun _ action => IO.asTask action Task.Priority.dedicated
  spawnActivity :
      IO (Except Error Unit) →
        IO (Task (Except IO.Error (Except Error Unit))) :=
    fun action => IO.asTask action Task.Priority.dedicated
  /--
  Observation immediately before an Activity owner waits on full capacity.
  The production default is inert; deterministic supervisor tests use this
  scheduling boundary without changing reservation state.
  -/
  beforeActivityCapacityWait : IO Unit := pure ()
  /--
  A fail-closed audit hook over immutable supervisor evidence. Production
  accepts every successor that satisfies `validSuccessor`; tests and embedders
  may reject a transition to exercise containment without access to the mutex
  state or its concrete promises/tasks.
  -/
  auditActivitySupervisorSuccessor :
      ActivitySupervisorSnapshot → ActivitySupervisorSnapshot → Bool :=
    fun _ _ => true
  /--
  Visible report for one abandoned terminal activity settlement.  The Java
  Temporal SDK never kills the worker when a terminal respond RPC is rejected
  (`RespondActivityTaskCompleted/Failed/Canceled` errors are logged and
  dropped; NOT_FOUND after an activity timeout is routine); the task is then
  resolved server-side by its heartbeat/schedule timeouts, which fail the
  activity visibly in the workflow.  The default writes to stderr so an
  unwired embedder can never drop the report silently.
  -/
  reportAbandonedActivitySettlement : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /-- Visible report for one rejected terminal Nexus settlement. -/
  reportAbandonedNexusSettlement : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /-- Visible report for a rejected periodic Worker heartbeat. -/
  reportWorkerHeartbeatFailure : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /-- Visible report when server-side sticky routing could not be cleared. -/
  reportStickyResetFailure : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /-- Report a rejected shutdown notification or failed post-settlement cleanup. -/
  reportWorkerShutdownFailure : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /-- Visible report for a non-durable Workflow execution warning. -/
  reportWorkflowWarning : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()
  /--
  Visible report for one worker connection-generation rebuild.  The Java
  Temporal SDK's poller (`io.temporal.internal.worker.Poller`) logs a poll
  failure and keeps polling after a backoff; a transport failure never
  terminates the worker or the process.  The default writes to stderr so an
  unwired embedder can never drop the report silently.
  -/
  reportWorkerReconnect : String → IO Unit :=
    fun detail => do
      try IO.eprintln detail catch _ => pure ()

/--
Universe-small monomorphic generation runner.  Production supplies
`Owner.withWorkerGeneration`; deterministic tests can prove that the callback
remains live until every owned poll/task has joined.
-/
abbrev GenerationRunner :=
  (Service → IO (Except Error Unit)) →
    IO (Except Grpc.CallError (Except Error Unit))

/--
Sticky Workflow execution settings for one Worker owner. The queue name is a
worker-instance queue, distinct from the registered normal task queue.
-/
structure StickyConfig where
  taskQueue : String
  maxCachedWorkflows : Nat := 1000
  scheduleToStartTimeoutSeconds : Nat := 5
  /-- Number of the existing Workflow poller budget assigned to sticky work. -/
  pollerCount : Nat := 1

/--
Worker Deployment routing policy. The generated API message is sent unchanged
on every applicable poll and task settlement. A Workflow reply can override the
default behavior, allowing pinned and auto-upgrade Workflow types on one worker.

`VERSIONED` requires a safe nonblank deployment name and build ID. Its default
may be `UNSPECIFIED` only when each Workflow registration or low-level reply
selects `PINNED` or `AUTO_UPGRADE`. `UNVERSIONED` permits omitted identifiers
but requires an `UNSPECIFIED` default and Workflow reply behavior.
-/
structure WorkerDeploymentConfig where
  /-- Canonical options propagated without constructing deprecated aliases. -/
  options : WorkerDeploymentOptions
  /-- Fallback used when a Workflow type leaves its behavior unspecified. -/
  defaultVersioningBehavior : WorkflowVersioningBehavior :=
    .VERSIONING_BEHAVIOR_UNSPECIFIED

/-- Exact lifecycle acquired from one successfully started Worker plugin. -/
structure PluginInstance where
  stop : IO (Except String Unit)

/-- Immutable identity supplied to every plugin for one Worker owner. -/
structure PluginContext where
  workerInstanceKey : String
  temporalNamespace : String
  taskQueue : String
  workerIdentity : String
deriving BEq, Inhabited, Repr

/--
Worker extension started after the Worker has published readiness. Runtime
owns successful instances and stops them in reverse declaration order.
-/
structure Plugin where
  name : String
  /-- Version published through canonical Worker heartbeat visibility. -/
  version : String := ""
  start : PluginContext → IO (Except String PluginInstance)

private inductive WorkflowPollKind where
  | normal
  | sticky (config : StickyConfig)

private structure WorkflowCacheMetrics where
  hits : IO.Ref Nat
  misses : IO.Ref Nat

private structure PollSuccessMetrics where
  workflow : IO.Ref (Option _root_.google.protobuf.Timestamp)
  stickyWorkflow : IO.Ref (Option _root_.google.protobuf.Timestamp)
  activity : IO.Ref (Option _root_.google.protobuf.Timestamp)
  nexus : IO.Ref (Option _root_.google.protobuf.Timestamp)

private structure CpuSnapshot where
  total : Nat
  idle : Nat

private structure TaskMetricsSnapshot where
  totalProcessed : Nat := 0
  totalFailed : Nat := 0
  intervalProcessed : Nat := 0
  intervalFailed : Nat := 0

private structure TaskMetrics where
  state : IO.Ref TaskMetricsSnapshot

private def TaskMetrics.record (metrics : TaskMetrics) (failed : Bool) : IO Unit :=
  metrics.state.modify fun snapshot => {
    totalProcessed := snapshot.totalProcessed + 1
    totalFailed := snapshot.totalFailed + if failed then 1 else 0
    intervalProcessed := snapshot.intervalProcessed + 1
    intervalFailed := snapshot.intervalFailed + if failed then 1 else 0
  }

private def TaskMetrics.heartbeat (metrics : TaskMetrics) : IO TaskMetricsSnapshot :=
  metrics.state.modifyGet fun snapshot =>
    (snapshot, { snapshot with intervalProcessed := 0, intervalFailed := 0 })

structure Runtime where
  service : Service
  /-- Production owner whose exact connection generation encloses the worker. -/
  connection : Option Temporal.Worker.Connection.Owner := none
  /--
  Expected immutable server namespace ID.  Empty (the default) resolves the
  identity from the first connection generation's DescribeNamespace and pins
  that observation; nonempty pins the expectation a priori.  Either way,
  every subsequent generation must prove the same identity and a mismatch
  stays fatal.
  -/
  namespaceIdentity : String := ""
  /--
  Trusted direct-test seam for durable Core feature-flag negotiation.
  Production resolves this capability on every retained connection generation.
  -/
  sdkMetadataSupported : Bool := true
  /--
  Generation-local namespace support for paginated Workflow Task completions.
  Production replaces this deterministic default after every namespace probe.
  -/
  workflowTaskCompletionPaginationSupported : Bool := false
  /--
  Generation-local maximum cumulative encoded size of standalone Commands the
  server buffers across intermediate completion pages. The pagination-capable
  service currently exposes its per-Workflow-Task buffer setting through this
  field and charges each intermediate Command's standalone protobuf-encoded
  size. Zero disables this buffer cap; it does not disable pagination.
  -/
  workflowTaskCompletionSizeLimitError : Nat := 0
  /-- Generation-local namespace support for Worker heartbeat publication. -/
  workerHeartbeatsSupported : Bool := false
  /-- Generation-local support for the system Worker Command queue. -/
  workerCommandsSupported : Bool := false
  /-- Generation-local support for server-completed outstanding polls. -/
  workerPollCompleteOnShutdownSupported : Bool := false
  /-- Generation-local default enrollment into server-advised poller scaling. -/
  pollerAutoscalingAutoEnrollSupported : Bool := false
  /-- Generation-local support for safe autoscaled empty-poll reclamation. -/
  pollerAutoscalingSupported : Bool := false
  /--
  Local transport ceiling for one encoded Workflow Task completion request.
  This stays stable across connection generations.
  -/
  workflowTaskCompletionMaximumRequestBytes : Nat :=
    Grpc.defaultMaxMessageBytes
  /-- Deterministic retained-scope seam; production uses `connection`. -/
  runWorkerGenerationForTest : Option GenerationRunner := none
  /-- True only while the worker is running inside an exact retained scope. -/
  exactGeneration : Bool := false
  temporalNamespace : String
  taskQueue : String
  identity : String
  /-- Namespace/client-shared routing for commands targeting active Activities. -/
  workerCommands : Option Temporal.Worker.WorkerCommands.Registry := none
  /-- Connection-shared owner for the namespace's system Nexus poller. -/
  workerCommandPoller : Option Temporal.Worker.WorkerCommandPoller.Manager := none
  /-- Namespace-unique SDK-owned identity for this Worker instance. -/
  workerInstanceKey : String := ""
  /-- Period between Worker heartbeat snapshots when the namespace supports it. -/
  workerHeartbeatIntervalMilliseconds : Nat := 30000
  /-- Modern Worker Deployment identity and default Workflow routing policy. -/
  deployment : Option WorkerDeploymentConfig := none
  handlers : Handlers
  effects : Effects := {}
  /-- Structured logger shared by Worker, Workflow, Activity, and Nexus paths. -/
  logger : Option Temporal.Logging.Logger := none
  plugins : Array Plugin := #[]
  /-- External payload storage applied at Worker task transport boundaries. -/
  externalStorage : Option Temporal.ExternalStorage.Config := none
  /-- Coherent Worker admission policy; mutually exclusive with loose suppliers. -/
  tuner : Option Temporal.Worker.SlotSupplier.Tuner := none
  maxConcurrentActivities : Nat := 512
  /-- Activity admission supplier; absent selects the fixed configured maximum. -/
  activitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  /--
  Maximum Activity slots reserved eagerly by one Workflow Task completion;
  zero disables eager Activity requests.
  -/
  maxEagerActivityReservationsPerWorkflowTask : Nat := 3
  /-- Maximum Local Activity attempts executing across all Workflow Tasks. -/
  maxConcurrentLocalActivities : Nat := 100
  /-- Local Activity admission supplier; absent selects the fixed maximum. -/
  localActivitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  /-- Optional start-rate limit for Local Activity attempts in this Worker. -/
  workerLocalActivitiesPerSecond : Option Float := none
  /-- Number of Activity long polls owned concurrently by this Worker. -/
  maxConcurrentActivityPollers : Nat := 1
  /-- Optional server-managed dispatch limit for this Activity task queue. -/
  taskQueueActivitiesPerSecond : Option Float := none
  /-- Optional start-rate limit for polled Activities in this Worker process. -/
  workerActivitiesPerSecond : Option Float := none
  /-- Enable server-advised normal Workflow poll scaling from this minimum. -/
  workflowPollerScalingMinimum : Option Nat := none
  /-- Enable server-advised Activity poll scaling from this minimum. -/
  activityPollerScalingMinimum : Option Nat := none
  /-- Enable server-advised Nexus poll scaling from this minimum. -/
  nexusPollerScalingMinimum : Option Nat := none
  /-- Number of Nexus long polls and maximum concurrent Nexus handlers. -/
  maxConcurrentNexusPollers : Nat := 1
  /-- Nexus admission supplier; absent selects the fixed configured maximum. -/
  nexusSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  private nexusSlotsIssued : Option (IO.Ref Nat) := none
  /-- Maximum concurrently polled or executing Workflow Tasks. -/
  maxConcurrentWorkflowTasks : Nat := 1
  /-- Workflow Task admission supplier; absent selects the fixed maximum. -/
  workflowSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  private workflowSlotsIssued : Option (IO.Ref Nat) := none
  /-- Aggregation interval when an Activity task has no heartbeat timeout. -/
  defaultActivityHeartbeatThrottleMilliseconds : Nat :=
    Temporal.Worker.Liveness.defaultHeartbeatThrottleMilliseconds
  /-- Hard upper bound for one Activity heartbeat aggregation interval. -/
  maximumActivityHeartbeatThrottleMilliseconds : Nat :=
    Temporal.Worker.Liveness.maximumHeartbeatThrottleMilliseconds
  /-- Grace which keeps local Activity timers behind server timeout ownership. -/
  localActivityTimeoutBufferMilliseconds : Nat :=
    Temporal.Worker.Liveness.defaultLocalActivityTimeoutBufferMilliseconds
  /-- Optional retained-session and sticky-routing configuration. -/
  sticky : Option StickyConfig := none
  /-- A transferred task only needs one normal poller, even with a sticky cache. -/
  private singleWorkflowPoller : Bool := false
  private workflowPollKind : WorkflowPollKind := .normal
  private workflowCache : Option
    (Temporal.Worker.WorkflowCache.Cache CachedWorkflow) := none
  /-- Process-lifetime cache accounting shared across connection generations. -/
  private workflowCacheMetrics : Option WorkflowCacheMetrics := none
  /-- Process-lifetime successful-poll times shared across connection generations. -/
  private pollSuccessMetrics : Option PollSuccessMetrics := none
  /-- Process-lifetime CPU baseline shared across connection generations. -/
  private cpuSample : Option (IO.Ref (Option CpuSnapshot)) := none
  /-- Process-lifetime Activity throughput shared across connection generations. -/
  private activityTaskMetrics : Option TaskMetrics := none
  /-- Process-lifetime Workflow throughput shared across connection generations. -/
  private workflowTaskMetrics : Option TaskMetrics := none
  /-- Process-lifetime Nexus throughput shared across connection generations. -/
  private nexusTaskMetrics : Option TaskMetrics := none
  /-- One admission owner shared by every Workflow poller in this generation. -/
  private localActivityAdmission : Option
    Temporal.Worker.LocalActivityAdmission.Admission := none
  /-- Initial versioned poll-routing snapshot from this connection generation. -/
  private initialPollerGroupsInfo : Option
    Temporal.WorkerClient.PollerGroupsInfo := none
  /-- Deprecated unversioned fallback used only until a versioned view arrives. -/
  private initialLegacyPollerGroups : Array
    Temporal.WorkerClient.PollerGroupInfo := #[]
  /-- Process-lifetime routing state for normal Workflow polls. -/
  private normalWorkflowPollerGroups : Option
    Temporal.Worker.PollerGroups.Router := none
  /-- Process-lifetime routing state for sticky Workflow polls. -/
  private stickyWorkflowPollerGroups : Option
    Temporal.Worker.PollerGroups.Router := none
  /-- Process-lifetime routing state for normal Activity polls. -/
  private activityPollerGroups : Option
    Temporal.Worker.PollerGroups.Router := none
  /-- Process-lifetime routing state for Nexus polls. -/
  private nexusPollerGroups : Option
    Temporal.Worker.PollerGroups.Router := none
  private workflowPollerScaling : Option
    Temporal.Worker.PollerScaling.Controller := none
  private activityPollerScaling : Option
    Temporal.Worker.PollerScaling.Controller := none
  private nexusPollerScaling : Option
    Temporal.Worker.PollerScaling.Controller := none
  private workflowPollerScalingIndex : Nat := 0
  private activityPollerScalingIndex : Nat := 0
  private nexusPollerScalingIndex : Nat := 0
  private activityRateLimiter : Option
    Temporal.Worker.ActivityRateLimiter.Limiter := none
  private workerStartTime : Option _root_.google.protobuf.Timestamp := none

/--
Structured production Worker configuration.  Defaults describe a small,
correct Worker; callers override only the controls they need.  Runtime startup
applies the same cross-field validation as the compatibility constructor.
-/
structure WorkerOptions where
  effects : Effects := {}
  expectedNamespaceIdentity : Option String := none
  maxConcurrentWorkflowTasks : Nat := 1
  maxConcurrentActivities : Nat := 512
  maxConcurrentLocalActivities : Nat := 100
  maxConcurrentActivityPollers : Nat := 1
  maxConcurrentNexusPollers : Nat := 1
  sticky : Option StickyConfig := none
  defaultActivityHeartbeatThrottleMilliseconds : Nat :=
    Temporal.Worker.Liveness.defaultHeartbeatThrottleMilliseconds
  maximumActivityHeartbeatThrottleMilliseconds : Nat :=
    Temporal.Worker.Liveness.maximumHeartbeatThrottleMilliseconds
  localActivityTimeoutBufferMilliseconds : Nat :=
    Temporal.Worker.Liveness.defaultLocalActivityTimeoutBufferMilliseconds
  maxEagerActivityReservationsPerWorkflowTask : Nat := 3
  deployment : Option WorkerDeploymentConfig := none
  workflowPollerScalingMinimum : Option Nat := none
  activityPollerScalingMinimum : Option Nat := none
  nexusPollerScalingMinimum : Option Nat := none
  taskQueueActivitiesPerSecond : Option Float := none
  workerActivitiesPerSecond : Option Float := none
  workerLocalActivitiesPerSecond : Option Float := none
  workerHeartbeatIntervalMilliseconds : Nat := 30000
  activitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  nexusSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  localActivitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  workflowSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none
  tuner : Option Temporal.Worker.SlotSupplier.Tuner := none
  plugins : Array Plugin := #[]
  externalStorage : Option Temporal.ExternalStorage.Config := none
  logger : Option Temporal.Logging.Logger := none

/--
Build a production runtime over one connection owner.  The immutable server
namespace ID is resolved internally from the first connection generation's
DescribeNamespace and pinned; pass `expectedNamespaceIdentity` only to pin an
identity known a priori — a first generation observing anything else then
fails closed.
-/
def Runtime.ofConnection
    (connection : Temporal.Worker.Connection.Owner)
    (handlers : Handlers)
    (effects : Effects := {})
    (maxConcurrentActivities : Nat := 512)
    (expectedNamespaceIdentity : Option String := none)
    (maxConcurrentWorkflowTasks : Nat := 1)
    (sticky : Option StickyConfig := none)
    (maxConcurrentActivityPollers : Nat := 1)
    (maxConcurrentNexusPollers : Nat := 1)
    (maxConcurrentLocalActivities : Nat := 100)
    (defaultActivityHeartbeatThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultHeartbeatThrottleMilliseconds)
    (maximumActivityHeartbeatThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.maximumHeartbeatThrottleMilliseconds)
    (localActivityTimeoutBufferMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultLocalActivityTimeoutBufferMilliseconds)
    (maxEagerActivityReservationsPerWorkflowTask : Nat := 3)
    (deployment : Option WorkerDeploymentConfig := none)
    (workflowPollerScalingMinimum : Option Nat := none)
    (activityPollerScalingMinimum : Option Nat := none)
    (taskQueueActivitiesPerSecond : Option Float := none)
    (workerActivitiesPerSecond : Option Float := none)
    (nexusPollerScalingMinimum : Option Nat := none)
    (workerLocalActivitiesPerSecond : Option Float := none)
    (workerHeartbeatIntervalMilliseconds : Nat := 30000)
    (activitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (nexusSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (localActivitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier :=
      none)
    (workflowSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (tuner : Option Temporal.Worker.SlotSupplier.Tuner := none)
    (plugins : Array Plugin := #[])
    (externalStorage : Option Temporal.ExternalStorage.Config := none)
    (logger : Option Temporal.Logging.Logger := none) :
    Runtime := {
  service := connection.workerService
  connection := some connection
  namespaceIdentity := expectedNamespaceIdentity.getD ""
  workflowTaskCompletionMaximumRequestBytes := connection.maxSendMessageBytes
  temporalNamespace := connection.temporalNamespace
  taskQueue := connection.taskQueue
  identity := connection.identity
  workerCommands := some connection.workerCommands
  workerCommandPoller := some connection.workerCommandPoller
  workerHeartbeatIntervalMilliseconds
  deployment
  handlers
  effects
  logger
  plugins
  externalStorage
  tuner
  maxConcurrentActivities
  activitySlotSupplier
  maxEagerActivityReservationsPerWorkflowTask
  maxConcurrentLocalActivities
  localActivitySlotSupplier
  workerLocalActivitiesPerSecond
  maxConcurrentActivityPollers
  taskQueueActivitiesPerSecond
  workerActivitiesPerSecond
  workflowPollerScalingMinimum
  activityPollerScalingMinimum
  nexusPollerScalingMinimum
  maxConcurrentNexusPollers
  nexusSlotSupplier
  maxConcurrentWorkflowTasks
  workflowSlotSupplier
  defaultActivityHeartbeatThrottleMilliseconds
  maximumActivityHeartbeatThrottleMilliseconds
  localActivityTimeoutBufferMilliseconds
  sticky
}

/--
Build a production runtime from one structured option value.  This is the
preferred application-facing constructor; `ofConnection` remains available
for source compatibility with its original named-argument API.
-/
def Runtime.ofConnectionWithOptions
    (connection : Temporal.Worker.Connection.Owner)
    (handlers : Handlers)
    (options : WorkerOptions := {}) : Runtime :=
  Runtime.ofConnection connection handlers
    (effects := options.effects)
    (maxConcurrentActivities := options.maxConcurrentActivities)
    (expectedNamespaceIdentity := options.expectedNamespaceIdentity)
    (maxConcurrentWorkflowTasks := options.maxConcurrentWorkflowTasks)
    (sticky := options.sticky)
    (maxConcurrentActivityPollers := options.maxConcurrentActivityPollers)
    (maxConcurrentNexusPollers := options.maxConcurrentNexusPollers)
    (maxConcurrentLocalActivities := options.maxConcurrentLocalActivities)
    (defaultActivityHeartbeatThrottleMilliseconds :=
      options.defaultActivityHeartbeatThrottleMilliseconds)
    (maximumActivityHeartbeatThrottleMilliseconds :=
      options.maximumActivityHeartbeatThrottleMilliseconds)
    (localActivityTimeoutBufferMilliseconds :=
      options.localActivityTimeoutBufferMilliseconds)
    (maxEagerActivityReservationsPerWorkflowTask :=
      options.maxEagerActivityReservationsPerWorkflowTask)
    (deployment := options.deployment)
    (workflowPollerScalingMinimum := options.workflowPollerScalingMinimum)
    (activityPollerScalingMinimum := options.activityPollerScalingMinimum)
    (taskQueueActivitiesPerSecond := options.taskQueueActivitiesPerSecond)
    (workerActivitiesPerSecond := options.workerActivitiesPerSecond)
    (nexusPollerScalingMinimum := options.nexusPollerScalingMinimum)
    (workerLocalActivitiesPerSecond := options.workerLocalActivitiesPerSecond)
    (workerHeartbeatIntervalMilliseconds :=
      options.workerHeartbeatIntervalMilliseconds)
    (activitySlotSupplier := options.activitySlotSupplier)
    (nexusSlotSupplier := options.nexusSlotSupplier)
    (localActivitySlotSupplier := options.localActivitySlotSupplier)
    (workflowSlotSupplier := options.workflowSlotSupplier)
    (tuner := options.tuner)
    (plugins := options.plugins)
    (externalStorage := options.externalStorage)
    (logger := options.logger)

def Runtime.createForTest
    (service : Service)
    (temporalNamespace taskQueue identity : String)
    (handlers : Handlers)
    (effects : Effects := {})
    (maxConcurrentActivities : Nat := 512)
    (namespaceIdentity : String := "")
    (sdkMetadataSupported : Bool := true)
    (runWorkerGenerationForTest : Option GenerationRunner := none)
    (maxConcurrentWorkflowTasks : Nat := 1)
    (sticky : Option StickyConfig := none)
    (maxConcurrentActivityPollers : Nat := 1)
    (maxConcurrentNexusPollers : Nat := 1)
    (maxConcurrentLocalActivities : Nat := 100)
    (defaultActivityHeartbeatThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultHeartbeatThrottleMilliseconds)
    (maximumActivityHeartbeatThrottleMilliseconds : Nat :=
      Temporal.Worker.Liveness.maximumHeartbeatThrottleMilliseconds)
    (localActivityTimeoutBufferMilliseconds : Nat :=
      Temporal.Worker.Liveness.defaultLocalActivityTimeoutBufferMilliseconds)
    (maxEagerActivityReservationsPerWorkflowTask : Nat := 3)
    (workflowTaskCompletionPaginationSupported : Bool := false)
    (workflowTaskCompletionSizeLimitError : Nat := 0)
    (workflowTaskCompletionMaximumRequestBytes : Nat :=
      Grpc.defaultMaxMessageBytes)
    (deployment : Option WorkerDeploymentConfig := none)
    (workflowPollerScalingMinimum : Option Nat := none)
    (activityPollerScalingMinimum : Option Nat := none)
    (taskQueueActivitiesPerSecond : Option Float := none)
    (workerActivitiesPerSecond : Option Float := none)
    (nexusPollerScalingMinimum : Option Nat := none)
    (workerLocalActivitiesPerSecond : Option Float := none)
    (workerHeartbeatsSupported : Bool := false)
    (workerCommandsSupported : Bool := false)
    (workerPollCompleteOnShutdownSupported : Bool := false)
    (pollerAutoscalingAutoEnrollSupported : Bool := false)
    (pollerAutoscalingSupported : Bool := false)
    (workerHeartbeatIntervalMilliseconds : Nat := 30000)
    (workerInstanceKey : String := identity)
    (activitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (nexusSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (localActivitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier :=
      none)
    (workflowSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (tuner : Option Temporal.Worker.SlotSupplier.Tuner := none)
    (plugins : Array Plugin := #[])
    (externalStorage : Option Temporal.ExternalStorage.Config := none)
    (logger : Option Temporal.Logging.Logger := none) :
    Runtime := {
  service
  namespaceIdentity
  sdkMetadataSupported
  workflowTaskCompletionPaginationSupported
  workflowTaskCompletionSizeLimitError
  workerHeartbeatsSupported
  workerCommandsSupported
  workerPollCompleteOnShutdownSupported
  pollerAutoscalingAutoEnrollSupported
  pollerAutoscalingSupported
  workflowTaskCompletionMaximumRequestBytes
  runWorkerGenerationForTest
  temporalNamespace
  taskQueue
  identity
  workerInstanceKey
  workerHeartbeatIntervalMilliseconds
  deployment
  handlers
  effects
  logger
  plugins
  externalStorage
  tuner
  maxConcurrentActivities
  activitySlotSupplier
  maxEagerActivityReservationsPerWorkflowTask
  maxConcurrentLocalActivities
  localActivitySlotSupplier
  workerLocalActivitiesPerSecond
  maxConcurrentActivityPollers
  taskQueueActivitiesPerSecond
  workerActivitiesPerSecond
  workflowPollerScalingMinimum
  activityPollerScalingMinimum
  nexusPollerScalingMinimum
  maxConcurrentNexusPollers
  nexusSlotSupplier
  maxConcurrentWorkflowTasks
  workflowSlotSupplier
  defaultActivityHeartbeatThrottleMilliseconds
  maximumActivityHeartbeatThrottleMilliseconds
  localActivityTimeoutBufferMilliseconds
  sticky
}

private def workflowLogMetadata
    (runtime : Runtime) (task : WorkflowTask) : Temporal.Logging.Metadata := {
  temporalNamespace := runtime.temporalNamespace
  taskQueue := runtime.taskQueue
  workerIdentity := runtime.identity
  workflowId := task.workflow_executionD.workflow_id
  runId := task.workflow_executionD.run_id
  workflowType := task.workflow_typeD.name
  workflowTaskAttempt := task.attempt.toNatClampNeg
}

private def workflowLogger
    (runtime : Runtime) (task : WorkflowTask) : Option Temporal.Logging.Logger :=
  runtime.logger.map fun logger =>
    logger.withContext .workflow (workflowLogMetadata runtime task)

private def activityLogger
    (runtime : Runtime) (task : ActivityTask) : Option Temporal.Logging.Logger :=
  runtime.logger.map fun logger => logger.withContext .activity {
    temporalNamespace := runtime.temporalNamespace
    taskQueue := runtime.taskQueue
    workerIdentity := runtime.identity
    workflowId := task.workflow_executionD.workflow_id
    runId := task.workflow_executionD.run_id
    workflowType := task.workflow_typeD.name
    activityId := task.activity_id
    activityType := task.activity_typeD.name
    activityRunId := task.activity_run_id
    activityAttempt := task.attempt.toNatClampNeg
  }

private def workerLogger (runtime : Runtime) : Option Temporal.Logging.Logger :=
  runtime.logger.map fun logger => logger.withContext .worker {
    temporalNamespace := runtime.temporalNamespace
    taskQueue := runtime.taskQueue
    workerIdentity := runtime.identity
  }

private def safeOptionalDeploymentIdentifier (value : String) : Bool :=
  value.isEmpty || Temporal.Identifiers.isSafeNonBlank value

private def validWorkerDeploymentConfig
    (config : WorkerDeploymentConfig) : Bool :=
  let options := config.options
  let mode := options.worker_versioning_mode
  let defaultBehavior := config.defaultVersioningBehavior
  mode.isKnown && defaultBehavior.isKnown &&
    if mode == .WORKER_VERSIONING_MODE_VERSIONED then
      Temporal.Identifiers.isSafeNonBlank options.deployment_name &&
        Temporal.Identifiers.isSafeNonBlank options.build_id &&
        (defaultBehavior == .VERSIONING_BEHAVIOR_UNSPECIFIED ||
          defaultBehavior == .VERSIONING_BEHAVIOR_PINNED ||
          defaultBehavior == .VERSIONING_BEHAVIOR_AUTO_UPGRADE)
    else if mode == .WORKER_VERSIONING_MODE_UNVERSIONED then
      safeOptionalDeploymentIdentifier options.deployment_name &&
        safeOptionalDeploymentIdentifier options.build_id &&
        defaultBehavior == .VERSIONING_BEHAVIOR_UNSPECIFIED
    else
      false

private def effectiveWorkflowVersioningBehavior
    (runtime : Runtime) (reply : WorkflowReply) :
    WorkflowVersioningBehavior :=
  if reply.versioningBehavior != .VERSIONING_BEHAVIOR_UNSPECIFIED then
    reply.versioningBehavior
  else
    runtime.deployment.map (·.defaultVersioningBehavior) |>.getD
      .VERSIONING_BEHAVIOR_UNSPECIFIED

private def validWorkflowVersioningBehavior
    (runtime : Runtime) (reply : WorkflowReply) : Bool :=
  let behavior := effectiveWorkflowVersioningBehavior runtime reply
  reply.versioningBehavior.isKnown && behavior.isKnown &&
    match runtime.deployment with
    | none => behavior == .VERSIONING_BEHAVIOR_UNSPECIFIED
    | some deployment =>
        if deployment.options.worker_versioning_mode ==
            .WORKER_VERSIONING_MODE_VERSIONED then
          behavior == .VERSIONING_BEHAVIOR_PINNED ||
            behavior == .VERSIONING_BEHAVIOR_AUTO_UPGRADE
        else
          behavior == .VERSIONING_BEHAVIOR_UNSPECIFIED

private def normalWorkflowPollerCount (runtime : Runtime) : Nat :=
  match runtime.sticky with
  | none => runtime.maxConcurrentWorkflowTasks
  | some sticky => runtime.maxConcurrentWorkflowTasks - sticky.pollerCount

private def createScalingController
    (minimum : Option Nat) (maximum : Nat) :
    IO (Except Error (Option Temporal.Worker.PollerScaling.Controller)) := do
  let some minimum := minimum | return .ok none
  match ← Temporal.Worker.PollerScaling.Controller.create minimum maximum with
  | .ok controller => pure (.ok (some controller))
  | .error _ => pure (.error (.localFailure .configuration
      "Temporal poller scaling bounds are invalid"))

private def Runtime.ensurePollerScalingControllers
    (runtime : Runtime) : IO (Except Error Runtime) := do
  let workflow ← createScalingController runtime.workflowPollerScalingMinimum
    (normalWorkflowPollerCount runtime)
  let activity ← createScalingController runtime.activityPollerScalingMinimum
    runtime.maxConcurrentActivityPollers
  let nexus ← createScalingController runtime.nexusPollerScalingMinimum
    runtime.maxConcurrentNexusPollers
  match workflow, activity, nexus with
  | .ok workflow, .ok activity, .ok nexus => pure (.ok {
      runtime with
      workflowPollerScaling := workflow
      activityPollerScaling := activity
      nexusPollerScaling := nexus
    })
  | .error error, _, _ | _, .error error, _ | _, _, .error error =>
      pure (.error error)

private def autoEnrolledScalingController
    (enabled explicitlyConfigured : Bool)
    (maximum : Nat)
    (existing : Option Temporal.Worker.PollerScaling.Controller) :
    IO (Except Error (Option Temporal.Worker.PollerScaling.Controller)) := do
  if !enabled || explicitlyConfigured || existing.isSome then
    return .ok existing
  match ← Temporal.Worker.PollerScaling.Controller.createWithInitial
      1 maximum (min 5 maximum) with
  | .ok controller => pure (.ok (some controller))
  | .error _ => pure (.error (.localFailure .configuration
      "Temporal auto-enrolled poller scaling bounds are invalid"))

private def Runtime.ensureAutoEnrolledPollerScaling
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if !runtime.pollerAutoscalingAutoEnrollSupported then
    return .ok runtime
  let workflow ← autoEnrolledScalingController
    runtime.handlers.pollerMode.pollsWorkflow
    runtime.workflowPollerScalingMinimum.isSome
    (normalWorkflowPollerCount runtime) runtime.workflowPollerScaling
  let activity ← autoEnrolledScalingController
    runtime.handlers.pollerMode.pollsActivity
    runtime.activityPollerScalingMinimum.isSome
    runtime.maxConcurrentActivityPollers runtime.activityPollerScaling
  let nexus ← autoEnrolledScalingController
    runtime.handlers.nexus.isSome
    runtime.nexusPollerScalingMinimum.isSome
    runtime.maxConcurrentNexusPollers runtime.nexusPollerScaling
  match workflow, activity, nexus with
  | .ok workflow, .ok activity, .ok nexus => pure (.ok {
      runtime with
      workflowPollerScaling := workflow
      activityPollerScaling := activity
      nexusPollerScaling := nexus
    })
  | .error error, _, _ | _, .error error, _ | _, _, .error error =>
      pure (.error error)

private def ensureRouter
    (enabled : Bool) (maximum : Nat)
    (existing : Option Temporal.Worker.PollerGroups.Router) :
    IO (Option Temporal.Worker.PollerGroups.Router) := do
  if !enabled then
    pure none
  else
    match existing with
    | some router => pure (some router)
    | none => pure (some (← Temporal.Worker.PollerGroups.Router.create maximum))

/-- Allocate process-lifetime per-stream routers before any generation starts. -/
private def Runtime.ensurePollerGroupRouters
    (runtime : Runtime) : IO (Except Error Runtime) := do
  let routed : Except IO.Error Runtime ← try
    let normal ← ensureRouter runtime.handlers.pollerMode.pollsWorkflow
      (normalWorkflowPollerCount runtime) runtime.normalWorkflowPollerGroups
    let sticky ← ensureRouter (runtime.sticky.isSome &&
        runtime.handlers.pollerMode.pollsWorkflow)
      (runtime.sticky.map (·.pollerCount) |>.getD 0)
      runtime.stickyWorkflowPollerGroups
    let activity ← ensureRouter runtime.handlers.pollerMode.pollsActivity
      runtime.maxConcurrentActivityPollers runtime.activityPollerGroups
    let nexus ← ensureRouter runtime.handlers.nexus.isSome
      runtime.maxConcurrentNexusPollers runtime.nexusPollerGroups
    pure (Except.ok {
      runtime with
      normalWorkflowPollerGroups := normal
      stickyWorkflowPollerGroups := sticky
      activityPollerGroups := activity
      nexusPollerGroups := nexus
    })
  catch error => pure (Except.error error)
  match routed with
  | .ok routed => pure (.ok routed)
  | .error _ => pure (.error (.localFailure .supervisor
      "could not allocate Temporal poller-group routing"))

private def seedPollerGroupRouter
    (runtime : Runtime)
    (router : Option Temporal.Worker.PollerGroups.Router) :
    IO (Except Error Unit) := do
  let some router := router | return .ok ()
  let before ← router.snapshot
  unless before.valid && before.reservations.isEmpty do
    return .error (.localFailure .supervisor
      "a Temporal poller-group router retained an old generation reservation")
  let applied ← match runtime.initialPollerGroupsInfo with
    | some versioned => router.apply versioned
    | none =>
        if runtime.initialLegacyPollerGroups.isEmpty then
          pure (.ok .ignored)
        else
          router.applyLegacy runtime.initialLegacyPollerGroups
  match applied with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error (.localFailure .configuration
      s!"Temporal poller-group seed is invalid: {repr error}"))

private def Runtime.seedPollerGroupRouters
    (runtime : Runtime) : IO (Except Error Unit) := do
  for router in #[
      runtime.normalWorkflowPollerGroups,
      runtime.stickyWorkflowPollerGroups,
      runtime.activityPollerGroups,
      runtime.nexusPollerGroups] do
    match ← seedPollerGroupRouter runtime router with
    | .ok () => pure ()
    | .error error => return .error error
  pure (.ok ())

structure Owner where
  private mk ::
  await : IO (Except Error Unit)
  /--
  Wait until every enabled poller task has reached the instruction immediately
  before its first Poll RPC. This is a local scheduling/dispatch handshake,
  not evidence that any network request succeeded.
  -/
  awaitPollingStarted : IO (Except Error Unit)
  /--
  Stop fresh polling and publish local cancellation to every activity body
  without waiting for those bodies to settle.  Composition owners use this
  half-close to unblock child runners before joining the worker.
  -/
  requestClose : IO Unit
  close : IO (Except Error Unit)
  /-- Inspect the proof-carrying activity owner state without mutating it. -/
  activitySupervisorSnapshot : IO ActivitySupervisorSnapshot

private structure StopSignals where
  shutdown : Grpc.Cancellation
  workflowPoll : Grpc.Cancellation
  activityPoll : Grpc.Cancellation
  nexusPoll : Grpc.Cancellation

private def StopSignals.stopBodies (signals : StopSignals) : IO Unit :=
  Grpc.Cancellation.cancel signals.shutdown

private def StopSignals.stopPolls (signals : StopSignals) : IO Unit := do
  Grpc.Cancellation.cancel signals.workflowPoll
  Grpc.Cancellation.cancel signals.activityPoll
  Grpc.Cancellation.cancel signals.nexusPoll

private def StopSignals.stop (signals : StopSignals) : IO Unit := do
  signals.stopBodies
  signals.stopPolls

private abbrev ActivityOwnedTask :=
  Task (Except IO.Error (Except Error Unit))

private abbrev PollReadiness :=
  IO.Promise (Except Error Unit)

/--
All poller tasks are allocated behind this gate. `some true` publishes the
fully owned worker topology; `some false` aborts partial allocation before any
Poll RPC or user handler can run.
-/
private abbrev PollerStartGate := IO.Promise (Option Bool)

private def awaitPollerStart
    (gate : PollerStartGate) (readiness : PollReadiness)
    (context : String) : IO (Except Error Bool) := do
  let some disposition ← IO.wait gate.result?
    | let error := Error.localFailure .supervisor
        s!"{context} start publication was dropped"
      readiness.resolve (.error error)
      return .error error
  let some start := disposition
    | let error := Error.localFailure .supervisor
        s!"{context} start publication was empty"
      readiness.resolve (.error error)
      return .error error
  if start then
    pure (.ok true)
  else
    readiness.resolve (.error (.localFailure .supervisor
      s!"{context} was aborted before worker publication"))
    pure (.ok false)

private def awaitPollReadiness
    (readiness : PollReadiness)
    (context : String) : IO (Except Error Unit) := do
  let some result ← IO.wait readiness.result?
    | pure (.error (.localFailure .supervisor
        s!"{context} readiness notification was dropped"))
  pure result

private def awaitPollReadinesses
    (readinesses : Array PollReadiness)
    (context : String) : IO (Except Error Unit) := do
  let mut index := 0
  for readiness in readinesses do
    index := index + 1
    match ← awaitPollReadiness readiness s!"{context} {index}" with
    | .ok () => pure ()
    | .error error => return .error error
  pure (.ok ())

private inductive PublishedActivity where
  | spawned (task : ActivityOwnedTask)
      (registration : Temporal.Worker.WorkerCommands.Registration)
  | inline (result : Except Error Unit)
deriving Nonempty

private structure ActivitySlot where
  sequence : Nat
  publication : IO.Promise PublishedActivity
  -- One persistent completion signal per owner, including spawners which
  -- exit without ever entering the action.
  finished : Task (Option Unit)
  supplierLease : Temporal.Worker.SlotSupplier.Lease

private structure ActivitySupervisorDraft where
  closing : Bool := false
  configuredCapacity : Nat
  nextSequence : Nat := 1
  owned : Nat := 0
  active : List Nat := []
  reserved : List ActivitySlot := []
  pending : List ActivitySlot := []
  claimed : List ActivitySlot := []
  wake : IO.Promise Unit
  firstFailure : Option Error := none

private def ActivitySupervisorDraft.snapshot
    (state : ActivitySupervisorDraft) : ActivitySupervisorSnapshot := {
  configuredCapacity := state.configuredCapacity
  nextSequence := state.nextSequence
  owned := state.owned
  activeSequences := state.active
  reservedSequences := state.reserved.map ActivitySlot.sequence
  pendingSequences := state.pending.map ActivitySlot.sequence
  claimedSequences := state.claimed.map ActivitySlot.sequence
}

/--
The mutex stores proof with the actual reserved, pending, and reaper-claimed
promise slots, counters, and owner sequence lists. A pre-poll reservation is
not reaper-visible until task-token transfer promotes it to `pending`. A reaper
claim never moves the sole concrete slot onto an unchecked stack: the same slot
remains in `claimed` until its published task has actually joined. There is no
unchecked public constructor for this state.
-/
private structure ActivitySupervisorState where
  closing : Bool
  configuredCapacity : Nat
  nextSequence : Nat
  owned : Nat
  active : List Nat
  reserved : List ActivitySlot
  pending : List ActivitySlot
  claimed : List ActivitySlot
  wake : IO.Promise Unit
  firstFailure : Option Error
  invariant : ({
    configuredCapacity
    nextSequence
    owned
    activeSequences := active
    reservedSequences := reserved.map ActivitySlot.sequence
    pendingSequences := pending.map ActivitySlot.sequence
    claimedSequences := claimed.map ActivitySlot.sequence
  } : ActivitySupervisorSnapshot).Invariant

private def ActivitySupervisorState.toDraft
    (state : ActivitySupervisorState) : ActivitySupervisorDraft := {
  closing := state.closing
  configuredCapacity := state.configuredCapacity
  nextSequence := state.nextSequence
  owned := state.owned
  active := state.active
  reserved := state.reserved
  pending := state.pending
  claimed := state.claimed
  wake := state.wake
  firstFailure := state.firstFailure
}

private def ActivitySupervisorState.snapshot
    (state : ActivitySupervisorState) : ActivitySupervisorSnapshot := {
  configuredCapacity := state.configuredCapacity
  nextSequence := state.nextSequence
  owned := state.owned
  activeSequences := state.active
  reservedSequences := state.reserved.map ActivitySlot.sequence
  pendingSequences := state.pending.map ActivitySlot.sequence
  claimedSequences := state.claimed.map ActivitySlot.sequence
}

private def ActivitySupervisorDraft.checked
    (state : ActivitySupervisorDraft)
    (context : String) : Except Error ActivitySupervisorState :=
  let snapshot := state.snapshot
  if invariant : snapshot.valid = true then
    .ok {
      closing := state.closing
      configuredCapacity := state.configuredCapacity
      nextSequence := state.nextSequence
      owned := state.owned
      active := state.active
      reserved := state.reserved
      pending := state.pending
      claimed := state.claimed
      wake := state.wake
      firstFailure := state.firstFailure
      invariant := invariant
    }
  else
    .error (.localFailure .supervisor
      s!"Temporal activity supervisor invariant violation during {context}: \
        {repr snapshot}")

private def ActivitySupervisorDraft.checkedAfter
    (state : ActivitySupervisorDraft)
    (previous : ActivitySupervisorState)
    (audit : ActivitySupervisorSnapshot →
      ActivitySupervisorSnapshot → Bool)
    (context : String) : Except Error ActivitySupervisorState :=
  let previousSnapshot := previous.snapshot
  let candidateSnapshot := state.snapshot
  if !ActivitySupervisorSnapshot.validSuccessor
      previousSnapshot candidateSnapshot ||
      !audit previousSnapshot candidateSnapshot then
    .error (.localFailure .supervisor
      s!"Temporal activity supervisor rejected an invalid successor during \
        {context}: previous={repr previousSnapshot}, \
        candidate={repr candidateSnapshot}")
  else
    state.checked context

/--
Contain a rejected transition while retaining the last proven structural
state. Only control fields change, so the stored invariant proof remains exact.
-/
private def ActivitySupervisorState.contain
    (state : ActivitySupervisorState)
    (wake : IO.Promise Unit)
    (error : Error) : ActivitySupervisorState := {
  closing := true
  configuredCapacity := state.configuredCapacity
  nextSequence := state.nextSequence
  owned := state.owned
  active := state.active
  reserved := state.reserved
  pending := state.pending
  claimed := state.claimed
  wake
  firstFailure := state.firstFailure.orElse fun _ => some error
  invariant := state.invariant
}

private def ActivitySupervisorState.updateControl
    (state : ActivitySupervisorState)
    (closing : Bool)
    (wake : IO.Promise Unit)
    (failure : Option Error) : ActivitySupervisorState := {
  closing
  configuredCapacity := state.configuredCapacity
  nextSequence := state.nextSequence
  owned := state.owned
  active := state.active
  reserved := state.reserved
  pending := state.pending
  claimed := state.claimed
  wake
  firstFailure := state.firstFailure.orElse fun _ => failure
  invariant := state.invariant
}

private structure ActivitySupervisor where
  runtime : Runtime
  signals : StopSignals
  state : Std.Mutex ActivitySupervisorState

private inductive ActivityAdmission where
  | admitted (slot : ActivitySlot)
  | closing
  | failed (error : Error)

private inductive ActivityAdmissionAttempt where
  | admitted (slot : ActivitySlot)
  | closing
  | wait (wake : IO.Promise Unit)
  | failed (error : Error)

private inductive ActivityPromotion where
  | promoted
  | closing
  | failed (error : Error)

private inductive NextActivity where
  | slot (slot : ActivitySlot)
  | wait (wake : IO.Promise Unit)
  | stop
  /--
  The checked claim was rejected. `ownedSlots` is the last proven concrete
  set of pending and claimed publications whose task/token custody must still
  be joined before the supervisor may report the invariant failure.
  -/
  | failed (error : Error) (ownedSlots : List ActivitySlot)

private def ActivitySupervisor.create
    (runtime : Runtime) (signals : StopSignals) :
    IO (Except Error ActivitySupervisor) := do
  let wake ← IO.Promise.new
  match (ActivitySupervisorDraft.checked {
      configuredCapacity := runtime.maxConcurrentActivities
      wake
    } "initialization") with
  | .error error => pure (.error error)
  | .ok initial =>
      pure (.ok {
        runtime
        signals
        state := ← Std.Mutex.new initial
      })

private def ActivitySupervisor.tryReserve
    (supervisor : ActivitySupervisor)
    (supplierLease : Temporal.Worker.SlotSupplier.Lease) :
    IO ActivityAdmissionAttempt := do
  let admission : ActivityAdmissionAttempt ← supervisor.state.atomically do
    let state ← get
    if state.closing then
      pure ActivityAdmissionAttempt.closing
    else if state.owned >= state.configuredCapacity then
      pure (ActivityAdmissionAttempt.wait state.wake)
    else
      let publication : IO.Promise PublishedActivity ← IO.Promise.new
      let finished := publication.result?.bind (sync := true) fun
        | some (.spawned task _) => task.map (fun _ => some ()) (sync := true)
        | _ => Task.pure (some ())
      let slot : ActivitySlot := {
        sequence := state.nextSequence
        publication
        finished
        supplierLease
      }
      let nextWake ← IO.Promise.new
      let candidate : ActivitySupervisorDraft := {
        state.toDraft with
        nextSequence := state.nextSequence + 1
        owned := state.owned + 1
        active := state.active ++ [slot.sequence]
        reserved := state.reserved ++ [slot]
        wake := nextWake
      }
      match candidate.checkedAfter state
          supervisor.runtime.effects.auditActivitySupervisorSuccessor
          "activity reservation" with
      | .ok next =>
          set next
          state.wake.resolve ()
          pure (ActivityAdmissionAttempt.admitted slot)
      | .error error =>
          set (state.contain nextWake error)
          state.wake.resolve ()
          pure (ActivityAdmissionAttempt.failed error)
  match admission with
  | .failed _ => supervisor.signals.stop
  | _ => pure ()
  pure admission

private def ActivitySupervisor.next
    (supervisor : ActivitySupervisor) : IO NextActivity := do
  let next : NextActivity ← supervisor.state.atomically do
    let state ← get
    match state.pending with
    | slot :: pending =>
        let candidate : ActivitySupervisorDraft := {
          state.toDraft with
          pending
          claimed := state.claimed ++ [slot]
        }
        match candidate.checkedAfter state
            supervisor.runtime.effects.auditActivitySupervisorSuccessor
            "activity reaper claim" with
        | .ok next =>
            set next
            pure (NextActivity.slot slot)
        | .error error =>
            let nextWake ← IO.Promise.new
            set (state.contain nextWake error)
            state.wake.resolve ()
            pure (NextActivity.failed error (state.pending ++ state.claimed))
    | [] =>
        if state.closing &&
            (state.owned == 0 || state.firstFailure.isSome) then
          pure NextActivity.stop
        else
          pure (NextActivity.wait state.wake)
  match next with
  | .failed _ _ => supervisor.signals.stop
  | _ => pure ()
  pure next

private def ActivitySupervisor.requestClose
    (supervisor : ActivitySupervisor) : IO Unit := do
  let admissionFailure ←
    match supervisor.runtime.localActivityAdmission with
    | none => pure none
    | some admission =>
        try
          match ← admission.close with
          | .ok () => pure none
          | .error _ => pure (some (.localFailure .supervisor
              "Temporal Local Activity admission could not close"))
        catch _ =>
          pure (some (.localFailure .supervisor
            "Temporal Local Activity admission close threw unexpectedly"))
  let wake ← supervisor.state.atomically do
    let state ← get
    let nextWake ← IO.Promise.new
    set (state.updateControl true nextWake admissionFailure)
    pure state.wake
  wake.resolve ()
  if supervisor.runtime.workerPollCompleteOnShutdownSupported then
    supervisor.signals.stopBodies
  else
    supervisor.signals.stop

private def ActivitySupervisor.recordFailure
    (supervisor : ActivitySupervisor) (error : Error) : IO Unit := do
  match supervisor.runtime.localActivityAdmission with
  | none => pure ()
  | some admission =>
      try
        discard <| admission.close
      catch _ =>
        pure ()
  let wake ← supervisor.state.atomically do
    let state ← get
    let nextWake ← IO.Promise.new
    set (state.updateControl true nextWake (some error))
    pure state.wake
  wake.resolve ()
  supervisor.signals.stop

private def ActivitySupervisor.awaitReservationWake
    (supervisor : ActivitySupervisor)
    (wake : IO.Promise Unit) : IO (Except Error Unit) := do
  let observed : Except Error Unit ← try
    supervisor.runtime.effects.beforeActivityCapacityWait
    pure (Except.ok ())
  catch _ =>
    pure (Except.error (.localFailure .supervisor
      "Temporal activity capacity-wait observation failed"))
  match observed with
  | Except.ok () => pure ()
  | Except.error error =>
      supervisor.recordFailure error
      return Except.error error
  let some () ← IO.wait wake.result?
    | let error := Error.localFailure .supervisor
        "Temporal activity capacity notification was dropped"
      supervisor.recordFailure error
      return Except.error error
  pure (Except.ok ())

/-- Wait until capacity is available or supervisor shutdown closes admission. -/
private partial def ActivitySupervisor.reserve
    (supervisor : ActivitySupervisor) : IO ActivityAdmission := do
  let some supplier := supervisor.runtime.activitySlotSupplier
    | return .failed (.localFailure .supervisor
        "Temporal Activity slot supplier was not initialized")
  let issued ← supervisor.state.atomically do pure (← get).owned
  if issued >= supervisor.runtime.maxConcurrentActivities then
    try
      supervisor.runtime.effects.beforeActivityCapacityWait
    catch _ =>
      let error := Error.localFailure .supervisor
        "Temporal activity capacity-wait observation failed"
      supervisor.recordFailure error
      return .failed error
  let lease? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Lease) ← try
    pure (Except.ok (← supplier.reserve {
      kind := .activity
      taskQueue := supervisor.runtime.taskQueue
      workerIdentity := supervisor.runtime.identity
      issuedSlots := issued
    } supervisor.signals.shutdown))
  catch error => pure (Except.error error)
  let supplierLease ← match lease? with
    | .ok (some lease) => pure lease
    | .ok none =>
        if ← supervisor.signals.shutdown.isCancelled then return .closing
        let error := Error.localFailure .supervisor
          "Temporal Activity slot reservation ended without shutdown"
        supervisor.recordFailure error
        return .failed error
    | .error _ =>
        let error := Error.localFailure .supervisor
          "Temporal Activity slot reservation threw unexpectedly"
        supervisor.recordFailure error
        return .failed error
  match ← supervisor.tryReserve supplierLease with
  | .admitted slot => pure (.admitted slot)
  | .closing =>
      discard <| supplierLease.release
      pure .closing
  | .failed error =>
      discard <| supplierLease.release
      pure (.failed error)
  | .wait wake =>
      discard <| supplierLease.release
      match ← supervisor.awaitReservationWake wake with
      | .ok () => supervisor.reserve
      | .error error => pure (.failed error)

/-- Attempt eager Activity admission without waiting for supplier or worker capacity. -/
private def ActivitySupervisor.tryReserveEager
    (supervisor : ActivitySupervisor) : IO ActivityAdmissionAttempt := do
  let some supplier := supervisor.runtime.activitySlotSupplier
    | return .failed (.localFailure .supervisor
        "Temporal Activity slot supplier was not initialized")
  let issued ← supervisor.state.atomically do pure (← get).owned
  let lease? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Lease) ← try
    pure (Except.ok (← supplier.tryReserve {
      kind := .activity
      taskQueue := supervisor.runtime.taskQueue
      workerIdentity := supervisor.runtime.identity
      issuedSlots := issued
    }))
  catch error => pure (Except.error error)
  let supplierLease ← match lease? with
    | .ok (some lease) => pure lease
    | .ok none => return .wait (← supervisor.state.atomically do
        pure (← get).wake)
    | .error _ =>
        let error := Error.localFailure .supervisor
          "Temporal eager Activity slot reservation threw unexpectedly"
        supervisor.recordFailure error
        return .failed error
  match ← supervisor.tryReserve supplierLease with
  | .admitted slot => pure (.admitted slot)
  | .closing =>
      discard <| supplierLease.release
      pure .closing
  | .failed error =>
      discard <| supplierLease.release
      pure (.failed error)
  | .wait wake =>
      discard <| supplierLease.release
      pure (.wait wake)

private def reservedOwnershipFailure?
    (state : ActivitySupervisorState)
    (slot : ActivitySlot) : Option Error :=
  if state.owned == 0 then
    some (.localFailure .supervisor
      "Temporal activity reservation was handled without owned capacity")
  else if !state.active.contains slot.sequence then
    some (.localFailure .supervisor
      s!"Temporal activity reservation {slot.sequence} lost active ownership")
  else if !state.reserved.any (fun reserved =>
      reserved.sequence == slot.sequence) then
    some (.localFailure .supervisor
      s!"Temporal activity reservation {slot.sequence} was not reserved")
  else if state.pending.any (fun pending =>
      pending.sequence == slot.sequence) ||
      state.claimed.any (fun claimed => claimed.sequence == slot.sequence) then
    some (.localFailure .supervisor
      s!"Temporal activity reservation {slot.sequence} had conflicting custody")
  else
    none

/--
Release capacity which never acquired a task token. Reserved slots are outside
the reaper queues, so this checked transition removes the exact owner directly.
-/
private def ActivitySupervisor.releaseReserved
    (supervisor : ActivitySupervisor)
    (slot : ActivitySlot) : IO (Except Error Unit) := do
  let (wake, failure) ← supervisor.state.atomically do
    let state ← get
    let nextWake ← IO.Promise.new
    match reservedOwnershipFailure? state slot with
    | some error =>
        set (state.contain nextWake error)
        pure (state.wake, some error)
    | none =>
        let candidate : ActivitySupervisorDraft := {
          state.toDraft with
          owned := state.owned - 1
          active := state.active.filter (· != slot.sequence)
          reserved := state.reserved.filter
            (fun reserved => reserved.sequence != slot.sequence)
          wake := nextWake
        }
        match candidate.checkedAfter state
            supervisor.runtime.effects.auditActivitySupervisorSuccessor
            "activity reservation release" with
        | .ok next =>
            set next
            pure (state.wake, none)
        | .error error =>
            set (state.contain nextWake error)
            pure (state.wake, some error)
  wake.resolve ()
  match failure with
  | none =>
      discard <| slot.supplierLease.release
      pure (.ok ())
  | some error =>
      discard <| slot.supplierLease.release
      supervisor.signals.stop
      pure (.error error)

/--
After a task token arrives, atomically make its reserved slot reaper-visible.
If close won the race, release the still-private reservation instead so the
caller can settle the transferred token without starting a body.
-/
private def ActivitySupervisor.promoteReserved
    (supervisor : ActivitySupervisor)
    (slot : ActivitySlot) : IO ActivityPromotion := do
  let (wake, promotion) ← supervisor.state.atomically do
    let state ← get
    let nextWake ← IO.Promise.new
    match reservedOwnershipFailure? state slot with
    | some error =>
        set (state.contain nextWake error)
        pure (state.wake, ActivityPromotion.failed error)
    | none =>
        let remaining := state.reserved.filter
          (fun reserved => reserved.sequence != slot.sequence)
        let candidate : ActivitySupervisorDraft :=
          if state.closing then
            {
              state.toDraft with
              owned := state.owned - 1
              active := state.active.filter (· != slot.sequence)
              reserved := remaining
              wake := nextWake
            }
          else
            {
              state.toDraft with
              reserved := remaining
              pending := state.pending ++ [slot]
              wake := nextWake
            }
        let context :=
          if state.closing then
            "activity reservation release after close"
          else
            "activity reservation promotion"
        match candidate.checkedAfter state
            supervisor.runtime.effects.auditActivitySupervisorSuccessor
            context with
        | .ok next =>
            set next
            pure (state.wake,
              if state.closing then ActivityPromotion.closing
              else ActivityPromotion.promoted)
        | .error error =>
            set (state.contain nextWake error)
            pure (state.wake, ActivityPromotion.failed error)
  wake.resolve ()
  match promotion with
  | .failed _ => supervisor.signals.stop
  | .closing => discard <| slot.supplierLease.release
  | .promoted => pure ()
  pure promotion

private def ActivitySupervisor.finishRunning
    (supervisor : ActivitySupervisor)
    (slot : ActivitySlot)
    (result : Except Error Unit) : IO (Except Error Unit) := do
  let (wake, shouldStop, invariantFailure) ← supervisor.state.atomically do
    let state ← get
    let resultFailure :=
      match result with
      | .ok () => none
      | .error error => some error
    let invariantFailure :=
      if state.active.contains slot.sequence then
        none
      else
        some (Error.localFailure .supervisor
          s!"Temporal activity owner {slot.sequence} finished without active ownership")
    let failure :=
      invariantFailure.orElse fun _ => resultFailure
    let nextWake ← IO.Promise.new
    set (state.updateControl
      (state.closing || failure.isSome) nextWake failure)
    pure (state.wake, failure.isSome, invariantFailure)
  wake.resolve ()
  if shouldStop then supervisor.signals.stop
  match invariantFailure with
  | none => pure (.ok ())
  | some error => pure (.error error)

private def ActivitySupervisor.finishJoined
    (supervisor : ActivitySupervisor)
    (slot : ActivitySlot)
    (result : Except Error Unit) : IO (Except Error Unit) := do
  -- `reap` reaches this transition only after waiting for the publication and
  -- then for the exact spawned task, if any.
  -- The body records its terminal result before it returns. The reaper repeats
  -- this idempotently so an unexpected task exception is still recorded before
  -- the exact owned-capacity lease is released below.
  match ← supervisor.finishRunning slot result with
  | .error error => return .error error
  | .ok () => pure ()
  let (wake, publicationFailure) ← supervisor.state.atomically do
    let state ← get
    let nextWake ← IO.Promise.new
    let exactOwnershipFailure :=
      if state.owned == 0 then
        some (Error.localFailure .supervisor
          "Temporal activity was joined without an owned task")
      else if !state.active.contains slot.sequence then
        some (Error.localFailure .supervisor
          s!"Temporal activity owner {slot.sequence} was joined without active ownership")
      else if state.pending.any (fun pending =>
          pending.sequence == slot.sequence) then
        some (Error.localFailure .supervisor
          s!"Temporal activity owner {slot.sequence} was joined before reaper claim")
      else if !state.claimed.any (fun claimed =>
          claimed.sequence == slot.sequence) then
        some (Error.localFailure .supervisor
          s!"Temporal activity owner {slot.sequence} was joined without claimed ownership")
      else
        none
    match exactOwnershipFailure with
    | some error =>
        set (state.contain nextWake error)
        pure (state.wake, some error)
    | none =>
        let candidate : ActivitySupervisorDraft := {
          state.toDraft with
          owned := state.owned - 1
          active := state.active.filter (· != slot.sequence)
          claimed := state.claimed.filter
            (fun claimed => claimed.sequence != slot.sequence)
          wake := nextWake
        }
        match candidate.checkedAfter state
            supervisor.runtime.effects.auditActivitySupervisorSuccessor
            "activity owner release" with
        | .ok next =>
            set next
            pure (state.wake, none)
        | .error error =>
            set (state.contain nextWake error)
            pure (state.wake, some error)
  wake.resolve ()
  match publicationFailure with
  | none =>
      discard <| slot.supplierLease.release
      pure (.ok ())
  | some error =>
      discard <| slot.supplierLease.release
      supervisor.signals.stop
      pure (.error error)

private def ActivitySupervisor.failure?
    (supervisor : ActivitySupervisor) : IO (Option Error) :=
  supervisor.state.atomically do
    pure (← get).firstFailure

private def ActivitySupervisor.snapshot
    (supervisor : ActivitySupervisor) : IO ActivitySupervisorSnapshot :=
  supervisor.state.atomically do
    pure (← get).snapshot

private def retryable (runtime : Runtime) : ClientError → Bool
  | .transport .localDeadlineExceeded => true
  | .transport error =>
      let statusRetryable := match error with
        | .rpc status _ =>
            status.code == .unavailable ||
            status.code == .deadlineExceeded ||
            status.code == .resourceExhausted ||
            status.code == .aborted
        | _ => false
      statusRetryable &&
        (!runtime.exactGeneration ||
          !Grpc.ManagedChannel.requiresGenerationRetirement error)
  | .invalidNamespaceResponse => false

private def sleepRetry
    (runtime : Runtime) (phase : Phase) : IO (Except Error Unit) := do
  try
    runtime.effects.sleepMs 200
    pure (.ok ())
  catch _ =>
    pure (.error (.localFailure phase "Temporal worker retry delay failed"))

def maximumConsecutiveLocalPollDeadlines : Nat := 2

/--
The poller retains only the one nonfatal local-timeout state. A second local
deadline cannot be represented as retryable state and must retire the poller.
-/
private inductive LocalPollDeadlineStreak where
  | clear
  | once

private partial def replyWithRetry
    (runtime : Runtime)
    (phase : Phase)
    (context : String)
    (remaining : Nat)
    (action : IO (Except ClientError α)) :
    IO (Except Error α) := do
  let result ← try
    action
  catch _ =>
    return .error (.localFailure phase s!"{context} threw unexpectedly")
  match result with
  | .ok value => pure (.ok value)
  | .error error =>
      if remaining > 0 && retryable runtime error then
        match ← sleepRetry runtime phase with
        | .ok () =>
            replyWithRetry runtime phase context (remaining - 1) action
        | .error failure => pure (.error failure)
      else
        pure (.error (.remote phase context error))

private def workflowPollerGroupRouter?
    (runtime : Runtime) : Option PollerGroupRouter :=
  match runtime.workflowPollKind with
  | .normal => runtime.normalWorkflowPollerGroups
  | .sticky _ => runtime.stickyWorkflowPollerGroups

private def pollerGroupFailure
    (context : String) (error : Temporal.Worker.PollerGroups.Error) : Error :=
  let phase := match error with
    | .tooManyGroups .. | .invalidGroupId .. | .duplicateGroupId .. |
        .invalidWeight .. => Phase.configuration
    | .invariantViolation .. | .staleReservation .. => Phase.supervisor
  .localFailure phase s!"{context}: {repr error}"

private def reservePollerGroup
    (context : String) (router? : Option PollerGroupRouter) :
    IO (Except Error PollerGroupReservation) := do
  let some router := router?
    | return .error (.localFailure .supervisor
        s!"{context} has no routing owner")
  let attempted : Except IO.Error
      (Except Temporal.Worker.PollerGroups.Error PollerGroupReservation) ← try
    pure (Except.ok (← router.reserve))
  catch error =>
    pure (Except.error error)
  match attempted with
  | .error _ => pure (.error (.localFailure .supervisor
      s!"{context} routing reservation threw unexpectedly"))
  | .ok (.error error) => pure (.error
      (pollerGroupFailure s!"{context} routing reservation failed" error))
  | .ok (.ok reservation) => pure (.ok reservation)

private def releasePollerGroup
    (context : String)
    (reservation : PollerGroupReservation) : IO (Except Error Unit) := do
  let attempted : Except IO.Error
      (Except Temporal.Worker.PollerGroups.Error Unit) ← try
    pure (Except.ok (← reservation.release))
  catch error =>
    pure (Except.error error)
  match attempted with
  | .error _ => pure (.error (.localFailure .supervisor
      s!"{context} routing release threw unexpectedly"))
  | .ok (.error error) => pure (.error
      (pollerGroupFailure s!"{context} routing release failed" error))
  | .ok (.ok ()) => pure (.ok ())

private def settlePollerGroup
    (context : String)
    (reservation : PollerGroupReservation)
    (update : Option PollerGroupUpdate) : IO (Except Error Unit) := do
  let attempted : Except IO.Error
      (Except Temporal.Worker.PollerGroups.Error
        (Option Temporal.Worker.PollerGroups.ApplyResult)) ← try
    pure (Except.ok (← reservation.settle update))
  catch error =>
    pure (Except.error error)
  match attempted with
  | .error _ => pure (.error (.localFailure .supervisor
      s!"{context} routing settlement threw unexpectedly"))
  | .ok (.error error) => pure (.error
      (pollerGroupFailure s!"{context} routing update failed" error))
  | .ok (.ok _) => pure (.ok ())

private def workflowPollerGroupUpdate?
    (response : WorkflowTask) : Option PollerGroupUpdate :=
  match response.poller_groups_info with
  | some versioned => some { versioned := some versioned }
  | none =>
      if response.poller_group_infos.isEmpty then
        none
      else
        some { legacy := some response.poller_group_infos }

private def activityPollerGroupUpdate?
    (response : ActivityTask) : Option PollerGroupUpdate :=
  match response.poller_groups_info with
  | some versioned => some { versioned := some versioned }
  | none =>
      if response.poller_group_infos.isEmpty then
        none
      else
        some { legacy := some response.poller_group_infos }

private def nexusPollerGroupUpdate?
    (response : NexusTask) : Option PollerGroupUpdate :=
  match response.poller_groups_info with
  | some versioned => some { versioned := some versioned }
  | none =>
      if response.poller_group_infos.isEmpty then
        none
      else
        some { legacy := some response.poller_group_infos }

private def workerControlTaskQueue (runtime : Runtime) : String :=
  if runtime.workerCommandsSupported then
    Temporal.Worker.WorkerCommandPoller.taskQueue
      runtime.temporalNamespace runtime.identity
  else
    ""

private def workflowPollRequest
    (runtime : Runtime) (pollerGroupId : String) :
    _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest := {
  «namespace» := runtime.temporalNamespace
  task_queue := some <| match runtime.workflowPollKind with
    | .normal => {
        name := runtime.taskQueue
        kind := Temporal.Proto.taskQueueKindNormal
      }
    | .sticky sticky => {
        name := sticky.taskQueue
        kind := Temporal.Proto.taskQueueKindSticky
        normal_name := runtime.taskQueue
      }
  poller_group_id := pollerGroupId
  identity := runtime.identity
  worker_instance_key := runtime.workerInstanceKey
  worker_control_task_queue := workerControlTaskQueue runtime
  deployment_options := runtime.deployment.map (·.options)
}

private def activityPollRequest
    (runtime : Runtime) (pollerGroupId : String) :
    _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest := {
  «namespace» := runtime.temporalNamespace
  task_queue := some {
    name := runtime.taskQueue
    kind := Temporal.Proto.taskQueueKindNormal
  }
  poller_group_id := pollerGroupId
  identity := runtime.identity
  worker_instance_key := runtime.workerInstanceKey
  worker_control_task_queue := workerControlTaskQueue runtime
  task_queue_metadata := runtime.taskQueueActivitiesPerSecond.map fun rate => {
    max_tasks_per_second := some { value := rate }
  }
  deployment_options := runtime.deployment.map (·.options)
}

private def nexusPollRequest
    (runtime : Runtime) (pollerGroupId : String) :
    _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueRequest := {
  «namespace» := runtime.temporalNamespace
  task_queue := some {
    name := runtime.taskQueue
    kind := Temporal.Proto.taskQueueKindNormal
  }
  poller_group_id := pollerGroupId
  identity := runtime.identity
  worker_instance_key := runtime.workerInstanceKey
  deployment_options := runtime.deployment.map (·.options)
}

private def safeProtocolIdentity (value : String) : Bool :=
  Temporal.Identifiers.isSafeNonBlank value

private def validCommand (command : Command) : Bool :=
  match command.attributes with
  | some (.schedule_activity_task_command_attributes _) =>
      command.command_type == Temporal.Proto.commandScheduleActivityTask
  | some (.request_cancel_activity_task_command_attributes _) =>
      command.command_type == Temporal.Proto.commandRequestCancelActivityTask
  | some (.start_timer_command_attributes _) =>
      command.command_type == Temporal.Proto.commandStartTimer
  | some (.cancel_timer_command_attributes _) =>
      command.command_type == Temporal.Proto.commandCancelTimer
  | some (.complete_workflow_execution_command_attributes _) =>
      command.command_type == Temporal.Proto.commandCompleteWorkflowExecution
  | some (.fail_workflow_execution_command_attributes _) =>
      command.command_type == Temporal.Proto.commandFailWorkflowExecution
  | some (.cancel_workflow_execution_command_attributes _) =>
      command.command_type == Temporal.Proto.commandCancelWorkflowExecution
  | some (.continue_as_new_workflow_execution_command_attributes _) =>
      command.command_type ==
        Temporal.Proto.commandContinueAsNewWorkflowExecution
  | some (.start_child_workflow_execution_command_attributes _) =>
      command.command_type == Temporal.Proto.commandStartChildWorkflowExecution
  | some (.signal_external_workflow_execution_command_attributes _) =>
      command.command_type ==
        Temporal.Proto.commandSignalExternalWorkflowExecution
  | some (.request_cancel_external_workflow_execution_command_attributes _) =>
      command.command_type ==
        Temporal.Proto.commandRequestCancelExternalWorkflowExecution
  | some (.record_marker_command_attributes _) =>
      command.command_type == Temporal.Proto.commandRecordMarker
  | some (.upsert_workflow_search_attributes_command_attributes _) =>
      command.command_type ==
        Temporal.Proto.commandUpsertWorkflowSearchAttributes
  | some (.modify_workflow_properties_command_attributes _) =>
      command.command_type == Temporal.Proto.commandModifyWorkflowProperties
  | some (.schedule_nexus_operation_command_attributes _) =>
      command.command_type == Temporal.Proto.commandScheduleNexusOperation
  | some (.request_cancel_nexus_operation_command_attributes _) =>
      command.command_type == Temporal.Proto.commandRequestCancelNexusOperation
  | some (.protocol_message_command_attributes attributes) =>
      command.command_type == Temporal.Proto.commandProtocolMessage &&
        safeProtocolIdentity attributes.message_id
  | _ => false

private def validCoreUsedFlags (flags : Array UInt32) : Bool :=
  flags.allDiff &&
    flags.all Temporal.Workflow.SdkMetadata.isSupportedCoreFlag

private def updateAcceptanceTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Acceptance"

private def updateRequestTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Request"

private def updateRejectionTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Rejection"

private def updateResponseTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Response"

private def validUpdateRequest
    (protocolInstanceId : String)
    (request : Option _root_.temporal.api.update.v1.Request) : Bool :=
  match request with
  | some request =>
      match request.«meta», request.input with
      | some metadata, some input =>
          safeProtocolIdentity metadata.update_id &&
            metadata.update_id == protocolInstanceId &&
            safeProtocolIdentity input.name
      | _, _ => false
  | none => false

private structure InboundUpdate where
  messageId : String
  protocolInstanceId : String
  sequencingEventId : Int64
  request : _root_.temporal.api.update.v1.Request

private def inboundUpdate?
    (startedEventId : Int64) (envelope : ProtocolMessage) :
    Option InboundUpdate := do
  if !safeProtocolIdentity envelope.id ||
      !safeProtocolIdentity envelope.protocol_instance_id then
    none
  else
    let sequencingEventId ← match envelope.sequencing_id with
      | some (.event_id eventId) => some eventId
      | _ => none
    if sequencingEventId <= 0 ||
        (startedEventId > 0 && sequencingEventId > startedEventId) then
      none
    else
      let body ← envelope.body
      if body.type_url != updateRequestTypeUrl then
        none
      else
        match _root_.temporal.api.update.v1.Request.decode body.value with
        | .error _ => none
        | .ok request =>
            if validUpdateRequest envelope.protocol_instance_id
                (some request) then
              some {
                messageId := envelope.id
                protocolInstanceId := envelope.protocol_instance_id
                sequencingEventId
                request
              }
            else
              none

private def admittedUpdate? (event :
    _root_.temporal.api.history.v1.HistoryEvent) : Option InboundUpdate := do
  let some (.workflow_execution_update_admitted_event_attributes attributes) :=
      event.attributes
    | none
  let request ← attributes.request
  let metadata ← request.«meta»
  if event.event_id <= 0 ||
      !validUpdateRequest metadata.update_id (some request) then
    none
  else
    some {
      messageId := s!"{metadata.update_id}/request"
      protocolInstanceId := metadata.update_id
      sequencingEventId := event.event_id
      request
    }

private def sameUpdateRequest
    (left right : _root_.temporal.api.update.v1.Request) : Bool :=
  match _root_.temporal.api.update.v1.Request.encode left,
      _root_.temporal.api.update.v1.Request.encode right with
  | .ok left, .ok right => left == right
  | _, _ => false

private def admitsUpdate
    (inbound : InboundUpdate) (envelope : ProtocolMessage) : Bool :=
  if envelope.protocol_instance_id != inbound.protocolInstanceId then
    false
  else
    match envelope.body with
    | none => false
    | some body =>
        if body.type_url == updateAcceptanceTypeUrl then
          match _root_.temporal.api.update.v1.Acceptance.decode body.value with
          | .ok acceptance =>
              acceptance.accepted_request_message_id == inbound.messageId &&
                acceptance.accepted_request_sequencing_event_id ==
                  inbound.sequencingEventId &&
                match acceptance.accepted_request with
                | some request => sameUpdateRequest request inbound.request
                | none => false
          | .error _ => false
        else if body.type_url == updateRejectionTypeUrl then
          match _root_.temporal.api.update.v1.Rejection.decode body.value with
          | .ok rejection =>
              rejection.rejected_request_message_id == inbound.messageId &&
                rejection.rejected_request_sequencing_event_id ==
                  inbound.sequencingEventId &&
                match rejection.rejected_request with
                | some request => sameUpdateRequest request inbound.request
                | none => false
          | .error _ => false
        else
          false

private def isUpdateAdmission (envelope : ProtocolMessage) : Bool :=
  match envelope.body with
  | some body =>
      body.type_url == updateAcceptanceTypeUrl ||
        body.type_url == updateRejectionTypeUrl
  | none => false

private def updateAcceptanceId? (envelope : ProtocolMessage) : Option String :=
  if envelope.body.any (·.type_url == updateAcceptanceTypeUrl) then
    some envelope.protocol_instance_id
  else
    none

private def updateCompletionId? (envelope : ProtocolMessage) : Option String :=
  if envelope.body.any (·.type_url == updateResponseTypeUrl) then
    some envelope.protocol_instance_id
  else
    none

private structure RecordedUpdateAcceptance where
  updateId : String
  eventId : Int64

private structure RecordedUpdateCompletion where
  updateId : String
  acceptedEventId : Int64
  eventId : Int64

private def recordedUpdateAcceptance? (event :
    _root_.temporal.api.history.v1.HistoryEvent) :
    Option RecordedUpdateAcceptance :=
  match event.attributes with
  | some (.workflow_execution_update_accepted_event_attributes attributes) =>
      if event.event_id > 0 &&
          safeProtocolIdentity attributes.protocol_instance_id &&
          safeProtocolIdentity attributes.accepted_request_message_id &&
          attributes.accepted_request_sequencing_event_id > 0 &&
          validUpdateRequest attributes.protocol_instance_id
            attributes.accepted_request then
        some {
          updateId := attributes.protocol_instance_id
          eventId := event.event_id
        }
      else
        none
  | _ => none

private def recordedUpdateCompletion? (event :
    _root_.temporal.api.history.v1.HistoryEvent) :
    Option RecordedUpdateCompletion := do
  let some (.workflow_execution_update_completed_event_attributes attributes) :=
      event.attributes
    | none
  let metadata ← attributes.«meta»
  if safeProtocolIdentity metadata.update_id &&
      attributes.accepted_event_id > 0 && event.event_id > 0 &&
      (attributes.outcome.bind (·.value)).isSome then
    some {
      updateId := metadata.update_id
      acceptedEventId := attributes.accepted_event_id
      eventId := event.event_id
    }
  else
    none

private inductive ProtocolCommandPolicy where
  | forbidden
  | required

/--
Classify one canonical outgoing Update message and reject malformed envelopes.
Rejections do not create History and therefore carry no protocol command;
acceptance and completion do, so each must be referenced by one command.
-/
private def protocolCommandPolicy?
    (envelope : ProtocolMessage) : Option ProtocolCommandPolicy :=
  if !safeProtocolIdentity envelope.id ||
      !safeProtocolIdentity envelope.protocol_instance_id then
    none
  else
    match envelope.body with
    | none => none
    | some body =>
        if body.type_url == updateRejectionTypeUrl then
          match _root_.temporal.api.update.v1.Rejection.decode body.value with
          | .ok rejection =>
              if safeProtocolIdentity rejection.rejected_request_message_id &&
                  rejection.rejected_request_sequencing_event_id > 0 &&
                  validUpdateRequest envelope.protocol_instance_id
                    rejection.rejected_request &&
                  rejection.failure.isSome then
                some .forbidden
              else
                none
          | .error _ => none
        else if body.type_url == updateAcceptanceTypeUrl then
          match _root_.temporal.api.update.v1.Acceptance.decode body.value with
          | .ok acceptance =>
              if safeProtocolIdentity acceptance.accepted_request_message_id &&
                  acceptance.accepted_request_sequencing_event_id > 0 &&
                  validUpdateRequest envelope.protocol_instance_id
                    acceptance.accepted_request then
                some .required
              else
                none
          | .error _ => none
        else if body.type_url == updateResponseTypeUrl then
          match _root_.temporal.api.update.v1.Response.decode body.value with
          | .ok response =>
              match response.«meta», response.outcome with
              | some metadata, some outcome =>
                  if safeProtocolIdentity metadata.update_id &&
                      metadata.update_id == envelope.protocol_instance_id &&
                      outcome.value.isSome then
                    some .required
                  else
                    none
              | _, _ => none
          | .error _ => none
        else
          none

private def protocolCommandMessageIds
    (commands : Array Command) : Array String :=
  commands.foldl (fun messageIds command =>
    match command.attributes with
    | some (.protocol_message_command_attributes attributes) =>
        messageIds.push attributes.message_id
      | _ => messageIds) #[]

private def validUpdateCommandLifecycle
    (messages : Array ProtocolMessage) :
    List String → List String → Bool
  | _, [] => true
  | openUpdates, messageId :: rest =>
      match messages.find? (fun envelope => envelope.id == messageId) with
      | none => false
      | some envelope =>
          match updateAcceptanceId? envelope, updateCompletionId? envelope with
          | some updateId, none =>
              validUpdateCommandLifecycle messages
                (updateId :: openUpdates) rest
          | none, some updateId =>
              if openUpdates.contains updateId then
                validUpdateCommandLifecycle messages
                  (openUpdates.erase updateId) rest
              else
                false
          | _, _ => false

/-- Fold only the newly received History. Keep the exact event reference
until completion, then just the identity to reject duplicate transitions. -/
private def RecordedUpdates.observe (prior : RecordedUpdates) (task : WorkflowTask) :
    Option RecordedUpdates := do
  let mut updates := prior
  for event in task.historyD.events do
    if event.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED then
      let acceptance ← recordedUpdateAcceptance? event
      guard (!updates.pending.contains acceptance.updateId &&
        !updates.completed.contains acceptance.updateId)
      updates := { updates with
        pending := updates.pending.insert acceptance.updateId acceptance.eventId }
    else if event.event_type == .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED then
      let completion ← recordedUpdateCompletion? event
      let accepted ← updates.pending.get? completion.updateId
      guard (accepted == completion.acceptedEventId && accepted < completion.eventId)
      updates := {
        pending := updates.pending.erase completion.updateId
        completed := updates.completed.insert completion.updateId
      }
  pure updates

/--
Validate the one-to-one protocol command/message relationship before the task
token can cross the completion boundary. Unknown message bodies, duplicate IDs,
or an orphaned command/message all fail the Workflow Task lease locally.
-/
private def validateProtocolMessageCorrelation
    (task : WorkflowTask) (reply : WorkflowReply) (prior : RecordedUpdates) :
    Option RecordedUpdates := do
  let messageIds := reply.messages.map (·.id)
  let commandIds := protocolCommandMessageIds reply.commands
  let liveInbound := task.messages.filterMap
    (inboundUpdate? task.started_event_id)
  let currentAdmittedEvents := task.historyD.events
    |>.filter fun event =>
      event.event_id > task.previous_started_event_id &&
        (task.started_event_id <= 0 || event.event_id <= task.started_event_id) &&
        event.event_type ==
          .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
  let durableInbound := currentAdmittedEvents.filterMap admittedUpdate?
  let inbound := liveInbound ++ durableInbound
  let inboundMessageIds := inbound.map (·.messageId)
  let inboundProtocolIds := inbound.map (·.protocolInstanceId)
  let updates ← prior.observe task
  guard <| liveInbound.size == task.messages.size &&
    durableInbound.size == currentAdmittedEvents.size &&
    inboundMessageIds.allDiff &&
    inboundProtocolIds.allDiff &&
    inbound.all (fun request =>
      (reply.messages.filter (admitsUpdate request)).size == 1) &&
    reply.messages.all (fun envelope =>
      !isUpdateAdmission envelope ||
        (inbound.filter fun request => admitsUpdate request envelope).size == 1) &&
    messageIds.allDiff &&
    commandIds.allDiff &&
    commandIds.all (fun messageId => messageIds.contains messageId) &&
    validUpdateCommandLifecycle reply.messages updates.pending.keys
      commandIds.toList &&
    reply.messages.all fun envelope =>
      match protocolCommandPolicy? envelope with
      | some .forbidden => !commandIds.contains envelope.id
      | some .required => commandIds.contains envelope.id
      | none => false
  pure updates

private def queryResultTypeAnswered :
    _root_.temporal.api.enums.v1.QueryResultType :=
  .QUERY_RESULT_TYPE_ANSWERED

private def queryResultTypeFailed :
    _root_.temporal.api.enums.v1.QueryResultType :=
  .QUERY_RESULT_TYPE_FAILED

/--
Validate the one-of-like result envelope which Temporal represents with a
result enum plus optional protobuf fields. The same envelope is validated for
keyed Workflow Task results and for the legacy direct-query response RPC.
-/
private def validWorkflowQueryResult
    (result : _root_.temporal.api.query.v1.WorkflowQueryResult) : Bool :=
  if result.result_type == queryResultTypeAnswered then
    result.answer.isSome && result.failure.isNone && result.error_message.isEmpty
  else if result.result_type == queryResultTypeFailed then
    result.answer.isNone && result.failure.isSome && !result.error_message.isEmpty
  else
    false

private def validQueryResults
    (task : WorkflowTask) (reply : WorkflowReply) : Bool :=
  reply.legacyQueryResult.isNone &&
    task.queries.size == reply.queryResults.size &&
    (task.queries.toArray.all fun (requestId, _) =>
      reply.queryResults.contains requestId) &&
    (reply.queryResults.toArray.all fun (_, result) =>
      validWorkflowQueryResult result)

private def validLegacyQueryReply (reply : WorkflowReply) : Bool :=
  reply.commands.isEmpty && reply.messages.isEmpty && reply.queryResults.isEmpty &&
    reply.coreUsedFlags.isEmpty && !reply.forceCreateNewWorkflowTask &&
    match reply.legacyQueryResult with
    | some result => validWorkflowQueryResult result
    | none => false

private def terminalWorkflowCommand (command : Command) : Bool :=
  match command.attributes with
  | some (.complete_workflow_execution_command_attributes _)
  | some (.fail_workflow_execution_command_attributes _)
  | some (.cancel_workflow_execution_command_attributes _)
  | some (.continue_as_new_workflow_execution_command_attributes _) => true
  | _ => false

private def terminalWorkflowReply (reply : WorkflowReply) : Bool :=
  reply.commands.any terminalWorkflowCommand

private def workflowResourceId?
    (execution : Option WorkflowExecution) : Option String :=
  execution.bind fun execution =>
    if execution.workflow_id.isEmpty then none
    else some execution.workflow_id

private def cacheExecution?
    (execution : Option WorkflowExecution) :
    Option Temporal.Worker.WorkflowCache.Execution := do
  let execution ← execution
  if execution.workflow_id.isEmpty || execution.run_id.isEmpty then
    none
  else
    some {
      workflowId := execution.workflow_id
      runId := execution.run_id
    }

private def resetStickyExecution
    (runtime : Runtime)
    (execution : Temporal.Worker.WorkflowCache.Execution) : IO Unit := do
  if runtime.sticky.isNone then
    return ()
  let result ← try
    runtime.service.resetStickyTaskQueue {
      «namespace» := runtime.temporalNamespace
      execution := some {
        workflow_id := execution.workflowId
        run_id := execution.runId
      }
    }
  catch _ =>
    pure (.error (.transport .actionFailed))
  match result with
  | .ok () => pure ()
  | .error error =>
      try
        runtime.effects.reportStickyResetFailure
          s!"could not reset sticky routing for Workflow '{execution.workflowId}' run '{execution.runId}': {repr error}"
      catch _ => pure ()

private def resetStickyExecutions
    (runtime : Runtime)
    (executions : Array Temporal.Worker.WorkflowCache.Execution) : IO Unit := do
  for execution in executions do
    resetStickyExecution runtime execution

private def disposeRetainedWorkflow
    (retained : RetainedWorkflow) : IO (Except Error Unit) := do
  try
    retained.dispose
    pure (.ok ())
  catch _ =>
    pure (.error (.localFailure .supervisor
      "could not dispose a retained Workflow session"))

private def disposeOwnedEvictions
    (runtime : Runtime)
    (evicted : Array
      (Temporal.Worker.WorkflowCache.OwnedEviction CachedWorkflow)) :
    IO (Except Error Unit) := do
  let mut firstFailure : Option Error := none
  for item in evicted do
    match ← disposeRetainedWorkflow item.session.toRetainedWorkflow with
    | .ok () => pure ()
    | .error error =>
        if firstFailure.isNone then
          firstFailure := some error
  resetStickyExecutions runtime (evicted.map (·.execution))
  match firstFailure with
  | none => pure (.ok ())
  | some error => pure (.error error)

private def closeWorkflowCache (runtime : Runtime) :
    IO (Except Error Unit) := do
  match runtime.workflowCache with
  | none => pure (.ok ())
  | some cache =>
      match ← cache.closeOwned with
      | .error error => pure (.error (.localFailure .supervisor
          s!"could not close the Workflow session cache: {repr error}"))
      | .ok evicted => disposeOwnedEvictions runtime evicted

private def failWorkflowLease
    (runtime : Runtime) (task : WorkflowTask)
    (resourceId : String)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause)
    (failure : Failure) :
    IO (Except Error Unit) := do
  let result ← replyWithRetry runtime .workflowResponse
    "could not fail the Temporal workflow task" 2 <|
    runtime.service.failWorkflowTask {
      task_token := task.task_token
      cause
      failure := some failure
      identity := runtime.identity
      «namespace» := runtime.temporalNamespace
      resource_id := resourceId
      deployment_options := runtime.deployment.map (·.options)
    }
  match runtime.workflowTaskMetrics with
  | some metrics => metrics.record true
  | none => pure ()
  pure result

private def failGenericWorkflowLease
    (runtime : Runtime) (task : WorkflowTask)
    (resourceId detail : String) :
    IO (Except Error Unit) :=
  failWorkflowLease runtime task resourceId
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    { «message» := detail }

initialize workflowPayloadSchema :
    Except String Temporal.ProtoPayloadVisitor.Schema ← pure (
  Temporal.ProtoPayloadVisitor.Schema.create
      _root_.Temporal.Api.Workflowservice.V1.FileDescriptors.service_files
    |>.mapError fun error => s!"Temporal API payload schema is invalid: {repr error}")

private def visitApiPayloadBytes
    (rootMessage : String) (bytes : ByteArray)
    (visitor : Temporal.ProtoPayloadVisitor.Visitor)
    (hook : Option Temporal.ProtoPayloadVisitor.ContextHook := none) :
    IO (Except String ByteArray) := do
  let schema ← match workflowPayloadSchema with
    | .ok schema => pure schema
    | .error detail => return .error detail
  let visited ← match hook with
    | none => Temporal.ProtoPayloadVisitor.visit schema rootMessage bytes visitor
    | some hook => (Temporal.ProtoPayloadVisitor.visitWithContextHook schema
        rootMessage bytes visitor hook)
  match visited with
  | .ok visited => pure (.ok visited)
  | .error error => pure (.error s!"Temporal payload traversal failed: {repr error}")

private def retrieveTaskPayloads
    (runtime : Runtime) (rootMessage : String)
    (encode : α → Except Protobuf.Encoding.ProtoError ByteArray)
    (decode : ByteArray → Except Protobuf.Encoding.ProtoError α)
    (task : α) : IO (Except String α) := do
  let encoded ← match encode task with
    | .ok encoded => pure encoded
    | .error error => return .error s!"could not encode {rootMessage}: {error}"
  let visitor : Temporal.ProtoPayloadVisitor.Visitor := fun payloads => do
    match runtime.externalStorage with
    | none =>
        if payloads.payloads.any Temporal.ExternalStorage.isReference then
          return .error "externally stored payload encountered without a configured driver"
        return .ok payloads
    | some storage =>
        let restored ← Temporal.ExternalStorage.retrieve storage payloads
        return restored.mapError fun error => s!"external payload retrieval failed: {repr error}"
  let visited ← match ← visitApiPayloadBytes rootMessage encoded visitor with
    | .ok visited => pure visited
    | .error detail => return .error detail
  if runtime.externalStorage.isNone then return .ok task
  return (decode visited).mapError fun error =>
    s!"could not decode externally restored {rootMessage}: {error}"

private def retrieveWorkflowTaskPayloads
    (runtime : Runtime) (task : WorkflowTask) :
    IO (Except String WorkflowTask) :=
  retrieveTaskPayloads runtime "temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse"
    _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.encode
    _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.decode task

private def storeWorkflowCompletionPayloads
    (runtime : Runtime) (task : WorkflowTask)
    (request : _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest) :
    IO (Except String
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest) := do
  let some storage := runtime.externalStorage | return .ok request
  let encoded ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode request with
    | .ok encoded => pure encoded
    | .error error => return .error s!"could not encode Workflow completion for external storage: {error}"
  let context : Temporal.ExternalStorage.StoreContext := {
    target := some (.workflow {
      temporalNamespace := runtime.temporalNamespace
      workflowType := task.workflow_typeD.name
      workflowId := task.workflow_executionD.workflow_id
      runId := task.workflow_executionD.run_id
    })
  }
  let visitorForContext
      (context : Temporal.ExternalStorage.StoreContext) :
      Temporal.ProtoPayloadVisitor.Visitor := fun payloads => do
    match ← Temporal.ExternalStorage.store storage context payloads with
    | .ok stored => pure (.ok stored)
    | .error error => pure (.error s!"external payload storage failed: {repr error}")
  let hook : Temporal.ProtoPayloadVisitor.ContextHook :=
    fun messageName bytes inherited =>
      let childContext? : Option Temporal.ExternalStorage.StoreContext :=
        if messageName ==
            "temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes" then
          match _root_.temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes.decode bytes with
          | .ok attributes => some {
              target := some (.workflow {
                temporalNamespace := if attributes.«namespace».isEmpty then
                    runtime.temporalNamespace
                  else attributes.«namespace»
                workflowType := attributes.workflow_typeD.name
                workflowId := attributes.workflow_id
              })
            }
          | .error _ => none
        else if messageName ==
            "temporal.api.command.v1.SignalExternalWorkflowExecutionCommandAttributes" then
          match _root_.temporal.api.command.v1.SignalExternalWorkflowExecutionCommandAttributes.decode bytes with
          | .ok attributes => some {
              target := some (.workflow {
                temporalNamespace := if attributes.«namespace».isEmpty then
                    runtime.temporalNamespace
                  else attributes.«namespace»
                workflowId := attributes.executionD.workflow_id
                runId := attributes.executionD.run_id
              })
            }
          | .error _ => none
        else if messageName ==
            "temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes" then
          match _root_.temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes.decode bytes with
          | .ok attributes => some {
              target := some (.workflow {
                temporalNamespace := runtime.temporalNamespace
                workflowType := attributes.workflow_type.map (·.name) |>.getD <|
                  task.workflow_typeD.name
                workflowId := task.workflow_executionD.workflow_id
              })
            }
          | .error _ => none
        else none
      childContext?.map visitorForContext |>.getD inherited
  let visited ← match ← visitApiPayloadBytes
      "temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest"
      encoded (visitorForContext context) (some (Temporal.ProtoPayloadVisitor.storageHook hook)) with
    | .ok visited => pure visited
    | .error detail => return .error detail
  pure <|
    _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.decode
      visited |>.mapError fun error =>
        s!"could not decode externally stored Workflow completion: {error}"

private def activityStoreContext
    (runtime : Runtime) (task : ActivityTask) :
    Temporal.ExternalStorage.StoreContext :=
  match task.workflow_execution with
  | some execution => {
      target := some (.workflow {
        temporalNamespace := runtime.temporalNamespace
        workflowType := task.workflow_typeD.name
        workflowId := execution.workflow_id
        runId := execution.run_id
      })
    }
  | none => {
      target := some (.activity {
        temporalNamespace := runtime.temporalNamespace
        activityType := task.activity_typeD.name
        activityId := task.activity_id
        runId := task.activity_run_id
      })
    }

private def visitStoredApiMessage
    (runtime : Runtime) (context : Temporal.ExternalStorage.StoreContext)
    (rootMessage : String)
    (encode : α → Except Protobuf.Encoding.ProtoError ByteArray)
    (decode : ByteArray → Except Protobuf.Encoding.ProtoError α)
    (value : α) : IO (Except String α) := do
  let some storage := runtime.externalStorage | return .ok value
  let encoded ← match encode value with
    | .ok encoded => pure encoded
    | .error error => return .error s!"could not encode {rootMessage}: {error}"
  let visitor : Temporal.ProtoPayloadVisitor.Visitor := fun payloads => do
    match ← Temporal.ExternalStorage.store storage context payloads with
    | .ok stored => pure (.ok stored)
    | .error error => pure (.error s!"external payload storage failed: {repr error}")
  let visited ← match ← visitApiPayloadBytes rootMessage encoded visitor
      (some (Temporal.ProtoPayloadVisitor.storageHook)) with
    | .ok visited => pure visited
    | .error detail => return .error detail
  pure <| decode visited |>.mapError fun error =>
    s!"could not decode externally stored {rootMessage}: {error}"

private def retrieveActivityTaskPayloads
    (runtime : Runtime) (task : ActivityTask) :
    IO (Except String ActivityTask) :=
  retrieveTaskPayloads runtime "temporal.api.workflowservice.v1.PollActivityTaskQueueResponse"
    _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse.encode
    _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse.decode task

private def nexusStoreContext : Temporal.ExternalStorage.StoreContext := {}

private def retrieveNexusTaskPayloads
    (runtime : Runtime) (task : NexusTask) :
    IO (Except String NexusTask) :=
  retrieveTaskPayloads runtime "temporal.api.workflowservice.v1.PollNexusTaskQueueResponse"
    _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueResponse.encode
    _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueResponse.decode task

private def legacyQueryFailureMessage
    (detail : String) (failure : Failure) : String :=
  let detail := Temporal.Payloads.boundedFailureDetail detail
  if !detail.isEmpty then detail
  else
    let failureDetail :=
      Temporal.Payloads.boundedFailureDetail failure.«message»
    if failureDetail.isEmpty then "Workflow query failed" else failureDetail

private def respondLegacyQueryLease
    (runtime : Runtime) (task : WorkflowTask)
    (result : _root_.temporal.api.query.v1.WorkflowQueryResult)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause :=
      .WORKFLOW_TASK_FAILED_CAUSE_UNSPECIFIED) : IO (Except Error Unit) := do
  let response ← replyWithRetry runtime .workflowResponse
    "could not complete the Temporal legacy query task" 2 <|
    runtime.service.respondQueryTaskCompleted {
      task_token := task.task_token
      completed_type := result.result_type
      query_result := result.answer
      error_message := result.error_message
      «namespace» := runtime.temporalNamespace
      failure := result.failure
      cause
      poller_group_id := task.poller_group_id
    }
  match runtime.workflowTaskMetrics with
  | some metrics =>
      metrics.record (result.result_type == .QUERY_RESULT_TYPE_FAILED)
  | none => pure ()
  pure response

private def failLegacyQueryLease
    (runtime : Runtime) (task : WorkflowTask) (detail : String)
    (failure : Failure)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause) :
    IO (Except Error Unit) :=
  respondLegacyQueryLease runtime task {
    result_type := .QUERY_RESULT_TYPE_FAILED
    error_message := legacyQueryFailureMessage detail failure
    failure := some failure
  } cause

private def failExternalStorageWorkflowLease
    (runtime : Runtime) (task : WorkflowTask)
    (resourceId detail : String) : IO (Except Error Unit) :=
  let detail := Temporal.Payloads.boundedFailureDetail detail
  let cause := _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE
  if task.query.isSome then
    failLegacyQueryLease runtime task detail { «message» := detail } cause
  else
    failWorkflowLease runtime task resourceId cause { «message» := detail }

private def failTaskLease
    (runtime : Runtime) (task : WorkflowTask)
    (resourceId detail : String) : IO (Except Error Unit) :=
  if task.query.isSome then
    failLegacyQueryLease runtime task detail { «message» := detail }
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
  else
    failGenericWorkflowLease runtime task resourceId detail

private def failWorkflowHandlerLease
    (runtime : Runtime) (task : WorkflowTask) (resourceId : String) :
    WorkflowHandlerError → IO (Except Error Unit)
  | .message detail =>
      failTaskLease runtime task resourceId detail
  | .taskFailure failure =>
      if task.query.isSome then
        failLegacyQueryLease runtime task failure.detail failure.failure
          failure.cause
      else
        failWorkflowLease runtime task resourceId failure.cause failure.failure

private def sdkMetadataTaskFailure
    (error : Temporal.Workflow.SdkMetadata.Error) :
    Temporal.Workflow.TaskFailure.TaskFailure :=
  let detail := s!"Unsupported Workflow SDK metadata: {repr error}"
  match Temporal.Workflow.TaskFailure.unsupportedFeature detail with
  | .ok failure => failure
  | .error conversionError => {
      kind := .unsupportedFeature
      detail := s!"{detail}; failure conversion failed: {repr conversionError}"
      failure := { «message» := detail }
    }

private def validateWorkflowTaskSdkMetadata
    (task : WorkflowTask) :
    Except Temporal.Workflow.TaskFailure.TaskFailure
      Temporal.Workflow.SdkMetadata.Ledger :=
  match Temporal.Workflow.SdkMetadata.Ledger.empty.observeEvents
      task.historyD.events with
  | .ok ledger => pure ledger
  | .error error => throw (sdkMetadataTaskFailure error)

private def sameHistoryEvent
    (left right : _root_.temporal.api.history.v1.HistoryEvent) : Bool :=
  match _root_.temporal.api.history.v1.HistoryEvent.encode left,
      _root_.temporal.api.history.v1.HistoryEvent.encode right with
  | .ok left, .ok right => left == right
  | _, _ => false

private def historyPageEvents
    (response :
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse) :
    Except Error (Array _root_.temporal.api.history.v1.HistoryEvent) := do
  if response.history.isSome && !response.raw_history.isEmpty then
    throw (.localFailure .workflowHistory
      "Temporal returned both structured and raw History")
  if response.raw_history.isEmpty then
    return response.historyD.events
  let mut events : Array _root_.temporal.api.history.v1.HistoryEvent := #[]
  for blob in response.raw_history do
    unless blob.encoding_type == Temporal.Proto.encodingTypeProto3 do
      throw (.localFailure .workflowHistory
        "Temporal returned an unsupported raw History encoding")
    if blob.data.isEmpty then
      throw (.localFailure .workflowHistory
        "Temporal returned an empty raw History batch")
    let history ← match _root_.temporal.api.history.v1.History.decode blob.data with
      | .ok history => pure history
      | .error _ => throw (.localFailure .workflowHistory
          "Temporal returned a malformed raw History batch")
    if history.events.isEmpty then
      throw (.localFailure .workflowHistory
        "Temporal returned a raw History batch without events")
    events := events ++ history.events
  pure events

private def appendHistory
    (prior : Array _root_.temporal.api.history.v1.HistoryEvent)
    (response :
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse) :
    Except Error (Array _root_.temporal.api.history.v1.HistoryEvent) := do
  let mut merged := prior
  for event in ← historyPageEvents response do
    let lastId := merged.back?.map (·.event_id) |>.getD 0
    if event.event_id <= lastId then
      let some existing := merged.find? (·.event_id == event.event_id)
        | throw (.localFailure .workflowHistory
            "Temporal History pagination overlap omitted an event")
      unless sameHistoryEvent existing event do
        throw (.localFailure .workflowHistory
          "Temporal History pagination returned conflicting overlap")
    else if merged.isEmpty || event.event_id == lastId + 1 then
      merged := merged.push event
    else
      throw (.localFailure .workflowHistory
        "Temporal History pagination returned an event gap")
  pure merged

private partial def fetchHistoryPages
    (runtime : Runtime)
    (signals : StopSignals)
    (task : WorkflowTask)
    (events : Array _root_.temporal.api.history.v1.HistoryEvent)
    (token : ByteArray)
    (pages : Nat)
    (skipArchival : Bool := true) :
    IO (Except Error WorkflowTask) := do
  if pages >= 1024 || events.size > 1_000_000 then
    return .error (.localFailure .workflowHistory
      "Temporal workflow history exceeded the replay bound")
  if token.isEmpty then
    return .ok { task with
      history := some { events }
      next_page_token := ByteArray.empty
    }
  let some execution := task.workflow_execution
    | return .error (.localFailure .workflowHistory
        "Temporal workflow history omitted its execution")
  let pageResult ← try
    runtime.service.getHistoryPage signals.workflowPoll {
      «namespace» := runtime.temporalNamespace
      execution := some execution
      next_page_token := token
      wait_new_event := false
      history_event_filter_type := .HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED
      skip_archival := skipArchival
    }
  catch _ =>
    return .error (.localFailure .workflowHistory
      "Temporal workflow history pagination threw unexpectedly")
  match pageResult with
  | .error error =>
      pure (.error (.remote .workflowHistory
        "could not fetch complete Temporal workflow history" error))
  | .ok response =>
      match appendHistory events response with
      | .error error => pure (.error error)
      | .ok events =>
          fetchHistoryPages runtime signals task events
            response.next_page_token (pages + 1) skipArchival

private def mergeHistoryFromStart
    (fetched tail : Array _root_.temporal.api.history.v1.HistoryEvent) :
    Except Error (Array _root_.temporal.api.history.v1.HistoryEvent) := do
  if fetched.isEmpty then
    throw (.localFailure .workflowHistory
      "Temporal returned an empty full-history fallback")
  let mut expectedId : Int64 := 1
  for event in fetched do
    unless event.event_id == expectedId do
      throw (.localFailure .workflowHistory
        "Temporal returned a non-contiguous full-history fallback")
    expectedId := expectedId + 1
  let mut merged := fetched
  for event in tail do
    let lastId := merged.back?.map (·.event_id) |>.getD 0
    if event.event_id <= lastId then
      let some prior := merged.find? (·.event_id == event.event_id)
        | throw (.localFailure .workflowHistory
            "Temporal full-history fallback overlap omitted an event")
      unless sameHistoryEvent prior event do
        throw (.localFailure .workflowHistory
          "Temporal full-history fallback disagreed with the polled tail")
    else if event.event_id == lastId + 1 then
      merged := merged.push event
    else
      throw (.localFailure .workflowHistory
        "Temporal full-history fallback left a gap before the polled tail")
  pure merged

/--
Recover a complete History for a sticky cache miss, preserving the exact task
token and ancillary query/update work from the poll response. The canonical
history RPC starts with an empty page token; its result must overlap the
already-polled tail exactly.
-/
private def fetchHistoryFromStart
    (runtime : Runtime) (signals : StopSignals)
    (task : WorkflowTask) : IO (Except Error WorkflowTask) := do
  let some execution := task.workflow_execution
    | return .error (.localFailure .workflowHistory
        "Temporal workflow history omitted its execution")
  let firstResult ← try
    runtime.service.getHistoryPage signals.workflowPoll {
      «namespace» := runtime.temporalNamespace
      execution := some execution
      next_page_token := ByteArray.empty
      wait_new_event := false
      history_event_filter_type := .HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED
      skip_archival := false
    }
  catch _ =>
    return .error (.localFailure .workflowHistory
      "Temporal full-history fallback threw unexpectedly")
  let first ← match firstResult with
    | .ok response => pure response
    | .error error => return .error (.remote .workflowHistory
        "could not fetch Temporal History from its first event" error)
  let firstEvents ← match historyPageEvents first with
    | .ok events => pure events
    | .error error => return .error error
  let fetchedTask ← match ← fetchHistoryPages runtime signals task
      firstEvents first.next_page_token 1 false with
    | .ok fetched => pure fetched
    | .error error => return .error error
  -- The polled tail was restored before cache acquisition. Restore the
  -- newly fetched History before comparing overlapping events with it.
  let fetched ← match ← retrieveTaskPayloads runtime "temporal.api.history.v1.History"
      _root_.temporal.api.history.v1.History.encode
      _root_.temporal.api.history.v1.History.decode fetchedTask.historyD with
    | .ok history => pure history.events
    | .error detail => return .error (.localFailure .workflowStorage detail)
  let tail := task.historyD.events
  let merged ← match mergeHistoryFromStart fetched tail with
    | .ok merged => pure merged
    | .error error => return .error error
  let frontier := if task.started_event_id > 0 then
      task.started_event_id else task.previous_started_event_id
  if frontier > 0 &&
      (merged.back?.map (·.event_id) |>.getD 0) < frontier then
    return .error (.localFailure .workflowHistory
      "Temporal full-history fallback did not reach the polled frontier")
  pure (.ok { task with
    history := some { events := merged }
    next_page_token := ByteArray.empty
  })

private inductive WorkflowCompletionError where
  | planning (error : Temporal.Worker.WorkflowTaskCompletion.Error)
  | delivery (error : Error)
  /-- Completion preflight or delivery proved the original token safe to settle. -/
  | safeToSettle (error : Error)
  | externalStorage (detail : String)
  | intermediateResponse
      (response :
        _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse)

private def workflowCompletionDeliveryError :
    Temporal.Worker.WorkflowTaskCompletion.DeliveryError →
      WorkflowCompletionError
  | .invalidPlan =>
      .safeToSettle (.localFailure .workflowResponse
        "Workflow Task completion pagination produced an invalid page plan")
  | .rpc error =>
      .delivery (.remote .workflowResponse
        "could not complete the Temporal workflow task" error)
  | .retryDelay =>
      .delivery (.localFailure .workflowResponse
        "Workflow Task completion page retry delay failed")
  | .actionRaised =>
      .delivery (.localFailure .workflowResponse
        "Workflow Task completion page RPC threw unexpectedly")
  | .bufferLost error =>
      .safeToSettle (.remote .workflowResponse
        "Workflow Task completion buffer-loss restart budget was exhausted"
        error)
  | .bufferLostRetryDelay error =>
      .safeToSettle (.remote .workflowResponse
        "Workflow Task completion buffer-loss restart delay failed" error)
  | .intermediateResponse response => .intermediateResponse response

private def completeWorkflowLease
    (runtime : Runtime) (task : WorkflowTask)
    (resourceId : String) (reply : WorkflowReply)
    (advertiseSticky : Bool := false) :
    IO (Except WorkflowCompletionError
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse) := do
  let sdkMetadataLedger ← match reply.sdkMetadata with
    | some ledger => pure ledger
    | none =>
        match Temporal.Workflow.SdkMetadata.Ledger.empty.observeEvents
            task.historyD.events with
        | .ok ledger => pure ledger
        | .error error =>
            return .error (.safeToSettle (.localFailure .workflowResponse
              s!"Workflow SDK metadata changed after validation: {repr error}"))
  let request :
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest := {
    task_token := task.task_token
    commands := reply.commands
    messages := reply.messages
    identity := runtime.identity
    worker_instance_key := runtime.workerInstanceKey
    worker_control_task_queue := workerControlTaskQueue runtime
    sticky_attributes :=
      if advertiseSticky then
        runtime.sticky.map fun sticky => {
          worker_task_queue := some {
            name := sticky.taskQueue
            kind := Temporal.Proto.taskQueueKindSticky
            normal_name := runtime.taskQueue
          }
          schedule_to_start_timeout := some {
            seconds := Int64.ofNat sticky.scheduleToStartTimeoutSeconds
          }
        }
      else
        none
    return_new_workflow_task := false
    force_create_new_workflow_task := reply.forceCreateNewWorkflowTask
    query_results := reply.queryResults
    «namespace» := runtime.temporalNamespace
    resource_id := resourceId
    sdk_metadata := some
      (Temporal.Worker.Capabilities.workflowTaskCompletedMetadataForLedger
        sdkMetadataLedger reply.coreUsedFlags)
    versioning_behavior := effectiveWorkflowVersioningBehavior runtime reply
    deployment_options := runtime.deployment.map (·.options)
  }
  let request ← match ← storeWorkflowCompletionPayloads runtime task request with
    | .ok request => pure request
    | .error detail => return .error (.externalStorage detail)
  let pages ← match Temporal.Worker.WorkflowTaskCompletion.plan
      runtime.workflowTaskCompletionPaginationSupported
      runtime.workflowTaskCompletionMaximumRequestBytes
      runtime.workflowTaskCompletionSizeLimitError request with
    | .ok pages => pure pages
    | .error error => return .error (.planning error)
  let backoff : IO (Except Unit Unit) := do
    match ← sleepRetry runtime .workflowResponse with
    | .ok () => pure (.ok ())
    | .error _ => pure (.error ())
  let delivered ← Temporal.Worker.WorkflowTaskCompletion.deliver pages
      (retryable runtime) backoff runtime.service.completeWorkflowTask
  match delivered with
  | .ok response =>
      match runtime.workflowTaskMetrics with
      | some metrics => metrics.record false
      | none => pure ()
      pure (.ok response)
  | .error error =>
      let mapped := workflowCompletionDeliveryError error
      match mapped with
      | .delivery _ =>
          match runtime.workflowTaskMetrics with
          | some metrics => metrics.record true
          | none => pure ()
      | _ => pure ()
      pure (.error mapped)

private def heartbeat
    (runtime : Runtime)
    (task : ActivityTask)
    (resourceId : String)
    (details : Option Payloads) :
    IO (Except Error
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse) := do
  let request :
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest := {
    task_token := task.task_token
    details
    identity := runtime.identity
    «namespace» := runtime.temporalNamespace
    resource_id := resourceId
  }
  let request ← match ← visitStoredApiMessage runtime
      (activityStoreContext runtime task)
      "temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest"
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.encode
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.decode
      request with
    | .ok request => pure request
    | .error detail => return .error (.localFailure .activityResponse detail)
  replyWithRetry runtime .activityResponse
    "could not heartbeat the Temporal activity task" 2 <|
    runtime.service.heartbeatActivityTask request

private def settleActivityExternalStorageFailure
    (runtime : Runtime) (task : ActivityTask) (resourceId detail : String) :
    IO (Except Error Unit) :=
  replyWithRetry runtime .activityResponse
    "could not fail the Temporal activity after external storage failure" 2 <|
    runtime.service.failActivityTask {
      task_token := task.task_token
      failure := some {
        «message» := Temporal.Payloads.boundedFailureDetail
          s!"Activity task external storage failure: {detail}"
      }
      identity := runtime.identity
      «namespace» := runtime.temporalNamespace
      resource_id := resourceId
      deployment_options := runtime.deployment.map (·.options)
    }

private def settleActivity
    (runtime : Runtime) (task : ActivityTask) (resourceId : String)
    (reply : ActivityReply)
    (lastHeartbeatDetails : Option Payloads := none) :
    IO (Except Error Unit) := do
  match reply with
  | .willCompleteAsync => pure (.ok ())
  | .completed result =>
      let request :
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest := {
        task_token := task.task_token
        result
        identity := runtime.identity
        «namespace» := runtime.temporalNamespace
        resource_id := resourceId
        deployment_options := runtime.deployment.map (·.options)
      }
      let request ← match ← visitStoredApiMessage runtime
          (activityStoreContext runtime task)
          "temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest"
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.encode
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.decode
          request with
        | .ok request => pure request
        | .error detail =>
            return ← settleActivityExternalStorageFailure runtime task resourceId detail
      replyWithRetry runtime .activityResponse
        "could not complete the Temporal activity task" 2 <|
        runtime.service.completeActivityTask request
  | .failed failure =>
      let request :
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest := {
        task_token := task.task_token
        failure := some failure
        last_heartbeat_details := lastHeartbeatDetails
        identity := runtime.identity
        «namespace» := runtime.temporalNamespace
        resource_id := resourceId
        deployment_options := runtime.deployment.map (·.options)
      }
      let request ← match ← visitStoredApiMessage runtime
          (activityStoreContext runtime task)
          "temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest"
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.encode
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.decode
          request with
        | .ok request => pure request
        | .error detail =>
            return ← settleActivityExternalStorageFailure runtime task resourceId detail
      replyWithRetry runtime .activityResponse
        "could not fail the Temporal activity task" 2 <|
        runtime.service.failActivityTask request
  | .canceled details =>
      let request :
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest := {
        task_token := task.task_token
        details
        identity := runtime.identity
        «namespace» := runtime.temporalNamespace
        resource_id := resourceId
        deployment_options := runtime.deployment.map (·.options)
      }
      let request ← match ← visitStoredApiMessage runtime
          (activityStoreContext runtime task)
          "temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest"
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.encode
          _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.decode
          request with
        | .ok request => pure request
        | .error detail =>
            return ← settleActivityExternalStorageFailure runtime task resourceId detail
      replyWithRetry runtime .activityResponse
        "could not cancel the Temporal activity task" 2 <|
        runtime.service.cancelActivityTask request

private def reportAbandonedSettlement
    (runtime : Runtime) (task : ActivityTask) (resourceId : String)
    (error : Error) : IO Unit := do
  let report :=
    s!"abandoning Temporal activity '{task.activity_id}' on resource \
      '{resourceId}': the terminal settlement was rejected and the task \
      is left to fail through its server-side timeouts: {repr error}"
  try runtime.effects.reportAbandonedActivitySettlement report
  catch _ => pure ()

/--
Send one terminal activity respond, abandoning the task when the respond
itself fails.  Java-SDK parity: after transient-retry exhaustion the SDK logs
the respond error and keeps the worker alive — a settlement rejection (for
example NOT_FOUND after an activity timeout, or an INVALID_ARGUMENT respond
the server refuses) is never process-fatal.  Nothing is swallowed: the report
hook publishes the rejection and the unsettled activity still fails visibly
through its server-side heartbeat/schedule timeouts; an abandoned task can
never surface as success.
-/
private def settleActivityOrAbandon
    (runtime : Runtime) (task : ActivityTask) (resourceId : String)
    (reply : ActivityReply)
    (lastHeartbeatDetails : Option Payloads := none) : IO Unit := do
  match ← settleActivity runtime task resourceId reply lastHeartbeatDetails with
  | .ok () => pure ()
  | .error error => reportAbandonedSettlement runtime task resourceId error

private def activityResourceId? (task : ActivityTask) : Option String :=
  if !task.activity_run_id.isEmpty then
    if task.activity_id.isEmpty then none else some task.activity_id
  else
    workflowResourceId? task.workflow_execution

private def registerActivityCancellation
    (runtime : Runtime) (task : ActivityTask) :
    IO (Except Error (Grpc.Cancellation × Temporal.Worker.WorkerCommands.Registration)) := do
  let some workerCommands := runtime.workerCommands
    | return .error (.localFailure .supervisor
        "Temporal Worker Command routing was not initialized")
  try
    let cancellation ← Grpc.Cancellation.create
    match ← workerCommands.register task.task_token cancellation with
    | .ok registration => pure (.ok (cancellation, registration))
    | .error .emptyTaskToken =>
        pure (.error (.localFailure .activityPoll
          "Temporal returned an activity task without a task token"))
    | .error .duplicateTaskToken =>
        pure (.error (.localFailure .supervisor
          "Temporal delivered an Activity task token already owned locally"))
  catch _ =>
    pure (.error (.localFailure .supervisor
      "could not register Temporal Activity cancellation"))

private def handleActivityTask
    (runtime : Runtime)
    (signals : StopSignals)
    (task : ActivityTask)
    (serverCancellation : Grpc.Cancellation) (receipt : Option ActivityReceipt) :
    IO (Except Error Bool) := do
  let task := canonicalizeActivityInput task
  let standalone := !task.activity_run_id.isEmpty
  let resourceId? := activityResourceId? task
  if resourceId?.isNone then
    let primary := Error.localFailure .activityPoll
      "Temporal returned an activity task without a resource ID"
    settleActivityOrAbandon runtime task ""
      (.failed { «message» := primary.detail })
    return .error primary
  let resourceId := resourceId?.getD ""
  let malformedScope := if standalone then
    task.workflow_execution.isSome || task.workflow_type.isSome ||
      task.activity_id.isEmpty
  else
    task.workflow_execution.isNone || task.workflow_type.isNone
  if malformedScope || task.activity_type.isNone then
    let primary := Error.localFailure .activityPoll
      "Temporal returned a malformed activity task"
    settleActivityOrAbandon runtime task resourceId
      (.failed { «message» := primary.detail })
    return .error primary
  if !standalone then
    let workflowType := task.workflow_typeD.name
    if let some admitted := runtime.handlers.supportedWorkflowTypes then
      if !admitted.contains workflowType then
        let detail :=
          "Temporal delivered an activity for an unsupported workflow type"
        settleActivityOrAbandon runtime task resourceId
          (.failed { «message» := detail })
        return .error (.localFailure .activityHandler detail)
  let sendHeartbeat : HeartbeatSender := fun details => do
    match ← heartbeat runtime task resourceId details with
    | .ok response => pure (.ok response)
    | .error error =>
        if error.peerStatus?.any (fun status => status.code == .notFound) then
          pure (.error .notFound)
        else
          pure (.error (.other s!"{repr error}"))
  -- A command may already have arrived while this owner was waiting to run.
  let start : ActivityStart := {
    limiter := runtime.activityRateLimiter
    deadline := receipt.bind (activityDeadline task)
    effects := runtime.handlers.activityLivenessEffects
    pending := ← IO.mkRef none
    observedExpiry := ← IO.mkRef false
    dispatched := ← IO.mkRef false
  }
  let check := start.preDispatchSettlement? signals.shutdown serverCancellation receipt
  let settlement : ActivitySettlement ← if let some early ← check then
    pure early
  else if receipt.isNone then
    pure { reply := failureReply "Could not read the Activity receipt time" }
  else
    let retrieved ← retrieveActivityTaskPayloads runtime task
    if let some early ← check then
      pure early
    else match retrieved with
    | .error detail =>
        match ← settleActivityExternalStorageFailure runtime task resourceId detail with
        | .ok () => pure ()
        | .error error => reportAbandonedSettlement runtime task resourceId error
        return .ok true
    | .ok task =>
        superviseActivity task runtime.temporalNamespace
          runtime.taskQueue runtime.identity signals.shutdown serverCancellation
          start sendHeartbeat (activityLogger runtime task)
          (fun context => do
            try runtime.handlers.activity context
            catch _ => pure (.error "activity handler threw unexpectedly"))
          runtime.defaultActivityHeartbeatThrottleMilliseconds
          runtime.maximumActivityHeartbeatThrottleMilliseconds
          runtime.localActivityTimeoutBufferMilliseconds
  unless settlement.suppressSettlement do
    settleActivityOrAbandon runtime task resourceId settlement.reply
      settlement.lastHeartbeatDetails
  pure (.ok <| match settlement.reply with
    | .failed _ => true
    | _ => false)

private def settleUnstartedActivity
    (runtime : Runtime) (task : ActivityTask) (detail : String) :
    IO (Except Error Unit) := do
  if task.task_token.isEmpty then
    pure (.error (.localFailure .activityPoll
      "Temporal returned an activity task without a task token"))
  else
    let resourceId? := activityResourceId? task
    let settlementDetail := if resourceId?.isSome then detail else
      "Temporal returned an activity task without a resource ID"
    settleActivityOrAbandon runtime task (resourceId?.getD "")
      (.failed { «message» := settlementDetail })
    match runtime.activityTaskMetrics with
    | some metrics => metrics.record true
    | none => pure ()
    pure (.ok ())

private structure RegisteredActivity where
  task : ActivityTask
  slot : ActivitySlot
  serverCancellation : Grpc.Cancellation
  registration : Temporal.Worker.WorkerCommands.Registration

/-- On rejection the caller still owns the reservation. An eager batch must
finish registering its siblings before releasing even a rejected slot. -/
private def ActivitySupervisor.registerReserved
    (supervisor : ActivitySupervisor) (task : ActivityTask) (slot : ActivitySlot) :
    IO (Except Error RegisteredActivity) := do
  match ← registerActivityCancellation supervisor.runtime task with
  | .ok (serverCancellation, registration) =>
      pure (.ok { task, slot, serverCancellation, registration })
  | .error error => pure (.error error)

private def ActivitySupervisor.releaseRejected
    (supervisor : ActivitySupervisor) (slot : ActivitySlot) (error : Error) :
    IO (Except Error Unit) := do
  -- A duplicate token belongs to the existing owner alone.
  if let some metrics := supervisor.runtime.activityTaskMetrics then
    metrics.record true
  match ← supervisor.releaseReserved slot with
  | .error cleanup => pure (.error cleanup)
  | .ok () => pure (.error error)

/-- Consume the registration and slot together, including on failed use,
promotion or spawn. Only a published owner can outlive submission. -/
private def ActivitySupervisor.submitRegistered
    (supervisor : ActivitySupervisor) (registered : RegisteredActivity)
    (receipt : Option ActivityReceipt) (eager : Bool := false) :
    IO (Except Error Unit) := do
  let ⟨task, slot, serverCancellation, registration⟩ := registered
  let marked ← slot.supplierLease.markUsed {
    typeName := task.activity_typeD.name
    taskQueue := supervisor.runtime.taskQueue
    workflowId := task.workflow_executionD.workflow_id
    runId := task.workflow_executionD.run_id
    activityId := task.activity_id
  } (rejectOnCallbackError := eager)
  unless marked do
    registration.unregister
    let error := Error.localFailure .supervisor
      "Temporal Activity slot could not be marked used"
    let settled ← settleUnstartedActivity supervisor.runtime task error.detail
    let released ← supervisor.releaseReserved slot
    match settled, released with
    | .error cleanup, _ =>
        supervisor.recordFailure cleanup
        return .error cleanup
    | .ok (), .error cleanup => return .error cleanup
    | .ok (), .ok () => return .error error
  match ← supervisor.promoteReserved slot with
  | .closing =>
      registration.unregister
      return ← settleUnstartedActivity supervisor.runtime task
        "Temporal activity worker stopped before execution"
  | .failed error =>
      registration.unregister
      let settled ← settleUnstartedActivity supervisor.runtime task
        error.detail
      let released ← supervisor.releaseReserved slot
      match settled, released with
      | .error cleanup, _ =>
          supervisor.recordFailure cleanup
          return .error cleanup
      | .ok (), .error _ => return .error error
      | .ok (), .ok () => return .error error
  | .promoted => pure ()
  -- Promotion made this slot visible to the reaper, even if
  -- spawning fails before an owner can publish a result.
  let finishInline := fun (result : Except Error Unit) => do
    let result ← match ← supervisor.finishRunning slot result with
      | .ok () => pure result
      | .error error => pure (Except.error error)
    slot.publication.resolve (.inline result)
    pure result
  let action : IO (Except Error Unit) := do
    let result ← try
      handleActivityTask supervisor.runtime supervisor.signals task
        serverCancellation receipt
    catch _ =>
      pure (.error (.localFailure .supervisor
        "Temporal activity owner failed unexpectedly"))
    finally
      registration.unregister
    let failed := match result with
      | .ok failed => failed
      | .error _ => true
    match supervisor.runtime.activityTaskMetrics with
    | some metrics => metrics.record failed
    | none => pure ()
    let result := result.map fun _ => ()
    match ← supervisor.finishRunning slot result with
    | .ok () => pure result
    | .error error => pure (.error error)
  let spawned : Except IO.Error ActivityOwnedTask ← try
    pure (Except.ok (← supervisor.runtime.effects.spawnActivity action))
  catch error =>
    pure (Except.error error)
  match spawned with
  | .ok owner =>
      slot.publication.resolve (.spawned owner registration)
      pure (.ok ())
  | .error _ =>
      registration.unregister
      let primary := Error.localFailure .supervisor
        "could not allocate a Temporal activity owner"
      let result : Except Error Unit ←
        match ← settleUnstartedActivity supervisor.runtime task primary.detail with
        | .ok () => pure (Except.error primary)
        | .error cleanup => pure (Except.error cleanup)
      finishInline result

private def ActivitySupervisor.submitReserved
    (supervisor : ActivitySupervisor)
    (task : ActivityTask)
    (admission : ActivityAdmission) : IO (Except Error Unit) := do
  match admission with
  | .failed error =>
      -- The poll/complete RPC already transferred this task token before the
      -- local reservation was checked. Even an invariant rejection therefore
      -- retains the obligation to send one terminal response.
      match ← settleUnstartedActivity supervisor.runtime task error.detail with
      | .ok () => pure (.error error)
      | .error cleanup =>
          supervisor.recordFailure cleanup
          pure (.error cleanup)
  | .closing =>
      -- A task token was already transferred, so close still owns one terminal
      -- response even though admission has ended.
      settleUnstartedActivity supervisor.runtime task
        "Temporal activity worker stopped before execution"
  | .admitted slot =>
      match ← supervisor.registerReserved task slot with
      | .error error => supervisor.releaseRejected slot error
      | .ok registered =>
          let receipt ← activityReceipt supervisor.runtime.handlers.activityLivenessEffects
          supervisor.submitRegistered registered receipt

private def ActivitySlot.join (slot : ActivitySlot) : IO (Except Error Unit) := do
  match ← IO.wait slot.publication.result? with
  | none =>
      pure (.error (.localFailure .supervisor
        s!"Temporal activity owner {slot.sequence} was not published"))
  | some (.inline result) => pure result
  | some (.spawned task registration) =>
      let result ← IO.wait task
      -- A custom spawner can fail before calling the action.
      -- Unregister is idempotent by ID, even if the task token was reused.
      registration.unregister
      match result with
      | .ok result => pure result
      | .error _ =>
          pure (.error (.localFailure .supervisor
            s!"Temporal activity owner {slot.sequence} could not be joined"))

/-- Claim publications in order, then join in physical completion order.
The state wake also interrupts the wait when another owner is published. -/
private def ActivitySupervisor.reap
    (supervisor : ActivitySupervisor) : IO (Except Error Unit) := do
  let mut waiting : List ActivitySlot := []
  let mut failure : Option Error := none
  repeat
    if let some slot ← waiting.findM? (fun slot => IO.hasFinished slot.finished) then
      waiting := waiting.filter (·.sequence != slot.sequence)
      match ← supervisor.finishJoined slot (← slot.join) with
      | .ok () => pure ()
      | .error error => failure := failure.orElse fun _ => some error
      continue
    match ← supervisor.next with
    | .failed error ownedSlots =>
        -- Keep the last checked graph quarantined, but drain physical owners.
        for slot in ownedSlots do
          discard <| slot.join
          discard <| slot.supplierLease.release
        return .error (failure.getD error)
    | .slot slot => waiting := slot :: waiting
    | .stop =>
        match waiting with
        | [] => return failure.elim (.ok ()) Except.error
        | first :: rest =>
            discard <| IO.waitAny (first.finished :: rest.map (·.finished))
    | .wait wake =>
        let some () ← IO.waitAny (wake.result? :: waiting.map (·.finished))
          | let error := Error.localFailure .supervisor
              "Temporal activity supervisor notification was dropped"
            supervisor.recordFailure error
            return .error error

private structure EagerActivityReservation where
  activityId : String
  activityType : String
  slot : ActivitySlot

private structure EagerWorkflowCompletion where
  reply : WorkflowReply
  reservations : Array EagerActivityReservation

private def setEagerActivityRequest
    (command : Command)
    (attributes :
      _root_.temporal.api.command.v1.ScheduleActivityTaskCommandAttributes)
    (enabled : Bool) : Command := {
  command with
  attributes := some (.schedule_activity_task_command_attributes {
    attributes with request_eager_execution := enabled
  })
}

private def releaseEagerActivityReservations
    (supervisor : ActivitySupervisor)
    (reservations : Array EagerActivityReservation) :
    IO (Except Error Unit) := do
  let mut firstFailure : Option Error := none
  for reservation in reservations do
    match ← supervisor.releaseReserved reservation.slot with
    | .ok () => pure ()
    | .error error =>
        if firstFailure.isNone then
          firstFailure := some error
  match firstFailure with
  | none => pure (.ok ())
  | some error => pure (.error error)

private def scheduledActivityIdCounts
    (commands : Array Command) : Std.HashMap String Nat :=
  commands.foldl (fun counts command =>
    match command.attributes with
    | some (.schedule_activity_task_command_attributes attributes) =>
        counts.insert attributes.activity_id
          ((counts.get? attributes.activity_id).getD 0 + 1)
    | _ => counts) {}

/--
Reserve shared Activity capacity before asking the service to transfer an
eager task token. Eager execution is only a best-effort optimization: an
ineligible command or unavailable slot retains every other command field but
has its request bit cleared before the Workflow Task completion is sent.
-/
private def prepareEagerWorkflowCompletion
    (supervisor : ActivitySupervisor)
    (reply : WorkflowReply) : IO (Except Error EagerWorkflowCompletion) := do
  let runtime := supervisor.runtime
  let activityIdCounts := scheduledActivityIdCounts reply.commands
  let mut commands : Array Command := #[]
  let mut reservations : Array EagerActivityReservation := #[]
  for command in reply.commands do
    match command.attributes with
    | some (.schedule_activity_task_command_attributes attributes) =>
        if !attributes.request_eager_execution then
          commands := commands.push command
        else
          let sameTaskQueue := attributes.task_queue.any fun taskQueue =>
            taskQueue.name == runtime.taskQueue
          let activityType := attributes.activity_typeD.name
          let uniqueActivityId := !attributes.activity_id.isEmpty &&
            activityIdCounts.get? attributes.activity_id == some 1
          let eligible := runtime.handlers.pollerMode.pollsActivity &&
            sameTaskQueue && uniqueActivityId && !activityType.isEmpty &&
            reservations.size <
              runtime.maxEagerActivityReservationsPerWorkflowTask
          if !eligible then
            commands := commands.push
              (setEagerActivityRequest command attributes false)
          else
            match ← supervisor.tryReserveEager with
            | .admitted slot =>
                commands := commands.push command
                reservations := reservations.push {
                  activityId := attributes.activity_id
                  activityType
                  slot
                }
            | .closing | .wait _ =>
                commands := commands.push
                  (setEagerActivityRequest command attributes false)
            | .failed error =>
                -- The failed transition already closed the supervisor. Release
                -- every earlier private reservation before surfacing it.
                match ← releaseEagerActivityReservations supervisor reservations with
                | .ok () => return .error error
                | .error cleanup => return .error cleanup
    | _ => commands := commands.push command
  pure (.ok {
    reply := { reply with commands }
    reservations
  })

private def exactWorkflowExecution
    (expected actual : Option WorkflowExecution) : Bool :=
  match expected, actual with
  | some expected, some actual =>
      !expected.workflow_id.isEmpty && !expected.run_id.isEmpty &&
        expected.workflow_id == actual.workflow_id &&
        expected.run_id == actual.run_id
  | _, _ => false

private def wellFormedEagerActivityTask (task : ActivityTask) : Bool :=
  !task.task_token.isEmpty && !task.activity_id.isEmpty &&
    task.workflow_type.isSome && task.activity_type.isSome

private def eagerActivityIdCounts
    (tasks : Array ActivityTask) : Std.HashMap String Nat :=
  tasks.foldl (fun counts task =>
    counts.insert task.activity_id
      ((counts.get? task.activity_id).getD 0 + 1)) {}

private def reportEagerActivityContainment
    (supervisor : ActivitySupervisor) (detail : String) : IO Unit := do
  try
    supervisor.runtime.effects.reportAbandonedActivitySettlement detail
  catch _ => pure ()

private def settleDefensiveEagerActivity
    (supervisor : ActivitySupervisor)
    (task : ActivityTask) (detail : String) : IO Unit := do
  match ← settleUnstartedActivity supervisor.runtime task detail with
  | .ok () => pure ()
  | .error error =>
      reportEagerActivityContainment supervisor error.detail

/--
Transfer each returned eager token to its exact reserved Activity slot. The
completed Workflow namespace, execution, Workflow type, batch-unique Activity
ID, and scheduled Activity type must all match. Every unmatched or malformed
token is settled defensively, every unused slot is released, and one failure
never abandons the rest of the transferred batch.
-/
private def handleEagerActivityTasks
    (supervisor : ActivitySupervisor)
    (expectedExecution : Option WorkflowExecution)
    (expectedWorkflowType : String)
    (executeReturned : Bool)
    (reservations : Array EagerActivityReservation)
    (tasks : Array ActivityTask) : IO (Except Error Unit) := do
  let idCounts := eagerActivityIdCounts tasks
  let mut remaining := reservations
  let mut registered : Array RegisteredActivity := #[]
  -- Supplier callbacks, settlement RPCs and even diagnostic callbacks can
  -- cancel a sibling. Queue them in response order until every eligible
  -- token is visible to Worker Commands.
  let mut deferred : Array (IO (Except Error Unit)) := #[]
  let defend (task : ActivityTask) (detail : String) : IO (Except Error Unit) := do
    settleDefensiveEagerActivity supervisor task detail
    pure (.ok ())
  let mut seenTokens : Array ByteArray := #[]
  for task in tasks do
    let tokenCount := tasks.foldl (fun count candidate =>
      if candidate.task_token == task.task_token then count + 1 else count) 0
    let ambiguousToken := !task.task_token.isEmpty && tokenCount > 1
    let tokenAlreadySeen := !task.task_token.isEmpty &&
      seenTokens.any (fun token => token == task.task_token)
    unless task.task_token.isEmpty do
      seenTokens := seenTokens.push task.task_token
    if ambiguousToken then
      let error := Error.localFailure .workflowResponse
        "Temporal returned the same eager Activity task token more than once"
      deferred := deferred.push do
        if tokenAlreadySeen then
          reportEagerActivityContainment supervisor error.detail
        else
          settleDefensiveEagerActivity supervisor task error.detail
        pure (.error error)
    else
      let uniqueActivityId :=
        idCounts.get? task.activity_id == some 1
      let exactExecution :=
        exactWorkflowExecution expectedExecution task.workflow_execution
      let workflowTypeMatches := !expectedWorkflowType.isEmpty &&
        task.workflow_type.any fun workflowType =>
          workflowType.name == expectedWorkflowType
      let namespaceMatches :=
        !supervisor.runtime.temporalNamespace.isEmpty &&
          task.workflow_namespace == supervisor.runtime.temporalNamespace
      let reservationMatchCount :=
        (remaining.filter fun reservation =>
          reservation.activityId == task.activity_id).size
      let reservationIndex := remaining.findIdx? fun reservation =>
        reservation.activityId == task.activity_id
      if executeReturned && uniqueActivityId && reservationMatchCount == 1 &&
          exactExecution && workflowTypeMatches && namespaceMatches &&
          wellFormedEagerActivityTask task then
        match reservationIndex with
        | some index =>
            match remaining[index]? with
            | some reservation =>
                let activityTypeMatches := task.activity_type.any fun activityType =>
                  activityType.name == reservation.activityType
                if activityTypeMatches then
                  remaining := remaining.eraseIdxIfInBounds index
                  match ← supervisor.registerReserved task reservation.slot with
                  | .ok activity => registered := registered.push activity
                  | .error error =>
                      deferred := deferred.push (supervisor.releaseRejected reservation.slot error)
                else
                  deferred := deferred.push (defend task
                    "Temporal returned an eager Activity task with a mismatched Activity type")
            | none =>
                let error := Error.localFailure .supervisor
                  "Temporal eager Activity reservation index was invalid"
                deferred := deferred.push do
                  settleDefensiveEagerActivity supervisor task error.detail
                  pure (.error error)
        | none =>
            deferred := deferred.push (defend task
              "Temporal returned an eager Activity task without an exact reserved command")
      else
        deferred := deferred.push (defend task
          "Temporal returned a malformed or mismatched eager Activity task")
  -- The shared receipt clock is also a user callback. It can block while
  -- a Worker Command cancels any member of the returned batch.
  let received ← if registered.isEmpty then pure none else
    activityReceipt supervisor.runtime.handlers.activityLivenessEffects
  let mut firstFailure : Option Error := none
  for cleanup in deferred do
    if let .error error ← cleanup then
      if firstFailure.isNone then firstFailure := some error
  for activity in registered do
    match ← supervisor.submitRegistered activity received (eager := true) with
    | .ok () => pure ()
    | .error error =>
        if firstFailure.isNone then firstFailure := some error
  match ← releaseEagerActivityReservations supervisor remaining with
  | .ok () => pure ()
  | .error error =>
      if firstFailure.isNone then
        firstFailure := some error
  match firstFailure with
  | none => pure (.ok ())
  | some error => pure (.error error)

private def settleUnexpectedFollowupWorkflowTask
    (runtime : Runtime) (followup : Option WorkflowTask)
    (detail : String) :
    IO (Except Error Unit) := do
  let some followup := followup | return .ok ()
  if followup.task_token.isEmpty then
    pure (.error (.localFailure .workflowResponse detail))
  else
    let resourceId :=
      (workflowResourceId? followup.workflow_execution).getD ""
    failTaskLease runtime followup resourceId detail

private def containUnexpectedFollowupWorkflowTask
    (runtime : Runtime) (followup : Option WorkflowTask) :
    IO (Except Error Unit) := do
  let some _ := followup | return .ok ()
  let detail :=
    "Temporal returned an unexpected follow-up workflow task while immediate return was disabled"
  match ← settleUnexpectedFollowupWorkflowTask runtime followup detail with
  | .ok () => pure (.error (.localFailure .workflowResponse detail))
  | .error cleanup => pure (.error cleanup)

private abbrev WorkflowCacheLease :=
  Temporal.Worker.WorkflowCache.Lease CachedWorkflow

private structure PreparedWorkflow where
  task : WorkflowTask
  reply : WorkflowReply
  execution : Option Temporal.Worker.WorkflowCache.Execution := none
  lease : Option WorkflowCacheLease := none
  candidate : Option RetainedWorkflow := none
  priorUpdates : RecordedUpdates := {}
  /--
  Handler execution may consume retained worker-owned resources before it
  returns an immutable Engine candidate. Validation rejection must therefore
  drop rather than restore this lease.
  -/
  dropOnRollback : Bool := false
  /-- The candidate does not alias the prior session returned by lease drop. -/
  disposeCandidateOnDrop : Bool := false
  publish : IO Unit := pure ()

/-- Result of preparing an already-accepted Workflow Task for settlement. -/
private inductive WorkflowPreparation where
  | prepared (workflow : PreparedWorkflow)
  | handlerFailure (error : WorkflowHandlerError)
  /-- Shutdown linearized before this accepted task acquired cache ownership. -/
  | shutdown

private def workflowShutdownPreparationDetail : String :=
  "Temporal workflow worker stopped before execution"

private def WorkflowPreparation.ofHandlerResult
    (result : Except WorkflowHandlerError PreparedWorkflow) :
    WorkflowPreparation :=
  match result with
  | .ok workflow => .prepared workflow
  | .error error => .handlerFailure error

private def completeHistoryPresent (task : WorkflowTask) : Bool :=
  match task.history.bind (·.events[0]?) with
  | some event =>
      event.event_id == 1 &&
        event.event_type == Temporal.Proto.eventWorkflowExecutionStarted
  | none => false

private def cacheFailure (context : String)
    (error : Temporal.Worker.WorkflowCache.Error) : Error :=
  .localFailure .supervisor s!"{context}: {repr error}"

private def wallClockTimestamp : IO _root_.google.protobuf.Timestamp := do
  let timestamp ← Std.Time.Timestamp.now
  let nanoseconds := timestamp.val.toNanoseconds.val
  pure {
    seconds := Int64.ofInt (nanoseconds.ediv 1000000000)
    nanos := Int32.ofInt (nanoseconds.emod 1000000000)
  }

private def recordPollSuccess
    (target : Option (IO.Ref (Option _root_.google.protobuf.Timestamp))) :
    IO Unit := do
  let some target := target | return
  try target.set (some (← wallClockTimestamp)) catch _ => pure ()

private def recordWorkflowPollSuccess (runtime : Runtime) : IO Unit :=
  recordPollSuccess <| runtime.pollSuccessMetrics.map fun metrics =>
    match runtime.workflowPollKind with
    | .normal => metrics.workflow
    | .sticky _ => metrics.stickyWorkflow

private def recordWorkflowCacheAcquisition
    (runtime : Runtime) (hit : Bool) : IO Unit := do
  if let some metrics := runtime.workflowCacheMetrics then
    if hit then metrics.hits.modify (· + 1)
    else metrics.misses.modify (· + 1)

private def rollbackWorkflowCacheLease
    (runtime : Runtime) (lease : WorkflowCacheLease) :
    IO (Except Error Unit) := do
  match ← lease.rollbackOwned with
  | .error error => pure (.error (cacheFailure
      "could not roll back a Workflow cache lease" error))
  | .ok evicted =>
      disposeOwnedEvictions runtime evicted

private def dropPrepared
    (runtime : Runtime) (prepared : PreparedWorkflow)
    (resetCurrent : Bool := false) : IO (Except Error Unit) := do
  let evicted : Except Error
      (Array (Temporal.Worker.WorkflowCache.OwnedEviction CachedWorkflow)) ←
      match prepared.lease with
    | none => pure (Except.ok #[])
    | some lease =>
        match ← lease.dropOwned with
        | .error error => pure (Except.error (cacheFailure
            "could not drop a Workflow cache lease" error))
        | .ok evicted => pure (Except.ok evicted)
  match evicted with
  | .error error => pure (.error error)
  | .ok evicted =>
      let evictedCleanup ← disposeOwnedEvictions runtime evicted
      let candidateCleanup ←
        if prepared.disposeCandidateOnDrop then
          match prepared.candidate with
          | none => pure (Except.ok ())
          | some candidate => disposeRetainedWorkflow candidate
        else
          pure (.ok ())
      if resetCurrent then
        match prepared.execution with
        | some execution =>
            unless (evicted.map (·.execution)).contains execution do
              resetStickyExecution runtime execution
        | none => pure ()
      match evictedCleanup with
      | .error error => pure (.error error)
      | .ok () => pure candidateCleanup

private def rollbackPrepared
    (runtime : Runtime) (prepared : PreparedWorkflow) :
    IO (Except Error Unit) := do
  if prepared.dropOnRollback then
    dropPrepared runtime prepared true
  else
    match prepared.lease with
    | none => pure (.ok ())
    | some lease => rollbackWorkflowCacheLease runtime lease

private def commitPrepared
    (runtime : Runtime) (prepared : PreparedWorkflow) (updates : RecordedUpdates) :
    IO (Except Error Unit) := do
  match prepared.lease, prepared.candidate with
  | none, none => pure (.ok ())
  | some lease, some candidate =>
      let published : Except IO.Error Unit ← try
        prepared.publish
        pure (Except.ok ())
      catch error => pure (Except.error error)
      match published with
      | .error _ =>
          match ← dropPrepared runtime prepared true with
          | .ok () => pure (.error (.localFailure .supervisor
              "could not publish a retained Workflow session"))
          | .error error => pure (.error error)
      | .ok () =>
          match ← lease.commitOwned { toRetainedWorkflow := candidate, updates } with
          | .error error =>
              match ← disposeRetainedWorkflow candidate with
              | .ok () => pure (.error (cacheFailure
                  "could not commit a Workflow cache lease" error))
              | .error cleanup => pure (.error cleanup)
          | .ok evicted =>
              disposeOwnedEvictions runtime evicted
  | _, _ =>
      pure (.error (.localFailure .supervisor
        "Workflow cache preparation lost its candidate ownership"))

private def rawWorkflowAttempt
    (runtime : Runtime) (shutdown : Grpc.Cancellation)
    (ingestionTimeMilliseconds : Nat)
    (task : WorkflowTask) :
    IO (Except WorkflowHandlerError WorkflowReply) := do
  try
    match runtime.handlers.workflowWithContext? with
    | some workflow => workflow {
        task
        temporalNamespace := runtime.temporalNamespace
        taskQueue := runtime.taskQueue
        workerIdentity := runtime.identity
        shutdown
        ingestionTimeMilliseconds
        localActivityAdmission := runtime.localActivityAdmission
        workerBuildId := runtime.deployment.map (·.options.build_id) |>.getD ""
        logger := workflowLogger runtime task
      }
    | none => runtime.handlers.workflow task
  catch _ => pure (.error "workflow handler threw unexpectedly")

private def retainedStart
    (runtime : Runtime) (shutdown : Grpc.Cancellation)
    (ingestionTimeMilliseconds : Nat)
    (task : WorkflowTask) :
    IO (Except WorkflowHandlerError
      (RetainedWorkflowAttempt × RetainedWorkflow)) := do
  let result ← try
    match runtime.handlers.startRetainedWithContext? with
    | some start => start {
        task
        temporalNamespace := runtime.temporalNamespace
        taskQueue := runtime.taskQueue
        workerIdentity := runtime.identity
        shutdown
        ingestionTimeMilliseconds
        localActivityAdmission := runtime.localActivityAdmission
        workerBuildId := runtime.deployment.map (·.options.build_id) |>.getD ""
        logger := workflowLogger runtime task
      }
    | none =>
        match runtime.handlers.startRetained? with
        | some start => start task
        | none => pure (.error
            "Workflow handler omitted retained execution support")
    catch _ => pure (.error "retained Workflow handler threw unexpectedly")
  pure (result.map fun started =>
    ({ reply := started.reply, publish := started.publish }, started.retained))

private def retainedAdvance
    (runtime : Runtime)
    (retained : RetainedWorkflow) (shutdown : Grpc.Cancellation)
    (ingestionTimeMilliseconds : Nat)
    (task : WorkflowTask) :
    IO (Except WorkflowHandlerError
      (RetainedWorkflowAttempt × RetainedWorkflow)) := do
  let result ← try
    match retained.advanceWithContext? with
    | some advance => advance {
        task
        temporalNamespace := runtime.temporalNamespace
        taskQueue := runtime.taskQueue
        workerIdentity := runtime.identity
        shutdown
        ingestionTimeMilliseconds
        localActivityAdmission := runtime.localActivityAdmission
        workerBuildId := runtime.deployment.map (·.options.build_id) |>.getD ""
        logger := workflowLogger runtime task
      }
    | none => retained.advance task
    catch _ => pure (.error "retained Workflow handler threw unexpectedly")
  pure (result.map fun attempt => (attempt, retained))

private def prepareWorkflow
    (runtime : Runtime) (signals : StopSignals)
    (ingestionTimeMilliseconds : Nat) (task : WorkflowTask) :
    IO (Except Error WorkflowPreparation) := do
  let execution? := cacheExecution? task.workflow_execution
  match runtime.workflowCache, execution? with
  | none, _ | _, none =>
      if runtime.handlers.requiresRetainedWorkflowTasks then
        pure (.error (.localFailure .supervisor
          "required retained Workflow execution was unavailable"))
      else
        pure (.ok (.ofHandlerResult <| (← rawWorkflowAttempt runtime signals.shutdown
            ingestionTimeMilliseconds task).map fun reply => {
          task, reply
        }))
  | some cache, some execution =>
      let begun ← cache.beginOwnedWithCancellation signals.shutdown execution
      let acquisition ← match begun with
        | .error error => return .error (cacheFailure
            "could not acquire a Workflow cache lease" error)
        | .ok (.acquired acquisition) =>
            recordWorkflowCacheAcquisition runtime acquisition.session.isSome
            pure (some acquisition)
        | .ok .saturated =>
            recordWorkflowCacheAcquisition runtime false
            pure none
        | .ok .closed => return .ok .shutdown
      let some acquisition := acquisition
        | do
          if runtime.handlers.requiresRetainedWorkflowTasks then
            return .error (.localFailure .supervisor
              "required retained Workflow execution was unavailable")
          resetStickyExecution runtime execution
          let task ← if completeHistoryPresent task then pure task else
            match ← fetchHistoryFromStart runtime signals task with
            | .ok task => pure task
            | .error error => return .error error
          match validateWorkflowTaskSdkMetadata task with
          | .error failure =>
              return .ok (.handlerFailure (.taskFailure failure))
          | .ok _ => pure ()
          pure (.ok (.ofHandlerResult <| (← rawWorkflowAttempt runtime signals.shutdown
              ingestionTimeMilliseconds task).map fun reply => {
            task, reply, execution := some execution
          }))
      match ← disposeOwnedEvictions runtime acquisition.evicted with
      | .ok () => pure ()
      | .error error =>
          match ← rollbackWorkflowCacheLease runtime acquisition.lease with
          | .ok () => return .error error
          | .error cleanup => return .error cleanup
      let taskResult ← if acquisition.session.isSome ||
          completeHistoryPresent task then
        pure (.ok task)
      else
        fetchHistoryFromStart runtime signals task
      let task ← match taskResult with
        | .ok task => pure task
        | .error error =>
            match ← rollbackWorkflowCacheLease runtime acquisition.lease with
            | .ok () => return .error error
            | .error cleanup => return .error cleanup
      match validateWorkflowTaskSdkMetadata task with
      | .error failure =>
          match ← rollbackWorkflowCacheLease runtime acquisition.lease with
          | .ok () => return .ok (.handlerFailure (.taskFailure failure))
          | .error cleanup => return .error cleanup
      | .ok _ => pure ()
      if completeHistoryPresent task then
        if let some retained := acquisition.session then
          match ← disposeRetainedWorkflow retained.toRetainedWorkflow with
          | .ok () => pure ()
          | .error disposal =>
              match ← acquisition.lease.dropOwned with
              | .error error => return .error (cacheFailure
                  "could not drop a retained Workflow session after disposal failed"
                  error)
              | .ok evicted =>
                  resetStickyExecutions runtime (evicted.map (·.execution))
                  return .error disposal
      let attemptResult ← match acquisition.session with
        | some retained =>
            if completeHistoryPresent task then
              retainedStart runtime signals.shutdown ingestionTimeMilliseconds task
            else
              retainedAdvance runtime retained.toRetainedWorkflow signals.shutdown
                ingestionTimeMilliseconds task
        | none =>
            retainedStart runtime signals.shutdown ingestionTimeMilliseconds task
      match attemptResult with
      | .error handlerError =>
          match ← acquisition.lease.dropOwned with
          | .error error => pure (.error (cacheFailure
              "could not drop a failed retained Workflow session" error))
          | .ok evicted =>
              match ← disposeOwnedEvictions runtime evicted with
              | .error cleanup => pure (.error cleanup)
              | .ok () =>
                  unless (evicted.map (·.execution)).contains execution do
                    resetStickyExecution runtime execution
                  pure (.ok (.handlerFailure handlerError))
      | .ok (attempt, candidate) =>
          pure (.ok (.prepared {
            task
            reply := attempt.reply
            execution := some execution
            lease := some acquisition.lease
            candidate := some candidate
            priorUpdates := if completeHistoryPresent task then {}
              else (acquisition.session.map (·.updates)).getD {}
            -- A retained advance may consume Local Activity stream state before
            -- producing its immutable Engine candidate. No post-handler
            -- validator may restore that partially consumed owner.
            dropOnRollback := true
            disposeCandidateOnDrop := acquisition.session.isNone ||
              completeHistoryPresent task
            publish := attempt.publish
          }))

private def prepareLegacyQuery
    (runtime : Runtime) (signals : StopSignals)
    (ingestionTimeMilliseconds : Nat) (task : WorkflowTask) :
    IO (Except Error WorkflowPreparation) := do
  let execution? := cacheExecution? task.workflow_execution
  match runtime.workflowCache, execution? with
  | none, _ | _, none =>
      pure (.ok (.ofHandlerResult <| (← rawWorkflowAttempt runtime signals.shutdown
          ingestionTimeMilliseconds task).map fun reply => {
        task, reply
      }))
  | some cache, some execution =>
      let begun ← cache.beginExistingWithCancellation signals.shutdown execution
      let acquisition ← match begun with
        | .error error => return .error (cacheFailure
            "could not acquire a Workflow Query cache lease" error)
        | .ok (.acquired acquisition) => pure (some acquisition)
        | .ok .miss => pure none
        | .ok .closed => return .ok .shutdown
      let some acquisition := acquisition
        | do
          let task ← if completeHistoryPresent task then pure task else
            match ← fetchHistoryFromStart runtime signals task with
            | .ok task => pure task
            | .error error => return .error error
          match validateWorkflowTaskSdkMetadata task with
          | .error failure =>
              return .ok (.handlerFailure (.taskFailure failure))
          | .ok _ => pure ()
          pure (.ok (.ofHandlerResult <| (← rawWorkflowAttempt runtime signals.shutdown
              ingestionTimeMilliseconds task).map fun reply => {
            task, reply, execution := some execution
          }))
      let queryResult ←
        if completeHistoryPresent task then
          rawWorkflowAttempt runtime signals.shutdown
            ingestionTimeMilliseconds task
        else
          try acquisition.session.query task
          catch _ => pure (.error
            "retained Workflow Query handler threw unexpectedly")
      match queryResult with
      | .error handlerError =>
          match ← rollbackWorkflowCacheLease runtime acquisition.lease with
          | .ok () => pure (.ok (.handlerFailure handlerError))
          | .error cleanup => pure (.error cleanup)
      | .ok reply =>
          pure (.ok (.prepared {
            task
            reply
            execution := some execution
            lease := some acquisition.lease
            priorUpdates := if completeHistoryPresent task then {}
              else acquisition.session.updates
          }))

private def workflowLoopAdmitted
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor)
    (readiness : PollReadiness)
    (slotLease : Temporal.Worker.SlotSupplier.Lease)
    (localDeadlineStreak : LocalPollDeadlineStreak := .clear) :
    IO (Except Error (Option LocalPollDeadlineStreak)) := do
  let reservation ← match ← reservePollerGroup
      "Temporal workflow poll" (workflowPollerGroupRouter? runtime) with
    | .ok reservation => pure reservation
    | .error error =>
        readiness.resolve (.error error)
        return .error error
  -- `Promise.resolve` is idempotent, so subsequent polls preserve the first
  -- exact signal while keeping this instruction adjacent to the RPC.
  readiness.resolve (.ok ())
  let polled ← try
    runtime.service.pollWorkflowTask signals.workflowPoll
      (workflowPollRequest runtime reservation.groupId)
  catch _ =>
    match ← releasePollerGroup "Temporal workflow poll"
        reservation with
    | .error cleanup => return .error cleanup
    | .ok () =>
        return .error (.localFailure .workflowPoll
          "Temporal workflow polling threw unexpectedly")
  match polled with
  | .error error =>
      match ← releasePollerGroup "Temporal workflow poll"
          reservation with
      | .error cleanup => return .error cleanup
      | .ok () => pure ()
      if ← signals.shutdown.isCancelled then
        pure (.ok none)
      else match error with
        | .transport .localDeadlineExceeded =>
            match localDeadlineStreak with
            | .once =>
                pure (.error (.remote .workflowPoll
                  (s!"Temporal workflow polling reached {maximumConsecutiveLocalPollDeadlines} consecutive local deadlines") error))
            | .clear =>
                match ← sleepRetry runtime .workflowPoll with
                | .error failure => pure (.error failure)
                | .ok () =>
                    if ← signals.shutdown.isCancelled then
                      pure (.ok none)
                    else
                      pure (.ok (some .once))
        | _ =>
            if retryable runtime error then
              match ← sleepRetry runtime .workflowPoll with
              | .error failure => pure (.error failure)
              | .ok () =>
                  if ← signals.shutdown.isCancelled then
                    pure (.ok none)
                  else
                    pure (.ok (some localDeadlineStreak))
            else
              pure (.error (.remote .workflowPoll
                "Temporal workflow polling failed" error))
  | .ok none =>
      recordWorkflowPollSuccess runtime
      match ← settlePollerGroup "Temporal workflow poll"
          reservation none with
      | .error error => pure (.error error)
      | .ok () =>
          if let some scaling := runtime.workflowPollerScaling then
            discard <| scaling.scaleDownAfterEmpty
              runtime.pollerAutoscalingSupported
          pure (.ok (some .clear))
  | .ok (some task) =>
      recordWorkflowPollSuccess runtime
      if let some scaling := runtime.workflowPollerScaling then
        if let some decision := task.poller_scaling_decision then
          discard <| scaling.apply decision
      -- Capture the local start before routing, pagination, or handler
      -- dispatch consumes any of this Workflow Task's timeout budget.
      let ingestionTimeMilliseconds ← IO.monoMsNow
      let update := workflowPollerGroupUpdate? task
      let routing ← settlePollerGroup
        "Temporal workflow poll" reservation update
      if task.task_token.isEmpty then
        match routing with
        | .error error => return .error error
        | .ok () =>
            if update.isSome || task.poller_scaling_decision.isSome then
              return .ok (some .clear)
            else
              return .error (.localFailure .workflowPoll
                "Temporal returned a workflow task without a task token")
      match routing with
      | .ok () => pure ()
      | .error error =>
          let resourceId :=
            (workflowResourceId? task.workflow_execution).getD ""
          match ← failTaskLease runtime task resourceId error.detail with
          | .ok () => return .error error
          | .error cleanup => return .error cleanup
      let marked ← slotLease.markUsed {
        typeName := task.workflow_typeD.name
        taskQueue := runtime.taskQueue
        workflowId := task.workflow_executionD.workflow_id
        runId := task.workflow_executionD.run_id
      }
      unless marked do
        let error := Error.localFailure .supervisor
          "Temporal Workflow slot was already used or released"
        let resourceId :=
          (workflowResourceId? task.workflow_execution).getD ""
        match ← failTaskLease runtime task resourceId error.detail with
        | .ok () => return .error error
        | .error cleanup => return .error cleanup
      let legacyQuery := task.query.isSome
      let resourceId? := workflowResourceId? task.workflow_execution
      if !legacyQuery && (cacheExecution? task.workflow_execution).isNone then
        let detail :=
          "Temporal returned a workflow task without a complete workflow execution identity"
        match ← failTaskLease runtime task (resourceId?.getD "") detail with
        | .ok () =>
            return .ok (some .clear)
        | .error cleanup => return .error cleanup
      let resourceId := resourceId?.getD ""
      let retainedHistoryFreeQuery :=
        legacyQuery && runtime.workflowCache.isSome
      if task.workflow_type.isNone ||
          (!retainedHistoryFreeQuery && task.history.isNone) then
        let primary := Error.localFailure .workflowPoll
          "Temporal returned a malformed workflow task"
        match ← failTaskLease runtime task resourceId primary.detail with
        | .ok () =>
            return .ok (some .clear)
        | .error cleanup => return .error cleanup
      let initialEvents := task.historyD.events
      let task ← match ← fetchHistoryPages runtime signals task initialEvents
          task.next_page_token 0 with
        | .ok task => pure task
        | .error error =>
            match ← failTaskLease runtime task resourceId error.detail with
            | .ok () =>
                return .ok (some .clear)
            | .error cleanup => return .error cleanup
      let task ← match ← retrieveWorkflowTaskPayloads runtime task with
        | .ok task => pure task
        | .error detail =>
            match ← failExternalStorageWorkflowLease runtime task resourceId detail with
            | .ok () => return .ok (some .clear)
            | .error cleanup => return .error cleanup
      match validateWorkflowTaskSdkMetadata task with
      | .error failure =>
          match ← failWorkflowHandlerLease runtime task resourceId
              (.taskFailure failure) with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
      | .ok _ => pure ()
      let workflowType := task.workflow_typeD.name
      if let some admitted := runtime.handlers.supportedWorkflowTypes then
        if !admitted.contains workflowType then
          let detail := "Temporal delivered an unsupported workflow type"
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
      match Temporal.Workflow.QueryBoundary.extract task with
      | .error queryError =>
          let detail := s!"Temporal delivered invalid query work: {repr queryError}"
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
      | .ok _ => pure ()
      let preparedResult ← if legacyQuery then
          prepareLegacyQuery runtime signals ingestionTimeMilliseconds task
        else
          prepareWorkflow runtime signals ingestionTimeMilliseconds task
      let prepared ← match preparedResult with
        | .error { phase := .workflowStorage, detail, .. } =>
            match ← failExternalStorageWorkflowLease runtime task resourceId detail with
            | .ok () => return .ok (some .clear)
            | .error cleanup => return .error cleanup
        | .error error =>
            match ← failTaskLease runtime task resourceId error.detail with
            | .error cleanup => return .error cleanup
            | .ok () =>
                if error.phase == .workflowHistory then
                  return .ok (some .clear)
                else
                  return .error error
        | .ok (.prepared prepared) => pure prepared
        | .ok (.handlerFailure handlerError) =>
            match ← failWorkflowHandlerLease runtime task resourceId handlerError with
            | .ok () =>
                return .ok (some .clear)
            | .error cleanup => return .error cleanup
        | .ok .shutdown =>
            match ← failTaskLease runtime task resourceId
                workflowShutdownPreparationDetail with
            | .ok () => return .ok none
            | .error cleanup => return .error cleanup
      let task := prepared.task
      let reply := prepared.reply
      if !reply.commands.all validCommand then
        let detail := "workflow handler emitted an unsupported command"
        match ← rollbackPrepared runtime prepared with
        | .error cleanup => return .error cleanup
        | .ok () => pure ()
        match ← failTaskLease runtime task resourceId detail with
        | .ok () =>
            return .ok (some .clear)
        | .error cleanup => return .error cleanup
      if !validCoreUsedFlags reply.coreUsedFlags then
        let detail := "workflow handler emitted invalid Core feature flags"
        match ← rollbackPrepared runtime prepared with
        | .error cleanup => return .error cleanup
        | .ok () => pure ()
        match ← failTaskLease runtime task resourceId detail with
        | .ok () =>
            return .ok (some .clear)
        | .error cleanup => return .error cleanup
      let some updates := validateProtocolMessageCorrelation task reply prepared.priorUpdates
        | do
          let detail :=
            "workflow handler emitted invalid protocol message correlation"
          match ← rollbackPrepared runtime prepared with
          | .error cleanup => return .error cleanup
          | .ok () => pure ()
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
      if let some logger := workflowLogger runtime task then
        for event in reply.logs do
          logger.emitEvent event
      if legacyQuery then
        if !validLegacyQueryReply reply then
          let detail :=
            "workflow handler did not return exactly one valid legacy query result without Workflow Task output"
          match ← rollbackPrepared runtime prepared with
          | .error cleanup => return .error cleanup
          | .ok () => pure ()
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
        match reply.legacyQueryResult with
        | some result =>
            match ← respondLegacyQueryLease runtime task result with
            | .ok () =>
                match ← rollbackPrepared runtime prepared with
                | .ok () =>
                    pure (.ok (some .clear))
                | .error cleanup => pure (.error cleanup)
            | .error error =>
                match ← rollbackPrepared runtime prepared with
                | .ok () => pure (.error error)
                | .error cleanup => pure (.error cleanup)
        | none =>
            pure (.error (.localFailure .workflowHandler
              "validated legacy query reply omitted its result"))
      else
        if !validWorkflowVersioningBehavior runtime reply then
          let detail :=
            "workflow handler emitted a Worker Deployment versioning behavior incompatible with this worker"
          match ← rollbackPrepared runtime prepared with
          | .error cleanup => return .error cleanup
          | .ok () => pure ()
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
        if !validQueryResults task reply then
          let detail :=
            "workflow handler did not return exactly one valid result for each delivered keyed query"
          match ← rollbackPrepared runtime prepared with
          | .error cleanup => return .error cleanup
          | .ok () => pure ()
          match ← failTaskLease runtime task resourceId detail with
          | .ok () =>
              return .ok (some .clear)
          | .error cleanup => return .error cleanup
        for warning in reply.warnings do
          try runtime.effects.reportWorkflowWarning warning catch _ => pure ()
        let terminal := terminalWorkflowReply reply
        let advertiseSticky := prepared.lease.isSome && !terminal
        let eagerCompletion ←
          match ← prepareEagerWorkflowCompletion activities reply with
          | .ok eager => pure eager
          | .error error =>
              -- Reservation failure is worker-fatal, but this Workflow Task
              -- token was already accepted and still needs one terminal reply.
              let taskSettlement ←
                failTaskLease runtime task resourceId error.detail
              let preparedCleanup ← dropPrepared runtime prepared true
              match taskSettlement with
              | .error cleanup => return .error cleanup
              | .ok () =>
                  match preparedCleanup with
                  | .error cleanup => return .error cleanup
                  | .ok () => return .error error
        match ← completeWorkflowLease runtime task resourceId
            eagerCompletion.reply
            advertiseSticky with
        | .ok response =>
            let eagerSettlement ← handleEagerActivityTasks activities
              task.workflow_execution
              task.workflow_typeD.name
              (response.reset_history_event_id == 0)
              eagerCompletion.reservations response.activity_tasks
            let followupSettlement ← containUnexpectedFollowupWorkflowTask
              runtime response.workflow_task
            -- A completion response has already transferred both token kinds.
            -- Contain Activities first and the follow-up Workflow token second
            -- before cache publication or cleanup can block or fail. Retained
            -- publication still precedes the cache commit inside
            -- `commitPrepared`.
            let cacheSettlement ←
              if response.reset_history_event_id != 0 then
                dropPrepared runtime prepared true
              else if terminal then
                dropPrepared runtime prepared
              else
                commitPrepared runtime prepared updates
            -- Failure priority follows the effect order above: transferred
            -- Activity custody, transferred Workflow custody, then cache state.
            match eagerSettlement with
            | .error error => pure (.error error)
            | .ok () =>
                match followupSettlement with
                | .error error => pure (.error error)
                | .ok () =>
                    match cacheSettlement with
                    | .error error => pure (.error error)
                    | .ok () =>
                        pure (.ok (some .clear))
        | .error (.planning planningError) =>
            let detail :=
              s!"Workflow Task completion could not be represented within the configured request limits: {repr planningError}"
            let reservationCleanup ← releaseEagerActivityReservations
              activities eagerCompletion.reservations
            let preparedCleanup ← dropPrepared runtime prepared true
            -- No completion page was sent, so the original Workflow Task
            -- token remains ours and must receive one terminal failure. Drop
            -- retained state and reset sticky routing before that publication
            -- can enqueue a successor task.
            let taskSettlement ← failTaskLease runtime task resourceId detail
            match taskSettlement with
            | .error cleanup => pure (.error cleanup)
            | .ok () =>
                match reservationCleanup with
                | .error cleanup => pure (.error cleanup)
                | .ok () =>
                    match preparedCleanup with
                    | .error cleanup => pure (.error cleanup)
                    | .ok () =>
                        pure (.ok (some .clear))
        | .error (.safeToSettle error) =>
            let reservationCleanup ← releaseEagerActivityReservations
              activities eagerCompletion.reservations
            let preparedCleanup ← dropPrepared runtime prepared true
            -- Plan validation happens before transmission, while canonical
            -- buffer loss proves the server cleared every accepted page. Both
            -- leave the original token valid. Settle it only after sticky/cache
            -- state is dropped.
            let taskSettlement ←
              failTaskLease runtime task resourceId error.detail
            match taskSettlement with
            | .error cleanup => pure (.error cleanup)
            | .ok () =>
                match reservationCleanup with
                | .error cleanup => pure (.error cleanup)
                | .ok () =>
                    match preparedCleanup with
                    | .error cleanup => pure (.error cleanup)
                    | .ok () => pure (.error error)
        | .error (.externalStorage detail) =>
            let reservationCleanup ← releaseEagerActivityReservations
              activities eagerCompletion.reservations
            let preparedCleanup ← dropPrepared runtime prepared true
            let taskSettlement ←
              failExternalStorageWorkflowLease runtime task resourceId detail
            match taskSettlement with
            | .error cleanup => pure (.error cleanup)
            | .ok () =>
                match reservationCleanup with
                | .error cleanup => pure (.error cleanup)
                | .ok () =>
                    match preparedCleanup with
                    | .error cleanup => pure (.error cleanup)
                    | .ok () => pure (.ok (some .clear))
        | .error (.intermediateResponse response) =>
            -- A nonterminal acknowledgement must be empty. If a peer
            -- transfers either token kind anyway, settle every transferred
            -- token before cache cleanup or the protocol failure can stop us.
            let detail :=
              "Temporal returned task data for an intermediate Workflow Task completion page"
            let eagerSettlement ← handleEagerActivityTasks activities
              task.workflow_execution
              task.workflow_typeD.name false
              eagerCompletion.reservations response.activity_tasks
            let originalReturned := response.workflow_task.any fun followup =>
              followup.task_token == task.task_token
            -- A returned copy of the original token is not a new transfer.
            -- Ignore its untrusted query/execution metadata and settle it below
            -- through the accepted task and resource identity. Distinct tokens
            -- remain separate obligations and are contained first.
            let followupSettlement ← if originalReturned then
                pure (.ok ())
              else
                settleUnexpectedFollowupWorkflowTask
                  runtime response.workflow_task detail
            let preparedCleanup ← dropPrepared runtime prepared true
            -- An intermediate request never consumes the original token. If
            -- the malformed response aliases it as a follow-up, settle it only
            -- here, from trusted original metadata, after sticky/cache state is
            -- dropped. This also settles the original after distinct transfers.
            let originalSettlement ←
              failTaskLease runtime task resourceId detail
            let anomaly := Error.localFailure .workflowResponse detail
            match eagerSettlement with
            | .error cleanup => pure (.error cleanup)
            | .ok () =>
                match followupSettlement with
                | .error cleanup => pure (.error cleanup)
                | .ok () =>
                    match originalSettlement with
                    | .error cleanup => pure (.error cleanup)
                    | .ok () =>
                        match preparedCleanup with
                        | .error cleanup => pure (.error cleanup)
                        | .ok () => pure (.error anomaly)
        | .error (.delivery error) =>
            let reservationCleanup ← releaseEagerActivityReservations
              activities eagerCompletion.reservations
            let preparedCleanup ← dropPrepared runtime prepared true
            match reservationCleanup with
            | .error cleanup => pure (.error cleanup)
            | .ok () =>
                match preparedCleanup with
                | .error cleanup => pure (.error cleanup)
                | .ok () => pure (.error error)

private def releaseWorkflowSlot
    (issued : IO.Ref Nat) (lease : Temporal.Worker.SlotSupplier.Lease) :
    IO Unit := do
  if ← lease.release then issued.modify (· - 1)

private def workflowPollOnce
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor)
    (readiness : PollReadiness)
    (localDeadlineStreak : LocalPollDeadlineStreak := .clear) :
    IO (Except Error (Option LocalPollDeadlineStreak)) := do
  if ← signals.shutdown.isCancelled then
    readiness.resolve (.error (.localFailure .workflowPoll
      "Temporal workflow poller stopped before its first poll"))
    return .ok none
  if let some scaling := runtime.workflowPollerScaling then
    if !(← scaling.active runtime.workflowPollerScalingIndex) then
      readiness.resolve (.ok ())
      IO.sleep 10
      return .ok (some localDeadlineStreak)
  let some supplier := runtime.workflowSlotSupplier
    | return .error (.localFailure .supervisor
        "Temporal Workflow slot supplier was not initialized")
  let some issuedCounter := runtime.workflowSlotsIssued
    | return .error (.localFailure .supervisor
        "Temporal Workflow slot accounting was not initialized")
  let issuedSlots ← issuedCounter.get
  let lease? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Lease) ← try
    pure (Except.ok (← supplier.reserve {
      kind := .workflow
      taskQueue := runtime.taskQueue
      workerIdentity := runtime.identity
      isSticky := match runtime.workflowPollKind with
        | .normal => false
        | .sticky _ => true
      issuedSlots
    } signals.shutdown))
  catch error => pure (Except.error error)
  let slotLease ← match lease? with
    | .ok (some lease) =>
        issuedCounter.modify (· + 1)
        pure lease
    | .ok none =>
        if ← signals.shutdown.isCancelled then return .ok none
        return .error (.localFailure .supervisor
          "Temporal Workflow slot reservation ended without shutdown")
    | .error _ => return .error (.localFailure .supervisor
        "Temporal Workflow slot reservation threw unexpectedly")
  try
    workflowLoopAdmitted runtime signals activities readiness slotLease
      localDeadlineStreak
  finally
    releaseWorkflowSlot issuedCounter slotLease

private def workflowLoop
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor) (readiness : PollReadiness) :
    IO (Except Error Unit) := do
  let mut streak := LocalPollDeadlineStreak.clear
  repeat
    match ← workflowPollOnce runtime signals activities readiness streak with
    | .error error => return .error error
    | .ok none => return .ok ()
    | .ok (some next) => streak := next

private def finishActivityPollReservation
    (activities : ActivitySupervisor) (slot : ActivitySlot)
    (routing : Except Error Unit) : IO (Except Error Unit) := do
  match ← activities.releaseReserved slot with
  | .error error => pure (.error error)
  | .ok () => pure routing

private partial def activityLoop
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor)
    (readiness : PollReadiness)
    (localDeadlineStreak : LocalPollDeadlineStreak := .clear) :
    IO (Except Error Unit) := do
  if ← signals.shutdown.isCancelled then
    readiness.resolve (.error (.localFailure .activityPoll
      "Temporal activity poller stopped before its first poll"))
    return .ok ()
  if let some scaling := runtime.activityPollerScaling then
    if !(← scaling.active runtime.activityPollerScalingIndex) then
      readiness.resolve (.ok ())
      IO.sleep 10
      return ← activityLoop runtime signals activities readiness
        localDeadlineStreak
  let admission ← activities.reserve
  let slot ← match admission with
    | .admitted slot => pure slot
    | .closing =>
        readiness.resolve (.error (.localFailure .activityPoll
          "Temporal activity poller stopped before its first poll"))
        return .ok ()
    | .failed error =>
        readiness.resolve (.error error)
        return .error error
  if ← signals.shutdown.isCancelled then
    let released ← activities.releaseReserved slot
    readiness.resolve (.error (.localFailure .activityPoll
      "Temporal activity poller stopped before its first poll"))
    return released
  let reservation ← match ← reservePollerGroup
      "Temporal activity poll" runtime.activityPollerGroups with
    | .ok reservation => pure reservation
    | .error error =>
        let released ← activities.releaseReserved slot
        let failure := match released with
          | .ok () => error
          | .error cleanup => cleanup
        readiness.resolve (.error failure)
        return .error failure
  readiness.resolve (.ok ())
  let polled ← try
    runtime.service.pollActivityTask signals.activityPoll
      (activityPollRequest runtime reservation.groupId)
  catch _ =>
    let routing ← releasePollerGroup
      "Temporal activity poll" reservation
    match ← finishActivityPollReservation activities slot routing with
    | .error cleanup => return .error cleanup
    | .ok () =>
        return .error (.localFailure .activityPoll
          "Temporal activity polling threw unexpectedly")
  match polled with
  | .error error =>
      let routing ← releasePollerGroup
        "Temporal activity poll" reservation
      match ← finishActivityPollReservation activities slot routing with
      | .error cleanup => return .error cleanup
      | .ok () => pure ()
      if ← signals.shutdown.isCancelled then
        pure (.ok ())
      else match error with
        | .transport .localDeadlineExceeded =>
            match localDeadlineStreak with
            | .once =>
                pure (.error (.remote .activityPoll
                  (s!"Temporal activity polling reached {maximumConsecutiveLocalPollDeadlines} consecutive local deadlines") error))
            | .clear =>
                match ← sleepRetry runtime .activityPoll with
                | .error failure => pure (.error failure)
                | .ok () =>
                    if ← signals.shutdown.isCancelled then
                      pure (.ok ())
                    else
                      activityLoop runtime signals activities readiness .once
        | _ =>
            if retryable runtime error then
              match ← sleepRetry runtime .activityPoll with
              | .error failure => pure (.error failure)
              | .ok () =>
                  if ← signals.shutdown.isCancelled then
                    pure (.ok ())
                  else
                    activityLoop runtime signals activities readiness
                      localDeadlineStreak
            else
              pure (.error (.remote .activityPoll
                "Temporal activity polling failed" error))
  | .ok none =>
      recordPollSuccess (runtime.pollSuccessMetrics.map (·.activity))
      let routing ← settlePollerGroup
        "Temporal activity poll" reservation none
      match ← finishActivityPollReservation activities slot routing with
      | .error error => pure (.error error)
      | .ok () =>
          if let some scaling := runtime.activityPollerScaling then
            discard <| scaling.scaleDownAfterEmpty
              runtime.pollerAutoscalingSupported
          activityLoop runtime signals activities readiness .clear
  | .ok (some task) =>
      recordPollSuccess (runtime.pollSuccessMetrics.map (·.activity))
      if let some scaling := runtime.activityPollerScaling then
        if let some decision := task.poller_scaling_decision then
          discard <| scaling.apply decision
      let update := activityPollerGroupUpdate? task
      let routing ← settlePollerGroup
        "Temporal activity poll" reservation update
      if task.task_token.isEmpty then
        match ← finishActivityPollReservation activities slot routing with
        | .error error => return .error error
        | .ok () =>
            if update.isSome || task.poller_scaling_decision.isSome then
              return ← activityLoop runtime signals activities readiness .clear
            else
              return .error (.localFailure .activityPoll
                "Temporal returned an activity task without a task token")
      match routing with
      | .ok () => pure ()
      | .error error =>
          let settled ← settleUnstartedActivity runtime task error.detail
          let released ← activities.releaseReserved slot
          match settled, released with
          | .error cleanup, _ => return .error cleanup
          | .ok (), .error cleanup => return .error cleanup
          | .ok (), .ok () => return .error error
      match ← activities.submitReserved task (.admitted slot) with
      | .ok () =>
          activityLoop runtime signals activities readiness .clear
      | .error error => pure (.error error)

private def nexusHandlerFailure
    (errorType detail : String)
    (retryBehavior : _root_.temporal.api.enums.v1.NexusHandlerErrorRetryBehavior :=
      .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE) : Failure := {
  «message» := detail
  source := "temporal-sdk-lean"
  failure_info := some (.nexus_handler_failure_info {
    type := errorType
    retry_behavior := retryBehavior
  })
}

private def normalizedNexusHandlerFailure (failure : Failure) : Failure :=
  match failure.failure_info with
  | some (.nexus_handler_failure_info _) => failure
  | _ => {
      «message» := if failure.«message».isEmpty then
        "Nexus handler failed"
      else failure.«message»
      source := "temporal-sdk-lean"
      cause := some failure
      failure_info := some (.nexus_handler_failure_info {
        type := "internal"
        retry_behavior :=
          .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      })
    }

private def nexusDispatchFailure :
    Temporal.Worker.Nexus.DispatchError → Failure
  | .missingVariant => nexusHandlerFailure "bad_request"
      "Temporal returned a Nexus task without a request variant"
  | .unregistered service operation => nexusHandlerFailure "not_found"
      s!"no Nexus handler is registered for '{service}/{operation}'"
  | .cancellationUnsupported service operation =>
      nexusHandlerFailure "bad_request"
        s!"Nexus operation '{service}/{operation}' does not support cancellation"
  | .handlerFailure failure => normalizedNexusHandlerFailure failure

private def reportNexusSettlementFailure
    (runtime : Runtime) (kind : String) (error : ClientError) : IO Unit :=
  runtime.effects.reportAbandonedNexusSettlement
    s!"Temporal Nexus {kind} settlement was rejected: {repr error}"

private def settleNexusTask
    (runtime : Runtime) (failed : Bool)
    (action : IO (Except ClientError Unit)) : IO (Except ClientError Unit) := do
  match runtime.nexusTaskMetrics with
  | some metrics => metrics.record failed
  | none => pure ()
  action

private def failNexusExternalStorage
    (runtime : Runtime) (task : NexusTask) (detail : String) :
    IO (Except ClientError Unit) :=
  settleNexusTask runtime true <| runtime.service.failNexusTask {
    «namespace» := runtime.temporalNamespace
    identity := runtime.identity
    task_token := task.task_token
    failure := some (nexusHandlerFailure "internal"
      (Temporal.Payloads.boundedFailureDetail
        s!"Nexus task external storage failure: {detail}")
      .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE)
    poller_group_id := task.poller_group_id
  }

private def completeNexusWithStorage
    (runtime : Runtime) (task : NexusTask)
    (response : _root_.temporal.api.nexus.v1.Response) :
    IO (Except ClientError Unit) := do
  let request :
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest := {
    «namespace» := runtime.temporalNamespace
    identity := runtime.identity
    task_token := task.task_token
    response := some response
    poller_group_id := task.poller_group_id
  }
  let request ← match ← visitStoredApiMessage runtime
      nexusStoreContext
      "temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest"
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest.decode
      request with
    | .ok request => pure request
    | .error detail => return ← failNexusExternalStorage runtime task detail
  settleNexusTask runtime false <| runtime.service.completeNexusTask request

private def failNexusWithStorage
    (runtime : Runtime) (task : NexusTask) (failure : Failure) :
    IO (Except ClientError Unit) := do
  let request :
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest := {
    «namespace» := runtime.temporalNamespace
    identity := runtime.identity
    task_token := task.task_token
    failure := some failure
    poller_group_id := task.poller_group_id
  }
  let request ← match ← visitStoredApiMessage runtime
      nexusStoreContext
      "temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest"
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest.decode
      request with
    | .ok request => pure request
    | .error detail => return ← failNexusExternalStorage runtime task detail
  settleNexusTask runtime true <| runtime.service.failNexusTask request

private def releaseNexusSlot
    (issued : IO.Ref Nat) (lease : Temporal.Worker.SlotSupplier.Lease) :
    IO Unit := do
  if ← lease.release then issued.modify (· - 1)

private partial def nexusLoop
    (runtime : Runtime) (signals : StopSignals)
    (readiness : PollReadiness)
    (localDeadlineStreak : LocalPollDeadlineStreak := .clear) :
    IO (Except Error Unit) := do
  if ← signals.shutdown.isCancelled then
    readiness.resolve (.error (.localFailure .nexusPoll
      "Temporal Nexus poller stopped before its first poll"))
    return .ok ()
  if let some scaling := runtime.nexusPollerScaling then
    if !(← scaling.active runtime.nexusPollerScalingIndex) then
      readiness.resolve (.ok ())
      IO.sleep 10
      return ← nexusLoop runtime signals readiness localDeadlineStreak
  let some supplier := runtime.nexusSlotSupplier
    | return .error (.localFailure .supervisor
        "Temporal Nexus slot supplier was not initialized")
  let some issuedCounter := runtime.nexusSlotsIssued
    | return .error (.localFailure .supervisor
        "Temporal Nexus slot accounting was not initialized")
  let issuedSlots ← issuedCounter.get
  let lease? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Lease) ← try
    pure (Except.ok (← supplier.reserve {
      kind := .nexus
      taskQueue := runtime.taskQueue
      workerIdentity := runtime.identity
      issuedSlots
    } signals.shutdown))
  catch error => pure (Except.error error)
  let slotLease ← match lease? with
    | .ok (some lease) =>
        issuedCounter.modify (· + 1)
        pure lease
    | .ok none =>
        if ← signals.shutdown.isCancelled then return .ok ()
        return .error (.localFailure .supervisor
          "Temporal Nexus slot reservation ended without shutdown")
    | .error _ => return .error (.localFailure .supervisor
        "Temporal Nexus slot reservation threw unexpectedly")
  let reservation ← match ← reservePollerGroup
      "Temporal Nexus poll" runtime.nexusPollerGroups with
    | .ok reservation => pure reservation
    | .error error =>
        releaseNexusSlot issuedCounter slotLease
        readiness.resolve (.error error)
        return .error error
  readiness.resolve (.ok ())
  let polled ← try
    runtime.service.pollNexusTask signals.nexusPoll
      (nexusPollRequest runtime reservation.groupId)
  catch _ =>
    let _ ← releasePollerGroup "Temporal Nexus poll" reservation
    releaseNexusSlot issuedCounter slotLease
    return .error (.localFailure .nexusPoll
      "Temporal Nexus polling threw unexpectedly")
  match polled with
  | .error error =>
      let routing ← releasePollerGroup "Temporal Nexus poll" reservation
      releaseNexusSlot issuedCounter slotLease
      match routing with
      | .error cleanup => return .error cleanup
      | .ok () => pure ()
      if ← signals.shutdown.isCancelled then
        return .ok ()
      match error with
      | .transport .localDeadlineExceeded =>
          match localDeadlineStreak with
          | .once => return .error (.remote .nexusPoll
              s!"Temporal Nexus polling reached {maximumConsecutiveLocalPollDeadlines} consecutive local deadlines" error)
          | .clear =>
              match ← sleepRetry runtime .nexusPoll with
              | .error failure => return .error failure
              | .ok () => return ← nexusLoop runtime signals readiness .once
      | _ =>
          if retryable runtime error then
            match ← sleepRetry runtime .nexusPoll with
            | .error failure => return .error failure
            | .ok () =>
                return ← nexusLoop runtime signals readiness localDeadlineStreak
          else
            return .error (.remote .nexusPoll
              "Temporal Nexus polling failed" error)
  | .ok none =>
      recordPollSuccess (runtime.pollSuccessMetrics.map (·.nexus))
      match ← settlePollerGroup "Temporal Nexus poll" reservation none with
      | .error error =>
          releaseNexusSlot issuedCounter slotLease
          return .error error
      | .ok () =>
          releaseNexusSlot issuedCounter slotLease
          if let some scaling := runtime.nexusPollerScaling then
            discard <| scaling.scaleDownAfterEmpty
              runtime.pollerAutoscalingSupported
          return ← nexusLoop runtime signals readiness .clear
  | .ok (some task) =>
      recordPollSuccess (runtime.pollSuccessMetrics.map (·.nexus))
      if let some scaling := runtime.nexusPollerScaling then
        if let some decision := task.poller_scaling_decision then
          discard <| scaling.apply decision
      let update := nexusPollerGroupUpdate? task
      match ← settlePollerGroup "Temporal Nexus poll" reservation update with
      | .error error =>
          releaseNexusSlot issuedCounter slotLease
          return .error error
      | .ok () => pure ()
      if task.task_token.isEmpty then
        releaseNexusSlot issuedCounter slotLease
        if update.isSome || task.poller_scaling_decision.isSome then
          return ← nexusLoop runtime signals readiness .clear
        else
          return .error (.localFailure .nexusPoll
            "Temporal returned a Nexus task without a task token")
      let task ← match ← retrieveNexusTaskPayloads runtime task with
        | .ok task => pure task
        | .error detail =>
            let settlement ← failNexusExternalStorage runtime task detail
            releaseNexusSlot issuedCounter slotLease
            match settlement with
            | .ok () => return ← nexusLoop runtime signals readiness .clear
            | .error error =>
                reportNexusSettlementFailure runtime "failure" error
                return ← nexusLoop runtime signals readiness .clear
      let (serviceName, operationName) := match task.request.bind (fun request =>
          match request.variant with
          | some (.start_operation start) => some (start.service, start.operation)
          | some (.cancel_operation cancel) => some (cancel.service, cancel.operation)
          | none => none) with
        | some names => names
        | none => ("", "")
      let marked ← slotLease.markUsed {
        typeName := s!"{serviceName}/{operationName}"
        taskQueue := runtime.taskQueue
      }
      unless marked do
        releaseNexusSlot issuedCounter slotLease
        return .error (.localFailure .supervisor
          "Temporal Nexus slot was already used or released")
      let settlement? : Except IO.Error (Except ClientError Unit) ← try
        let settlement ← match task.request, runtime.handlers.nexus with
        | some request, some registry =>
            let dispatched ← try
              Temporal.Worker.Nexus.dispatch registry request
                (some signals.shutdown)
                runtime.temporalNamespace runtime.taskQueue runtime.identity
                runtime.logger
            catch _ =>
              pure (.error (.handlerFailure (nexusHandlerFailure "internal"
                "Nexus handler threw unexpectedly"
                .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE)))
            match dispatched with
            | .ok response =>
                completeNexusWithStorage runtime task response
            | .error error =>
                failNexusWithStorage runtime task (nexusDispatchFailure error)
        | none, _ =>
            failNexusWithStorage runtime task
              (nexusHandlerFailure "bad_request"
                "Temporal returned a Nexus task without a request")
        | _, none =>
            failNexusWithStorage runtime task
              (nexusHandlerFailure "internal"
                "Nexus polling has no handler registry")
        pure (Except.ok settlement)
      catch error => pure (Except.error error)
      let settlement ← match settlement? with
        | .ok settlement => pure settlement
        | .error _ =>
            releaseNexusSlot issuedCounter slotLease
            return .error (.localFailure .nexusPoll
              "Temporal Nexus settlement threw unexpectedly")
      match settlement with
      | .ok () => pure ()
      | .error error =>
          try reportNexusSettlementFailure runtime "terminal" error
          catch _ => pure ()
      releaseNexusSlot issuedCounter slotLease
      nexusLoop runtime signals readiness .clear

private def supervised
    (activities : ActivitySupervisor) (readiness : PollReadiness)
    (action : IO (Except Error Unit)) :
    IO (Except Error Unit) := do
  let result ← try
    action
  catch _ =>
    pure (.error (.localFailure .supervisor
      "Temporal worker poller failed unexpectedly"))
  -- First resolution wins. Cover every early exit, including supplier
  -- failures and exceptions before the first poll.
  match result with
  | .ok () =>
      readiness.resolve (.error (.localFailure .supervisor
        "Temporal poller exited before its first poll"))
      activities.requestClose
  | .error error =>
      readiness.resolve (.error error)
      activities.recordFailure error
  pure result

private abbrev PollTask :=
  Task (Except IO.Error (Except Error Unit))

private def boundedInt32 (value : Nat) : Int32 :=
  Int32.ofNat (min value 2147483647)

private def elapsedDuration
    (earlier later : _root_.google.protobuf.Timestamp) :
    _root_.google.protobuf.Duration :=
  let earlierNanos := earlier.seconds.toInt * 1000000000 + earlier.nanos.toInt
  let laterNanos := later.seconds.toInt * 1000000000 + later.nanos.toInt
  let elapsed := max 0 (laterNanos - earlierNanos)
  {
    seconds := Int64.ofInt (elapsed.ediv 1000000000)
    nanos := Int32.ofInt (elapsed.emod 1000000000)
  }

private def pollerCount
    (fixed : Nat)
    (scaling : Option Temporal.Worker.PollerScaling.Controller) : IO Nat :=
  match scaling with
  | none => pure fixed
  | some controller => do
      let snapshot ← controller.snapshot
      pure snapshot.desired

private def workerArchitecture
    (machine : String) :
    _root_.temporal.api.worker.v1.EnvironmentInfo.Architecture :=
  match machine.toLower with
  | "x86_64" | "amd64" => .ARCHITECTURE_AMD64
  | "aarch64" | "arm64" => .ARCHITECTURE_ARM64
  | _ => .ARCHITECTURE_UNSPECIFIED

private def workerPlatform?
    (info : Std.Async.System.OSInfo) : Option
      _root_.temporal.api.worker.v1.EnvironmentInfo.Platform :=
  let architecture := workerArchitecture info.machine
  match info.name.toLower with
  | "linux" => some {
      variant := some (.linux {
        version := info.release
        architecture
      })
    }
  | "darwin" | "macos" => some {
      variant := some (.macos {
        version := info.release
        architecture
      })
    }
  | "windows_nt" | "windows" => some {
      variant := some (.windows {
        version := info.release
        architecture
      })
    }
  | _ => none

private def workerHostingEnvironments
    (runtime : Runtime) : IO (Array
      _root_.temporal.api.worker.v1.EnvironmentInfo.HostingEnvironment) := do
  let read (name : String) : IO (Option String) :=
    try runtime.effects.workerEnvironmentVariable name catch _ => pure none
  let present (name : String) : IO Bool :=
    return (← read name).any fun value => !value.isEmpty
  let mut result := #[]
  if ← (try runtime.effects.workerDockerEnvironment catch _ => pure false) then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_DOCKER }
  if ← present "KUBERNETES_SERVICE_HOST" then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_K8S }
  if ← present "AWS_LAMBDA_FUNCTION_NAME" then
    result := result.push {
      type := .HOSTING_ENVIRONMENT_TYPE_AWS_LAMBDA
      version := (← read "AWS_LAMBDA_FUNCTION_VERSION").getD ""
    }
  if (← present "ECS_CONTAINER_METADATA_URI_V4") ||
      (← present "ECS_CONTAINER_METADATA_URI") then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_AWS_ECS }
  if ← present "K_SERVICE" then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_GOOGLE_CLOUD_RUN }
  if ← present "GAE_SERVICE" then
    result := result.push {
      type := .HOSTING_ENVIRONMENT_TYPE_GOOGLE_APP_ENGINE
      version := (← read "GAE_VERSION").getD ""
    }
  if ← present "WEBSITE_SITE_NAME" then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_AZURE_APP_SERVICE }
  if ← present "FUNCTIONS_EXTENSION_VERSION" then
    result := result.push {
      type := .HOSTING_ENVIRONMENT_TYPE_AZURE_FUNCTIONS
      version := (← read "FUNCTIONS_EXTENSION_VERSION").getD ""
    }
  if ← present "CONTAINER_APP_NAME" then
    result := result.push { type := .HOSTING_ENVIRONMENT_TYPE_AZURE_CONTAINER_APPS }
  pure result

private def workerHeartbeat
    (runtime : Runtime) (activities : ActivitySupervisor)
    (previousHeartbeatTime : Option _root_.google.protobuf.Timestamp := none)
    (status : _root_.temporal.api.enums.v1.WorkerStatus :=
      .WORKER_STATUS_RUNNING) :
    IO _root_.temporal.api.worker.v1.WorkerHeartbeat := do
  let hostName ← try runtime.effects.workerHostName catch _ => pure ""
  let processId ← try
      toString <$> runtime.effects.workerProcessId
    catch _ => pure ""
  let platform ← try
      workerPlatform? <$> runtime.effects.workerSystemInfo
    catch _ => pure none
  let hostingEnvironments ← workerHostingEnvironments runtime
  let memoryUsage ← try runtime.effects.workerHostMemoryUsage
    catch _ => pure 0.0
  let memoryUsage := if !memoryUsage.isFinite || memoryUsage < 0.0 then 0.0
    else if memoryUsage > 1.0 then 1.0 else memoryUsage
  let cpuUsage ← try
      let cpus ← runtime.effects.workerCPUInfo
      if cpus.isEmpty then
        throw (IO.userError "host CPU information was empty")
      let snapshot := cpus.foldl (init := { total := 0, idle := 0 }) fun result cpu =>
        let times := cpu.times
        let user := times.userTime.val.toNat
        let nice := times.niceTime.val.toNat
        let system := times.systemTime.val.toNat
        let idle := times.idleTime.val.toNat
        let interrupt := times.interruptTime.val.toNat
        { total := result.total + user + nice + system + idle + interrupt
          idle := result.idle + idle }
      match runtime.cpuSample with
      | none => pure (0.0 : Float32)
      | some sample => sample.modifyGet fun previous =>
          let usage := match previous with
            | some previous =>
                if previous.total < snapshot.total && previous.idle ≤ snapshot.idle then
                  let total := snapshot.total - previous.total
                  let idle := min total (snapshot.idle - previous.idle)
                  (total - idle).toFloat32 / total.toFloat32
                else (0.0 : Float32)
            | none => (0.0 : Float32)
          (usage, some snapshot)
    catch _ => pure 0.0
  let activity ← activities.snapshot
  let localActivity := match runtime.localActivityAdmission with
    | none => pure none
    | some admission => some <$> admission.snapshot
  let localActivity ← localActivity
  let localActivityTaskMetrics ← match runtime.localActivityAdmission with
    | none => pure {}
    | some admission => admission.heartbeatMetrics
  let workflowCacheSize ← match runtime.workflowCache with
    | none => pure 0
    | some cache => do
        let snapshot ← cache.snapshot
        pure (snapshot.available.size + snapshot.busy.size)
  let (workflowCacheHits, workflowCacheMisses) ←
    match runtime.workflowCacheMetrics with
    | none => pure (0, 0)
    | some metrics => pure (← metrics.hits.get, ← metrics.misses.get)
  let (workflowPollTime, stickyWorkflowPollTime, activityPollTime,
      nexusPollTime) ← match runtime.pollSuccessMetrics with
    | none => pure (none, none, none, none)
    | some metrics => pure (← metrics.workflow.get,
        ← metrics.stickyWorkflow.get, ← metrics.activity.get,
        ← metrics.nexus.get)
  let activityTaskMetrics ← match runtime.activityTaskMetrics with
    | none => pure {}
    | some metrics => metrics.heartbeat
  let workflowTaskMetrics ← match runtime.workflowTaskMetrics with
    | none => pure {}
    | some metrics => metrics.heartbeat
  let nexusTaskMetrics ← match runtime.nexusTaskMetrics with
    | none => pure {}
    | some metrics => metrics.heartbeat
  let workflowPollers ← pollerCount (normalWorkflowPollerCount runtime)
    runtime.workflowPollerScaling
  let workflowUsed ← match runtime.workflowSlotsIssued with
    | some issued => issued.get
    | none => pure 0
  let activityPollers ← pollerCount runtime.maxConcurrentActivityPollers
    runtime.activityPollerScaling
  let nexusPollers ← pollerCount runtime.maxConcurrentNexusPollers
    runtime.nexusPollerScaling
  let nexusUsed ← match runtime.nexusSlotsIssued with
    | some issued => issued.get
    | none => pure 0
  let heartbeatTime ← wallClockTimestamp
  let activityAvailable := match runtime.activitySlotSupplier with
    | some supplier => match supplier.maximumSlots with
      | some maximum => boundedInt32
          ((min maximum activity.configuredCapacity) - activity.owned)
      | none => Int32.ofInt (-1)
    | none => boundedInt32 (activity.configuredCapacity - activity.owned)
  let workflowAvailable := match runtime.workflowSlotSupplier with
    | some supplier => match supplier.maximumSlots with
      | some maximum => boundedInt32
          ((min maximum runtime.maxConcurrentWorkflowTasks) - workflowUsed)
      | none => Int32.ofInt (-1)
    | none => boundedInt32 (runtime.maxConcurrentWorkflowTasks - workflowUsed)
  let nexusAvailable := match runtime.nexusSlotSupplier with
    | some supplier => match supplier.maximumSlots with
      | some maximum => boundedInt32
          ((min maximum runtime.maxConcurrentNexusPollers) - nexusUsed)
      | none => Int32.ofInt (-1)
    | none => boundedInt32 (runtime.maxConcurrentNexusPollers - nexusUsed)
  pure {
    worker_instance_key := runtime.workerInstanceKey
    worker_identity := runtime.identity
    host_info := some {
      host_name := hostName
      worker_grouping_key := runtime.identity
      process_id := processId
      current_host_cpu_usage := cpuUsage
      current_host_mem_usage := memoryUsage
    }
    task_queue := runtime.taskQueue
    deployment_version := runtime.deployment.bind fun deployment =>
      let options := deployment.options
      if options.deployment_name.isEmpty || options.build_id.isEmpty then none
      else some {
        deployment_name := options.deployment_name
        build_id := options.build_id
      }
    sdk_name := Temporal.Worker.Capabilities.sdkName
    sdk_version := Temporal.Worker.Capabilities.sdkVersion
    status
    start_time := runtime.workerStartTime
    heartbeat_time := some heartbeatTime
    elapsed_since_last_heartbeat := previousHeartbeatTime.map fun previous =>
      elapsedDuration previous heartbeatTime
    activity_task_slots_info := some {
      current_available_slots := activityAvailable
      current_used_slots := boundedInt32 activity.owned
      slot_supplier_kind := runtime.activitySlotSupplier.map (·.kind) |>.getD
        "Fixed"
      total_processed_tasks := boundedInt32 activityTaskMetrics.totalProcessed
      total_failed_tasks := boundedInt32 activityTaskMetrics.totalFailed
      last_interval_processed_tasks :=
        boundedInt32 activityTaskMetrics.intervalProcessed
      last_interval_failure_tasks := boundedInt32 activityTaskMetrics.intervalFailed
    }
    workflow_task_slots_info := some {
      current_available_slots := workflowAvailable
      current_used_slots := boundedInt32 workflowUsed
      slot_supplier_kind := runtime.workflowSlotSupplier.map (·.kind) |>.getD
        "Fixed"
      total_processed_tasks := boundedInt32 workflowTaskMetrics.totalProcessed
      total_failed_tasks := boundedInt32 workflowTaskMetrics.totalFailed
      last_interval_processed_tasks :=
        boundedInt32 workflowTaskMetrics.intervalProcessed
      last_interval_failure_tasks := boundedInt32 workflowTaskMetrics.intervalFailed
    }
    local_activity_slots_info := localActivity.map fun snapshot => {
      current_available_slots := match runtime.localActivitySlotSupplier with
        | some supplier => match supplier.maximumSlots with
          | some maximum => boundedInt32
              ((min maximum snapshot.capacity) - snapshot.activeLeaseIds.size)
          | none => Int32.ofInt (-1)
        | none => boundedInt32
            (snapshot.capacity - snapshot.activeLeaseIds.size)
      current_used_slots := boundedInt32 snapshot.activeLeaseIds.size
      slot_supplier_kind := runtime.localActivitySlotSupplier.map (·.kind) |>.getD
        "Fixed"
      total_processed_tasks := boundedInt32 localActivityTaskMetrics.totalProcessed
      total_failed_tasks := boundedInt32 localActivityTaskMetrics.totalFailed
      last_interval_processed_tasks :=
        boundedInt32 localActivityTaskMetrics.intervalProcessed
      last_interval_failure_tasks :=
        boundedInt32 localActivityTaskMetrics.intervalFailed
    }
    nexus_task_slots_info := some {
      current_available_slots := nexusAvailable
      current_used_slots := boundedInt32 nexusUsed
      slot_supplier_kind := runtime.nexusSlotSupplier.map (·.kind) |>.getD
        "Fixed"
      total_processed_tasks := boundedInt32 nexusTaskMetrics.totalProcessed
      total_failed_tasks := boundedInt32 nexusTaskMetrics.totalFailed
      last_interval_processed_tasks :=
        boundedInt32 nexusTaskMetrics.intervalProcessed
      last_interval_failure_tasks := boundedInt32 nexusTaskMetrics.intervalFailed
    }
    workflow_poller_info := some {
      current_pollers := boundedInt32 workflowPollers
      last_successful_poll_time := workflowPollTime
      is_autoscaling := runtime.workflowPollerScaling.isSome
    }
    workflow_sticky_poller_info := runtime.sticky.map fun sticky => {
      current_pollers := boundedInt32 sticky.pollerCount
      last_successful_poll_time := stickyWorkflowPollTime
    }
    activity_poller_info := some {
      current_pollers := boundedInt32 activityPollers
      last_successful_poll_time := activityPollTime
      is_autoscaling := runtime.activityPollerScaling.isSome
    }
    nexus_poller_info := if runtime.handlers.nexus.isSome then some {
      current_pollers := boundedInt32 nexusPollers
      last_successful_poll_time := nexusPollTime
      is_autoscaling := runtime.nexusPollerScaling.isSome
    } else none
    total_sticky_cache_hit := boundedInt32 workflowCacheHits
    total_sticky_cache_miss := boundedInt32 workflowCacheMisses
    current_sticky_cache_size := boundedInt32 workflowCacheSize
    plugins := runtime.plugins.map fun plugin => {
      name := plugin.name
      version := plugin.version
    }
    drivers := runtime.externalStorage.map (·.driverTypes) |>.getD #[] |>.map fun driverType => {
      type := driverType
    }
    environment := some {
      runtimes := #[{
        type := .RUNTIME_TYPE_NATIVE
        version := Lean.versionString
      }]
      hosting_environments := hostingEnvironments
      platform
    }
  }

private def notifyWorkerShutdown
    (runtime : Runtime) (activities : ActivitySupervisor) : IO Bool := do
  let workflowTypes :=
    if runtime.handlers.pollerMode.pollsWorkflow then
      #[Temporal.Proto.taskQueueTypeWorkflow]
    else
      #[]
  let activityTypes :=
    if runtime.handlers.pollerMode.pollsActivity then
      #[Temporal.Proto.taskQueueTypeActivity]
    else
      #[]
  let nexusTypes :=
    if runtime.handlers.nexus.isSome then
      #[Temporal.Proto.taskQueueTypeNexus]
    else
      #[]
  let finalHeartbeat ← if runtime.workerHeartbeatsSupported then
      try
        some <$> workerHeartbeat runtime activities none
          .WORKER_STATUS_SHUTTING_DOWN
      catch _ => pure none
    else
      pure none
  let result ← try
    runtime.service.shutdownWorker {
      «namespace» := runtime.temporalNamespace
      sticky_task_queue := runtime.sticky.map (·.taskQueue) |>.getD ""
      identity := runtime.identity
      worker_instance_key := runtime.workerInstanceKey
      reason := "worker shutdown"
      worker_heartbeat := finalHeartbeat
      task_queue := runtime.taskQueue
      task_queue_types := workflowTypes ++ activityTypes ++ nexusTypes
    }
  catch _ => pure (.error (.transport .actionFailed))
  match result with
  | .ok () => pure true
  | .error error =>
      match error.peerStatus? with
      | some status =>
          if status.code == .unimplemented then
            pure false
          else
            try
              runtime.effects.reportWorkerShutdownFailure
                s!"Temporal rejected the worker shutdown notification: {repr error}"
            catch _ => pure ()
            pure false
      | none =>
          try
            runtime.effects.reportWorkerShutdownFailure
              s!"Temporal rejected the worker shutdown notification: {repr error}"
          catch _ => pure ()
          pure false

private structure ShutdownNotifier where
  state : Std.Mutex (Option Bool)
  runtime : Runtime
  activities : ActivitySupervisor

private def ShutdownNotifier.create
    (runtime : Runtime) (activities : ActivitySupervisor) :
    IO ShutdownNotifier := do
  pure { state := ← Std.Mutex.new none, runtime, activities }

private def ShutdownNotifier.sendOnce
    (notifier : ShutdownNotifier) : IO Bool :=
  notifier.state.atomically do
    match ← get with
    | some delivered => pure delivered
    | none =>
        let delivered ← notifyWorkerShutdown notifier.runtime notifier.activities
        set (some delivered)
        pure delivered

private partial def waitWorkerHeartbeatInterval
    (runtime : Runtime) (shutdown : Grpc.Cancellation)
    (remaining : Nat) : IO Bool := do
  if ← shutdown.isCancelled then return false
  if remaining == 0 then return true
  let chunk := min remaining 100
  runtime.effects.sleepMs chunk
  waitWorkerHeartbeatInterval runtime shutdown (remaining - chunk)

private partial def workerHeartbeatLoop
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor)
    (previousHeartbeatTime : Option _root_.google.protobuf.Timestamp := none) :
    IO (Except Error Unit) := do
  if ← signals.shutdown.isCancelled then return .ok ()
  let heartbeat ← workerHeartbeat runtime activities previousHeartbeatTime
  match ← runtime.service.recordWorkerHeartbeat signals.shutdown {
      «namespace» := runtime.temporalNamespace
      identity := runtime.identity
      worker_heartbeat := #[heartbeat]
      resource_id := runtime.identity
    } with
  | .ok () => pure ()
  | .error error =>
      if !(← signals.shutdown.isCancelled) then
        runtime.effects.reportWorkerHeartbeatFailure
          s!"Temporal Worker heartbeat was rejected: {repr error}"
      if error.peerStatus?.any (fun status => status.code == .unimplemented) then
        return .ok ()
  if ← waitWorkerHeartbeatInterval runtime signals.shutdown
      runtime.workerHeartbeatIntervalMilliseconds then
    workerHeartbeatLoop runtime signals activities heartbeat.heartbeat_time
  else
    pure (.ok ())

private def joinTask
    (task : PollTask) (context : String) : IO (Except Error Unit) := do
  match ← IO.wait task with
  | .ok result => pure result
  | .error _ => pure (.error (.localFailure .supervisor
      s!"{context} could not be joined"))

private def joinTasks
    (tasks : Array PollTask) (context : String) :
    IO (Except Error Unit) := do
  let mut firstFailure : Option Error := none
  for index in [0:tasks.size] do
    match ← joinTask tasks[index]! s!"{context} {index + 1}" with
    | .ok () => pure ()
    | .error error =>
        if firstFailure.isNone then
          firstFailure := some error
  match firstFailure with
  | some error => pure (.error error)
  | none => pure (.ok ())

private inductive WorkflowPollerAllocation where
  | complete (pollers : Array PollTask)
  | failed (pollers : Array PollTask)

private def spawnWorkflowPollers
    (runtime : Runtime)
    (signals : StopSignals)
    (activities : ActivitySupervisor)
    (startGate : PollerStartGate)
    (readinesses : Array PollReadiness) :
    IO WorkflowPollerAllocation := do
  let mut pollers : Array PollTask := #[]
  let mut pollerIndex := 0
  for readiness in readinesses do
    let index := pollerIndex
    pollerIndex := pollerIndex + 1
    let pollRuntime :=
      match runtime.sticky with
      | none => {
          runtime with
          workflowPollKind := .normal
          workflowPollerScalingIndex := index
        }
      | some sticky =>
          let normalPollers :=
            runtime.maxConcurrentWorkflowTasks - sticky.pollerCount
          if index < normalPollers then
            {
              runtime with
              workflowPollKind := .normal
              workflowPollerScalingIndex := index
            }
          else
            {
              runtime with
              workflowPollKind := .sticky sticky
              workflowPollerScaling := none
            }
    let spawned : Except IO.Error PollTask ← try
      pure (Except.ok (← runtime.effects.spawnWorkflowPoller index
        (supervised activities readiness
          (do
            match ← awaitPollerStart startGate readiness
                s!"Temporal workflow poller {index + 1}" with
            | .error error => pure (.error error)
            | .ok false => pure (.ok ())
            | .ok true =>
                let observed : Except Error Unit ← try
                  runtime.effects.beforeWorkflowPollerStart index
                  pure (Except.ok ())
                catch _ =>
                  pure (Except.error (.localFailure .supervisor
                    s!"Temporal workflow poller {index + 1} start observation failed"))
                match observed with
                | Except.ok () =>
                    workflowLoop pollRuntime signals activities readiness
                | Except.error error =>
                    readiness.resolve (.error error)
                    pure (.error error)))))
    catch error =>
      pure (Except.error error)
    match spawned with
    | .ok task => pollers := pollers.push task
    | .error _ => return .failed pollers
  pure (.complete pollers)

private inductive ActivityPollerAllocation where
  | complete (pollers : Array PollTask)
  | failed (pollers : Array PollTask)

private def spawnActivityPollers
    (runtime : Runtime)
    (signals : StopSignals)
    (activities : ActivitySupervisor)
    (startGate : PollerStartGate)
    (readinesses : Array PollReadiness) :
    IO ActivityPollerAllocation := do
  let mut pollers : Array PollTask := #[]
  let mut pollerIndex := 0
  for readiness in readinesses do
    let index := pollerIndex
    pollerIndex := pollerIndex + 1
    let pollRuntime := { runtime with activityPollerScalingIndex := index }
    let spawned : Except IO.Error PollTask ← try
      pure (Except.ok (← runtime.effects.spawnActivityPoller index
        (supervised activities readiness
          (do
            match ← awaitPollerStart startGate readiness
                s!"Temporal activity poller {index + 1}" with
            | .error error => pure (.error error)
            | .ok false => pure (.ok ())
            | .ok true =>
                let observed : Except Error Unit ← try
                  runtime.effects.beforeActivityPollerStart index
                  pure (Except.ok ())
                catch _ =>
                  pure (Except.error (.localFailure .supervisor
                    s!"Temporal activity poller {index + 1} start observation failed"))
                match observed with
                | .ok () =>
                    activityLoop pollRuntime signals activities readiness
                | .error error =>
                    readiness.resolve (.error error)
                    pure (.error error)))))
    catch error =>
      pure (Except.error error)
    match spawned with
    | .ok task => pollers := pollers.push task
    | .error _ => return .failed pollers
  pure (.complete pollers)

private inductive NexusPollerAllocation where
  | complete (pollers : Array PollTask)
  | failed (pollers : Array PollTask)

private def spawnNexusPollers
    (runtime : Runtime)
    (signals : StopSignals)
    (activities : ActivitySupervisor)
    (startGate : PollerStartGate)
    (readinesses : Array PollReadiness) :
    IO NexusPollerAllocation := do
  let mut pollers : Array PollTask := #[]
  let mut pollerIndex := 0
  for readiness in readinesses do
    let index := pollerIndex
    pollerIndex := pollerIndex + 1
    let spawned : Except IO.Error PollTask ← try
      pure (Except.ok (← runtime.effects.spawnNexusPoller index
        (supervised activities readiness
          (do
            match ← awaitPollerStart startGate readiness
                s!"Temporal Nexus poller {index + 1}" with
            | .error error => pure (.error error)
            | .ok false => pure (.ok ())
            | .ok true =>
                let observed : Except Error Unit ← try
                  runtime.effects.beforeNexusPollerStart index
                  pure (Except.ok ())
                catch _ =>
                  pure (Except.error (.localFailure .supervisor
                    s!"Temporal Nexus poller {index + 1} start observation failed"))
                match observed with
                | .ok () =>
                    nexusLoop ({ runtime with nexusPollerScalingIndex := index })
                      signals readiness
                | .error error =>
                    readiness.resolve (.error error)
                    pure (.error error)))))
    catch error =>
      pure (Except.error error)
    match spawned with
    | .ok task => pollers := pollers.push task
    | .error _ => return .failed pollers
  pure (.complete pollers)

private def cleanupBeforeWorkerPublication
    (activities : ActivitySupervisor)
    (startGate : PollerStartGate)
    (workflow : Array PollTask)
    (activity : Array PollTask)
    (nexus : Array PollTask)
    (reaper : PollTask) : IO (Option Error) := do
  startGate.resolve (some false)
  activities.requestClose
  -- This worker was never published, so no server notification can own its
  -- partially allocated polls even when graceful poll shutdown is supported.
  activities.signals.stop
  let workflowResult ← joinTasks workflow "Temporal workflow poller"
  let activityResult ← joinTasks activity "Temporal activity poller"
  let nexusResult ← joinTasks nexus "Temporal Nexus poller"
  let reaperResult ← joinTask reaper "Temporal activity supervisor"
  match workflowResult with
  | .error error => pure (some error)
  | .ok () =>
      match activityResult with
      | .error error => pure (some error)
      | .ok () =>
          match nexusResult with
          | .error error => pure (some error)
          | .ok () =>
              match reaperResult with
              | .error error => pure (some error)
              | .ok () => pure none

private def joinOwned
    (activities : ActivitySupervisor)
    (workflow : Array PollTask)
    (activity : Array PollTask)
    (nexus : Array PollTask)
    (reaper : PollTask) : IO (Except Error Unit) := do
  let workflowResult ←
    joinTasks workflow "Temporal workflow poller"
  match workflowResult with
  | .ok () => pure ()
  | .error error => activities.recordFailure error
  match activities.runtime.localActivityAdmission with
  | none => pure ()
  | some admission =>
      let drained : Except Error Unit ← try
        match ← admission.awaitDrained with
        | .ok () => pure (Except.ok ())
        | .error _ => pure (Except.error (.localFailure .supervisor
            "Temporal Local Activity admission did not drain cleanly"))
      catch _ =>
        pure (Except.error (.localFailure .supervisor
          "Temporal Local Activity admission drain threw unexpectedly"))
      match drained with
      | Except.ok () => pure ()
      | Except.error error => activities.recordFailure error
  let cacheResult ← closeWorkflowCache activities.runtime
  match cacheResult with
  | .ok () => pure ()
  | .error error => activities.recordFailure error
  let activityResult ←
    joinTasks activity "Temporal activity poller"
  match activityResult with
  | .ok () => pure ()
  | .error error => activities.recordFailure error
  let nexusResult ← joinTasks nexus "Temporal Nexus poller"
  match nexusResult with
  | .ok () => pure ()
  | .error error => activities.recordFailure error
  activities.requestClose
  let reaperResult ← joinTask reaper "Temporal activity supervisor"
  match reaperResult with
  | .ok () => pure ()
  | .error error => activities.recordFailure error
  match ← activities.failure? with
  | some error => pure (.error error)
  | none => pure (.ok ())

private def joinOwnedWithHeartbeat
    (runtime : Runtime) (signals : StopSignals)
    (activities : ActivitySupervisor)
    (shutdownNotifier : ShutdownNotifier)
    (workflow activity nexus : Array PollTask)
    (reaper : PollTask) : IO (Except Error Unit) := do
  let heartbeatTask? : Option PollTask ←
    if runtime.workerHeartbeatsSupported then
      try
        some <$> IO.asTask (workerHeartbeatLoop runtime signals activities)
          Task.Priority.dedicated
      catch _ =>
        activities.recordFailure (.localFailure .supervisor
          "could not allocate the Temporal Worker heartbeat owner")
        pure none
  else
    pure none
  let result ← joinOwned activities workflow activity nexus reaper
  let result ← match heartbeatTask? with
  | none => pure result
  | some task =>
      match ← joinTask task "Temporal Worker heartbeat owner" with
      | .ok () => pure result
      | .error error => pure (.error error)
  discard <| shutdownNotifier.sendOnce
  pure result

private def Runtime.ensureWorkerCommands
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if runtime.workerCommands.isSome then
    return .ok runtime
  let registry? : Except IO.Error Temporal.Worker.WorkerCommands.Registry ← try
    pure (Except.ok (← Temporal.Worker.WorkerCommands.Registry.create))
  catch error =>
    pure (Except.error error)
  match registry? with
  | Except.ok registry => pure (Except.ok {
      runtime with workerCommands := some registry
    })
  | Except.error _ => pure (Except.error (.localFailure .supervisor
      "could not allocate the Temporal Worker Command registry"))

private def Runtime.ensureWorkerCommandPoller
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if !runtime.workerCommandsSupported || runtime.workerCommandPoller.isSome then
    return .ok runtime
  let some registry := runtime.workerCommands
    | return .error (.localFailure .supervisor
        "Temporal Worker Command routing was not initialized")
  let manager? : Except IO.Error
      Temporal.Worker.WorkerCommandPoller.Manager ← try
    pure (Except.ok (← Temporal.Worker.WorkerCommandPoller.Manager.create
      runtime.service runtime.temporalNamespace runtime.identity runtime.identity
      registry))
  catch error =>
    pure (Except.error error)
  match manager? with
  | .ok manager => pure (.ok {
      runtime with workerCommandPoller := some manager
    })
  | .error _ => pure (.error (.localFailure .supervisor
      "could not allocate the Temporal Worker Command poller"))

private def Runtime.ensureActivitySlotSupplier
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if runtime.activitySlotSupplier.isSome then return .ok runtime
  let supplier? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Supplier) ← try
    pure (Except.ok (← Temporal.Worker.SlotSupplier.fixed
      runtime.maxConcurrentActivities))
  catch error => pure (Except.error error)
  match supplier? with
  | .ok (some supplier) => pure (.ok {
      runtime with activitySlotSupplier := some supplier
    })
  | .ok none | .error _ => pure (.error (.localFailure .supervisor
      "could not allocate the Temporal Activity slot supplier"))

private def Runtime.ensureWorkflowSlotSupplier
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if runtime.workflowSlotSupplier.isSome && runtime.workflowSlotsIssued.isSome then
    return .ok runtime
  let initialized? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Supplier × IO.Ref Nat) ← try
    let supplier ← match runtime.workflowSlotSupplier with
      | some supplier => pure (some supplier)
      | none => Temporal.Worker.SlotSupplier.fixed runtime.maxConcurrentWorkflowTasks
    let issued ← match runtime.workflowSlotsIssued with
      | some issued => pure issued
      | none => IO.mkRef 0
    pure (Except.ok (supplier, issued))
  catch error => pure (Except.error error)
  match initialized? with
  | .ok (some supplier, issued) => pure (.ok {
      runtime with
      workflowSlotSupplier := some supplier
      workflowSlotsIssued := some issued
    })
  | .ok (none, _) | .error _ => pure (.error (.localFailure .configuration
      "could not allocate the Temporal Workflow slot supplier"))

private def Runtime.ensureNexusSlotSupplier
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if runtime.nexusSlotSupplier.isSome && runtime.nexusSlotsIssued.isSome then
    return .ok runtime
  let initialized? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Supplier × IO.Ref Nat) ← try
    let supplier ← match runtime.nexusSlotSupplier with
      | some supplier => pure (some supplier)
      | none => Temporal.Worker.SlotSupplier.fixed runtime.maxConcurrentNexusPollers
    let issued ← match runtime.nexusSlotsIssued with
      | some issued => pure issued
      | none => IO.mkRef 0
    pure (Except.ok (supplier, issued))
  catch error => pure (Except.error error)
  match initialized? with
  | .ok (some supplier, issued) => pure (.ok {
      runtime with
      nexusSlotSupplier := some supplier
      nexusSlotsIssued := some issued
    })
  | .ok (none, _) | .error _ => pure (.error (.localFailure .supervisor
      "could not allocate the Temporal Nexus slot supplier"))

private def Runtime.ensureLocalActivitySlotSupplier
    (runtime : Runtime) : IO (Except Error Runtime) := do
  if runtime.localActivitySlotSupplier.isSome then return .ok runtime
  let supplier? : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Supplier) ← try
    pure (Except.ok (← Temporal.Worker.SlotSupplier.fixed
      runtime.maxConcurrentLocalActivities))
  catch error => pure (Except.error error)
  match supplier? with
  | .ok (some supplier) => pure (.ok {
      runtime with localActivitySlotSupplier := some supplier
    })
  | .ok none | .error _ => pure (.error (.localFailure .configuration
      "could not allocate the Temporal Local Activity slot supplier"))

private def Runtime.applyTuner
    (runtime : Runtime) : Except Error Runtime := do
  let some tuner := runtime.tuner | pure runtime
  if runtime.activitySlotSupplier.isSome ||
      runtime.workflowSlotSupplier.isSome ||
      runtime.localActivitySlotSupplier.isSome ||
      runtime.nexusSlotSupplier.isSome then
    throw (.localFailure .configuration
      "Temporal Worker tuner cannot be combined with individual slot suppliers")
  pure {
    runtime with
    activitySlotSupplier := some tuner.activity
    workflowSlotSupplier := some tuner.workflow
    localActivitySlotSupplier := some tuner.localActivity
    nexusSlotSupplier := some tuner.nexus
  }

private def Runtime.startPinned (runtime : Runtime) : IO (Except Error Owner) := do
  let runtime ← match runtime.applyTuner with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureWorkerCommands with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureWorkerCommandPoller with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureActivitySlotSupplier with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureWorkflowSlotSupplier with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureNexusSlotSupplier with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureLocalActivitySlotSupplier with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensureAutoEnrolledPollerScaling with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let invalidAdmission :=
    match runtime.handlers.supportedWorkflowTypes with
    | none => false
    | some admitted =>
        admitted.isEmpty ||
          (admitted.any fun workflowType =>
            !Temporal.Identifiers.isSafeNonBlank workflowType) ||
        !admitted.allDiff
  let invalidSticky :=
    match runtime.sticky with
    | none => false
    | some sticky =>
        !runtime.handlers.pollerMode.pollsWorkflow ||
          (runtime.handlers.startRetained?.isNone &&
            runtime.handlers.startRetainedWithContext?.isNone) ||
          !Temporal.Identifiers.isSafeNonBlank sticky.taskQueue ||
          sticky.taskQueue.toUTF8.size >
            Temporal.Worker.Connection.maximumTaskQueueBytes ||
          sticky.taskQueue == runtime.taskQueue ||
          sticky.maxCachedWorkflows == 0 ||
          sticky.scheduleToStartTimeoutSeconds == 0 ||
          sticky.scheduleToStartTimeoutSeconds > 315576000000 ||
          sticky.pollerCount == 0 ||
          sticky.pollerCount >= runtime.maxConcurrentWorkflowTasks
  let invalidRequiredRetention :=
    runtime.handlers.requiresRetainedWorkflowTasks &&
      match runtime.sticky with
      | none => true
      | some sticky =>
          sticky.maxCachedWorkflows < runtime.maxConcurrentWorkflowTasks
  let invalidDeployment :=
    match runtime.deployment with
    | none => false
    | some deployment => !validWorkerDeploymentConfig deployment
  if invalidDeployment then
    return .error (.localFailure .configuration
      "Temporal Worker Deployment settings are invalid")
  if invalidAdmission ||
      invalidSticky ||
      invalidRequiredRetention ||
      !Temporal.Identifiers.isSafeNonBlank runtime.temporalNamespace ||
      !Temporal.Identifiers.isSafeNonBlank runtime.taskQueue ||
      !Temporal.Identifiers.isSafeNonBlank runtime.identity ||
      (runtime.exactGeneration &&
        (!Temporal.Identifiers.isSafeNonBlank runtime.namespaceIdentity ||
          256 < runtime.namespaceIdentity.toUTF8.size)) ||
      (runtime.handlers.pollerMode.pollsWorkflow &&
        (!runtime.sdkMetadataSupported ||
          runtime.maxConcurrentWorkflowTasks == 0)) ||
      runtime.maxConcurrentLocalActivities == 0 ||
      runtime.maxConcurrentActivities == 0 ||
      runtime.maxConcurrentActivityPollers == 0 ||
      runtime.maxConcurrentActivityPollers > runtime.maxConcurrentActivities ||
      (match runtime.taskQueueActivitiesPerSecond with
        | none => false
        | some rate => !rate.isFinite || rate <= 0.0) ||
      (match runtime.workerActivitiesPerSecond with
        | none => false
        | some rate => !rate.isFinite || rate <= 0.0) ||
      (match runtime.workerLocalActivitiesPerSecond with
        | none => false
        | some rate => !rate.isFinite || rate <= 0.0) ||
      (runtime.handlers.nexus.isSome &&
        runtime.maxConcurrentNexusPollers == 0) ||
      runtime.defaultActivityHeartbeatThrottleMilliseconds == 0 ||
      (runtime.workerHeartbeatsSupported &&
        runtime.workerHeartbeatIntervalMilliseconds == 0) ||
      runtime.maximumActivityHeartbeatThrottleMilliseconds == 0 then
    return .error (.localFailure .configuration
      "Temporal worker settings are incomplete")
  match ← runtime.seedPollerGroupRouters with
  | .ok () => pure ()
  | .error error => return .error error
  let runtime ← if runtime.workerHeartbeatsSupported then
      try
        pure { runtime with workerStartTime := some (← wallClockTimestamp) }
      catch _ =>
        return .error (.localFailure .supervisor
          "could not read the Worker heartbeat wall clock")
    else
      pure runtime
  let runtime ← match runtime.sticky with
    | none => pure runtime
    | some sticky =>
        match ← Temporal.Worker.WorkflowCache.Cache.create
            (Session := CachedWorkflow) sticky.maxCachedWorkflows with
        | .ok cache => pure { runtime with workflowCache := some cache }
        | .error error =>
            return .error (.localFailure .supervisor
              s!"could not allocate the Workflow session cache: {repr error}")
  let localActivityRateLimiter ← match runtime.workerLocalActivitiesPerSecond with
    | none => pure none
    | some rate => Temporal.Worker.ActivityRateLimiter.Limiter.create rate
  let admissionResult : Except IO.Error
      (Except Temporal.Worker.LocalActivityAdmission.Error
        Temporal.Worker.LocalActivityAdmission.Admission) ← try
    pure (Except.ok (← Temporal.Worker.LocalActivityAdmission.Admission.create
      runtime.maxConcurrentLocalActivities localActivityRateLimiter
      runtime.localActivitySlotSupplier runtime.taskQueue runtime.identity))
  catch error =>
    pure (Except.error error)
  let localActivityAdmission ← match admissionResult with
    | .ok (.ok admission) => pure admission
    | .ok (.error _) | .error _ =>
        return .error (.localFailure .supervisor
          "could not allocate Temporal Local Activity admission")
  let runtime := {
    runtime with localActivityAdmission := some localActivityAdmission
  }
  let activityRateLimiter ← match runtime.workerActivitiesPerSecond with
    | none => pure none
    | some rate => Temporal.Worker.ActivityRateLimiter.Limiter.create rate
  let runtime := { runtime with activityRateLimiter }
  let signalsResult : Except IO.Error StopSignals ← try
    let shutdown ← Grpc.Cancellation.create
    let workflowPoll ← Grpc.Cancellation.create
    let activityPoll ← Grpc.Cancellation.create
    let nexusPoll ← Grpc.Cancellation.create
    pure (Except.ok { shutdown, workflowPoll, activityPoll, nexusPoll })
  catch error =>
    pure (Except.error error)
  let signals ← match signalsResult with
    | Except.ok signals => pure signals
    | Except.error _ => return .error (.localFailure .supervisor
        "could not allocate Temporal worker cancellation")
  let activitiesResult :
      Except IO.Error (Except Error ActivitySupervisor) ← try
    pure (Except.ok (← ActivitySupervisor.create runtime signals))
  catch error =>
    pure (Except.error error)
  let activities ← match activitiesResult with
    | Except.ok (.ok activities) => pure activities
    | Except.ok (.error error) =>
        signals.stop
        return .error error
    | Except.error _ => return .error (.localFailure .supervisor
        "could not allocate the Temporal activity supervisor")
  let shutdownNotifierResult : Except IO.Error ShutdownNotifier ← try
    pure (Except.ok (← ShutdownNotifier.create runtime activities))
  catch error =>
    pure (Except.error error)
  let shutdownNotifier ← match shutdownNotifierResult with
    | .ok notifier => pure notifier
    | .error _ =>
        activities.requestClose
        return .error (.localFailure .supervisor
          "could not allocate Temporal worker shutdown notification ownership")
  let readinessResult :
      Except IO.Error
        (PollerStartGate × Array PollReadiness × Array PollReadiness ×
          Array PollReadiness) ← try
    let startGate : PollerStartGate ← IO.Promise.new
    let mut workflowReadiness : Array PollReadiness := #[]
    if runtime.handlers.pollerMode.pollsWorkflow then
      let count := if runtime.singleWorkflowPoller then 1 else runtime.maxConcurrentWorkflowTasks
      for _ in [0:count] do
        let readiness : PollReadiness ← IO.Promise.new
        workflowReadiness := workflowReadiness.push readiness
    let mut activityReadiness : Array PollReadiness := #[]
    if runtime.handlers.pollerMode.pollsActivity then
      for _ in [0:runtime.maxConcurrentActivityPollers] do
        let readiness : PollReadiness ← IO.Promise.new
        activityReadiness := activityReadiness.push readiness
    let mut nexusReadiness : Array PollReadiness := #[]
    if runtime.handlers.nexus.isSome then
      for _ in [0:runtime.maxConcurrentNexusPollers] do
        let readiness : PollReadiness ← IO.Promise.new
        nexusReadiness := nexusReadiness.push readiness
    pure (Except.ok
      (startGate, workflowReadiness, activityReadiness, nexusReadiness))
  catch error =>
    pure (Except.error error)
  let (startGate, workflowReadiness, activityReadiness, nexusReadiness) ←
      match readinessResult with
    | Except.ok readiness => pure readiness
    | Except.error _ =>
        activities.requestClose
        return .error (.localFailure .supervisor
          "could not allocate Temporal worker readiness")
  let reaperResult : Except IO.Error PollTask ← try
    pure (Except.ok (← IO.asTask activities.reap Task.Priority.dedicated))
  catch error =>
    pure (Except.error error)
  let reaper ← match reaperResult with
    | Except.ok task => pure task
    | Except.error _ =>
        activities.requestClose
        return .error (.localFailure .supervisor
          "could not allocate the Temporal activity reaper")
  let workflowResult ←
    spawnWorkflowPollers runtime signals activities startGate workflowReadiness
  let workflow ← match workflowResult with
    | .complete tasks => pure tasks
    | .failed tasks =>
        let cleanup ← cleanupBeforeWorkerPublication activities startGate
          tasks #[] #[] reaper
        match cleanup with
        | some error => return .error error
        | none =>
            return .error (.localFailure .supervisor
              "could not allocate a Temporal workflow poller")
  let activityResult ←
    spawnActivityPollers runtime signals activities startGate activityReadiness
  let activity ← match activityResult with
    | .complete tasks => pure tasks
    | .failed tasks =>
        let cleanup ← cleanupBeforeWorkerPublication activities startGate
          workflow tasks #[] reaper
        match cleanup with
        | some error => return .error error
        | none =>
            return .error (.localFailure .supervisor
              "could not allocate a Temporal activity poller")
  let nexusResult ←
    spawnNexusPollers runtime signals activities startGate nexusReadiness
  let nexus ← match nexusResult with
    | .complete tasks => pure tasks
    | .failed tasks =>
        let cleanup ← cleanupBeforeWorkerPublication activities startGate
          workflow activity tasks reaper
        match cleanup with
        | some error => return .error error
        | none =>
            return .error (.localFailure .supervisor
              "could not allocate a Temporal Nexus poller")
  let coordinatorResult : Except IO.Error PollTask ← try
    pure (Except.ok (← IO.asTask
      (joinOwnedWithHeartbeat runtime signals activities shutdownNotifier
        workflow activity nexus reaper)
      Task.Priority.dedicated))
  catch error =>
    pure (Except.error error)
  let coordinator ← match coordinatorResult with
    | Except.ok task => pure task
    | Except.error _ =>
        let cleanup ← cleanupBeforeWorkerPublication activities startGate
          workflow activity nexus reaper
        match cleanup with
        | some error => return .error error
        | none =>
            return .error (.localFailure .supervisor
              "could not allocate the Temporal worker coordinator")
  let commandLease ← if runtime.workerCommandsSupported then
      match runtime.workerCommandPoller with
      | none =>
          let cleanup ← cleanupBeforeWorkerPublication activities startGate
            workflow activity nexus reaper
          discard <| joinTask coordinator "Temporal worker coordinator"
          match cleanup with
          | some error => return .error error
          | none => return .error (.localFailure .supervisor
              "Temporal Worker Command polling was not initialized")
      | some manager =>
          let acquired : Except IO.Error
              (Option Temporal.Worker.WorkerCommandPoller.Lease) ← try
            pure (Except.ok (← manager.acquire))
          catch error => pure (Except.error error)
          match acquired with
          | .ok (some lease) => pure (some lease)
          | .ok none | .error _ =>
              let cleanup ← cleanupBeforeWorkerPublication activities startGate
                workflow activity nexus reaper
              discard <| joinTask coordinator "Temporal worker coordinator"
              match cleanup with
              | some error => return .error error
              | none => return .error (.localFailure .supervisor
                  "could not start the Temporal Worker Command poller")
    else
      pure none
  let requestClose : IO Unit := do
    if runtime.workerPollCompleteOnShutdownSupported then
      signals.stopBodies
      if !(← shutdownNotifier.sendOnce) then
        signals.stopPolls
    activities.requestClose
  let awaitAndRelease : IO (Except Error Unit) := do
    let result ← joinTask coordinator "Temporal worker coordinator"
    if let some lease := commandLease then lease.release
    pure result
  let owner : Owner := {
    await := awaitAndRelease
    awaitPollingStarted := do
      if let some lease := commandLease then lease.awaitPollingStarted
      match ← awaitPollReadinesses workflowReadiness
          "Temporal workflow poller" with
      | .error error => pure (.error error)
      | .ok () =>
          match ← awaitPollReadinesses activityReadiness
              "Temporal activity poller" with
          | .error error => pure (.error error)
          | .ok () =>
              pure (← awaitPollReadinesses nexusReadiness
                "Temporal Nexus poller")
    requestClose
    close := do
      requestClose
      awaitAndRelease
    activitySupervisorSnapshot := activities.snapshot
  }
  startGate.resolve (some true)
  pure (.ok owner)

/--
Prove one fresh generation's namespace and return its generation-local
description with the pinned identity. The first generation with no prior
expectation pins only its DescribeNamespace identity; every later generation
— and a first generation with a caller expectation — must observe exactly that
identity, while capability and limit fields remain fresh. The cross-generation
mismatch check stays fail-closed.
-/
private def resolveNamespaceGeneration
    (runtime : Runtime) (service : Service)
    (pinnedIdentity : IO.Ref (Option String)) :
    IO (Except Error Temporal.WorkerClient.NamespaceDescription) := do
  let observed ← try
    match service.namespaceDescription? with
    | some describe => describe runtime.temporalNamespace
    | none =>
        pure ((← service.namespaceIdentity runtime.temporalNamespace).map
          fun identity => ({ identity } :
            Temporal.WorkerClient.NamespaceDescription))
  catch _ =>
    pure (.error (.transport .actionFailed))
  match observed with
  | .error error =>
      pure (.error (.remote .configuration
        "could not prove the Temporal worker namespace generation" error))
  | .ok description =>
      if !Temporal.Identifiers.isSafeNonBlank description.identity ||
          256 < description.identity.toUTF8.size then
        return .error (.remote .configuration
          "Temporal worker generation returned an invalid namespace identity"
          .invalidNamespaceResponse)
      match ← pinnedIdentity.get with
      | some expected =>
          if description.identity == expected then
            pure (.ok { description with identity := expected })
          else
            pure (.error (.remote .configuration
              "Temporal worker generation belongs to a different namespace"
              .invalidNamespaceResponse))
      | none =>
          pinnedIdentity.set (some description.identity)
          pure (.ok description)

private def resolveSdkMetadataGeneration
    (service : Service) : IO (Except Error Unit) := do
  let observed ← try
    service.sdkMetadataSupported
  catch _ =>
    pure (.error (.transport .actionFailed))
  match observed with
  | .error error =>
      pure (.error (.remote .configuration
        "could not resolve Temporal SDK-metadata capability" error))
  | .ok true => pure (.ok ())
  | .ok false =>
      pure (.error (.localFailure .configuration
        "the Temporal server must support Workflow Task SDK metadata"))

private def Runtime.pinGeneration (runtime : Runtime) (service : Service)
    (pinnedIdentity : IO.Ref (Option String)) : IO (Except Error Runtime) := do
  let namespaceDescription ← match ← resolveNamespaceGeneration runtime service pinnedIdentity with
    | .error error => return .error error
    | .ok description => pure description
  if runtime.handlers.pollerMode.pollsWorkflow then
    match ← resolveSdkMetadataGeneration service with
    | .error error => return .error error
    | .ok () => pure ()
  pure (.ok {
    runtime with
    service
    connection := none
    runWorkerGenerationForTest := none
    namespaceIdentity := namespaceDescription.identity
    workflowTaskCompletionPaginationSupported :=
      namespaceDescription.workflowTaskCompletionPaginationSupported
    workflowTaskCompletionSizeLimitError :=
      namespaceDescription.workflowTaskCompletionSizeLimitError
    workerHeartbeatsSupported :=
      namespaceDescription.workerHeartbeatsSupported
    workerCommandsSupported :=
      namespaceDescription.workerCommandsSupported
    workerPollCompleteOnShutdownSupported :=
      namespaceDescription.workerPollCompleteOnShutdownSupported
    pollerAutoscalingAutoEnrollSupported :=
      namespaceDescription.pollerAutoscalingAutoEnrollSupported
    pollerAutoscalingSupported :=
      namespaceDescription.pollerAutoscalingSupported
    initialPollerGroupsInfo :=
      namespaceDescription.pollerGroupsInfo
    initialLegacyPollerGroups :=
      namespaceDescription.legacyPollerGroups
    sdkMetadataSupported := true
    exactGeneration := true
  })

private abbrev GenerationOwnerTask :=
  Task (Except IO.Error
    (Except Grpc.CallError (Except Error Unit)))

private def generationFailure
    (error : Grpc.CallError) : Error :=
  .remote .supervisor
    "the exact Temporal worker connection generation failed"
    (.transport error)

private def joinGenerationOwner
    (task : GenerationOwnerTask) : IO (Except Error Unit) := do
  match ← IO.wait task with
  | .error _ =>
      pure (.error (.localFailure .supervisor
        "the exact Temporal worker generation owner could not be joined"))
  | .ok (.error error) => pure (.error (generationFailure error))
  | .ok (.ok result) => pure result

/-!
## Connection-generation reconnect supervision

A retained worker generation dies whenever its channel records
transport-ambiguous evidence: the connection actually failed (EOF/GOAWAY, load
balancer close, reset) or a call could not prove the connection alive.  The
Java Temporal SDK never escalates that to process death: its poll loop
(`io.temporal.internal.worker.Poller` with `BackoffThrottler`) logs the poll
failure, sleeps an exponential backoff — initial interval 100 ms, coefficient
2, capped at 60 s, reset by the next success — and polls again through a gRPC
channel that reconnects transparently, for an unbounded number of attempts.
The supervisor below matches those semantics at generation granularity: a
transport-liveness failure retires the exact poisoned generation, sleeps the
bounded backoff, and rebuilds a fresh generation on the same owned channel
(the lazy channel reconnects on the next RPC); the backoff resets once a
rebuilt generation proves the connection with a successful RPC.  Every
non-transport failure — authentication, namespace proof, configuration,
protocol violations, supervisor invariants — still retires the worker exactly
as before.
-/

def reconnectInitialDelayMilliseconds : Nat := 100

def reconnectMaximumDelayMilliseconds : Nat := 60_000

/--
Exponential reconnect backoff for the given count of consecutive failed
generations (`BackoffThrottler` parity: 100 ms initial, doubling, 60 s cap).
-/
def reconnectDelayMilliseconds (consecutiveFailures : Nat) : Nat :=
  let doublings := min (consecutiveFailures - 1) 16
  min reconnectMaximumDelayMilliseconds
    (reconnectInitialDelayMilliseconds * (2 ^ doublings))

private def reconnectDelaySliceMilliseconds : Nat := 200

/--
Sleep one reconnect backoff in bounded slices so a close requested during the
delay is honored within one slice instead of after the full backoff.
-/
private partial def reconnectSleep
    (runtime : Runtime)
    (isClosing : IO Bool)
    (remaining : Nat) : IO (Except Error Unit) := do
  if remaining == 0 then
    return .ok ()
  if ← isClosing then
    return .ok ()
  let slice := min remaining reconnectDelaySliceMilliseconds
  let slept : Except Error Unit ← try
    runtime.effects.sleepMs slice
    pure (Except.ok ())
  catch _ =>
    pure (Except.error (Error.localFailure .supervisor
      "Temporal worker reconnect delay failed"))
  match slept with
  | .error error => pure (.error error)
  | .ok () => reconnectSleep runtime isClosing (remaining - slice)

/--
Run connection generations until one settles a terminal outcome.  One
iteration owns exactly one generation; `generationStarted` is true only when
that generation proved the fresh connection with a successful RPC and
published its worker owner, which resets the consecutive-failure backoff.
`innerResult` retains the worker's own result: sticky channel retirement
evidence overwrites the callback result at generation close, and a
non-transport worker failure must stay fatal even when a raced transport
failure is what the generation scope reports.
-/
private partial def superviseWorkerGenerations
    (runtime : Runtime)
    (isClosing : IO Bool)
    (generationStarted : IO.Ref Bool)
    (innerResult : IO.Ref (Option (Except Error Unit)))
    (runOne : Bool →
      IO (Except Grpc.CallError (Except Error Unit)))
    (startupGeneration : Bool)
    (consecutiveFailures : Nat) :
    IO (Except Grpc.CallError (Except Error Unit)) := do
  generationStarted.set false
  innerResult.set none
  let result ← runOne startupGeneration
  let failure? : Option Error :=
    match result with
    | .ok (.ok ()) => none
    | .ok (.error error) => some error
    | .error error => some (generationFailure error)
  let some failure := failure?
    | return result
  let started ← generationStarted.get
  if ← isClosing then
    -- Shutdown owns this outcome: racing teardown errors keep their exact
    -- close-time visibility instead of spawning a fresh generation.
    return result
  if startupGeneration && !started then
    -- The startup generation stays fail-fast: `start` already returned this
    -- error synchronously through the readiness handshake.
    return result
  let fatalInner :=
    match ← innerResult.get with
    | some (.error innerError) => !innerError.transportLiveness
    | _ => false
  if fatalInner || !failure.transportLiveness then
    return result
  let failures := if started then 1 else consecutiveFailures + 1
  let delay := reconnectDelayMilliseconds failures
  try
    runtime.effects.reportWorkerReconnect
      s!"Temporal worker connection generation failed; rebuilding a fresh \
        generation in {delay} ms: {repr failure}"
  catch _ => pure ()
  match ← reconnectSleep runtime isClosing delay with
  | .error sleepFailure => pure (Except.ok (Except.error sleepFailure))
  | .ok () =>
      if ← isClosing then
        -- Close arrived during the backoff; the failed generation has
        -- already joined, so this settles like a close after clean stop.
        pure (Except.ok (Except.ok ()))
      else
        superviseWorkerGenerations runtime isClosing generationStarted
          innerResult runOne false failures

/-- Close/forward handshake state between the outer owner and generations. -/
private structure GenerationSupervision where
  closing : Bool := false
  inner : Option Owner := none

/--
Start the worker beneath an independently owned, process-lifetime connection
generation, rebuilding that generation after transport-liveness failures.  A
generation callback does not return until every enabled poller, the activity
reaper, and every accepted task owner have joined.  Thus a scoped service may
be captured by those owned tasks without escaping its retained generation,
and at most one generation is ever live.
-/
private def Runtime.startOnGeneration
    (runtime : Runtime)
    (runGeneration : GenerationRunner) :
    IO (Except Error Owner) := do
  let readyOption : Option (IO.Promise (Option (Except Error Owner))) ← try
    pure (some (← IO.Promise.new))
  catch _ =>
    pure none
  let some ready := readyOption
    | return .error (.localFailure .supervisor
        "could not allocate Temporal worker generation readiness")
  let supervisionOption : Option (Std.Mutex GenerationSupervision) ← try
    pure (some (← Std.Mutex.new {}))
  catch _ =>
    pure none
  let some supervision := supervisionOption
    | return .error (.localFailure .supervisor
        "could not allocate Temporal worker generation supervision")
  let stateOption :
      Option (IO.Ref Bool × IO.Ref (Option (Except Error Unit)) ×
        IO.Ref (Option String)) ← try
    let expectedIdentity :=
      if runtime.namespaceIdentity.isEmpty then none
      else some runtime.namespaceIdentity
    pure (some (← IO.mkRef false, ← IO.mkRef none,
      ← IO.mkRef expectedIdentity))
  catch _ =>
    pure none
  let some (generationStarted, innerResult, pinnedIdentity) := stateOption
    | return .error (.localFailure .supervisor
        "could not allocate Temporal worker generation state")
  let isClosing : IO Bool :=
    supervision.atomically do
      let state : GenerationSupervision ← get
      pure state.closing
  let requestCloseAll : IO Unit := do
    let inner? : Option Owner ← supervision.atomically do
      let state : GenerationSupervision ← get
      set { state with closing := true }
      pure state.inner
    match inner? with
    | some inner => inner.requestClose
    | none => pure ()
  let runOne (publishReadiness : Bool) : IO
      (Except Grpc.CallError (Except Error Unit)) := do
    try
      let generationResult ← runGeneration fun service => do
        match ← runtime.pinGeneration service pinnedIdentity with
        | .error error =>
            innerResult.set (some (Except.error error))
            if publishReadiness then
              ready.resolve (some (Except.error error))
            pure (Except.error error)
        | .ok pinned =>
            match ← pinned.startPinned with
            | .error error =>
                innerResult.set (some (Except.error error))
                if publishReadiness then
                  ready.resolve (some (Except.error error))
                pure (Except.error error)
            | .ok owner =>
                generationStarted.set true
                let closeRequested : Bool ← supervision.atomically do
                  let state : GenerationSupervision ← get
                  set { state with inner := some owner }
                  pure state.closing
                -- A close requested before this publication must still
                -- reach the fresh generation's pollers.
                if closeRequested then owner.requestClose
                if publishReadiness then
                  ready.resolve (some (Except.ok owner))
                let result ← owner.await
                innerResult.set (some result)
                pure result
      match generationResult with
      | .ok result => pure (Except.ok result)
      | .error error =>
          if publishReadiness then
            ready.resolve (some (Except.error (generationFailure error)))
          pure (Except.error error)
    catch _ =>
      let error := Error.localFailure .supervisor
        "Temporal worker generation ownership threw unexpectedly"
      if publishReadiness then
        ready.resolve (some (Except.error error))
      pure (Except.ok (Except.error error))
  let taskAction : IO
      (Except Grpc.CallError (Except Error Unit)) :=
    superviseWorkerGenerations runtime isClosing generationStarted
      innerResult runOne true 0
  let taskResult : Except IO.Error GenerationOwnerTask ← try
    pure (Except.ok (← IO.asTask taskAction Task.Priority.dedicated))
  catch error =>
    pure (Except.error error)
  let task ← match taskResult with
    | .ok task => pure task
    | .error _ => return .error (.localFailure .supervisor
        "could not allocate the Temporal worker generation owner")
  let publishedOption : Option (Option (Except Error Owner)) ←
    IO.wait ready.result?
  let some published := publishedOption
    | discard <| joinGenerationOwner task
      return .error (.localFailure .supervisor
        "Temporal worker generation readiness was dropped")
  let some acquired := published
    | discard <| joinGenerationOwner task
      return .error (.localFailure .supervisor
        "Temporal worker generation readiness was empty")
  match acquired with
  | .error error =>
      discard <| joinGenerationOwner task
      pure (Except.error error)
  | .ok owner =>
      pure (Except.ok {
        await := joinGenerationOwner task
        awaitPollingStarted := owner.awaitPollingStarted
        requestClose := requestCloseAll
        close := do
          requestCloseAll
          joinGenerationOwner task
        activitySupervisorSnapshot := do
          let inner? : Option Owner ← supervision.atomically do
            let state : GenerationSupervision ← get
            pure state.inner
          match inner? with
          | some inner => inner.activitySupervisorSnapshot
          | none => owner.activitySupervisorSnapshot
      })

/--
Rebind the polled queue, namespace, worker identity, and service to the
connection owner's authoritative values, including its local request ceiling.
`Runtime.start` applies this before
starting any connection-backed worker, so a record update on the runtime can
never desync the polled queue from the connection's published
`Owner.taskQueue`.
-/
def Runtime.withConnectionAuthority
    (runtime : Runtime)
    (connection : Temporal.Worker.Connection.Owner) : Runtime := {
  runtime with
  service := connection.workerService
  temporalNamespace := connection.temporalNamespace
  taskQueue := connection.taskQueue
  identity := connection.identity
  workflowTaskCompletionMaximumRequestBytes := connection.maxSendMessageBytes
}

private def Runtime.startOnConnection
    (runtime : Runtime)
    (connection : Temporal.Worker.Connection.Owner) :
    IO (Except Error Owner) :=
  (runtime.withConnectionAuthority connection).startOnGeneration fun action =>
    connection.withWorkerGeneration action

/--
Start a worker. Production always selects and proves one exact retained worker
generation before any enabled poller begins. Deterministic services remain
available for protocol/supervisor tests; an optional test selector exercises
the same fail-closed retry and namespace checks without owning a real socket.
-/
private def Runtime.startBase (runtime : Runtime) : IO (Except Error Owner) := do
  if !Temporal.Identifiers.isSafeNonBlank runtime.workerInstanceKey ||
      runtime.workerInstanceKey.toUTF8.size > 256 then
    return .error (.localFailure .configuration
      "Temporal Worker instance key is invalid")
  let runtime ← match ← runtime.ensurePollerGroupRouters with
    | .ok runtime => pure runtime
    | .error error => return .error error
  let runtime ← match ← runtime.ensurePollerScalingControllers with
    | .ok runtime => pure runtime
    | .error error => return .error error
  match runtime.connection with
  | some connection => runtime.startOnConnection connection
  | none =>
      match runtime.runWorkerGenerationForTest with
      | none => runtime.startPinned
      | some runGeneration => runtime.startOnGeneration runGeneration

private def stopPluginInstances
    (instances : Array (String × PluginInstance)) : IO (Option Error) := do
  let mut firstError : Option Error := none
  for (name, acquired) in instances.toList.reverse do
    let result : Except IO.Error (Except String Unit) ← try
      pure (Except.ok (← acquired.stop))
    catch error => pure (Except.error error)
    match result with
    | Except.ok (Except.ok ()) => pure ()
    | Except.ok (Except.error detail) =>
        if firstError.isNone then
          firstError := some (.localFailure .supervisor
            s!"Temporal Worker plugin '{name}' stop failed: {detail}")
    | Except.error _ =>
        if firstError.isNone then
          firstError := some (.localFailure .supervisor
            s!"Temporal Worker plugin '{name}' stop threw unexpectedly")
  pure firstError

private structure PluginOwnerState where
  finishing : Bool := false

private def attachPlugins
    (owner : Owner) (context : PluginContext) (plugins : Array Plugin) :
    IO (Except Error Owner) := do
  if plugins.isEmpty then return .ok owner
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      owner.requestClose
      discard <| owner.await
      return .error error
  let mut instances : Array (String × PluginInstance) := #[]
  for plugin in plugins do
    let started : Except IO.Error (Except String PluginInstance) ← try
      pure (Except.ok (← plugin.start context))
    catch error => pure (Except.error error)
    match started with
    | Except.ok (Except.ok acquired) =>
        instances := instances.push (plugin.name, acquired)
    | Except.ok (Except.error detail) =>
        owner.requestClose
        discard <| owner.await
        discard <| stopPluginInstances instances
        return .error (.localFailure .supervisor
          s!"Temporal Worker plugin '{plugin.name}' start failed: {detail}")
    | Except.error _ =>
        owner.requestClose
        discard <| owner.await
        discard <| stopPluginInstances instances
        return .error (.localFailure .supervisor
          s!"Temporal Worker plugin '{plugin.name}' start threw unexpectedly")
  let state ← Std.Mutex.new ({} : PluginOwnerState)
  let finished : IO.Promise (Option (Except Error Unit)) ← IO.Promise.new
  let finish : IO (Except Error Unit) := do
    let workerResult ← owner.await
    let ownsStop ← state.atomically do
      let current ← get
      if current.finishing then
        pure false
      else
        set { current with finishing := true }
        pure true
    if ownsStop then
      let pluginError ← stopPluginInstances instances
      let result : Except Error Unit := match workerResult, pluginError with
        | .error error, _ => Except.error error
        | .ok (), some error => Except.error error
        | .ok (), none => Except.ok ()
      finished.resolve (some result)
      pure result
    else
      let some (some result) := ← IO.wait finished.result?
        | return .error (.localFailure .supervisor
            "Temporal Worker plugin cleanup result was dropped")
      pure result
  pure (.ok {
    await := finish
    awaitPollingStarted := owner.awaitPollingStarted
    requestClose := owner.requestClose
    close := do
      owner.requestClose
      finish
    activitySupervisorSnapshot := owner.activitySupervisorSnapshot
  })

/--
Start a Worker and then acquire its plugins in declaration order. Invalid
plugin names fail before Worker effects; partial acquisition closes the Worker
and unwinds acquired instances in reverse order.
-/
private def Runtime.startUnlogged (runtime : Runtime) : IO (Except Error Owner) := do
  let names := runtime.plugins.map (fun plugin => plugin.name)
  if names.any (fun name => !Temporal.Identifiers.isSafeNonBlank name) ||
      runtime.plugins.any (fun plugin => !plugin.version.isEmpty &&
        !Temporal.Identifiers.isSafeNonBlank plugin.version) ||
      !names.allDiff then
    return .error (.localFailure .configuration
      "Temporal Worker plugin names or versions are invalid, or names are duplicated")
  let runtime ← if runtime.workerInstanceKey.isEmpty then
      try
        pure { runtime with
          workerInstanceKey := ← Temporal.Identifiers.randomUuidV4 }
      catch _ =>
        return .error (.localFailure .supervisor
          "could not allocate the Temporal Worker instance key")
    else
      pure runtime
  let runtime ← match runtime.sticky, runtime.workflowCacheMetrics with
    | some _, none =>
        try
          pure { runtime with workflowCacheMetrics := some {
            hits := ← IO.mkRef 0
            misses := ← IO.mkRef 0
          } }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Workflow cache metrics")
    | _, _ => pure runtime
  let runtime ← match runtime.pollSuccessMetrics with
    | some _ => pure runtime
    | none =>
        try
          pure { runtime with pollSuccessMetrics := some {
            workflow := ← IO.mkRef none
            stickyWorkflow := ← IO.mkRef none
            activity := ← IO.mkRef none
            nexus := ← IO.mkRef none
          } }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Worker poll metrics")
  let runtime ← match runtime.cpuSample with
    | some _ => pure runtime
    | none =>
        try
          pure { runtime with cpuSample := some (← IO.mkRef none) }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Worker CPU metrics")
  let runtime ← match runtime.activityTaskMetrics with
    | some _ => pure runtime
    | none =>
        try
          pure { runtime with activityTaskMetrics := some {
            state := ← IO.mkRef {}
          } }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Activity task metrics")
  let runtime ← match runtime.workflowTaskMetrics with
    | some _ => pure runtime
    | none =>
        try
          pure { runtime with workflowTaskMetrics := some {
            state := ← IO.mkRef {}
          } }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Workflow task metrics")
  let runtime ← match runtime.nexusTaskMetrics with
    | some _ => pure runtime
    | none =>
        try
          pure { runtime with nexusTaskMetrics := some {
            state := ← IO.mkRef {}
          } }
        catch _ =>
          return .error (.localFailure .supervisor
            "could not allocate Temporal Nexus task metrics")
  let owner ← match ← runtime.startBase with
    | .ok owner => pure owner
    | .error error => return .error error
  attachPlugins owner {
    workerInstanceKey := runtime.workerInstanceKey
    temporalNamespace := runtime.temporalNamespace
    taskQueue := runtime.taskQueue
    workerIdentity := runtime.identity
  } runtime.plugins

/-- Start one Worker owner and publish failure-isolated startup records. -/
def Runtime.start (runtime : Runtime) : IO (Except Error Owner) := do
  let runtime := match runtime.connection with
    | some connection => runtime.withConnectionAuthority connection
    | none => runtime
  let logger := workerLogger runtime
  if let some logger := logger then
    logger.info "Temporal Worker starting"
  let result ← runtime.startUnlogged
  if let some logger := logger then
    match result with
    | .ok _ => logger.info "Temporal Worker started"
    | .error error => logger.error "Temporal Worker failed to start" #[{
        key := "error"
        value := reprStr error
      }]
  pure result

private def eagerHandoffFailure (detail : String) : String :=
  s!"Temporal eager Workflow Task handoff failed: {detail}"

private def Runtime.afterEagerSettlement (runtime : Runtime) (error : Error) :
    IO (Except String Unit) := do
  try
    runtime.effects.reportWorkerShutdownFailure
      s!"one-shot eager Worker cleanup failed after terminal settlement: {repr error}"
  catch _ => pure ()
  pure (.ok ())

private def Runtime.runPinnedWorkflowTask
    (runtime : Runtime) (task : WorkflowTask) : IO (Except String Unit) := do
  let delivered ← Std.Mutex.new false
  let settled : IO.Promise (Except String Unit) ← IO.Promise.new
  let baseService := runtime.service
  let oneShotService : Service := {
    baseService with
    pollWorkflowTask := fun cancellation _ => do
      let ownsTask : Bool ← delivered.atomically do
        if ← get then pure false else set true; pure true
      if ownsTask then
        pure (.ok (some task))
      else
        cancellation.wait
        pure (.error (.transport .ownerCancelled))
    completeWorkflowTask := fun request => do
      let result ← baseService.completeWorkflowTask request
      if request.task_token == task.task_token && !request.intermediate_page && result.isOk then
        settled.resolve (Except.ok ())
      pure result
    failWorkflowTask := fun request => do
      let result ← baseService.failWorkflowTask request
      if request.task_token == task.task_token && result.isOk then
        settled.resolve (Except.ok ())
      pure result
    respondQueryTaskCompleted := fun request => do
      let result ← baseService.respondQueryTaskCompleted request
      if request.task_token == task.task_token && result.isOk then
        settled.resolve (Except.ok ())
      pure result
    shutdownWorker := fun _ => pure (.ok ())
  }
  let oneShot : Runtime := {
    runtime with
    service := oneShotService
    -- Synthetic polls only wake on local cancellation. The server cannot
    -- complete them through ShutdownWorker.
    workerPollCompleteOnShutdownSupported := false
    -- This owner has no long-lived command poll or Worker heartbeat.
    workerCommandsSupported := false
    workerHeartbeatsSupported := false
    initialPollerGroupsInfo := none
    initialLegacyPollerGroups := #[]
    normalWorkflowPollerGroups := none
    stickyWorkflowPollerGroups := none
    activityPollerGroups := none
    nexusPollerGroups := none
  }
  -- Plugin startup runs after polling begins. Once startup cleanup has
  -- joined the owner, a successful terminal RPC still consumes the token.
  let startupFailure (detail : String) (error : Error) : IO (Except String Unit) := do
    if ← settled.isResolved then
      if let some (.ok ()) ← IO.wait settled.result? then
        return ← runtime.afterEagerSettlement error
    pure (.error (eagerHandoffFailure s!"{detail}: {repr error}"))
  let owner ← match ← oneShot.start with
    | .ok owner => pure owner
    | .error error =>
        return ← startupFailure "one-shot Worker could not start" error
  match ← owner.awaitPollingStarted with
  | .error error =>
      owner.requestClose
      discard <| owner.await
      return ← startupFailure "one-shot Worker did not reach polling" error
  | .ok () => pure ()
  let monitor ← IO.asTask (do
    match ← owner.await with
    | .ok () => settled.resolve (Except.error
        (eagerHandoffFailure "one-shot Worker stopped before settlement"))
    | .error error => settled.resolve (Except.error
        (eagerHandoffFailure s!"one-shot Worker failed: {repr error}")))
    Task.Priority.dedicated
  let result ← IO.wait settled.result?
  owner.requestClose
  let closed ← owner.await
  discard <| IO.wait monitor
  match result with
  | none => pure (.error (eagerHandoffFailure
      "settlement evidence was dropped"))
  | some (.error error) => pure (.error error)
  | some (.ok ()) =>
      match closed with
      | .ok () => pure (.ok ())
      | .error error => runtime.afterEagerSettlement error

/-- The generation lease covers both verification and settlement. A transferred
token is single-use, so a failed generation must never replay its dispatch. -/
private def Runtime.withEagerGeneration
    (runtime : Runtime) (expected : IO.Ref (Option String))
    (action : Runtime → IO (Except Error Unit)) : IO (Except String Unit) := do
  let runtime := { runtime with handlers := {
    runtime.handlers with pollerMode := .workflowOnly, nexus := none } }
  let select : GenerationRunner := match runtime.connection with
    | some connection => fun action => connection.withWorkerGeneration action
    | none => runtime.runWorkerGenerationForTest.getD fun action => do
        pure (.ok (← action runtime.service))
  -- A failed sticky reset can retire the lease and replace the callback's
  -- result. Keep evidence of successful settlement local to this handoff.
  let confirmed ← IO.mkRef false
  let result ← select fun service => do
    match ← runtime.pinGeneration service expected with
    | .error error => pure (.error error)
    | .ok pinned =>
        let settlement ← action pinned
        if settlement.isOk then confirmed.set true
        pure settlement
  match result with
  | .ok (.ok ()) => pure (.ok ())
  | .ok (.error error) => pure (.error (eagerHandoffFailure (reprStr error)))
  | .error error =>
      if ← confirmed.get then
        return ← runtime.afterEagerSettlement (generationFailure error)
      pure (.error (eagerHandoffFailure (reprStr error)))

/--
Build the exact Client capability required by `startWorkflowEager`. A returned
task runs through the same Workflow engine, history recovery, completion
pagination, eager-Activity settlement, and failure containment as polled work.
The one-shot owner accepts exactly one transferred task and joins before the
Client publishes its exact-run handle.
-/
def Runtime.eagerWorkflowTaskHandoff
    (runtime : Runtime) : IO Temporal.Client.EagerWorkflowTaskHandoff := do
  let runtime := match runtime.connection with
    | some connection => runtime.withConnectionAuthority connection
    | none => runtime
  let gate ← Std.Mutex.new ()
  let expected ← IO.mkRef (if runtime.namespaceIdentity.isEmpty then none
    else some runtime.namespaceIdentity)
  let contain (pinned : Runtime) (task : WorkflowTask) (detail : String) :=
    failTaskLease pinned task ((workflowResourceId? task.workflow_execution).getD "")
      s!"eager Workflow Task could not enter its Worker: {detail}"
  pure {
    temporalNamespace := runtime.temporalNamespace
    taskQueue := runtime.taskQueue
    acceptHandlesContainment := true
    accept := fun task => gate.atomically do
      runtime.withEagerGeneration expected fun pinned => do
        -- Keep the configured capacity for sticky validation and suppliers,
        -- but never wait for additional pollers to acquire those same slots.
        let oneShot := { pinned with singleWorkflowPoller := true }
        let accepted ← try oneShot.runPinnedWorkflowTask task catch exception =>
          pure (.error s!"eager Workflow Task acceptance threw: {exception}")
        match accepted with
        | .ok () => pure (.ok ())
        | .error detail => contain pinned task detail
    -- Only a task rejected before acceptance needs a fresh lease.
    contain := fun task detail => gate.atomically do
      runtime.withEagerGeneration expected fun pinned => contain pinned task detail
  }

end Temporal.Worker.Runtime

namespace Temporal.Worker

/-- Application-facing spelling for structured Worker runtime configuration. -/
abbrev WorkerOptions := Runtime.WorkerOptions

end Temporal.Worker
