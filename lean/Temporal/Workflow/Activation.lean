module

public import Coresdk.ActivityResult.activity_result
public import Coresdk.WorkflowActivation.workflow_activation
public import Temporal.Proto.Wire

public section

/-!
# Workflow activation boundary

This module defines the language-neutral boundary between Workflow-history
interpretation and a deterministic language frontend.  An activation is an
ordered collection of jobs at one logical Workflow Task.  A frontend consumes
that activation and returns a completion parameterized by its command type;
the command encoder can therefore live in a later module without introducing
an import cycle here.

The types in this module do not own task tokens, transport resources, Worker
lifecycle state, or host-clock access.
-/

namespace Temporal.Workflow.Activation

abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev Header := _root_.temporal.api.common.v1.Header
abbrev Failure := _root_.temporal.api.failure.v1.Failure
abbrev Memo := _root_.temporal.api.common.v1.Memo
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev Priority := _root_.temporal.api.common.v1.Priority
abbrev SearchAttributes := _root_.temporal.api.common.v1.SearchAttributes
abbrev WorkflowExecution :=
  _root_.temporal.api.common.v1.WorkflowExecution
abbrev Duration := _root_.google.protobuf.Duration
abbrev SuggestContinueAsNewReason :=
  _root_.temporal.api.enums.v1.SuggestContinueAsNewReason
abbrev ContinueAsNewInitiator :=
  _root_.temporal.api.enums.v1.ContinueAsNewInitiator

private def protobufBEq
    (encode : α → Except ε ByteArray) (left right : α) : Bool :=
  match encode left, encode right with
  | .ok left, .ok right => left == right
  | _, _ => false

private instance : BEq Duration where
  beq := protobufBEq _root_.google.protobuf.Duration.encode

private instance : Repr Duration where
  reprPrec value _ := Std.Format.text
    s!"Duration({value.seconds}s,{value.nanos}ns)"

private instance : BEq WorkflowExecution where
  beq := protobufBEq _root_.temporal.api.common.v1.WorkflowExecution.encode

private instance : Repr WorkflowExecution where
  reprPrec value _ := Std.Format.text
    s!"WorkflowExecution({value.workflow_id},{value.run_id})"

private instance : BEq RetryPolicy where
  beq := protobufBEq _root_.temporal.api.common.v1.RetryPolicy.encode

private instance : Repr RetryPolicy where
  reprPrec _ _ := Std.Format.text "RetryPolicy(...)"

private instance : BEq Priority where
  beq := protobufBEq _root_.temporal.api.common.v1.Priority.encode

private instance : Repr Priority where
  reprPrec value _ := Std.Format.text
    s!"Priority({value.priority_key},{value.fairness_key},{value.fairness_weight})"

/-- Stable numeric rendering for the canonical open protobuf enum. -/
private instance : Repr SuggestContinueAsNewReason where
  reprPrec reason _ := Std.Format.text
    s!"SuggestContinueAsNewReason({reason.toInt32})"

private instance : Repr ContinueAsNewInitiator where
  reprPrec initiator _ := Std.Format.text
    s!"ContinueAsNewInitiator({initiator.toInt32})"

/-- The canonical SDK Core result delivered for one Local Activity. -/
abbrev LocalActivityResolution :=
  _root_.coresdk.activity_result.ActivityResolution
/-- The canonical SDK Core start resolution for one Child Workflow. -/
abbrev ResolveChildStart :=
  _root_.coresdk.workflow_activation.ResolveChildWorkflowExecutionStart
/-- The canonical SDK Core terminal resolution for one Child Workflow. -/
abbrev ResolveChild :=
  _root_.coresdk.workflow_activation.ResolveChildWorkflowExecution

/--
The first observable Child outcome. A terminal result can win this race when
an in-flight Child is cancelled before SDK Core reports a successful start.
Both branches retain the exact generated SDK Core message.
-/
inductive ChildInitialResolution where
  | start (resolution : ResolveChildStart)
  | result (resolution : ResolveChild)
/-- The canonical SDK Core start resolution for one Nexus Operation. -/
abbrev ResolveNexusStart :=
  _root_.coresdk.workflow_activation.ResolveNexusOperationStart
/-- The canonical SDK Core terminal resolution for one Nexus Operation. -/
abbrev ResolveNexus :=
  _root_.coresdk.workflow_activation.ResolveNexusOperation

/-!
## Stable identifiers and Workflow time
-/

/--
A frontend-assigned operation sequence.  It deliberately has no coercion to
`EventId`: operation sequences identify language futures, while Event IDs
identify durable records in Temporal history.
-/
structure OperationSeq where
  value : Nat
deriving BEq, DecidableEq, Repr

namespace OperationSeq

def ofNat (value : Nat) : OperationSeq :=
  { value }

end OperationSeq

/-- One SDK-owned side-effect value recorded by the following History chunk. -/
structure SideEffectMarker where
  sequence : Nat
  value : Payloads
  userMetadata : Option _root_.temporal.api.sdk.v1.UserMetadata := none

/-- One keyed mutable value change recorded by the following History chunk. -/
structure MutableSideEffectMarker where
  sequence : Nat
  id : String
  skipCount : Nat
  value : Payloads
  userMetadata : Option _root_.temporal.api.sdk.v1.UserMetadata := none

/-- One `core_patch` decision recorded by the following History chunk. -/
structure PatchMarker where
  id : String
  deprecated : Bool
deriving BEq, DecidableEq, Repr

/-- A positive Event History identifier. -/
structure EventId where
  private mk ::
  value : Int64
deriving BEq, DecidableEq, Repr

namespace EventId

@[no_expose] instance : Inhabited EventId where
  default := .mk 1

def ofInt64? (value : Int64) : Option EventId :=
  if value > 0 then some (.mk value) else none

def toInt64 (eventId : EventId) : Int64 :=
  eventId.value

instance : LT EventId where
  lt left right := left.value < right.value

instance : LE EventId where
  le left right := left.value ≤ right.value

end EventId

/--
Deterministic Workflow time in the protobuf `Timestamp` domain.  Keeping the
seconds/nanoseconds pair avoids platform-dependent host-time conversions.
-/
structure WorkflowTimestamp where
  private mk ::
  seconds : Int64
  nanos : Int32
deriving BEq, DecidableEq, Repr

namespace WorkflowTimestamp

/-- Minimum seconds accepted by `google.protobuf.Timestamp` (year 0001). -/
def minimumSeconds : Int64 := -62135596800

/-- Maximum seconds accepted by `google.protobuf.Timestamp` (year 9999). -/
def maximumSeconds : Int64 := 253402300799

@[no_expose] instance : Inhabited WorkflowTimestamp where
  default := .mk 0 0

def ofParts? (seconds : Int64) (nanos : Int32) : Option WorkflowTimestamp :=
  if seconds < minimumSeconds || seconds > maximumSeconds ||
      nanos < 0 || nanos ≥ 1_000_000_000 then
    none
  else
    some (.mk seconds nanos)

def ofProto?
    (timestamp : _root_.google.protobuf.Timestamp) :
    Option WorkflowTimestamp :=
  ofParts? timestamp.seconds timestamp.nanos

def compare (left right : WorkflowTimestamp) : Ordering :=
  if left.seconds < right.seconds then
    .lt
  else if left.seconds > right.seconds then
    .gt
  else if left.nanos < right.nanos then
    .lt
  else if left.nanos > right.nanos then
    .gt
  else
    .eq

instance : Ord WorkflowTimestamp where
  compare := WorkflowTimestamp.compare

end WorkflowTimestamp

/-!
## History- and task-originated jobs
-/

/--
Canonical start properties retained for defaults which may be inherited by
commands later in the Workflow run.
-/
structure WorkflowStartProperties where
  memo : Option Memo := none
  retryPolicy : Option RetryPolicy := none
  searchAttributes : Option SearchAttributes := none

structure WorkflowStart where
  arguments : Option Payloads := none
  headers : Option Header := none
  /-- Last successful result carried into a cron or scheduled run. -/
  lastCompletionResult : Option Payloads := none
  /-- Failure of the immediately preceding cron or scheduled run. -/
  continuedFailure : Option Failure := none
  /-- Deterministic random seed derived from the run recorded at event 1. -/
  randomnessSeed : UInt64 := 0
  originalExecutionRunId : String
  firstExecutionRunId : String
  continuedExecutionRunId : String := ""
  /-- Why the preceding run created this run, when it is a continuation. -/
  initiator : ContinueAsNewInitiator :=
    .CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED
  /-- Identity of the Client which originally started this run. -/
  identity : String := ""
  attempt : Nat
  workflowStartTime : Option WorkflowTimestamp := none
  /-- Absolute expiration shared by every run in this execution chain. -/
  workflowExecutionExpirationTime : Option WorkflowTimestamp := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  cronSchedule : String := ""
  /-- Delay before this run's first Workflow Task becomes eligible. -/
  firstWorkflowTaskBackoff : Option Duration := none
  parentWorkflowNamespace : String := ""
  parentWorkflowExecution : Option WorkflowExecution := none
  rootWorkflowExecution : Option WorkflowExecution := none
  priority : Option Priority := none
  properties : WorkflowStartProperties := {}

structure WorkflowSignal where
  name : String
  arguments : Option Payloads := none
  headers : Option Header := none
  identity : String := ""
  externalExecution : Option WorkflowExecution := none

structure WorkflowCancellation where
  reason : String := ""
  identity : String := ""
  externalExecution : Option WorkflowExecution := none

/-- Legacy queries have no request ID in the poll response. -/
inductive QueryId where
  | legacy
  | request (value : String)
deriving BEq, DecidableEq, Repr

structure WorkflowQuery where
  id : QueryId
  name : String
  arguments : Option Payloads := none
  headers : Option Header := none

/--
One Workflow Update request delivered through Temporal's protocol-message
channel.  The original canonical request is retained because acceptance or
rejection must echo the same decoded message at the protobuf boundary.
-/
structure WorkflowUpdate where
  requestMessageId : String
  protocolInstanceId : String
  sequencingEventId : EventId
  request : _root_.temporal.api.update.v1.Request
  /-- True when replay reconstructed this request from its accepted event. -/
  replayAccepted : Bool := false

inductive ActivityResolution where
  | completed (result : Option Payloads := none)
  | failed (failure : Failure)
  | timedOut (failure : Failure)
  | canceled (failure : Failure)

structure ResolveActivity where
  seq : OperationSeq
  resolution : ActivityResolution

structure ResolveLocalActivity where
  seq : OperationSeq
  resolution : LocalActivityResolution

inductive TimerResolution where
  | fired
  /-- Used for a locally observed cancellation; server cancellation events
  normally only confirm the command already reflected by the frontend. -/
  | canceled
deriving BEq, DecidableEq, Repr

structure ResolveTimer where
  seq : OperationSeq
  resolution : TimerResolution
deriving Repr

inductive ExternalResolution where
  | succeeded
  | failed (failure : Failure)
  /-- Cancellation before an external command is sent is resolved locally. -/
  | canceled (failure : Failure)

structure ResolveExternalSignal where
  seq : OperationSeq
  resolution : ExternalResolution

structure ResolveExternalCancellation where
  seq : OperationSeq
  resolution : ExternalResolution

inductive JobVariant where
  | startWorkflow (start : WorkflowStart)
  /-- A Workflow reset changes the run-scoped deterministic random stream. -/
  | updateRandomSeed (randomnessSeed : UInt64)
  | signalWorkflow (signal : WorkflowSignal)
  | cancelWorkflow (cancellation : WorkflowCancellation)
  | queryWorkflow (query : WorkflowQuery)
  | updateWorkflow (update : WorkflowUpdate)
  /-- Advance deterministic time to at least this Local Activity completion. -/
  | advanceWorkflowTime (timestamp : WorkflowTimestamp)
  | resolveActivity (resolution : ResolveActivity)
  | resolveLocalActivity (resolution : ResolveLocalActivity)
  | resolveTimer (resolution : ResolveTimer)
  | resolveChildStart (resolution : ResolveChildStart)
  | resolveChild (resolution : ResolveChild)
  | resolveExternalSignal (resolution : ResolveExternalSignal)
  | resolveExternalCancellation
      (resolution : ResolveExternalCancellation)
  | resolveNexusStart (resolution : ResolveNexusStart)
  | resolveNexus (resolution : ResolveNexus)

/--
Canonical language-facing activation phases. Patch notifications are carried
by `WorkflowActivation.patches`, while eviction is owned by the Worker cache,
so no current `JobVariant` maps to those two phases. Keeping both in the phase
vocabulary makes the complete ordering explicit at the frontend boundary.
-/
inductive JobPhase where
  | initialization
  | patch
  | randomSeed
  | signalOrUpdate
  | ordinary
  | localActivity
  | query
  | eviction
deriving BEq, DecidableEq, Repr

namespace JobPhase

/-- The stable activation phase order used by Temporal language runtimes. -/
def coreOrder : Array JobPhase := #[
  .initialization,
  .patch,
  .randomSeed,
  .signalOrUpdate,
  .ordinary,
  .localActivity,
  .query,
  .eviction
]

end JobPhase

namespace JobVariant

/-- Classify one represented job without consulting replay or mutable state. -/
def phase : JobVariant → JobPhase
  | .startWorkflow _ => .initialization
  | .updateRandomSeed _ => .randomSeed
  | .signalWorkflow _ | .updateWorkflow _ => .signalOrUpdate
  | .advanceWorkflowTime _ | .resolveLocalActivity _ => .localActivity
  | .queryWorkflow _ => .query
  | .cancelWorkflow _
  | .resolveActivity _
  | .resolveTimer _
  | .resolveChildStart _
  | .resolveChild _
  | .resolveExternalSignal _
  | .resolveExternalCancellation _
  | .resolveNexusStart _
  | .resolveNexus _ => .ordinary

end JobVariant

/--
One frontend job. `sourceEventId = none` is reserved for ancillary work such
as Queries and machine resolutions that happen locally without a History
Event.  The activation constructor verifies that all present IDs remain in
nondecreasing history order; it never reorders jobs.
-/
structure Job where
  sourceEventId : Option EventId
  variant : JobVariant

def Job.phase (job : Job) : JobPhase :=
  job.variant.phase

/--
Classify jobs into canonical phase order. `Array.filter` retains the input
order inside every phase; the empty patch and eviction groups reserve their
out-of-band positions. This helper does not validate or mutate History order.
-/
def classifyJobsByPhase
    (jobs : Array Job) : Array (JobPhase × Array Job) :=
  JobPhase.coreOrder.map fun phase =>
    (phase, jobs.filter fun job => job.phase == phase)

/--
Return a stable phase-ordered view of jobs. Activation construction continues
to retain and validate the original History-ordered array independently.
-/
def jobsInCorePhaseOrder (jobs : Array Job) : Array Job :=
  (classifyJobsByPhase jobs).foldl
    (fun ordered group => ordered ++ group.2) #[]

/-!
## Activation metadata and ordering invariant
-/

/--
Immutable SDK context for the physical Workflow activation currently driving
one continuation. Identity is validated poll metadata, while the frontier and
advisories come from canonical History. `isReplaying` is intentionally
diagnostic and must not control durable Workflow behavior because it differs
between original execution and replay.
-/
structure WorkflowContext where
  temporalNamespace : String
  workflowId : String
  runId : String
  workflowType : String
  taskQueue : String
  /-- Original run in this retry or Continue-As-New execution chain. -/
  originalExecutionRunId : String := ""
  /-- First run in this execution chain. -/
  firstExecutionRunId : String := ""
  /-- Immediately preceding run when this run followed Continue-As-New. -/
  continuedExecutionRunId : String := ""
  initiator : ContinueAsNewInitiator :=
    .CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED
  identity : String := ""
  /-- One-based Workflow execution attempt recorded by event 1. -/
  attempt : Nat := 1
  workflowStartTime : Option WorkflowTimestamp := none
  workflowExecutionExpirationTime : Option WorkflowTimestamp := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  cronSchedule : String := ""
  firstWorkflowTaskBackoff : Option Duration := none
  parentWorkflowNamespace : String := ""
  parentWorkflowExecution : Option WorkflowExecution := none
  rootWorkflowExecution : Option WorkflowExecution := none
  retryPolicy : Option RetryPolicy := none
  priority : Option Priority := none
  currentBuildId : String := ""
  isReplaying : Bool
  /-- Event ID of the most recently processed History event. -/
  historyLength : Nat
  /-- Server-recorded History size at the latest Workflow Task start. -/
  historySizeBytes : UInt64
  continueAsNewSuggested : Bool
  /-- Canonical enum values, including generated unknown-value variants. -/
  suggestContinueAsNewReasons : Array SuggestContinueAsNewReason
  targetWorkerDeploymentVersionChanged : Bool
deriving BEq, Repr

structure Metadata where
  temporalNamespace : String
  workflowId : String
  runId : String
  workflowType : String
  /-- Normal Workflow Task Queue which owns this execution. -/
  workflowTaskQueue : String := ""
  workflowTaskStartedEventId : Option EventId
  timestamp : WorkflowTimestamp
  replaying : Bool
  workflowTaskAttempt : Nat := 1
  originalExecutionRunId : String := ""
  firstExecutionRunId : String := ""
  continuedExecutionRunId : String := ""
  initiator : ContinueAsNewInitiator :=
    .CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED
  identity : String := ""
  workflowAttempt : Nat := 1
  workflowStartTime : Option WorkflowTimestamp := none
  workflowExecutionExpirationTime : Option WorkflowTimestamp := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  cronSchedule : String := ""
  firstWorkflowTaskBackoff : Option Duration := none
  parentWorkflowNamespace : String := ""
  parentWorkflowExecution : Option WorkflowExecution := none
  rootWorkflowExecution : Option WorkflowExecution := none
  retryPolicy : Option RetryPolicy := none
  priority : Option Priority := none
  /-- Build ID of the Worker responsible for this logical Workflow Task. -/
  currentBuildId : String := ""
  historyLength : Nat := 0
  historySizeBytes : UInt64 := 0
  continueAsNewSuggested : Bool := false
  suggestContinueAsNewReasons : Array SuggestContinueAsNewReason := #[]
  targetWorkerDeploymentVersionChanged : Bool := false
deriving Repr

def Metadata.workflowContext (metadata : Metadata) : WorkflowContext := {
  temporalNamespace := metadata.temporalNamespace
  workflowId := metadata.workflowId
  runId := metadata.runId
  workflowType := metadata.workflowType
  taskQueue := metadata.workflowTaskQueue
  originalExecutionRunId := metadata.originalExecutionRunId
  firstExecutionRunId := metadata.firstExecutionRunId
  continuedExecutionRunId := metadata.continuedExecutionRunId
  initiator := metadata.initiator
  identity := metadata.identity
  attempt := metadata.workflowAttempt
  workflowStartTime := metadata.workflowStartTime
  workflowExecutionExpirationTime := metadata.workflowExecutionExpirationTime
  workflowExecutionTimeout := metadata.workflowExecutionTimeout
  workflowRunTimeout := metadata.workflowRunTimeout
  workflowTaskTimeout := metadata.workflowTaskTimeout
  cronSchedule := metadata.cronSchedule
  firstWorkflowTaskBackoff := metadata.firstWorkflowTaskBackoff
  parentWorkflowNamespace := metadata.parentWorkflowNamespace
  parentWorkflowExecution := metadata.parentWorkflowExecution
  rootWorkflowExecution := metadata.rootWorkflowExecution
  retryPolicy := metadata.retryPolicy
  priority := metadata.priority
  currentBuildId := metadata.currentBuildId
  isReplaying := metadata.replaying
  historyLength := metadata.historyLength
  historySizeBytes := metadata.historySizeBytes
  continueAsNewSuggested := metadata.continueAsNewSuggested
  suggestContinueAsNewReasons := metadata.suggestContinueAsNewReasons
  targetWorkerDeploymentVersionChanged :=
    metadata.targetWorkerDeploymentVersionChanged
}

/-- Attach immutable event-1 run-chain information to physical task metadata. -/
def Metadata.withWorkflowStart
    (metadata : Metadata) (start : Option WorkflowStart) : Metadata :=
  match start with
  | none => metadata
  | some start => {
      metadata with
      originalExecutionRunId := start.originalExecutionRunId
      firstExecutionRunId := start.firstExecutionRunId
      continuedExecutionRunId := start.continuedExecutionRunId
      initiator := start.initiator
      identity := start.identity
      workflowAttempt := start.attempt
      workflowStartTime := start.workflowStartTime
      workflowExecutionExpirationTime := start.workflowExecutionExpirationTime
      workflowExecutionTimeout := start.workflowExecutionTimeout
      workflowRunTimeout := start.workflowRunTimeout
      workflowTaskTimeout := start.workflowTaskTimeout
      cronSchedule := start.cronSchedule
      firstWorkflowTaskBackoff := start.firstWorkflowTaskBackoff
      parentWorkflowNamespace := start.parentWorkflowNamespace
      parentWorkflowExecution := start.parentWorkflowExecution
      rootWorkflowExecution := start.rootWorkflowExecution
      retryPolicy := start.properties.retryPolicy
      priority := start.priority
    }

private def orderedFrom : Option EventId → List Job → Bool
  | _, [] => true
  | previous, job :: rest =>
      match job.sourceEventId with
      | none => orderedFrom previous rest
      | some current =>
          match previous with
          | some prior =>
              decide (prior.value ≤ current.value) &&
                orderedFrom (some current) rest
          | none => orderedFrom (some current) rest

def jobsInEventOrder (jobs : Array Job) : Bool :=
  orderedFrom none jobs.toList

structure WorkflowActivation where
  private mk ::
  metadata : Metadata
  jobs : Array Job
  sideEffects : Array SideEffectMarker
  patches : Array PatchMarker := #[]
  mutableSideEffects : Array MutableSideEffectMarker := #[]

namespace WorkflowActivation

/--
Build an activation without sorting its jobs. `none` means the producer
attempted to cross a durable History ordering boundary.
-/
def create?
    (metadata : Metadata) (jobs : Array Job)
    (sideEffects : Array SideEffectMarker := #[])
    (patches : Array PatchMarker := #[])
    (mutableSideEffects : Array MutableSideEffectMarker := #[]) :
    Option WorkflowActivation :=
  if jobsInEventOrder jobs then
    some (.mk metadata jobs sideEffects patches mutableSideEffects)
  else
    none

def appendJobs?
    (activation : WorkflowActivation) (jobs : Array Job) :
    Option WorkflowActivation :=
  create? activation.metadata (activation.jobs ++ jobs)
    activation.sideEffects activation.patches activation.mutableSideEffects

/--
Refresh only physical-task metadata while retaining the exact logical
activation jobs and replay ledgers across a Local Activity continuation.
-/
def withMetadata
    (activation : WorkflowActivation) (metadata : Metadata) :
    WorkflowActivation :=
  .mk metadata activation.jobs activation.sideEffects activation.patches
    activation.mutableSideEffects

end WorkflowActivation

/-!
## Frontend completion shell
-/

inductive QueryOutcome where
  | answered (result : Payloads := {})
  | failed (failure : Failure)

structure QueryResult where
  id : QueryId
  outcome : QueryOutcome

/-- One deterministic language response in the Workflow Update lifecycle. -/
inductive UpdateResponse where
  | accept
  | reject (failure : Failure)
  | completeSuccess (result : Payloads := {})
  | completeFailure (failure : Failure)

/--
An Update response retains the exact delivered request so protocol correlation
does not depend on mutable Worker state or map iteration order.
-/
structure UpdateResult where
  update : WorkflowUpdate
  response : UpdateResponse

/--
A successful deterministic frontend turn. `Command` is intentionally a type
parameter: the future high-level Workflow command module can instantiate this
shell without being imported by the activation boundary.
-/
structure SuccessfulCompletion (Command : Type) where
  commands : Array Command := #[]
  queryResults : Array QueryResult := #[]
  updateResults : Array UpdateResult := #[]

namespace SuccessfulCompletion

def mapCommands
    (completion : SuccessfulCompletion Command)
    (map : Command → MappedCommand) : SuccessfulCompletion MappedCommand := {
  commands := completion.commands.map map
  queryResults := completion.queryResults
  updateResults := completion.updateResults
}

end SuccessfulCompletion

/--
An activation failure fails the Workflow Task.  An intentional Workflow
application failure is instead represented by the future `failWorkflow`
command in a successful completion.
-/
inductive Completion (Command : Type) where
  | successful (completion : SuccessfulCompletion Command)
  | failed (failure : Failure)

namespace Completion

def mapCommands
    (completion : Completion Command)
    (map : Command → MappedCommand) : Completion MappedCommand :=
  match completion with
  | .successful result => .successful (result.mapCommands map)
  | .failed failure => .failed failure

end Completion

end Temporal.Workflow.Activation
