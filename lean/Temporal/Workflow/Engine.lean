module

public import Temporal.Workflow.ActivationBuilder
public import Temporal.Workflow.Command
public import Temporal.Workflow.Machine.Store
public import Temporal.Workflow.MutableSideEffect
public import Temporal.Workflow.Patch
public import Temporal.Workflow.QueryBoundary
public import Temporal.Workflow.Replay
public import Temporal.Workflow.SdkMetadata
public import Temporal.Workflow.SemanticHistory
public import Temporal.Workflow.SideEffect
public import Temporal.Workflow.TaskChunk
public import Temporal.Workflow.UpdateBoundary
public import Temporal.Logging

public section

/-!
# Pure Workflow engine

This module turns validated Workflow Task polls into deterministic
completions. A full-history call reconstructs frontend and operation-machine
state from the beginning of History. A retained session can then advance that
same state across strictly validated incremental History without replaying the
cached activation. Task tokens, Worker identity, RPCs, cache ownership, and
sticky queue routing remain outside this pure boundary.

The frontend receives each logical activation and the current machine store.
All Temporal operations must pass through that store; the frontend returns no
raw Commands.  It must also synchronously consume locally generated machine
jobs before returning.  The engine verifies that quiescence, finalizes the
store's command plan exactly once, matches replay Commands on the following
logical chunk, and returns only Commands from the open current task.
-/

namespace Temporal.Workflow.Engine

open Temporal.Workflow

abbrev WorkflowTask := History.WorkflowTask
abbrev MachineStore := Machine.Store.Store
abbrev WireCommand := Command.WireCommand
abbrev WireQueryResult := QueryBoundary.WireQueryResult
abbrev WireQueryResultMap := QueryBoundary.WireQueryResultMap
abbrev WireHistory := History.WireHistory
abbrev WireWorkflowType := _root_.temporal.api.common.v1.WorkflowType

/-- The deterministic result of one frontend activation. -/
structure FrontendTurn (State : Type) where
  state : State
  store : MachineStore
  /-- Non-durable observations produced while interpreting this activation. -/
  logs : Array Temporal.Logging.Event := #[]
  queryResults : Array Activation.QueryResult := #[]
  updateResults : Array Activation.UpdateResult := #[]
  /-- Request an immediate follow-up task for current execution only. -/
  forceCreateNewWorkflowTask : Bool := false

/--
A state-threaded deterministic language boundary.  `FrontendError` remains a
type parameter so a language implementation can preserve its own structured
failure taxonomy.
-/
structure Frontend (State FrontendError : Type) where
  initial : State
  activate :
    State → MachineStore → Activation.WorkflowActivation →
      Except FrontendError (FrontendTurn State)
  /--
  Resume only Local Activity time/result jobs inside the same logical
  activation. Language frontends which can create Local Activities must
  provide this seam; it neither opens a new activation nor wakes explicit
  quiescence.
  -/
  resumeLocal : Option
    (State → MachineStore → Activation.WorkflowActivation →
      Array Activation.Job → Except FrontendError (FrontendTurn State)) := none

/-- Wire-ready data for `RespondWorkflowTaskCompleted`. -/
structure ValidatedCompletion where
  /-- Effective typed intents, retained for diagnostics and conformance tests. -/
  intents : Array Command.Intent
  commands : Array WireCommand
  messages : Array Command.ProtocolMessage
  queryResults : WireQueryResultMap
  /-- Legacy queries require their separate response RPC. -/
  legacyQueryResult : Option WireQueryResult
  forceCreateNewWorkflowTask : Bool
  /-- Core flags first used by the current Workflow Task. -/
  coreUsedFlags : Array UInt32 := #[]
  /-- SDK metadata observed before this completion in the current run. -/
  sdkMetadata : SdkMetadata.Ledger := SdkMetadata.Ledger.empty
  /-- Non-durable records kept outside the Workflow completion protobuf. -/
  logs : Array Temporal.Logging.Event := #[]

/-- Pure replay result.  A non-sticky Worker normally discards the final state. -/
structure Result (State : Type) where
  finalState : State
  finalStore : MachineStore
  completion : ValidatedCompletion
  activationCount : Nat
  matchedCommands : Array Replay.Match

/--
Canonical data needed to replay one closed History offline. Exact current-run
identity does not live in the History message. The supplied canonical Workflow
type is checked against the Workflow start event before code executes.
-/
structure ClosedHistory where
  execution : Activation.WorkflowExecution
  workflowType : WireWorkflowType
  history : WireHistory

/--
Production-engine result for a closed History; no outgoing completion exists.
-/
structure ClosedResult (State : Type) where
  finalState : State
  finalStore : MachineStore
  activationCount : Nat
  matchedCommands : Array Replay.Match
  terminalEventId : Int64

inductive Error (FrontendError : Type) where
  | incompleteHistory (continuationBytes : Nat)
  | semanticHistory (error : SemanticHistory.Error)
  | history (error : History.Error)
  | replayWorkflowTypeMismatch (expected actual : String)
  | retainedLegacyQuery
  | sessionNamespaceMismatch (expected actual : String)
  | sessionWorkflowIdMismatch (expected actual : String)
  | sessionRunIdMismatch (expected actual : String)
  | sessionWorkflowTypeMismatch (expected actual : String)
  | missingSessionContinuation
  | missingRetainedLegacyQuery
  | taskChunk (error : TaskChunk.Error)
  | missingCurrentChunk
  | terminalChunk (chunkIndex : Nat) (eventId : Int64)
  | replayClassificationMismatch
      (chunkIndex : Nat) (expected actual : Bool)
  | invalidLogicalFrontier
      (chunkIndex : Nat) (startedEventId previousStartedEventId
        currentStartedEventId : Int64)
  | missingWorkflowTaskCompletion
      (chunkFirstEventId previousStartedEventId : Int64)
  | commandReplay (error : Replay.Error)
  | sdkMetadata (error : SdkMetadata.Error)
  | sideEffectLedger (error : SideEffect.Error)
  | mutableSideEffectLedger (error : MutableSideEffect.Error)
  | patchLedger (error : Patch.Error)
  | missingReplayLookahead (startedEventId : Int64)
  | localActivityLedger (error : Workflow.LocalActivity.Error)
  | machineHistory (error : Machine.Store.Error)
  | activationBuilder (error : ActivationBuilder.Error)
  | frontendFailure (startedEventId : Int64) (error : FrontendError)
  | missingLocalActivityResumer (startedEventId : Int64)
  | localActivityResumeQueryResults (startedEventId : Int64) (count : Nat)
  | localActivitiesRequireDriving (count : Nat)
  | replayQueryResults (startedEventId : Int64) (count : Nat)
  | undrainedFrontendJobs (startedEventId : Int64) (count : Nat)
  | machineFinalization (error : Machine.Store.Error)
  | jobsAfterFinalization (startedEventId : Int64) (count : Nat)
  | querySnapshotMutation
      (intentCount : Nat) (forceCreateNewWorkflowTask : Bool)
  | queryDelivery (error : QueryBoundary.Error)
  | queryCompletion (error : QueryBoundary.Error)
  | updateDelivery (error : UpdateBoundary.Error)
  | updateCompletion (error : UpdateBoundary.Error)
  | commandEncoding (error : Command.Error)
  | duplicateWorkflowStartLedger
  | missingWorkflowStartLedger
deriving Repr

private instance : Inhabited (Error FrontendError) :=
  ⟨.missingCurrentChunk⟩

private structure Cursor (State : Type) where
  state : State
  store : MachineStore
  pendingCommands : Option (Array Command.Intent) := none
  matchedCommands : Array Replay.Match := #[]
  activationCount : Nat := 0
  currentQueryResults : Option (Array Activation.QueryResult) := none
  currentMessages : Option (Array Command.ProtocolMessage) := none
  /-- Observations accumulated only for the current engine invocation. -/
  currentLogs : Array Temporal.Logging.Event := #[]
  forceCreateNewWorkflowTask : Bool := false
  nextRecordedSideEffectSequence : Nat := 1
  sdkMetadata : SdkMetadata.Ledger := SdkMetadata.Ledger.empty
  patchUpsertsEnabled : Bool := false
  patchIds : Array String := #[]
  updateLedger : Replay.UpdateLedger := {}
  updateState : UpdateBoundary.State := UpdateBoundary.State.empty
  currentPatchBaseIds : Option (Array String) := none
  currentIntroducesPatchUpsertFlag : Bool := false
  idAndTypeChecksEnabled : Bool := false
  currentIntroducesIdAndTypeChecksFlag : Bool := false
  pendingReplayLocalActivityMarkerEventIds : Array Int64 := #[]
  /-- Logical activation retained across physical Local Activity heartbeat tasks. -/
  localActivityContinuation : Option Activation.WorkflowActivation := none
  /-- Immutable event-1 identity, retry information, and Core defaults. -/
  workflowStart : Option Activation.WorkflowStart := none
  /-- Initial Search Attributes plus every deterministic language upsert. -/
  currentSearchAttributes :
    Std.HashMap String _root_.temporal.api.common.v1.Payload := {}
  /-- Initial Memo plus every deterministic language upsert or deletion. -/
  currentMemo :
    Std.HashMap String _root_.temporal.api.common.v1.Payload := {}
  /-- Build ID visible at the latest accepted logical activation. -/
  currentBuildId : String := ""

/--
Opaque deterministic state retained after an open Workflow Task. A session is
bound to one exact frontend, namespace, execution, Workflow type, and validated
History continuation; callers cannot construct or mutate one independently.
-/
structure Session (State FrontendError : Type) where
  private mk ::
  private temporalNamespace : String
  private execution : Activation.WorkflowExecution
  private workflowType : WireWorkflowType
  private continuation : History.Continuation
  private cursor : Cursor State
  /-- Last validated Workflow Task boundary, retained for deterministic Query time. -/
  private queryBoundary : TaskChunk.Chunk
  /-- The exact deterministic language boundary that created `cursor`. -/
  private frontend : Frontend State FrontendError
  /-- Configured live Worker build ID used by later incremental activations. -/
  private liveBuildId : String := ""

/--
A current-task result paired with candidate state for its next incremental
poll. A Worker may publish this session only after the current completion RPC
succeeds; failed settlement must leave the prior cache entry unchanged.
-/
structure SessionResult (State FrontendError : Type) extends Result State where
  session : Session State FrontendError

private inductive DriveStep (Output FrontendError : Type) where
  | complete (output : Output)
  | suspended
      (work : Array Workflow.LocalActivity.Work)
      (workflowTime : Activation.WorkflowTimestamp)
      (heartbeatCheckpoint : Option Output)
      (continueWith : Array Workflow.LocalActivity.Completion →
        Except (Error FrontendError) (DriveStep Output FrontendError))

/--
An opaque Local Activity suspension. Its newly transferred work, deterministic
Workflow-time base, and immutable heartbeat candidate are observable;
`resumeLocalActivities` consumes a unique completion subset on the current
Workflow Task path.
-/
structure Suspension (Output FrontendError : Type) where
  private mk ::
  work : Array Workflow.LocalActivity.Work
  workflowTime : Activation.WorkflowTimestamp
  /--
  Immutable candidate for a forced Workflow Task completion. For retained
  execution this is a publishable `SessionResult`; it may be installed only
  after the heartbeat completion RPC succeeds.
  -/
  heartbeatCheckpoint : Option Output
  private continueWith : Array Workflow.LocalActivity.Completion →
    Except (Error FrontendError) (DriveStep Output FrontendError)

/--
Pure execution either completed or suspended on worker-owned Local Activity
work. The continuation retains the exact immutable replay/session candidate
until every item settles.
-/
structure Drive (Output FrontendError : Type) where
  private mk ::
  private step : DriveStep Output FrontendError

/-- Public, read-only projection of an Engine drive. -/
inductive Drive.View (Output FrontendError : Type) where
  | complete (output : Output)
  | suspended (suspension : Suspension Output FrontendError)

namespace Drive

private def complete (output : Output) : Drive Output FrontendError :=
  ⟨DriveStep.complete output⟩

private def suspend
    (work : Array Workflow.LocalActivity.Work)
    (workflowTime : Activation.WorkflowTimestamp)
    (heartbeatCheckpoint : Option Output)
    (continueWith : Array Workflow.LocalActivity.Completion →
      Except (Error FrontendError) (Drive Output FrontendError)) :
    Drive Output FrontendError :=
  ⟨DriveStep.suspended work workflowTime heartbeatCheckpoint fun completions => do
    pure (← continueWith completions).step⟩

private partial def bindStep
    (step : DriveStep α FrontendError)
    (next : α → Except (Error FrontendError) (Drive β FrontendError)) :
    Except (Error FrontendError) (DriveStep β FrontendError) :=
  match step with
  | .complete output => do
      pure (← next output).step
  | .suspended work workflowTime heartbeatCheckpoint continueWith => do
      let heartbeatCheckpoint ← heartbeatCheckpoint.mapM fun output => do
        match (← next output).step with
        | .complete mapped => pure mapped
        | .suspended work _ _ _ =>
            throw (.localActivitiesRequireDriving work.size)
      pure (.suspended work workflowTime heartbeatCheckpoint fun completions => do
        bindStep (← continueWith completions) next)

private def bind
    (drive : Drive α FrontendError)
    (next : α → Except (Error FrontendError) (Drive β FrontendError)) :
    Except (Error FrontendError) (Drive β FrontendError) := do
  pure ⟨← bindStep drive.step next⟩

/-- Inspect whether execution completed or requires Local Activity work. -/
def view (drive : Drive Output FrontendError) : View Output FrontendError :=
  match drive.step with
  | .complete output => .complete output
  | .suspended work workflowTime heartbeatCheckpoint continueWith =>
      .suspended ⟨work, workflowTime, heartbeatCheckpoint, continueWith⟩

end Drive

/-- Resume one Engine-owned suspension with a unique completion subset. -/
def resumeLocalActivities
    (suspension : Suspension Output FrontendError)
    (completions : Array Workflow.LocalActivity.Completion) :
    Except (Error FrontendError) (Drive Output FrontendError) := do
  let step ← suspension.continueWith completions
  pure ⟨step⟩

private def requireCompletedDrive
    (drive : Drive Output FrontendError) :
    Except (Error FrontendError) Output :=
  match drive.view with
  | .complete output => pure output
  | .suspended suspension =>
      throw (.localActivitiesRequireDriving suspension.work.size)

private structure TaskIdentity where
  execution : Activation.WorkflowExecution
  workflowType : WireWorkflowType

private def taskIdentity
    (temporalNamespace : String) (task : WorkflowTask) :
    Except (Error FrontendError) TaskIdentity := do
  if temporalNamespace.isEmpty then
    throw (.activationBuilder (.missingIdentity .temporalNamespace))
  let some execution := task.workflow_execution
    | throw (.activationBuilder (.missingIdentity .workflowId))
  if execution.workflow_id.isEmpty then
    throw (.activationBuilder (.missingIdentity .workflowId))
  if execution.run_id.isEmpty then
    throw (.activationBuilder (.missingIdentity .runId))
  let some workflowType := task.workflow_type
    | throw (.activationBuilder (.missingIdentity .workflowType))
  if workflowType.name.isEmpty then
    throw (.activationBuilder (.missingIdentity .workflowType))
  pure { execution, workflowType }

private def validateSessionIdentity
    (temporalNamespace : String)
    (task : WorkflowTask) (session : Session State FrontendError) :
    Except (Error FrontendError) Unit := do
  let identity ← taskIdentity temporalNamespace task
  unless temporalNamespace == session.temporalNamespace do
    throw (.sessionNamespaceMismatch session.temporalNamespace
      temporalNamespace)
  unless identity.execution.workflow_id == session.execution.workflow_id do
    throw (.sessionWorkflowIdMismatch session.execution.workflow_id
      identity.execution.workflow_id)
  unless identity.execution.run_id == session.execution.run_id do
    throw (.sessionRunIdMismatch session.execution.run_id
      identity.execution.run_id)
  unless identity.workflowType.name == session.workflowType.name do
    throw (.sessionWorkflowTypeMismatch session.workflowType.name
      identity.workflowType.name)

/-- Clear task-local output and metrics without discarding durable state. -/
private def Cursor.beginIncremental (cursor : Cursor State) : Cursor State := {
  cursor with
  matchedCommands := #[]
  activationCount := 0
  currentQueryResults := none
  currentMessages := none
  currentLogs := #[]
  forceCreateNewWorkflowTask := false
  currentPatchBaseIds := none
  currentIntroducesPatchUpsertFlag := false
  currentIntroducesIdAndTypeChecksFlag := false
}

private def firstEventId (chunk : TaskChunk.Chunk) : Int64 :=
  chunk.events[0]?.map (·.event_id) |>.getD 0

private def startedEventId (chunk : TaskChunk.Chunk) : Int64 :=
  match chunk.ending with
  | .workflowTask eventId => eventId
  | .workflowExecution _ => 0

private def firstWorkflowTaskCompletedId?
    (chunk : TaskChunk.Chunk) : Option Int64 :=
  chunk.events.findSome? fun event =>
    if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
      some event.event_id
    else
      none

private def firstWorkflowTaskCompletedIdIn?
    (events : Array History.Event) : Option Int64 :=
  events.findSome? fun event =>
    if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
      some event.event_id
    else
      none

private def validateSdkMetadata
    (events : Array History.Event) : Except (Error FrontendError) Unit :=
  match SdkMetadata.validateEvents events with
  | .ok () => pure ()
  | .error error => throw (.sdkMetadata error)

/-- Validate logical replay/current ownership before invoking Workflow code. -/
private def validateChunks
    (timeline : History.Timeline) (chunks : Array TaskChunk.Chunk) :
    Except (Error FrontendError) Unit := do
  if chunks.isEmpty then
    throw .missingCurrentChunk
  for index in [0:chunks.size] do
    let chunk := chunks[index]!
    let expectedReplay := index + 1 < chunks.size
    unless chunk.replayActivation == expectedReplay do
      throw (.replayClassificationMismatch index expectedReplay
        chunk.replayActivation)
    match chunk.ending with
    | .workflowExecution eventId => throw (.terminalChunk index eventId)
    | .workflowTask startedEventId =>
        if expectedReplay then
          unless startedEventId <= timeline.previousStartedEventId do
            throw (.invalidLogicalFrontier index startedEventId
              timeline.previousStartedEventId timeline.currentStartedEventId)
        else
          unless startedEventId == timeline.currentStartedEventId do
            throw (.invalidLogicalFrontier index startedEventId
              timeline.previousStartedEventId timeline.currentStartedEventId)

private def matchPending
    (cursor : Cursor State) (chunk : TaskChunk.Chunk) :
    Except (Error FrontendError) (Cursor State) := do
  let patchUpsertsAlreadyEnabled := cursor.patchUpsertsEnabled
  let idAndTypeChecksAlreadyEnabled := cursor.idAndTypeChecksEnabled
  let sdkMetadata ← match cursor.sdkMetadata.observeEvents chunk.events with
    | .ok ledger => pure ledger
    | .error error => throw (.sdkMetadata error)
  let patchUpsertsEnabled := cursor.patchUpsertsEnabled ||
    sdkMetadata.hasCoreFlag SdkMetadata.corePatchUpsert
  let idAndTypeChecksEnabled :=
    cursor.idAndTypeChecksEnabled ||
      sdkMetadata.hasCoreFlag SdkMetadata.coreIdAndTypeChecks
  let cursor := {
    cursor with
    sdkMetadata
    patchUpsertsEnabled
    idAndTypeChecksEnabled
  }
  let some commands := cursor.pendingCommands
    | pure cursor
  let some completedEventId := firstWorkflowTaskCompletedId? chunk
    | throw (.missingWorkflowTaskCompletion
        (firstEventId chunk) (startedEventId chunk))
  let matched ← match Replay.matchRecordedCommandsWithLedger
      cursor.updateLedger commands completedEventId chunk.events
      patchUpsertsAlreadyEnabled cursor.pendingReplayLocalActivityMarkerEventIds
        idAndTypeChecksAlreadyEnabled with
    | .ok matched => pure matched
    | .error (.sdkMetadata error) => throw (.sdkMetadata error)
    | .error error => throw (.commandReplay error)
  pure {
    cursor with
    pendingCommands := none
    pendingReplayLocalActivityMarkerEventIds := #[]
    matchedCommands := cursor.matchedCommands ++ matched.matched
    updateLedger := matched.updateLedger
  }

private def matchPendingTail
    (cursor : Cursor State) (events : Array History.Event) :
    Except (Error FrontendError) (Cursor State) := do
  let patchUpsertsAlreadyEnabled := cursor.patchUpsertsEnabled
  let idAndTypeChecksAlreadyEnabled := cursor.idAndTypeChecksEnabled
  let sdkMetadata ← match cursor.sdkMetadata.observeEvents events with
    | .ok ledger => pure ledger
    | .error error => throw (.sdkMetadata error)
  let patchUpsertsEnabled := cursor.patchUpsertsEnabled ||
    sdkMetadata.hasCoreFlag SdkMetadata.corePatchUpsert
  let idAndTypeChecksEnabled :=
    cursor.idAndTypeChecksEnabled ||
      sdkMetadata.hasCoreFlag SdkMetadata.coreIdAndTypeChecks
  let cursor := {
    cursor with
    sdkMetadata
    patchUpsertsEnabled
    idAndTypeChecksEnabled
  }
  let some commands := cursor.pendingCommands
    | pure cursor
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) 0)
  let matched ← match Replay.matchRecordedCommandsWithLedger
      cursor.updateLedger commands completedEventId events
      patchUpsertsAlreadyEnabled cursor.pendingReplayLocalActivityMarkerEventIds
        idAndTypeChecksAlreadyEnabled with
    | .ok matched => pure matched
    | .error (.sdkMetadata error) => throw (.sdkMetadata error)
    | .error error => throw (.commandReplay error)
  pure {
    cursor with
    pendingCommands := none
    pendingReplayLocalActivityMarkerEventIds := #[]
    matchedCommands := cursor.matchedCommands ++ matched.matched
    updateLedger := matched.updateLedger
  }

private def insertUpdateJob
    (updateJob : Activation.Job) : List Activation.Job → List Activation.Job
  | [] => [updateJob]
  | job :: rest =>
      match updateJob.sourceEventId, job.sourceEventId with
      | some updateEventId, some eventId =>
          if updateEventId.toInt64 < eventId.toInt64 then
            updateJob :: job :: rest
          else
            job :: insertUpdateJob updateJob rest
      | _, _ => job :: insertUpdateJob updateJob rest

/-- Insert protocol jobs after their sequencing event without reordering jobs. -/
private def mergeUpdateJobs
    (jobs updates : Array Activation.Job) : Array Activation.Job :=
  updates.foldl
    (fun jobs update => (insertUpdateJob update jobs.toList).toArray) jobs

private def observeWorkflowStartLedger
    (cursor : Cursor State) (jobs : Array Activation.Job) :
    Except (Error FrontendError) (Cursor State) := do
  let starts := jobs.foldl (fun starts job => match job.variant with
    | .startWorkflow start => starts.push start
    | _ => starts) #[]
  if starts.size > 1 then
    throw .duplicateWorkflowStartLedger
  let some start := starts[0]? | return cursor
  if cursor.workflowStart.isSome then
    throw .duplicateWorkflowStartLedger
  pure {
    cursor with
    workflowStart := some start
    currentSearchAttributes :=
      start.properties.searchAttributes.map (·.indexed_fields) |>.getD {}
    currentMemo := start.properties.memo.map (·.fields) |>.getD {}
  }

private def isPatchMarkerIntent (intent : Command.Intent) : Bool :=
  match intent.withoutUserMetadata with
  | .setPatchMarker _ => true
  | _ => false

private def isSearchAttributesIntent (intent : Command.Intent) : Bool :=
  match intent.withoutUserMetadata with
  | .upsertSearchAttributes _ => true
  | _ => false

private def usesIdAndTypeChecks (intent : Command.Intent) : Bool :=
  match intent.withoutUserMetadata with
  | .scheduleActivity _ | .startChildWorkflow _ => true
  | _ => false

private def liveSideEffectCount (commands : Array Command.Intent) : Nat :=
  commands.foldl (fun count command => match command.withoutUserMetadata with
    | .recordMarker attributes =>
        if attributes.marker_name == SideEffect.markerName then count + 1
        else count
    | _ => count) 0

private def sanitizeReservedPatchUpsert : Command.Intent → Command.Intent
  | .withUserMetadata metadata intent =>
      .withUserMetadata metadata (sanitizeReservedPatchUpsert intent)
  | .upsertSearchAttributes attributes =>
      .upsertSearchAttributes (Patch.sanitizeVersionSearchAttribute attributes)
  | intent => intent

private def mergeSearchAttributeFields
    (current update :
      Std.HashMap String _root_.temporal.api.common.v1.Payload) :
    Std.HashMap String _root_.temporal.api.common.v1.Payload :=
  update.toList.foldl (fun fields (key, value) => fields.insert key value)
    current

/-- Update Core's language Search Attribute view before command machines apply
wire-only sanitation such as the reserved patch visibility key. -/
private def observeSearchAttributeCommands
    (current : Std.HashMap String _root_.temporal.api.common.v1.Payload)
    (commands : Array Command.Intent) :
    Std.HashMap String _root_.temporal.api.common.v1.Payload :=
  commands.foldl (fun current command => match command.withoutUserMetadata with
    | .upsertSearchAttributes attributes =>
        match attributes.search_attributes with
        | none => current
        | some update => mergeSearchAttributeFields current update.indexed_fields
    | _ => current) current

private def mergeMemoFields
    (current update :
      Std.HashMap String _root_.temporal.api.common.v1.Payload) :
    Std.HashMap String _root_.temporal.api.common.v1.Payload :=
  update.toList.foldl (fun fields (key, value) =>
    if value.metadata.isEmpty && value.data.isEmpty then fields.erase key
    else fields.insert key value) current

private def observeMemoCommands
    (current : Std.HashMap String _root_.temporal.api.common.v1.Payload)
    (commands : Array Command.Intent) :
    Std.HashMap String _root_.temporal.api.common.v1.Payload :=
  commands.foldl (fun current command => match command.withoutUserMetadata with
    | .modifyWorkflowProperties attributes =>
        match attributes.upserted_memo with
        | none => current
        | some update => mergeMemoFields current update.fields
    | _ => current) current

private structure ContinueAsNewMaterialization where
  commands : Array Command.Intent := #[]
  currentSearchAttributes :
    Std.HashMap String _root_.temporal.api.common.v1.Payload
  currentMemo :
    Std.HashMap String _root_.temporal.api.common.v1.Payload

private def materializeContinueAsNewDefaults
    (properties : Option Activation.WorkflowStartProperties)
    (currentSearchAttributes :
      Std.HashMap String _root_.temporal.api.common.v1.Payload)
    (currentMemo :
      Std.HashMap String _root_.temporal.api.common.v1.Payload)
    (currentTaskQueue : String)
    (commands : Array Command.Intent) :
    Except (Error FrontendError) ContinueAsNewMaterialization :=
  commands.foldlM (fun state command => match command with
    | .upsertSearchAttributes _ =>
        pure {
          state with
          commands := state.commands.push command
        }
    | .continueAsNewRequest request => do
        let some properties := properties
          | throw .missingWorkflowStartLedger
        let memo := if request.memo.isEmpty then
          state.currentMemo
        else
          request.memo
        let retryPolicy := request.retry_policy.orElse fun _ =>
          properties.retryPolicy
        let searchAttributes := request.search_attributes.orElse fun _ =>
          if state.currentSearchAttributes.isEmpty then none else some {
            indexed_fields := state.currentSearchAttributes
          }
        let request := {
          request with
          memo
          retry_policy := retryPolicy
          search_attributes := searchAttributes
        }
        pure {
          state with
          commands := state.commands.push
            (.continueAsNew
              (Command.ContinueAsNewRequest.toAttributes request
                currentTaskQueue))
        }
    | _ => pure { state with commands := state.commands.push command }) {
      currentSearchAttributes
      currentMemo
    }

private def recordPatchIds
    (ids : Array String) (commands : Array Command.Intent) : Array String :=
  commands.foldl (fun ids command => match command.withoutUserMetadata with
    | .setPatchMarker attributes =>
        if ids.contains attributes.id then ids else ids.push attributes.id
    | _ => ids) ids

private structure PatchDedupCursor where
  commands : Array Command.Intent := #[]
  patchIds : Array String

private def deduplicatePatchMarkers
    (existingPatchIds : Array String)
    (commands : Array Command.Intent) : Array Command.Intent :=
  let deduplicated := commands.foldl
    (fun (cursor : PatchDedupCursor) command => match command.withoutUserMetadata with
      | .setPatchMarker attributes =>
          if cursor.patchIds.contains attributes.id then
            cursor
          else
            {
              commands := cursor.commands.push command
              patchIds := cursor.patchIds.push attributes.id
            }
      | _ => { cursor with commands := cursor.commands.push command })
    ({ patchIds := existingPatchIds } : PatchDedupCursor)
  deduplicated.commands

private structure WireEncodingCursor where
  commands : Array WireCommand := #[]
  patchIds : Array String

private def encodeCurrentCommands
    (intents : Array Command.Intent)
    (existingPatchIds : Array String) :
    Except Command.Error (Array WireCommand) := do
  let encoded ← intents.foldlM (fun (cursor : WireEncodingCursor) intent => do
    let command ← Command.toProto intent
    let cursor := { cursor with commands := cursor.commands.push command }
    match intent.withoutUserMetadata with
    | .setPatchMarker attributes =>
        let patchIds := if cursor.patchIds.contains attributes.id then
          cursor.patchIds
        else
          cursor.patchIds.push attributes.id
        let commands := match Patch.visibilityAttributes? patchIds with
          | none => cursor.commands
          | some visibility => cursor.commands.push {
              command_type :=
                Temporal.Proto.commandUpsertWorkflowSearchAttributes
              attributes := some
                (.upsert_workflow_search_attributes_command_attributes
                  visibility)
            }
        pure { commands, patchIds }
    | _ => pure cursor) ({
      patchIds := existingPatchIds
    } : WireEncodingCursor)
  pure encoded.commands

private structure ChunkProgress (State : Type) where
  cursor : Cursor State
  current : Bool
  /-- Whether this physical task opened a frontend activation. -/
  countActivation : Bool
  startedEventId : Int64
  activation : Activation.WorkflowActivation
  updateDelivery : UpdateBoundary.Delivery
  state : State
  store : MachineStore
  queryResults : Array Activation.QueryResult
  updateResults : Array Activation.UpdateResult
  logs : Array Temporal.Logging.Event := #[]
  forceCreateNewWorkflowTask : Bool
  workflowTime : Activation.WorkflowTimestamp

private def advanceCompletionTime
    (current : Activation.WorkflowTimestamp)
    (completion : Workflow.LocalActivity.Completion) :
    Activation.WorkflowTimestamp :=
  match completion.data.complete_time.bind
      Activation.WorkflowTimestamp.ofProto? with
  | none => current
  | some timestamp =>
      if Activation.WorkflowTimestamp.compare current timestamp == .lt then
        timestamp
      else
        current

private def settleChunk
    (progress : ChunkProgress State)
    (allowOutstanding : Bool) :
    Except (Error FrontendError) (Cursor State) := do
  let localFinish ← match
      (if allowOutstanding then
        Machine.Store.checkpointLocalActivityActivation progress.store
      else
        Machine.Store.finishLocalActivityActivation progress.store) with
    | .ok finished => pure finished
    | .error error => throw (.machineFinalization error)
  let (updateState, encodedUpdates) ← match
      UpdateBoundary.advance progress.cursor.updateState progress.updateDelivery
        progress.updateResults with
    | .ok advanced => pure advanced
    | .error error => throw (.updateCompletion error)
  let store ← encodedUpdates.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error => throw (.machineFinalization error)) localFinish.store
  let frontendDrain := Machine.Store.drainJobs store
  unless frontendDrain.jobs.isEmpty do
    throw (.undrainedFrontendJobs progress.startedEventId
      frontendDrain.jobs.size)
  let finalized ← match Machine.Store.finalizeCommands frontendDrain.store with
    | .ok finalized => pure finalized
    | .error error => throw (.machineFinalization error)
  let finalDrain := Machine.Store.drainJobs finalized.store
  unless finalDrain.jobs.isEmpty do
    throw (.jobsAfterFinalization progress.startedEventId
      finalDrain.jobs.size)
  let cursor := progress.cursor
  let deduplicated := deduplicatePatchMarkers cursor.patchIds finalized.commands
  let patchCompatibilityActive := cursor.patchUpsertsEnabled ||
    (progress.current && (deduplicated.any isPatchMarkerIntent ||
      deduplicated.any isSearchAttributesIntent))
  let currentSearchAttributes := observeSearchAttributeCommands
    cursor.currentSearchAttributes deduplicated
  let currentMemo := observeMemoCommands cursor.currentMemo deduplicated
  let commands := if patchCompatibilityActive then
    deduplicated.map sanitizeReservedPatchUpsert
  else
    deduplicated
  let materialized ← materializeContinueAsNewDefaults
    (cursor.workflowStart.map (·.properties)) currentSearchAttributes currentMemo
    progress.activation.metadata.workflowTaskQueue commands
  let commands := materialized.commands
  let patchBaseIds := cursor.patchIds
  let patchIds := recordPatchIds patchBaseIds commands
  let nextRecordedSideEffectSequence :=
    if progress.current then
      cursor.nextRecordedSideEffectSequence + liveSideEffectCount commands
    else
      cursor.nextRecordedSideEffectSequence
  let usesIdAndTypeChecksNow := progress.current &&
    (localFinish.created || commands.any usesIdAndTypeChecks)
  let introducesIdAndTypeChecksFlag :=
    usesIdAndTypeChecksNow && !cursor.idAndTypeChecksEnabled
  let outstandingLocalActivities :=
    Machine.Store.outstandingLocalActivityCount finalDrain.store
  pure {
    cursor with
    state := progress.state
    store := finalDrain.store
    pendingCommands := some commands
    pendingReplayLocalActivityMarkerEventIds := localFinish.replayedEventIds
    matchedCommands := cursor.matchedCommands
    activationCount := cursor.activationCount +
      (if progress.countActivation then 1 else 0)
    currentQueryResults :=
      if progress.current then some progress.queryResults
      else cursor.currentQueryResults
    currentMessages :=
      if progress.current then some finalized.messages else cursor.currentMessages
    currentLogs := cursor.currentLogs ++ progress.logs
    nextRecordedSideEffectSequence
    patchIds
    currentPatchBaseIds :=
      if progress.current then some patchBaseIds else cursor.currentPatchBaseIds
    currentIntroducesPatchUpsertFlag :=
      if progress.current then patchCompatibilityActive && !cursor.patchUpsertsEnabled
      else cursor.currentIntroducesPatchUpsertFlag
    idAndTypeChecksEnabled := cursor.idAndTypeChecksEnabled ||
      usesIdAndTypeChecksNow
    currentIntroducesIdAndTypeChecksFlag :=
      if progress.current then introducesIdAndTypeChecksFlag
      else cursor.currentIntroducesIdAndTypeChecksFlag
    updateState
    forceCreateNewWorkflowTask :=
      if progress.current then
        progress.forceCreateNewWorkflowTask || allowOutstanding
      else cursor.forceCreateNewWorkflowTask
    localActivityContinuation :=
      if outstandingLocalActivities == 0 then
        none
      else if progress.countActivation then
        some progress.activation
      else
        cursor.localActivityContinuation.orElse (fun _ => some progress.activation)
    currentSearchAttributes := materialized.currentSearchAttributes
    currentMemo := materialized.currentMemo
  }

private def finalizeChunk
    (progress : ChunkProgress State) :
    Except (Error FrontendError) (Cursor State) :=
  settleChunk progress false

private def checkpointChunk
    (progress : ChunkProgress State) :
    Except (Error FrontendError) (Cursor State) :=
  settleChunk progress true

private partial def driveChunk
    (frontend : Frontend State FrontendError)
    (progress : ChunkProgress State) :
    Except (Error FrontendError) (Drive (Cursor State) FrontendError) := do
  let frontendDrain := Machine.Store.drainJobs progress.store
  unless frontendDrain.jobs.isEmpty do
    throw (.undrainedFrontendJobs progress.startedEventId
      frontendDrain.jobs.size)
  let progress := { progress with store := frontendDrain.store }
  let drained ← match Machine.Store.drainLocalActivityWork progress.store with
    | .ok drained => pure drained
    | .error error => throw (.machineFinalization error)
  let outstanding := Machine.Store.outstandingLocalActivityCount drained.store
  if outstanding == 0 then
    pure (Drive.complete (← finalizeChunk { progress with store := drained.store }))
  else if !progress.current then
    -- A replayed physical heartbeat is a checkpoint of the still-open logical
    -- Local Activity activation, not a new frontend activation.
    pure (Drive.complete (← checkpointChunk {
      progress with store := drained.store
    }))
  else
    let some resume := frontend.resumeLocal
      | throw (.missingLocalActivityResumer progress.startedEventId)
    let heartbeatCheckpoint ←
      match checkpointChunk { progress with store := drained.store } with
      | .ok checkpoint => pure (some checkpoint)
      | .error (.machineFinalization
          (.unresolvedLocalActivityCancellationReservation _)) =>
          -- Pre-dispatch cancellation owns a marker-position reservation until
          -- its synthetic completion arrives. It is intentionally short-lived;
          -- exposing a checkpoint which reordered later commands would be
          -- unsound, so this suspension has no heartbeat candidate yet.
          pure none
      | .error error => throw error
    pure (Drive.suspend drained.work progress.workflowTime
      heartbeatCheckpoint
      fun completions => do
        let store ← match
            Machine.Store.completeLocalActivitiesPartial drained.store completions with
          | .ok store => pure store
          | .error error => throw (.machineFinalization error)
        let jobs := Machine.Store.drainJobs store
        let turn ← match resume progress.state jobs.store
            progress.activation jobs.jobs with
          | .ok turn => pure turn
          | .error error =>
              throw (.frontendFailure progress.startedEventId error)
        unless turn.queryResults.isEmpty do
          throw (.localActivityResumeQueryResults progress.startedEventId
            turn.queryResults.size)
        let workflowTime := completions.foldl advanceCompletionTime
          progress.workflowTime
        driveChunk frontend {
          progress with
          state := turn.state
          store := turn.store
          workflowTime
          updateResults := progress.updateResults ++ turn.updateResults
          logs := progress.logs ++ turn.logs
          forceCreateNewWorkflowTask :=
            progress.forceCreateNewWorkflowTask ||
              turn.forceCreateNewWorkflowTask
        })

private def isLocalActivityResumeJob (job : Activation.Job) : Bool :=
  match job.variant with
  | .advanceWorkflowTime _ | .resolveLocalActivity _ => true
  | _ => false

/-- Build ID recorded by the completion of one replayed logical Workflow Task. -/
private def completedBuildId
    (startedEventId : Int64) (events : Array History.Event) : String :=
  events.findSome? (fun event =>
    if event.event_type != Temporal.Proto.eventWorkflowTaskCompleted then none
    else match event.attributes with
      | some (.workflow_task_completed_event_attributes attributes) =>
          if attributes.started_event_id != startedEventId then none
          else
            let versioned := attributes.worker_version.map (·.build_id) |>.getD ""
            some (if versioned.isEmpty then attributes.binary_checksum else versioned)
      | _ => none) |>.getD ""

private def applyChunk
    (temporalNamespace : String)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (updateDelivery : UpdateBoundary.Delivery)
    (frontend : Frontend State FrontendError)
    (cursor : Cursor State)
    (chunk : TaskChunk.Chunk)
    (sideEffects : Array Activation.SideEffectMarker)
    (patches : Array Activation.PatchMarker)
    (mutableSideEffects : Array Activation.MutableSideEffectMarker)
    (currentBuildId : String)
    (localActivities : Array Workflow.LocalActivity.Recorded := #[])
    (checkLocalActivityIdentity : Bool := false) :
    Except (Error FrontendError) (Drive (Cursor State) FrontendError) := do
  let cursor ← matchPending cursor chunk
  let store ← match Machine.Store.applyEvents cursor.store chunk.events
      cursor.idAndTypeChecksEnabled with
    | .ok store => pure store
    | .error error => throw (.machineHistory error)
  let store ← match Machine.Store.beginLocalActivityActivation store
      chunk.replayActivation localActivities checkLocalActivityIdentity with
    | .ok store => pure store
    | .error error => throw (.machineHistory error)
  let drained := Machine.Store.drainJobs store
  let current := !chunk.replayActivation
  let jobs :=
    mergeUpdateJobs drained.jobs updateDelivery.jobs ++
      (if current then delivery.jobs else #[])
  -- Marker-derived Local Activity jobs are indexed from the following
  -- completion frame. Build validates only jobs sourced inside this physical
  -- chunk, then the retained logical activation owns those lookahead jobs.
  let continuedLocalJobs :=
    if cursor.localActivityContinuation.isSome then
      jobs.filter isLocalActivityResumeJob
    else
      #[]
  let activationJobs :=
    if cursor.localActivityContinuation.isSome then
      jobs.filter fun job => !isLocalActivityResumeJob job
    else
      jobs
  let activation ← match ActivationBuilder.build temporalNamespace task chunk
      activationJobs sideEffects patches mutableSideEffects with
    | .ok activation => pure activation
    | .error error => throw (.activationBuilder error)
  let activation ←
    if continuedLocalJobs.isEmpty then
      pure activation
    else
      match activation.appendJobs? continuedLocalJobs with
      | some activation => pure activation
      | none => throw (.activationBuilder .unorderedJobs)
  let cursor ← observeWorkflowStartLedger cursor activation.jobs
  let activation := activation.withMetadata
    { activation.metadata.withWorkflowStart cursor.workflowStart with
      currentBuildId }
  let cursor := { cursor with currentBuildId }
  let cursor :=
    if chunk.replayActivation && checkLocalActivityIdentity then
      { cursor with idAndTypeChecksEnabled := true }
    else
      cursor
  match cursor.localActivityContinuation with
  | some retainedActivation =>
      -- A markerless replay waiter becomes live work at the current frontier.
      -- From that point onward Local Activity resolution must use live
      -- activation metadata rather than replay-only driver selection.
      let continuedActivation :=
        if current && retainedActivation.metadata.replaying then
          activation
        else
          retainedActivation.withMetadata activation.metadata
      let cursor := {
        cursor with localActivityContinuation := some continuedActivation
      }
      let noMarkers := sideEffects.isEmpty && patches.isEmpty && mutableSideEffects.isEmpty
      if jobs.isEmpty && noMarkers then
        driveChunk frontend {
          cursor
          current
          countActivation := false
          startedEventId := startedEventId chunk
          activation := continuedActivation
          updateDelivery
          state := cursor.state
          store := drained.store
          queryResults := #[]
          updateResults := #[]
          forceCreateNewWorkflowTask := false
          workflowTime := continuedActivation.metadata.timestamp
        }
      else if jobs.all isLocalActivityResumeJob && noMarkers then
        let some resume := frontend.resumeLocal
          | throw (.missingLocalActivityResumer (startedEventId chunk))
        let turn ← match resume cursor.state drained.store
            continuedActivation jobs with
          | .ok turn => pure turn
          | .error error =>
              throw (.frontendFailure (startedEventId chunk) error)
        unless turn.queryResults.isEmpty do
          throw (.localActivityResumeQueryResults (startedEventId chunk)
            turn.queryResults.size)
        driveChunk frontend {
          cursor
          current
          countActivation := false
          startedEventId := startedEventId chunk
          activation := continuedActivation
          updateDelivery
          state := turn.state
          store := turn.store
          queryResults := #[]
          updateResults := turn.updateResults
          logs := turn.logs
          forceCreateNewWorkflowTask := turn.forceCreateNewWorkflowTask
          workflowTime := continuedActivation.metadata.timestamp
        }
      else
        let turn ← match frontend.activate cursor.state drained.store activation with
          | .ok turn => pure turn
          | .error error =>
              throw (.frontendFailure (startedEventId chunk) error)
        if !current && !turn.queryResults.isEmpty then
          throw (.replayQueryResults (startedEventId chunk)
            turn.queryResults.size)
        driveChunk frontend {
          cursor
          current
          countActivation := true
          startedEventId := startedEventId chunk
          activation
          updateDelivery
          state := turn.state
          store := turn.store
          queryResults := turn.queryResults
          updateResults := turn.updateResults
          logs := turn.logs
          forceCreateNewWorkflowTask := turn.forceCreateNewWorkflowTask
          workflowTime := activation.metadata.timestamp
        }
  | none =>
      let turn ← match frontend.activate cursor.state drained.store activation with
        | .ok turn => pure turn
        | .error error => throw (.frontendFailure (startedEventId chunk) error)
      if !current && !turn.queryResults.isEmpty then
        throw (.replayQueryResults (startedEventId chunk)
          turn.queryResults.size)
      driveChunk frontend {
        cursor
        current
        countActivation := true
        startedEventId := startedEventId chunk
        activation
        updateDelivery
        state := turn.state
        store := turn.store
        queryResults := turn.queryResults
        updateResults := turn.updateResults
        logs := turn.logs
        forceCreateNewWorkflowTask := turn.forceCreateNewWorkflowTask
        workflowTime := activation.metadata.timestamp
      }

private def replaySideEffects
    (firstSequence : Nat)
    (chunk : TaskChunk.Chunk)
    (following : List TaskChunk.Chunk) :
    Except (Error FrontendError) SideEffect.Indexed := do
  if !chunk.replayActivation then
    pure { markers := #[], nextSequence := firstSequence }
  else
    let some nextChunk := following.head?
      | throw (.missingReplayLookahead (startedEventId chunk))
    let some completedEventId := firstWorkflowTaskCompletedId? nextChunk
      | throw (.missingWorkflowTaskCompletion
          (firstEventId nextChunk) (startedEventId nextChunk))
    match SideEffect.index firstSequence completedEventId nextChunk.events with
    | .ok indexed => pure indexed
    | .error error => throw (.sideEffectLedger error)

private def replaySideEffectsFromTail
    (firstSequence : Nat)
    (chunk : TaskChunk.Chunk)
    (events : Array History.Event) :
    Except (Error FrontendError) SideEffect.Indexed := do
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) (startedEventId chunk))
  match SideEffect.index firstSequence completedEventId events with
  | .ok indexed => pure indexed
  | .error error => throw (.sideEffectLedger error)

private def replayMutableSideEffects
    (chunk : TaskChunk.Chunk)
    (following : List TaskChunk.Chunk) :
    Except (Error FrontendError)
      (Array Activation.MutableSideEffectMarker) := do
  if !chunk.replayActivation then
    pure #[]
  else
    let some nextChunk := following.head?
      | throw (.missingReplayLookahead (startedEventId chunk))
    let some completedEventId := firstWorkflowTaskCompletedId? nextChunk
      | throw (.missingWorkflowTaskCompletion
          (firstEventId nextChunk) (startedEventId nextChunk))
    match MutableSideEffect.index completedEventId nextChunk.events with
    | .ok markers => pure markers
    | .error error => throw (.mutableSideEffectLedger error)

private def replayMutableSideEffectsFromTail
    (chunk : TaskChunk.Chunk) (events : Array History.Event) :
    Except (Error FrontendError)
      (Array Activation.MutableSideEffectMarker) := do
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) (startedEventId chunk))
  match MutableSideEffect.index completedEventId events with
  | .ok markers => pure markers
  | .error error => throw (.mutableSideEffectLedger error)

private def replayPatches
    (chunk : TaskChunk.Chunk)
    (following : List TaskChunk.Chunk) :
    Except (Error FrontendError) (Array Activation.PatchMarker) := do
  if !chunk.replayActivation then
    pure #[]
  else
    let some nextChunk := following.head?
      | throw (.missingReplayLookahead (startedEventId chunk))
    let some completedEventId := firstWorkflowTaskCompletedId? nextChunk
      | throw (.missingWorkflowTaskCompletion
          (firstEventId nextChunk) (startedEventId nextChunk))
    match Patch.index completedEventId nextChunk.events with
    | .ok patches => pure patches
    | .error error => throw (.patchLedger error)

private def replayPatchesFromTail
    (chunk : TaskChunk.Chunk)
    (events : Array History.Event) :
    Except (Error FrontendError) (Array Activation.PatchMarker) := do
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) (startedEventId chunk))
  match Patch.index completedEventId events with
  | .ok patches => pure patches
  | .error error => throw (.patchLedger error)

private structure IndexedLocalActivities where
  recorded : Array Workflow.LocalActivity.Recorded := #[]
  checkIdentity : Bool := false

private def replayLocalActivities
    (identityChecksEnabled : Bool)
    (chunk : TaskChunk.Chunk)
    (following : List TaskChunk.Chunk) :
    Except (Error FrontendError) IndexedLocalActivities := do
  if !chunk.replayActivation then
    pure {}
  else
    let some nextChunk := following.head?
      | throw (.missingReplayLookahead (startedEventId chunk))
    let some completedEventId := firstWorkflowTaskCompletedId? nextChunk
      | throw (.missingWorkflowTaskCompletion
          (firstEventId nextChunk) (startedEventId nextChunk))
    let recorded ← match Workflow.LocalActivity.index completedEventId
        nextChunk.events with
      | .ok recorded => pure recorded
      | .error error => throw (.localActivityLedger error)
    let completionChecksIdentity ← match SdkMetadata.coreFlagAt
        SdkMetadata.coreIdAndTypeChecks completedEventId nextChunk.events with
      | .ok enabled => pure enabled
      | .error error => throw (.sdkMetadata error)
    pure {
      recorded
      checkIdentity := identityChecksEnabled ||
        completionChecksIdentity
    }

private def replayLocalActivitiesFromTail
    (identityChecksEnabled : Bool)
    (chunk : TaskChunk.Chunk)
    (events : Array History.Event) :
    Except (Error FrontendError) IndexedLocalActivities := do
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) (startedEventId chunk))
  let recorded ← match Workflow.LocalActivity.index completedEventId events with
    | .ok recorded => pure recorded
    | .error error => throw (.localActivityLedger error)
  let completionChecksIdentity ← match SdkMetadata.coreFlagAt
      SdkMetadata.coreIdAndTypeChecks completedEventId events with
    | .ok enabled => pure enabled
    | .error error => throw (.sdkMetadata error)
  pure {
    recorded
    checkIdentity := identityChecksEnabled ||
      completionChecksIdentity
  }

private def applyChunks
    (temporalNamespace : String)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (frontend : Frontend State FrontendError)
    (liveBuildId : String) :
    List TaskChunk.Chunk → Cursor State →
      Except (Error FrontendError) (Drive (Cursor State) FrontendError)
  | [], cursor => pure (Drive.complete cursor)
  | chunk :: following, cursor => do
      let indexed ← replaySideEffects
        cursor.nextRecordedSideEffectSequence chunk following
      let cursor := {
        cursor with
        nextRecordedSideEffectSequence := indexed.nextSequence
      }
      let patches ← replayPatches chunk following
      let mutableSideEffects ← replayMutableSideEffects chunk following
      let localActivities ← replayLocalActivities
        cursor.idAndTypeChecksEnabled chunk following
      let updateDelivery ←
        if chunk.replayActivation then
          let some nextChunk := following.head?
            | throw (.missingReplayLookahead (startedEventId chunk))
          match UpdateBoundary.fromFollowingEvents nextChunk.events
              chunk.events with
          | .ok delivery => pure delivery
          | .error error => throw (.updateDelivery error)
        else
          match UpdateBoundary.extract task chunk.events with
          | .ok delivery => pure delivery
          | .error error => throw (.updateDelivery error)
      let driven ← applyChunk temporalNamespace task delivery updateDelivery
        frontend cursor chunk indexed.markers patches mutableSideEffects
          (if chunk.replayActivation then
            completedBuildId (startedEventId chunk) following.head!.events
          else liveBuildId)
          localActivities.recorded
          localActivities.checkIdentity
      Drive.bind driven fun cursor =>
        applyChunks temporalNamespace task delivery frontend liveBuildId
          following cursor

private structure OpenExecution (State : Type) where
  result : Result State
  cursor : Cursor State
  timeline : History.Timeline
  queryBoundary : TaskChunk.Chunk

private def finishCurrent
    (delivery : QueryBoundary.Delivery) (cursor : Cursor State) :
    Except (Error FrontendError) (Result State) := do
  let some intents := cursor.pendingCommands
    | throw .missingCurrentChunk
  let some queryResults := cursor.currentQueryResults
    | throw .missingCurrentChunk
  let some messages := cursor.currentMessages
    | throw .missingCurrentChunk
  let successful : Activation.SuccessfulCompletion Command.Intent := {
    commands := intents
    queryResults
    updateResults := #[]
  }
  let encodedQueries ← match QueryBoundary.encodeCompletion delivery
      successful with
    | .ok encoded => pure encoded
    | .error error => throw (.queryCompletion error)
  let some patchBaseIds := cursor.currentPatchBaseIds
    | throw .missingCurrentChunk
  let commands ← match encodeCurrentCommands intents patchBaseIds with
    | .ok encoded => pure encoded
    | .error error => throw (.commandEncoding error)
  let coreUsedFlags :=
    if cursor.currentIntroducesIdAndTypeChecksFlag then
      #[SdkMetadata.coreIdAndTypeChecks]
    else #[]
  let coreUsedFlags :=
    if cursor.currentIntroducesPatchUpsertFlag then
      coreUsedFlags.push SdkMetadata.corePatchUpsert
    else coreUsedFlags
  pure {
    finalState := cursor.state
    finalStore := cursor.store
    completion := {
      intents
      commands
      messages
      queryResults := encodedQueries.queryResults
      legacyQueryResult := encodedQueries.legacyResult
      forceCreateNewWorkflowTask := cursor.forceCreateNewWorkflowTask
      coreUsedFlags
      sdkMetadata := cursor.sdkMetadata
      logs := cursor.currentLogs
    }
    activationCount := cursor.activationCount
    matchedCommands := cursor.matchedCommands
  }

private def executeTimeline
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (delivery : QueryBoundary.Delivery)
    (initialCursor : Cursor State) (timeline : History.Timeline)
    (liveBuildId : String := "") :
    Except (Error FrontendError) (Drive (OpenExecution State) FrontendError) := do
  let chunks ← match TaskChunk.fromTimeline timeline with
    | .ok chunks => pure chunks
    | .error error => throw (.taskChunk error)
  validateChunks timeline chunks
  let driven ← applyChunks temporalNamespace task delivery frontend
    liveBuildId chunks.toList initialCursor
  Drive.bind driven fun cursor => do
    let result ← finishCurrent delivery cursor
    let some queryBoundary := chunks.back?
      | throw .missingCurrentChunk
    pure (Drive.complete { result, cursor, timeline, queryBoundary })

private def executeOpen
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (delivery : QueryBoundary.Delivery)
    (liveBuildId : String := "") :
    Except (Error FrontendError) (Drive (OpenExecution State) FrontendError) := do
  let timeline ← match History.normalize task with
    | .ok timeline => pure timeline
    | .error error => throw (.history error)
  executeTimeline temporalNamespace frontend task delivery {
    state := frontend.initial
    store := Machine.Store.empty
  } timeline liveBuildId

private partial def applyQueryReplayChunks
    (temporalNamespace : String)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (frontend : Frontend State FrontendError)
    (tail : Array History.Event) :
    List TaskChunk.Chunk → Cursor State →
      Except (Error FrontendError) (Cursor State)
  | [], cursor => pure cursor
  | chunk :: following, cursor => do
      let lookahead := following.head?.map (·.events) |>.getD tail
      let indexed ← replaySideEffectsFromTail
        cursor.nextRecordedSideEffectSequence chunk lookahead
      let cursor := {
        cursor with
        nextRecordedSideEffectSequence := indexed.nextSequence
      }
      let patches ← replayPatchesFromTail chunk lookahead
      let mutableSideEffects ← replayMutableSideEffectsFromTail chunk lookahead
      let localActivities ← replayLocalActivitiesFromTail
        cursor.idAndTypeChecksEnabled chunk lookahead
      let updateDelivery ← match UpdateBoundary.fromFollowingEvents lookahead
          chunk.events with
        | .ok delivery => pure delivery
        | .error error => throw (.updateDelivery error)
      let driven ← applyChunk temporalNamespace task delivery updateDelivery
        frontend cursor chunk indexed.markers patches mutableSideEffects
          (completedBuildId (startedEventId chunk) lookahead)
          localActivities.recorded
          localActivities.checkIdentity
      let cursor ← requireCompletedDrive driven
      applyQueryReplayChunks temporalNamespace task delivery frontend tail
        following cursor

private def validateQuerySnapshotChunks
    (snapshot : History.QuerySnapshot)
    (chunks : Array TaskChunk.Chunk) :
    Except (Error FrontendError) Unit := do
  if chunks.isEmpty then
    throw .missingCurrentChunk
  for index in [0:chunks.size] do
    let chunk := chunks[index]!
    unless chunk.replayActivation do
      throw (.replayClassificationMismatch index true false)
    match chunk.ending with
    | .workflowExecution eventId => throw (.terminalChunk index eventId)
    | .workflowTask eventId =>
        unless eventId <= snapshot.previousStartedEventId do
          throw (.invalidLogicalFrontier index eventId
            snapshot.previousStartedEventId 0)
  let lastStartedEventId := chunks.back?.map startedEventId |>.getD 0
  unless lastStartedEventId == snapshot.previousStartedEventId do
    throw (.invalidLogicalFrontier (chunks.size - 1) lastStartedEventId
      snapshot.previousStartedEventId 0)

private def validateIncrementalQuerySnapshotChunks
    (continuation : History.Continuation)
    (snapshot : History.QuerySnapshot)
    (chunks : Array TaskChunk.Chunk) :
    Except (Error FrontendError) Unit := do
  for index in [0:chunks.size] do
    let chunk := chunks[index]!
    unless chunk.replayActivation do
      throw (.replayClassificationMismatch index true false)
    match chunk.ending with
    | .workflowExecution eventId => throw (.terminalChunk index eventId)
    | .workflowTask eventId =>
        unless continuation.startedEventId < eventId &&
            eventId <= snapshot.previousStartedEventId do
          throw (.invalidLogicalFrontier index eventId
            snapshot.previousStartedEventId 0)
  let lastStartedEventId :=
    chunks.back?.map startedEventId |>.getD continuation.startedEventId
  unless lastStartedEventId == snapshot.previousStartedEventId do
    throw (.invalidLogicalFrontier
      (if chunks.isEmpty then 0 else chunks.size - 1)
      lastStartedEventId snapshot.previousStartedEventId 0)

private def applyQueryTail
    (cursor : Cursor State) (events : Array History.Event) :
    Except (Error FrontendError) (Cursor State) := do
  let cursor ← matchPendingTail cursor events
  let store ← match Machine.Store.applyEvents cursor.store events
      cursor.idAndTypeChecksEnabled with
  | .ok store => pure store
  | .error error => throw (.machineHistory error)
  let drained := Machine.Store.drainJobs store
  unless drained.jobs.isEmpty do
    throw (.undrainedFrontendJobs 0 drained.jobs.size)
  pure { cursor with store := drained.store }

/--
Settle the events after the final replay activation. Closed execution has no
later activation to receive History-derived jobs, so those jobs are drained
after the operation machines have validated the complete terminal tail.
-/
private def applyClosedTail
    (cursor : Cursor State) (events : Array History.Event) :
    Except (Error FrontendError) (Cursor State) := do
  let cursor ← matchPendingTail cursor events
  let store ← match Machine.Store.applyEvents cursor.store events
      cursor.idAndTypeChecksEnabled with
  | .ok store => pure store
  | .error error => throw (.machineHistory error)
  let drained := Machine.Store.drainJobs store
  pure { cursor with store := drained.store }

private def validateClosedIdentity
    (temporalNamespace : String) (closed : ClosedHistory) :
    Except (Error FrontendError) Unit := do
  if temporalNamespace.isEmpty then
    throw (.activationBuilder (.missingIdentity .temporalNamespace))
  if closed.execution.workflow_id.isEmpty then
    throw (.activationBuilder (.missingIdentity .workflowId))
  if closed.execution.run_id.isEmpty then
    throw (.activationBuilder (.missingIdentity .runId))
  if closed.workflowType.name.isEmpty then
    throw (.activationBuilder (.missingIdentity .workflowType))

private def validateClosedWorkflowType
    (closed : ClosedHistory) : Except (Error FrontendError) Unit := do
  let some first := closed.history.events[0]?
    | throw (.semanticHistory .missingWorkflowStart)
  let some (.workflow_execution_started_event_attributes attributes) :=
      first.attributes
    | throw (.semanticHistory
        (.missingExpectedAttributes first.event_id first.event_type.toInt32))
  let actual := attributes.workflow_type.map (·.name) |>.getD ""
  unless actual == closed.workflowType.name do
    throw (.replayWorkflowTypeMismatch closed.workflowType.name actual)

private def answerQuerySnapshot
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (cursor : Cursor State)
    (queryBoundary : TaskChunk.Chunk)
    (absoluteHistoryLength : Option Nat := none) :
    Except (Error FrontendError) (Result State) := do
  let activation ← match ActivationBuilder.buildQuerySnapshot
      temporalNamespace task queryBoundary delivery.jobs absoluteHistoryLength with
  | .ok activation => pure activation
  | .error error => throw (.activationBuilder error)
  let activation := activation.withMetadata
    { activation.metadata.withWorkflowStart cursor.workflowStart with
      currentBuildId := cursor.currentBuildId }
  let turn ← match frontend.activate cursor.state cursor.store activation with
  | .ok turn => pure turn
  | .error error => throw (.frontendFailure 0 error)
  let frontendDrain := Machine.Store.drainJobs turn.store
  unless frontendDrain.jobs.isEmpty do
    throw (.undrainedFrontendJobs 0 frontendDrain.jobs.size)
  let finalized ← match Machine.Store.finalizeCommands frontendDrain.store with
  | .ok finalized => pure finalized
  | .error error => throw (.machineFinalization error)
  let finalDrain := Machine.Store.drainJobs finalized.store
  unless finalDrain.jobs.isEmpty do
    throw (.jobsAfterFinalization 0 finalDrain.jobs.size)
  unless finalized.commands.isEmpty && finalized.messages.isEmpty &&
      turn.updateResults.isEmpty && !turn.forceCreateNewWorkflowTask do
    throw (.querySnapshotMutation finalized.commands.size
      turn.forceCreateNewWorkflowTask)
  let successful : Activation.SuccessfulCompletion Command.Intent := {
    commands := #[]
    queryResults := turn.queryResults
  }
  let encodedQueries ← match QueryBoundary.encodeCompletion delivery successful with
  | .ok encoded => pure encoded
  | .error error => throw (.queryCompletion error)
  pure {
    finalState := turn.state
    finalStore := finalDrain.store
    completion := {
      intents := #[]
      commands := #[]
      messages := #[]
      queryResults := encodedQueries.queryResults
      legacyQueryResult := encodedQueries.legacyResult
      forceCreateNewWorkflowTask := false
      logs := cursor.currentLogs ++ turn.logs
    }
    activationCount := cursor.activationCount + 1
    matchedCommands := cursor.matchedCommands
  }

private def closedTask
    (closed : ClosedHistory) (previousStartedEventId : Int64) : WorkflowTask := {
  workflow_execution := some closed.execution
  workflow_type := some closed.workflowType
  workflow_execution_task_queue :=
    closed.history.events[0]?.bind fun event =>
      match event.attributes with
      | some (.workflow_execution_started_event_attributes attributes) =>
          attributes.task_queue
      | _ => none
  history := some closed.history
  previous_started_event_id := previousStartedEventId
  started_event_id := 0
}

private def runQuerySnapshot
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery) :
    Except (Error FrontendError) (Result State) := do
  let snapshot ← match History.normalizeQuerySnapshot task with
  | .ok snapshot => pure snapshot
  | .error error => throw (.history error)
  let logical ← match TaskChunk.fromQuerySnapshot snapshot with
  | .ok logical => pure logical
  | .error error => throw (.taskChunk error)
  validateQuerySnapshotChunks snapshot logical.activations
  let cursor ← applyQueryReplayChunks temporalNamespace task delivery frontend
    logical.tail logical.activations.toList {
      state := frontend.initial
      store := Machine.Store.empty
    }
  let cursor ← applyQueryTail cursor logical.tail
  let some lastReplayChunk := logical.activations.back?
    | throw .missingCurrentChunk
  answerQuerySnapshot temporalNamespace frontend task delivery cursor
    lastReplayChunk

/--
Replay one complete closed History through the same activation builder,
deterministic frontend, operation machines, ledgers, and command matcher used
for live non-sticky Workflow Tasks. The terminal tail is validated but cannot
produce an outgoing completion because the execution is already closed.
-/
def replayClosed
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (closed : ClosedHistory) :
    Except (Error FrontendError) (ClosedResult State) := do
  validateClosedIdentity temporalNamespace closed
  validateSdkMetadata closed.history.events
  match SemanticHistory.validateEvents closed.history.events with
  | .ok () => pure ()
  | .error error => throw (.semanticHistory error)
  validateClosedWorkflowType closed
  let snapshot ← match History.normalizeClosed closed.history with
  | .ok snapshot => pure snapshot
  | .error error => throw (.history error)
  let logical ← match TaskChunk.fromQuerySnapshot snapshot with
  | .ok logical => pure logical
  | .error error => throw (.taskChunk error)
  let some terminalEventId := logical.terminalEventId
    | throw (.history .historyNotClosed)
  unless logical.activations.isEmpty do
    validateQuerySnapshotChunks snapshot logical.activations
  let task := closedTask closed snapshot.previousStartedEventId
  let delivery ← match QueryBoundary.extract task with
  | .ok delivery => pure delivery
  | .error error => throw (.queryDelivery error)
  let cursor ← applyQueryReplayChunks temporalNamespace task delivery frontend
    logical.tail logical.activations.toList {
      state := frontend.initial
      store := Machine.Store.empty
    }
  let cursor ← applyClosedTail cursor logical.tail
  pure {
    finalState := cursor.state
    finalStore := cursor.store
    activationCount := cursor.activationCount
    matchedCommands := cursor.matchedCommands
    terminalEventId
  }

private def prepareFullTask
    (task : WorkflowTask) :
    Except (Error FrontendError) QueryBoundary.Delivery := do
  unless task.next_page_token.isEmpty do
    throw (.incompleteHistory task.next_page_token.size)
  let some history := task.history
    | throw (.history .missingHistory)
  validateSdkMetadata history.events
  match SemanticHistory.validateEvents history.events with
  | .ok () => pure ()
  | .error error => throw (.semanticHistory error)
  let delivery ← match QueryBoundary.extract task with
    | .ok delivery => pure delivery
    | .error error => throw (.queryDelivery error)
  pure delivery

/-- Replay an open task, suspending only when live Local Activity work exists. -/
def runDriven
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError) (Drive (Result State) FrontendError) := do
  let delivery ← prepareFullTask task
  if delivery.legacy then
    return Drive.complete
      (← runQuerySnapshot temporalNamespace frontend task delivery)
  Drive.bind (← executeOpen temporalNamespace frontend task delivery liveBuildId)
      fun executed =>
    pure (Drive.complete executed.result)

/--
Compatibility entry point for frontends which do not create Local Activities.
Use `runDriven` when worker-owned execution is configured.
-/
def run
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError) (Result State) := do
  requireCompletedDrive (← runDriven temporalNamespace frontend task liveBuildId)

/--
Execute a complete open History once and retain its deterministic state for a
subsequent incremental poll. Direct legacy-query snapshots are intentionally
outside the retained-session protocol.
-/
def startSessionDriven
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError)
      (Drive (SessionResult State FrontendError) FrontendError) := do
  let delivery ← prepareFullTask task
  if delivery.legacy then
    throw .retainedLegacyQuery
  let identity ← taskIdentity temporalNamespace task
  let driven ← executeOpen temporalNamespace frontend task delivery liveBuildId
  Drive.bind driven fun executed => do
    let some continuation := executed.timeline.continuation?
      | throw .missingSessionContinuation
    pure (Drive.complete {
      toResult := executed.result
      session := {
        temporalNamespace
        execution := identity.execution
        workflowType := identity.workflowType
        continuation
        cursor := executed.cursor
        queryBoundary := executed.queryBoundary
        frontend
        liveBuildId
      }
    })

/-- Start a retained session only when no Local Activity driving is required. -/
def startSession
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError) (SessionResult State FrontendError) := do
  requireCompletedDrive
    (← startSessionDriven temporalNamespace frontend task liveBuildId)

/--
Answer one direct legacy Query from an exact retained session. The optional
sticky History suffix is validated and applied only to an immutable cursor
copy. No replacement session is returned, so neither query-local state changes
nor settled delta state can be published into the execution cache.
-/
def querySession
    (temporalNamespace : String)
    (session : Session State FrontendError)
    (task : WorkflowTask) :
    Except (Error FrontendError) (Result State) := do
  unless task.next_page_token.isEmpty do
    throw (.incompleteHistory task.next_page_token.size)
  let incrementalEvents := task.historyD.events
  validateSdkMetadata incrementalEvents
  validateSessionIdentity temporalNamespace task session
  let delivery ← match QueryBoundary.extract task with
    | .ok delivery => pure delivery
    | .error error => throw (.queryDelivery error)
  unless delivery.legacy do
    throw .missingRetainedLegacyQuery
  unless incrementalEvents.isEmpty do
    match SemanticHistory.validateIncrementalQuery session.continuation
        incrementalEvents with
    | .ok () => pure ()
    | .error error => throw (.semanticHistory error)
  let snapshot ← match
      History.normalizeIncrementalQuerySnapshot task session.continuation with
    | .ok snapshot => pure snapshot
    | .error error => throw (.history error)
  let logical ← match TaskChunk.fromQuerySnapshot snapshot with
    | .ok logical => pure logical
    | .error error => throw (.taskChunk error)
  validateIncrementalQuerySnapshotChunks session.continuation snapshot
    logical.activations
  let initial := session.cursor.beginIncremental
  let cursor ←
    if snapshot.events.isEmpty then
      pure initial
    else do
      let replayed ← applyQueryReplayChunks temporalNamespace task delivery
        session.frontend logical.tail logical.activations.toList initial
      applyQueryTail replayed logical.tail
  let queryBoundary := logical.activations.back?.getD session.queryBoundary
  let historyLength := snapshot.events.back?.map
    (fun event => event.event_id.toNatClampNeg) |>.getD
      session.continuation.lastEventId.toNatClampNeg
  answerQuerySnapshot temporalNamespace session.frontend task delivery cursor
    queryBoundary (some historyLength)

/--
Advance an immutable retained session across one validated partial History.
The cached activation is settled from the first completion event but is never
run again. Any later committed activations are replayed from retained state
before the new logical current activation runs.
-/
def advanceSessionDriven
    (temporalNamespace : String)
    (session : Session State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError)
      (Drive (SessionResult State FrontendError) FrontendError) := do
  unless task.next_page_token.isEmpty do
    throw (.incompleteHistory task.next_page_token.size)
  let some history := task.history
    | throw (.history .missingHistory)
  validateSdkMetadata history.events
  validateSessionIdentity temporalNamespace task session
  let delivery ← match QueryBoundary.extract task with
    | .ok delivery => pure delivery
    | .error error => throw (.queryDelivery error)
  if delivery.legacy then
    throw .retainedLegacyQuery
  match SemanticHistory.validateIncremental session.continuation
      history.events with
  | .ok () => pure ()
  | .error error => throw (.semanticHistory error)
  let timeline ← match
      History.normalizeIncremental task session.continuation with
    | .ok timeline => pure timeline
    | .error error => throw (.history error)
  let driven ← executeTimeline temporalNamespace session.frontend task delivery
    session.cursor.beginIncremental timeline liveBuildId
  Drive.bind driven fun executed => do
    let some continuation := executed.timeline.continuation?
      | throw .missingSessionContinuation
    pure (Drive.complete {
      toResult := executed.result
      session := {
        session with
        continuation
        cursor := executed.cursor
        queryBoundary := executed.queryBoundary
        liveBuildId
      }
    })

/-- Advance a retained session only when no Local Activity driving is required. -/
def advanceSession
    (temporalNamespace : String)
    (session : Session State FrontendError)
    (task : WorkflowTask) (liveBuildId : String := "") :
    Except (Error FrontendError) (SessionResult State FrontendError) := do
  requireCompletedDrive
    (← advanceSessionDriven temporalNamespace session task liveBuildId)

end Temporal.Workflow.Engine
