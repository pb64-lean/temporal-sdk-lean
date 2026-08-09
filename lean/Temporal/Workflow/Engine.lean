import Temporal.Workflow.ActivationBuilder
import Temporal.Workflow.Command
import Temporal.Workflow.Machine.Store
import Temporal.Workflow.Patch
import Temporal.Workflow.QueryBoundary
import Temporal.Workflow.Replay
import Temporal.Workflow.SemanticHistory
import Temporal.Workflow.SideEffect
import Temporal.Workflow.TaskChunk
import Temporal.Workflow.UpdateBoundary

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
  | sideEffectLedger (error : SideEffect.Error)
  | patchLedger (error : Patch.Error)
  | missingReplayLookahead (startedEventId : Int64)
  | machineHistory (error : Machine.Store.Error)
  | activationBuilder (error : ActivationBuilder.Error)
  | frontendFailure (startedEventId : Int64) (error : FrontendError)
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
deriving Repr

private structure Cursor (State : Type) where
  state : State
  store : MachineStore
  pendingCommands : Option (Array Command.Intent) := none
  matchedCommands : Array Replay.Match := #[]
  activationCount : Nat := 0
  currentQueryResults : Option (Array Activation.QueryResult) := none
  currentMessages : Option (Array Command.ProtocolMessage) := none
  forceCreateNewWorkflowTask : Bool := false
  nextRecordedSideEffectSequence : Nat := 1
  patchUpsertsEnabled : Bool := false
  patchIds : Array String := #[]
  updateLedger : Replay.UpdateLedger := {}
  updateState : UpdateBoundary.State := UpdateBoundary.State.empty
  currentPatchBaseIds : Option (Array String) := none
  currentIntroducesPatchUpsertFlag : Bool := false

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

/--
A current-task result paired with candidate state for its next incremental
poll. A Worker may publish this session only after the current completion RPC
succeeds; failed settlement must leave the prior cache entry unchanged.
-/
structure SessionResult (State FrontendError : Type) extends Result State where
  session : Session State FrontendError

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
  forceCreateNewWorkflowTask := false
  currentPatchBaseIds := none
  currentIntroducesPatchUpsertFlag := false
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
  let patchUpsertsEnabled := cursor.patchUpsertsEnabled ||
    Replay.observesPatchUpsertFlag chunk.events
  let cursor := { cursor with patchUpsertsEnabled }
  let some commands := cursor.pendingCommands
    | pure cursor
  let some completedEventId := firstWorkflowTaskCompletedId? chunk
    | throw (.missingWorkflowTaskCompletion
        (firstEventId chunk) (startedEventId chunk))
  let matched ← match Replay.matchRecordedCommandsWithLedger
      cursor.updateLedger commands completedEventId chunk.events
      patchUpsertsEnabled with
    | .ok matched => pure matched
    | .error error => throw (.commandReplay error)
  pure {
    cursor with
    pendingCommands := none
    matchedCommands := cursor.matchedCommands ++ matched.matched
    updateLedger := matched.updateLedger
  }

private def matchPendingTail
    (cursor : Cursor State) (events : Array History.Event) :
    Except (Error FrontendError) (Cursor State) := do
  let patchUpsertsEnabled := cursor.patchUpsertsEnabled ||
    Replay.observesPatchUpsertFlag events
  let cursor := { cursor with patchUpsertsEnabled }
  let some commands := cursor.pendingCommands
    | pure cursor
  let some completedEventId := firstWorkflowTaskCompletedIdIn? events
    | throw (.missingWorkflowTaskCompletion
        (events[0]?.map (·.event_id) |>.getD 0) 0)
  let matched ← match Replay.matchRecordedCommandsWithLedger
      cursor.updateLedger commands completedEventId events
      patchUpsertsEnabled with
    | .ok matched => pure matched
    | .error error => throw (.commandReplay error)
  pure {
    cursor with
    pendingCommands := none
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

private def isPatchMarkerIntent : Command.Intent → Bool
  | .setPatchMarker _ => true
  | _ => false

private def isSearchAttributesIntent : Command.Intent → Bool
  | .upsertSearchAttributes _ => true
  | _ => false

private def liveSideEffectCount (commands : Array Command.Intent) : Nat :=
  commands.foldl (fun count command => match command with
    | .recordMarker attributes =>
        if attributes.marker_name == SideEffect.markerName then count + 1
        else count
    | _ => count) 0

private def sanitizeReservedPatchUpsert : Command.Intent → Command.Intent
  | .upsertSearchAttributes attributes =>
      .upsertSearchAttributes (Patch.sanitizeVersionSearchAttribute attributes)
  | intent => intent

private def recordPatchIds
    (ids : Array String) (commands : Array Command.Intent) : Array String :=
  commands.foldl (fun ids command => match command with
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
    (fun (cursor : PatchDedupCursor) command => match command with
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
    match intent with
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

private def applyChunk
    (temporalNamespace : String)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (updateDelivery : UpdateBoundary.Delivery)
    (frontend : Frontend State FrontendError)
    (cursor : Cursor State)
    (chunk : TaskChunk.Chunk)
    (sideEffects : Array Activation.SideEffectMarker)
    (patches : Array Activation.PatchMarker) :
    Except (Error FrontendError) (Cursor State) := do
  let cursor ← matchPending cursor chunk
  let store ← match Machine.Store.applyEvents cursor.store chunk.events with
    | .ok store => pure store
    | .error error => throw (.machineHistory error)
  let drained := Machine.Store.drainJobs store
  let current := !chunk.replayActivation
  let jobs :=
    mergeUpdateJobs drained.jobs updateDelivery.jobs ++
      (if current then delivery.jobs else #[])
  let absoluteHistoryLength :=
    if task.started_event_id > 0 then
      some task.started_event_id.toNatClampNeg
    else
      none
  let activation ← match ActivationBuilder.build temporalNamespace task chunk
      jobs sideEffects patches absoluteHistoryLength with
    | .ok activation => pure activation
    | .error error => throw (.activationBuilder error)
  let turn ← match frontend.activate cursor.state drained.store activation with
    | .ok turn => pure turn
    | .error error => throw (.frontendFailure (startedEventId chunk) error)
  if !current && !turn.queryResults.isEmpty then
    throw (.replayQueryResults (startedEventId chunk)
      turn.queryResults.size)
  let (updateState, encodedUpdates) ← match
      UpdateBoundary.advance cursor.updateState updateDelivery
        turn.updateResults with
    | .ok advanced => pure advanced
    | .error error => throw (.updateCompletion error)
  let store ← encodedUpdates.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error => throw (.machineFinalization error)) turn.store
  let frontendDrain := Machine.Store.drainJobs store
  unless frontendDrain.jobs.isEmpty do
    throw (.undrainedFrontendJobs (startedEventId chunk)
      frontendDrain.jobs.size)
  let finalized ← match Machine.Store.finalizeCommands frontendDrain.store with
    | .ok finalized => pure finalized
    | .error error => throw (.machineFinalization error)
  let finalDrain := Machine.Store.drainJobs finalized.store
  unless finalDrain.jobs.isEmpty do
    throw (.jobsAfterFinalization (startedEventId chunk)
      finalDrain.jobs.size)
  let deduplicated := deduplicatePatchMarkers cursor.patchIds finalized.commands
  let patchCompatibilityActive := cursor.patchUpsertsEnabled ||
    (current && (deduplicated.any isPatchMarkerIntent ||
      deduplicated.any isSearchAttributesIntent))
  let commands := if patchCompatibilityActive then
    deduplicated.map sanitizeReservedPatchUpsert
  else
    deduplicated
  let patchBaseIds := cursor.patchIds
  let patchIds := recordPatchIds patchBaseIds commands
  let nextRecordedSideEffectSequence :=
    if current then
      cursor.nextRecordedSideEffectSequence + liveSideEffectCount commands
    else
      cursor.nextRecordedSideEffectSequence
  pure {
    cursor with
    state := turn.state
    store := finalDrain.store
    pendingCommands := some commands
    matchedCommands := cursor.matchedCommands
    activationCount := cursor.activationCount + 1
    currentQueryResults :=
      if current then some turn.queryResults else cursor.currentQueryResults
    currentMessages :=
      if current then some finalized.messages else cursor.currentMessages
    nextRecordedSideEffectSequence
    patchIds
    currentPatchBaseIds :=
      if current then some patchBaseIds else cursor.currentPatchBaseIds
    currentIntroducesPatchUpsertFlag :=
      if current then patchCompatibilityActive && !cursor.patchUpsertsEnabled
      else cursor.currentIntroducesPatchUpsertFlag
    updateState
    forceCreateNewWorkflowTask :=
      if current then turn.forceCreateNewWorkflowTask
      else cursor.forceCreateNewWorkflowTask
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

private def applyChunks
    (temporalNamespace : String)
    (task : WorkflowTask)
    (delivery : QueryBoundary.Delivery)
    (frontend : Frontend State FrontendError) :
    List TaskChunk.Chunk → Cursor State →
      Except (Error FrontendError) (Cursor State)
  | [], cursor => pure cursor
  | chunk :: following, cursor => do
      let indexed ← replaySideEffects
        cursor.nextRecordedSideEffectSequence chunk following
      let cursor := {
        cursor with
        nextRecordedSideEffectSequence := indexed.nextSequence
      }
      let patches ← replayPatches chunk following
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
      let cursor ← applyChunk temporalNamespace task delivery updateDelivery
        frontend cursor chunk indexed.markers patches
      applyChunks temporalNamespace task delivery frontend following cursor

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
      coreUsedFlags :=
        if cursor.currentIntroducesPatchUpsertFlag then #[2] else #[]
    }
    activationCount := cursor.activationCount
    matchedCommands := cursor.matchedCommands
  }

private def executeTimeline
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (delivery : QueryBoundary.Delivery)
    (initialCursor : Cursor State) (timeline : History.Timeline) :
    Except (Error FrontendError) (OpenExecution State) := do
  let chunks ← match TaskChunk.fromTimeline timeline with
    | .ok chunks => pure chunks
    | .error error => throw (.taskChunk error)
  validateChunks timeline chunks
  let cursor ← applyChunks temporalNamespace task delivery frontend
    chunks.toList initialCursor
  let result ← finishCurrent delivery cursor
  let some queryBoundary := chunks.back?
    | throw .missingCurrentChunk
  pure { result, cursor, timeline, queryBoundary }

private def executeOpen
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) (delivery : QueryBoundary.Delivery) :
    Except (Error FrontendError) (OpenExecution State) := do
  let timeline ← match History.normalize task with
    | .ok timeline => pure timeline
    | .error error => throw (.history error)
  executeTimeline temporalNamespace frontend task delivery {
    state := frontend.initial
    store := Machine.Store.empty
  } timeline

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
      let updateDelivery ← match UpdateBoundary.fromFollowingEvents lookahead
          chunk.events with
        | .ok delivery => pure delivery
        | .error error => throw (.updateDelivery error)
      let cursor ← applyChunk temporalNamespace task delivery updateDelivery
        frontend cursor chunk indexed.markers patches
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
  let store ← match Machine.Store.applyEvents cursor.store events with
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
  let store ← match Machine.Store.applyEvents cursor.store events with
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
    }
    activationCount := cursor.activationCount + 1
    matchedCommands := cursor.matchedCommands
  }

private def closedTask
    (closed : ClosedHistory) (previousStartedEventId : Int64) : WorkflowTask := {
  workflow_execution := some closed.execution
  workflow_type := some closed.workflowType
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
  match SemanticHistory.validateEvents history.events with
  | .ok () => pure ()
  | .error error => throw (.semanticHistory error)
  let delivery ← match QueryBoundary.extract task with
    | .ok delivery => pure delivery
    | .error error => throw (.queryDelivery error)
  pure delivery

/--
Replay one fully paginated, open Workflow Task and produce only the wire
Commands and query results belonging to its current activation.
-/
def run
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) :
    Except (Error FrontendError) (Result State) := do
  let delivery ← prepareFullTask task
  if delivery.legacy then
    return ← runQuerySnapshot temporalNamespace frontend task delivery
  pure (← executeOpen temporalNamespace frontend task delivery).result

/--
Execute a complete open History once and retain its deterministic state for a
subsequent incremental poll. Direct legacy-query snapshots are intentionally
outside the retained-session protocol.
-/
def startSession
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) :
    Except (Error FrontendError) (SessionResult State FrontendError) := do
  let delivery ← prepareFullTask task
  if delivery.legacy then
    throw .retainedLegacyQuery
  let identity ← taskIdentity temporalNamespace task
  let executed ← executeOpen temporalNamespace frontend task delivery
  let some continuation := executed.timeline.continuation?
    | throw .missingSessionContinuation
  pure {
    toResult := executed.result
    session := {
      temporalNamespace
      execution := identity.execution
      workflowType := identity.workflowType
      continuation
      cursor := executed.cursor
      queryBoundary := executed.queryBoundary
      frontend
    }
  }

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
  validateSessionIdentity temporalNamespace task session
  let delivery ← match QueryBoundary.extract task with
    | .ok delivery => pure delivery
    | .error error => throw (.queryDelivery error)
  unless delivery.legacy do
    throw .missingRetainedLegacyQuery
  let incrementalEvents := task.history.map (·.events) |>.getD #[]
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
def advanceSession
    (temporalNamespace : String)
    (session : Session State FrontendError)
    (task : WorkflowTask) :
    Except (Error FrontendError) (SessionResult State FrontendError) := do
  unless task.next_page_token.isEmpty do
    throw (.incompleteHistory task.next_page_token.size)
  let some history := task.history
    | throw (.history .missingHistory)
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
  let executed ← executeTimeline temporalNamespace session.frontend task delivery
    session.cursor.beginIncremental timeline
  let some continuation := executed.timeline.continuation?
    | throw .missingSessionContinuation
  pure {
    toResult := executed.result
    session := {
      session with
      continuation
      cursor := executed.cursor
      queryBoundary := executed.queryBoundary
    }
  }

end Temporal.Workflow.Engine
