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
# Pure non-sticky Workflow engine

This module turns one fully paginated Workflow Task poll into a validated
completion.  It reconstructs both frontend and operation-machine state from
the beginning of History on every call.  Task tokens, Worker identity, RPCs,
caching, and sticky execution remain outside this boundary.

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
  let activation ← match ActivationBuilder.build temporalNamespace task chunk
      jobs sideEffects patches with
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
  let activation ← match ActivationBuilder.buildQuerySnapshot
      temporalNamespace task lastReplayChunk delivery.jobs with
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

/--
Replay one fully paginated, open non-sticky Workflow Task and produce only the
wire Commands and query results belonging to its current activation.
-/
def run
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (task : WorkflowTask) :
    Except (Error FrontendError) (Result State) := do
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
  if delivery.legacy then
    return ← runQuerySnapshot temporalNamespace frontend task delivery
  let timeline ← match History.normalize task with
    | .ok timeline => pure timeline
    | .error error => throw (.history error)
  let chunks ← match TaskChunk.fromTimeline timeline with
    | .ok chunks => pure chunks
    | .error error => throw (.taskChunk error)
  validateChunks timeline chunks
  let cursor ← applyChunks temporalNamespace task delivery frontend
    chunks.toList {
      state := frontend.initial
      store := Machine.Store.empty
    }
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
        if cursor.currentIntroducesPatchUpsertFlag then
          #[2]
        else
          #[]
    }
    activationCount := cursor.activationCount
    matchedCommands := cursor.matchedCommands
  }

end Temporal.Workflow.Engine
