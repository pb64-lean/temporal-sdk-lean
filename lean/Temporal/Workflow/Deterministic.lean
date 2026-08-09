import Temporal.Workflow.Action
import Temporal.Workflow.Engine
import Temporal.Workflow.Scheduler
import Temporal.Payloads

/-!
# Deterministic Workflow frontend adapter

This module connects the pure fiber scheduler to the non-sticky Workflow
engine.  A definition constructs its root program from the durable Workflow
start job, supplies a pure one-step driver, maps a successful root result to a
terminal intent, and may answer queries through a read-only view of scheduler
state.

Scheduler actions are interpreted by the retained machine store in FIFO order.
Any local machine resolutions are drained, re-ingested at the same Workflow
timestamp, and run synchronously to a fixed point.  A separate local-turn
bound prevents an action/resolution cycle from monopolizing a Workflow Task.
-/

namespace Temporal.Workflow.Deterministic

open Temporal.Workflow

/-- Terminal result of a synchronous Workflow Update handler. -/
inductive UpdateHandlerResult where
  | reject (failure : Activation.Failure)
  | completeSuccess (result : Activation.Payloads := {})
  | completeFailure (failure : Activation.Failure)

/-- Validation result for a newly admitted asynchronous Workflow Update. -/
inductive AsyncUpdateValidation where
  | accept
  | reject (failure : Activation.Failure)

/-- Program and result conversion for one accepted asynchronous Update. -/
structure AsyncUpdateProgram (Program Result : Type) where
  program : Program
  complete : Result → Except Activation.Failure Activation.Payloads

/--
Separate validator and handler construction for asynchronous Updates. Replay
skips `validate` for requests whose acceptance is already in History, while
still reconstructing the exact handler program through `start`.
-/
structure AsyncUpdateDefinition
    (Program Result DefinitionError : Type) where
  validate :
    Scheduler.Scheduler Program Result → Activation.WorkflowUpdate →
      Except DefinitionError AsyncUpdateValidation :=
    fun _ _ => pure .accept
  start :
    Scheduler.Scheduler Program Result → Activation.WorkflowUpdate →
      Except DefinitionError (AsyncUpdateProgram Program Result)

/-- One accepted Update awaiting its retained scheduler fiber's completion. -/
structure PendingUpdate (Result : Type) where
  fiberId : Scheduler.FiberId
  update : Activation.WorkflowUpdate
  complete : Result → Except Activation.Failure Activation.Payloads

abbrev Store := Machine.Store.Store

/-- Persistent deterministic frontend state reconstructed by non-sticky replay. -/
structure State (Program Result : Type) where
  scheduler : Option (Scheduler.Scheduler Program Result) := none
  pendingUpdates : List (PendingUpdate Result) := []
  terminalSelected : Bool := false

/--
A language-neutral deterministic Workflow definition.  Query handlers receive
the settled scheduler by value and cannot return a replacement, making their
state access read-only at this boundary.
-/
structure Definition (Program Result DefinitionError : Type) where
  start : Activation.WorkflowStart → Except DefinitionError Program
  driver : Scheduler.Driver Program Action.Action Result
  driverForActivation : Option
    (Activation.WorkflowActivation →
      Scheduler.Driver Program Action.Action Result) := none
  terminal : Result → Except DefinitionError Command.Intent
  query : Option
    (Scheduler.Scheduler Program Result → Activation.WorkflowQuery →
      Except DefinitionError Activation.QueryOutcome) := none
  /--
  Synchronous Update handler over the settled deterministic snapshot. Every
  invocation rejects or completes in the activation which delivered it.
  -/
  update : Option
    (Scheduler.Scheduler Program Result → Activation.WorkflowUpdate →
      Except DefinitionError UpdateHandlerResult) := none
  /--
  Retained Update admission over the same settled snapshot as synchronous
  handlers. When present, it takes precedence over `update`: rejection is
  emitted immediately, while acceptance enqueues the returned program.
  -/
  asyncUpdate : Option
    (AsyncUpdateDefinition Program Result DefinitionError) := none
  queryFailure : DefinitionError → Activation.Failure :=
    fun _ => Payloads.failureOf "Workflow query handler failed"
  updateFailure : DefinitionError → Activation.Failure :=
    fun _ => Payloads.failureOf "Workflow update handler failed"
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100

inductive Error (DefinitionError : Type) where
  | definition (error : DefinitionError)
  | missingWorkflowStart
  | duplicateWorkflowStart
  | workflowStartAfterInitialization
  | scheduler (error : Scheduler.Error)
  | action (error : Action.Error)
  | sideEffectLedgerSequenceMismatch (expected actual : Nat)
  | sideEffectLedgerConsumptionMismatch (expectedNext actualNext : Nat)
  | invalidQuerySnapshotActivation
      (hasWorkflowStart : Bool) (nonQueryJobs sideEffects patches : Nat)
  | unknownRetainedUpdateExit (fiberId : Scheduler.FiberId)
  | localTurnLimitExceeded (limit : Nat)
deriving Repr

private structure ClassifiedJobs where
  start : Option Activation.WorkflowStart := none
  schedulerJobs : Array Activation.Job := #[]
  queries : Array Activation.WorkflowQuery := #[]
  updates : Array Activation.WorkflowUpdate := #[]

private def classifyOne
    (classified : ClassifiedJobs) (job : Activation.Job) :
    Except (Error DefinitionError) ClassifiedJobs :=
  match job.variant with
  | .startWorkflow start =>
      if classified.start.isSome then
        throw .duplicateWorkflowStart
      else
        pure { classified with start := some start }
  | .queryWorkflow query =>
    pure { classified with queries := classified.queries.push query }
  | .updateWorkflow update =>
    pure { classified with updates := classified.updates.push update }
  | _ =>
      pure {
        classified with
        schedulerJobs := classified.schedulerJobs.push job
      }

private def classifyJobs
    (jobs : Array Activation.Job) :
    Except (Error DefinitionError) ClassifiedJobs :=
  jobs.foldlM classifyOne {}

private def initializeScheduler
    (definition : Definition Program Result DefinitionError)
    (state : State Program Result)
    (start : Option Activation.WorkflowStart) :
    Except (Error DefinitionError) (Scheduler.Scheduler Program Result) := do
  match state.scheduler, start with
  | none, none => throw .missingWorkflowStart
  | some _, some _ => throw .workflowStartAfterInitialization
  | some scheduler, none => pure scheduler
  | none, some start =>
      let program ← match definition.start start with
        | .ok program => pure program
        | .error error => throw (.definition error)
      pure (Scheduler.Scheduler.create program)

private structure Settled (Program Result : Type) where
  scheduler : Scheduler.Scheduler Program Result
  store : Store
  outcome : Scheduler.Outcome Result

private def settleLoop
    (definition : Definition Program Result DefinitionError)
    (driver : Scheduler.Driver Program Action.Action Result)
    (limit : Nat) :
    Nat → Scheduler.Scheduler Program Result → Store →
      Except (Error DefinitionError) (Settled Program Result)
  | 0, _, _ => throw (.localTurnLimitExceeded limit)
  | remaining + 1, scheduler, store => do
      let run ← match scheduler.run driver
          definition.schedulerConfig with
        | .ok run => pure run
        | .error error => throw (.scheduler error)
      let store ← match Action.applyAll store run.actions with
        | .ok store => pure store
        | .error error => throw (.action error)
      let drained := Machine.Store.drainJobs store
      if drained.jobs.isEmpty then
        pure {
          scheduler := run.scheduler
          store := drained.store
          outcome := run.outcome
        }
      else
        match run.outcome with
        | .completed _ =>
            -- Root closure makes local resolutions unobservable.  Draining
            -- them keeps the Store quiescent without feeding jobs to a
            -- scheduler which correctly rejects work after root closure.
            pure {
              scheduler := run.scheduler
              store := drained.store
              outcome := run.outcome
            }
        | .blocked | .quiescent =>
            let scheduler ← match run.scheduler.ingestActivationJobs
                drained.jobs with
              | .ok scheduler => pure scheduler
              | .error error => throw (.scheduler error)
            settleLoop definition driver limit remaining scheduler
              drained.store

private def settle
    (definition : Definition Program Result DefinitionError)
    (driver : Scheduler.Driver Program Action.Action Result)
    (scheduler : Scheduler.Scheduler Program Result)
    (store : Store) :
    Except (Error DefinitionError) (Settled Program Result) :=
  settleLoop definition driver definition.maxLocalTurns
    definition.maxLocalTurns scheduler store

private def answerQuery
    (definition : Definition Program Result DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (query : Activation.WorkflowQuery) :
    Except (Error DefinitionError) Activation.QueryResult := do
  let outcome := match definition.query with
    | none => Activation.QueryOutcome.failed <|
        Payloads.failureOf s!"No Workflow query handler is registered for '{query.name}'"
    | some handler =>
        match handler scheduler query with
        | .ok outcome => outcome
        | .error error => .failed (definition.queryFailure error)
  pure { id := query.id, outcome }

private def answerQueries
    (definition : Definition Program Result DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (queries : Array Activation.WorkflowQuery) :
    Except (Error DefinitionError) (Array Activation.QueryResult) :=
  queries.mapM (answerQuery definition scheduler)

private def responseSequence
    (response : UpdateHandlerResult) : Array Activation.UpdateResponse :=
  match response with
  | .reject failure => #[.reject failure]
  | .completeSuccess result => #[.accept, .completeSuccess result]
  | .completeFailure failure => #[.accept, .completeFailure failure]

private def answerUpdate
    (definition : Definition Program Result DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (update : Activation.WorkflowUpdate) : Array Activation.UpdateResult :=
  let response := match definition.update with
    | none => UpdateHandlerResult.reject <|
        Payloads.failureOf s!"No Workflow update handler is registered for '{update.request.input.map (·.name) |>.getD ""}'"
    | some handler =>
        match handler scheduler update with
        | .ok response => response
        | .error error => .reject (definition.updateFailure error)
  (responseSequence response).map fun response => { update, response }

private structure StagedUpdate (Program Result : Type) where
  update : Activation.WorkflowUpdate
  program : Program
  complete : Result → Except Activation.Failure Activation.Payloads

private def rejectedResult
    (update : Activation.WorkflowUpdate)
    (failure : Activation.Failure) : Activation.UpdateResult := {
  update
  response := .reject failure
}

private def takePendingUpdate
    (fiberId : Scheduler.FiberId) :
    List (PendingUpdate Result) →
      Option (PendingUpdate Result × List (PendingUpdate Result))
  | [] => none
  | pending :: rest =>
      if pending.fiberId == fiberId then
        some (pending, rest)
      else
        match takePendingUpdate fiberId rest with
        | none => none
        | some (found, remaining) => some (found, pending :: remaining)

private structure AsyncCompletionState (Result : Type) where
  pending : List (PendingUpdate Result)
  results : Array Activation.UpdateResult := #[]

private def completeAsyncUpdate
    (state : AsyncCompletionState Result)
    (finished : Scheduler.RetainedFiberExit Result) :
    Except (Error DefinitionError) (AsyncCompletionState Result) := do
  let some (pending, remaining) :=
      takePendingUpdate finished.fiberId state.pending
    | throw (.unknownRetainedUpdateExit finished.fiberId)
  let response := match finished.exit with
    | .failed failure => Activation.UpdateResponse.completeFailure failure
    | .completed result =>
        match pending.complete result with
        | .ok payloads => .completeSuccess payloads
        | .error failure => .completeFailure failure
  pure {
    pending := remaining
    results := state.results.push { update := pending.update, response }
  }

private def drainAsyncCompletions
    (scheduler : Scheduler.Scheduler Program Result)
    (pending : List (PendingUpdate Result)) :
    Except (Error DefinitionError)
      (Scheduler.Scheduler Program Result ×
        List (PendingUpdate Result) × Array Activation.UpdateResult) := do
  let (scheduler, exits) := scheduler.drainRetainedExits
  let completed ← exits.foldlM completeAsyncUpdate { pending }
  pure (scheduler, completed.pending, completed.results)

private structure ProcessingState (Program Result : Type) where
  scheduler : Scheduler.Scheduler Program Result
  store : Store
  pending : List (PendingUpdate Result)
  staged : List (StagedUpdate Program Result) := []
  results : Array Activation.UpdateResult := #[]
  outcome : Scheduler.Outcome Result := .blocked

private def reserveUpdateAcceptance
    (store : Store) (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) Store :=
  match Machine.Store.reserveUpdateAcceptance store update.protocolInstanceId with
  | .ok store => pure store
  | .error error => throw (.action (.store error))

private def reserveUpdateCompletion
    (store : Store) (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) Store :=
  match Machine.Store.reserveUpdateCompletion store update.protocolInstanceId with
  | .ok store => pure store
  | .error error => throw (.action (.store error))

private def reserveUpdateResultCommand
    (store : Store) (result : Activation.UpdateResult) :
    Except (Error DefinitionError) Store :=
  match result.response with
  | .accept => reserveUpdateAcceptance store result.update
  | .completeSuccess _ | .completeFailure _ =>
      reserveUpdateCompletion store result.update
  | .reject _ => pure store

private def reserveUpdateResultCommands
    (store : Store) (results : Array Activation.UpdateResult) :
    Except (Error DefinitionError) Store :=
  results.foldlM reserveUpdateResultCommand store

private def settleProcessing
    (definition : Definition Program Result DefinitionError)
    (driver : Scheduler.Driver Program Action.Action Result)
    (state : ProcessingState Program Result) :
    Except (Error DefinitionError) (ProcessingState Program Result) := do
  let settled ← settle definition driver state.scheduler state.store
  let (scheduler, pending, completed) ←
    drainAsyncCompletions settled.scheduler state.pending
  let store ← reserveUpdateResultCommands settled.store completed
  pure {
    state with
    scheduler
    store
    pending
    results := state.results ++ completed
    outcome := settled.outcome
  }

private def stageAcceptedUpdate
    (state : ProcessingState Program Result)
    (update : Activation.WorkflowUpdate)
    (accepted : AsyncUpdateProgram Program Result) :
    Except (Error DefinitionError) (ProcessingState Program Result) := do
  let result : Activation.UpdateResult := { update, response := .accept }
  let store ← reserveUpdateResultCommand state.store result
  pure {
    state with
    store
    staged := state.staged ++ [{
      update
      program := accepted.program
      complete := accepted.complete
    }]
    results := state.results.push result
  }

private def rejectUpdate
    (state : ProcessingState Program Result)
    (update : Activation.WorkflowUpdate)
    (failure : Activation.Failure) : ProcessingState Program Result := {
  state with results := state.results.push (rejectedResult update failure)
}

private def stageAsyncUpdate
    (definition : Definition Program Result DefinitionError)
    (handler : AsyncUpdateDefinition Program Result DefinitionError)
    (state : ProcessingState Program Result)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result) := do
  let validation ← if update.replayAccepted then
    pure AsyncUpdateValidation.accept
  else
    match handler.validate state.scheduler update with
    | .ok validation => pure validation
    | .error error =>
        return rejectUpdate state update (definition.updateFailure error)
  match validation with
  | .reject failure => pure (rejectUpdate state update failure)
  | .accept =>
      let accepted ← match handler.start state.scheduler update with
        | .ok accepted => pure accepted
        | .error error =>
            if update.replayAccepted then
              throw (.definition error)
            else
              return rejectUpdate state update (definition.updateFailure error)
      stageAcceptedUpdate state update accepted

private def addSynchronousUpdate
    (definition : Definition Program Result DefinitionError)
    (state : ProcessingState Program Result)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result) := do
  let results := answerUpdate definition state.scheduler update
  let store ← reserveUpdateResultCommands state.store results
  pure { state with store, results := state.results ++ results }

private def addUpdate
    (definition : Definition Program Result DefinitionError)
    (state : ProcessingState Program Result)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result) :=
  match definition.asyncUpdate with
  | some handler => stageAsyncUpdate definition handler state update
  | none => addSynchronousUpdate definition state update

private def ingestOrderedJob
    (state : ProcessingState Program Result)
    (job : Activation.Job) :
    Except (Error DefinitionError) (ProcessingState Program Result) := do
  if state.scheduler.rootExit.isSome then
    pure state
  else
    let scheduler ← match state.scheduler.ingestActivationJobs #[job] with
      | .ok scheduler => pure scheduler
      | .error error => throw (.scheduler error)
    pure { state with scheduler }

private def processOrderedJobs
    (definition : Definition Program Result DefinitionError)
    (driver : Scheduler.Driver Program Action.Action Result) :
    List Activation.Job → ProcessingState Program Result →
      Except (Error DefinitionError) (ProcessingState Program Result)
  | [], state => pure state
  | job :: rest, state => do
      let state ← match job.variant with
        | .startWorkflow _ | .queryWorkflow _ => pure state
        | .updateWorkflow update => do
            let state ← settleProcessing definition driver state
            addUpdate definition state update
        | _ => ingestOrderedJob state job
      processOrderedJobs definition driver rest state

private def enqueueStagedUpdates
    (state : ProcessingState Program Result) :
    ProcessingState Program Result :=
  if state.scheduler.rootExit.isSome then
    { state with staged := [] }
  else
    let (scheduler, pending) := state.staged.foldl
      (fun (current : Scheduler.Scheduler Program Result ×
          List (PendingUpdate Result)) staged =>
        let (scheduler, fiberId) := current.1.enqueueRetained staged.program
        (scheduler, current.2 ++ [{
          fiberId
          update := staged.update
          complete := staged.complete
        }]))
      (state.scheduler, state.pending)
    { state with scheduler, pending, staged := [] }

private def selectTerminal
    (definition : Definition Program Result DefinitionError)
    (alreadySelected : Bool)
    (store : Store) : Scheduler.Outcome Result →
    Except (Error DefinitionError) (Store × Bool)
  | .blocked | .quiescent => pure (store, alreadySelected)
  | .completed exit =>
      if alreadySelected then
        pure (store, true)
      else do
        let intent ← match exit with
          | .completed result =>
              match definition.terminal result with
              | .ok intent => pure intent
              | .error error => throw (.definition error)
          | .failed failure =>
              pure (.failWorkflow { failure := some failure })
        let store ← match Action.apply store (.selectTerminal intent) with
          | .ok store => pure store
          | .error error => throw (.action error)
        pure (store, true)

private def validateSideEffectSequences :
    Nat → List Activation.SideEffectMarker →
      Except (Error DefinitionError) Nat
  | expected, [] => pure expected
  | expected, marker :: rest => do
      unless marker.sequence == expected do
        throw (.sideEffectLedgerSequenceMismatch expected marker.sequence)
      validateSideEffectSequences (expected + 1) rest

private def activate
    (definition : Definition Program Result DefinitionError)
    (state : State Program Result)
    (store : Store)
    (activation : Activation.WorkflowActivation) :
    Except (Error DefinitionError)
      (Engine.FrontendTurn (State Program Result)) := do
  let classified ← classifyJobs activation.jobs
  if activation.metadata.workflowTaskStartedEventId.isNone then
    unless !classified.start.isSome && classified.schedulerJobs.isEmpty &&
        classified.updates.isEmpty &&
        activation.sideEffects.isEmpty && activation.patches.isEmpty do
      throw (.invalidQuerySnapshotActivation classified.start.isSome
        classified.schedulerJobs.size activation.sideEffects.size
        activation.patches.size)
    let some scheduler := state.scheduler
      | throw .missingWorkflowStart
    let queryResults ← answerQueries definition scheduler classified.queries
    return {
      state
      store
      queryResults
      forceCreateNewWorkflowTask := false
    }
  let scheduler ← initializeScheduler definition state classified.start
  let scheduler := scheduler.observePatches activation.patches
  let boundary ← match scheduler.beginActivationAt
      activation.metadata.timestamp with
    | .ok boundary => pure boundary
    | .error error => throw (.scheduler error)
  let scheduler := boundary.scheduler
  let driver := match definition.driverForActivation with
    | some select => select activation
    | none => definition.driver
  let sideEffectStart := scheduler.nextSideEffectValue
  let expectedSideEffectEnd ← validateSideEffectSequences sideEffectStart
    activation.sideEffects.toList
  let processed ← processOrderedJobs definition driver activation.jobs.toList {
      scheduler
      store
      pending := state.pendingUpdates
    }
  let processed := {
    processed with
    scheduler := processed.scheduler.resumePriorQuiescence
      boundary.priorQuiescent
  }
  let beforeHandlers ← settleProcessing definition driver processed
  let hadStaged := !beforeHandlers.staged.isEmpty &&
    beforeHandlers.scheduler.rootExit.isNone
  let withHandlers := enqueueStagedUpdates beforeHandlers
  let settled ← if hadStaged then
    settleProcessing definition driver withHandlers
  else
    pure withHandlers
  if activation.metadata.replaying then
    unless settled.scheduler.nextSideEffectValue == expectedSideEffectEnd do
      throw (.sideEffectLedgerConsumptionMismatch expectedSideEffectEnd
        settled.scheduler.nextSideEffectValue)
  let queryResults ← answerQueries definition settled.scheduler
    classified.queries
  let (store, terminalSelected) ← selectTerminal definition
    state.terminalSelected settled.store settled.outcome
  let forceCreateNewWorkflowTask := match settled.outcome with
    | .quiescent => true
    | .blocked | .completed _ => false
  pure {
    state := {
      scheduler := some settled.scheduler
      pendingUpdates := if terminalSelected then [] else settled.pending
      terminalSelected
    }
    store
    queryResults
    updateResults := settled.results
    forceCreateNewWorkflowTask
  }

/-- Expose a deterministic definition through the pure Engine frontend seam. -/
def Definition.frontend
    (definition : Definition Program Result DefinitionError) :
    Engine.Frontend (State Program Result) (Error DefinitionError) := {
  initial := {}
  activate := activate definition
}

end Temporal.Workflow.Deterministic
