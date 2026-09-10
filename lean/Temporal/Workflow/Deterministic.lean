module

public import Temporal.Workflow.Action
public import Temporal.Workflow.Engine
public import Temporal.Workflow.Scheduler
public import Temporal.Payloads
public import Temporal.Api.Sdk.V1.workflow_metadata

public section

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

/-- Canonical generated handler metadata exposed by the reserved metadata Query. -/
abbrev WorkflowMetadataDefinition :=
  _root_.temporal.api.sdk.v1.WorkflowDefinition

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

/-- Program and terminal-value validation for one asynchronous Signal. -/
structure AsyncSignalProgram (Program Result : Type) where
  program : Program
  complete : Result → Except Activation.Failure Unit

/-- Behavior when a Workflow exits while an accepted handler is still running. -/
inductive HandlerUnfinishedPolicy where
  | warnAndAbandon
  | abandon
  deriving BEq, Repr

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
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/--
State-aware asynchronous Update admission. Validation and handler creation
observe the activation-application snapshot by value before newly runnable
routines are driven; only the returned scheduler program can mutate live state.
-/
structure StatefulAsyncUpdateDefinition
    (Program Result Shared DefinitionError : Type) where
  validate :
    Scheduler.Scheduler Program Result → Shared → Activation.WorkflowUpdate →
      Except DefinitionError AsyncUpdateValidation :=
    fun _ _ _ => pure .accept
  start :
    Scheduler.Scheduler Program Result → Shared → Activation.WorkflowUpdate →
      Except DefinitionError (AsyncUpdateProgram Program Result)
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/-- A retained stateless Signal handler constructed from the delivery snapshot. -/
structure AsyncSignalDefinition
    (Program Result DefinitionError : Type) where
  start :
    Scheduler.Scheduler Program Result → Activation.WorkflowSignal →
      Except DefinitionError (AsyncSignalProgram Program Result)
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/-- Stateful retained Signal-handler construction. -/
structure StatefulAsyncSignalDefinition
    (Program Result Shared DefinitionError : Type) where
  start :
    Scheduler.Scheduler Program Result → Shared → Activation.WorkflowSignal →
      Except DefinitionError (AsyncSignalProgram Program Result)
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/-- One accepted Update awaiting its retained scheduler fiber's completion. -/
structure PendingUpdate (Result : Type) where
  fiberId : Scheduler.FiberId
  update : Activation.WorkflowUpdate
  complete : Result → Except Activation.Failure Activation.Payloads
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/-- One delivered Signal whose retained handler lineage has not settled. -/
structure PendingSignal (Result : Type) where
  fiberId : Scheduler.FiberId
  signal : Activation.WorkflowSignal
  complete : Result → Except Activation.Failure Unit
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

abbrev Store := Machine.Store.Store

/-- Persistent deterministic frontend state reconstructed by non-sticky replay. -/
structure StatefulState (Program Result Shared : Type) where
  scheduler : Option (Scheduler.Scheduler Program Result) := none
  /-- Present exactly when `scheduler` is present. -/
  shared : Option Shared := none
  pendingUpdates : List (PendingUpdate Result) := []
  pendingSignals : List (PendingSignal Result) := []
  terminalSelected : Bool := false
  /-- Non-durable warnings produced by the most recent frontend turn. -/
  warnings : Array String := #[]

/-- Persistent deterministic frontend state for stateless definitions. -/
structure State (Program Result : Type) where
  scheduler : Option (Scheduler.Scheduler Program Result) := none
  pendingUpdates : List (PendingUpdate Result) := []
  pendingSignals : List (PendingSignal Result) := []
  terminalSelected : Bool := false
  /-- Non-durable warnings produced by the most recent frontend turn. -/
  warnings : Array String := #[]

/-- Root program and initial typed application state created from Workflow input. -/
structure StatefulStart (Program Shared : Type) where
  program : Program
  shared : Shared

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
  metadata : WorkflowMetadataDefinition := {}
  query : Option
    (Scheduler.Scheduler Program Result → Activation.WorkflowQuery →
      Except DefinitionError Activation.QueryOutcome) := none
  /--
  Synchronous Update handler applied in stable Signal/Update job order before
  newly runnable routines are driven. Every invocation rejects or completes in
  the activation which delivered it.
  -/
  update : Option
    (Scheduler.Scheduler Program Result → Activation.WorkflowUpdate →
      Except DefinitionError UpdateHandlerResult) := none
  /--
  Retained Update admission over the same activation-application snapshot as
  synchronous handlers. When present, it takes precedence over `update`:
  rejection is emitted immediately, while acceptance enqueues the returned
  program.
  -/
  asyncUpdate : Option
    (AsyncUpdateDefinition Program Result DefinitionError) := none
  /-- Concurrent retained handler for delivered Signals. -/
  asyncSignal : Option
    (AsyncSignalDefinition Program Result DefinitionError) := none
  queryFailure : DefinitionError → Activation.Failure :=
    fun _ => Payloads.failureOf "Workflow query handler failed"
  updateFailure : DefinitionError → Activation.Failure :=
    fun _ => Payloads.failureOf "Workflow update handler failed"
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100

/--
A deterministic Workflow definition with typed application state. State is
threaded through scheduler steps and persisted in replay state; query and
validation callbacks receive snapshots and cannot replace it.
-/
structure StatefulDefinition
    (Program Result Shared DefinitionError : Type) where
  start :
    Activation.WorkflowStart →
      Except DefinitionError (StatefulStart Program Shared)
  driver : Scheduler.StatefulDriver Program Action.Action Result Shared
  driverForActivation : Option
    (Activation.WorkflowActivation →
      Scheduler.StatefulDriver Program Action.Action Result Shared) := none
  terminal : Result → Except DefinitionError Command.Intent
  metadata : WorkflowMetadataDefinition := {}
  query : Option
    (Scheduler.Scheduler Program Result → Shared → Activation.WorkflowQuery →
      Except DefinitionError Activation.QueryOutcome) := none
  /--
  A successful completion commits the returned replacement state atomically.
  Rejection and callback failure retain the prior state because rejected
  Updates are not durable replay events.
  -/
  update : Option
    (Scheduler.Scheduler Program Result → Shared → Activation.WorkflowUpdate →
      Except DefinitionError (Shared × UpdateHandlerResult)) := none
  asyncUpdate : Option
    (StatefulAsyncUpdateDefinition Program Result Shared DefinitionError) := none
  asyncSignal : Option
    (StatefulAsyncSignalDefinition Program Result Shared DefinitionError) := none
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
  | inconsistentWorkflowState
  | scheduler (error : Scheduler.Error)
  | action (error : Action.Error)
  | sideEffectLedgerSequenceMismatch (expected actual : Nat)
  | sideEffectLedgerConsumptionMismatch (expectedNext actualNext : Nat)
  | mutableSideEffectLedgerConsumptionMismatch
      (expectedNext actualNext : Nat)
  | invalidQuerySnapshotActivation
      (hasWorkflowStart : Bool)
      (nonQueryJobs sideEffects patches mutableSideEffects : Nat)
  | invalidLocalActivityResumeJob
  | unknownRetainedHandlerExit (fiberId : Scheduler.FiberId)
  | signalHandlerFailed (name detail : String)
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

/-- Core applies reset reseeding before dispatching any activation job. -/
private def activationRandomnessSeed?
    (jobs : Array Activation.Job) : Option UInt64 :=
  jobs.findSome? fun job => match job.variant with
    | .updateRandomSeed randomnessSeed => some randomnessSeed
    | _ => none

private def initializeScheduler
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (state : StatefulState Program Result Shared)
    (start : Option Activation.WorkflowStart) :
    Except (Error DefinitionError)
      (Scheduler.Scheduler Program Result × Shared) := do
  match state.scheduler, state.shared, start with
  | none, none, none => throw .missingWorkflowStart
  | some _, some _, some _ => throw .workflowStartAfterInitialization
  | some scheduler, some shared, none => pure (scheduler, shared)
  | none, none, some start =>
      let initialized ← match definition.start start with
        | .ok initialized => pure initialized
        | .error error => throw (.definition error)
      pure (Scheduler.Scheduler.create initialized.program start.randomnessSeed
          start.lastCompletionResult start.continuedFailure
          (start.properties.searchAttributes.getD {})
          (start.properties.memo.getD {}),
        initialized.shared)
  | _, _, _ => throw .inconsistentWorkflowState

private structure Settled (Program Result Shared : Type) where
  scheduler : Scheduler.Scheduler Program Result
  shared : Shared
  store : Store
  outcome : Scheduler.Outcome Result
  logs : Array Temporal.Logging.Event := #[]

private def settleLoop
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (driver : Scheduler.StatefulDriver Program Action.Action Result Shared)
    (limit : Nat) :
    Nat → Scheduler.Scheduler Program Result → Shared → Store →
      Array Temporal.Logging.Event →
      Except (Error DefinitionError) (Settled Program Result Shared)
  | 0, _, _, _, _ => throw (.localTurnLimitExceeded limit)
  | remaining + 1, scheduler, shared, store, logs => do
      let run ← match scheduler.runStateful shared driver
          definition.schedulerConfig with
        | .ok run => pure run
        | .error error => throw (.scheduler error)
      let logs := logs ++ Action.logs run.actions
      let store ← match Action.applyAll store run.actions with
        | .ok store => pure store
        | .error error => throw (.action error)
      let drained := Machine.Store.drainJobs store
      if drained.jobs.isEmpty then
        pure {
          scheduler := run.scheduler
          shared := run.shared
          store := drained.store
          outcome := run.outcome
          logs
        }
      else
        match run.outcome with
        | .completed _ =>
            -- Root closure makes local resolutions unobservable.  Draining
            -- them keeps the Store quiescent without feeding jobs to a
            -- scheduler which correctly rejects work after root closure.
            pure {
              scheduler := run.scheduler
              shared := run.shared
              store := drained.store
              outcome := run.outcome
              logs
            }
        | .blocked | .quiescent =>
            let scheduler ← match run.scheduler.ingestActivationJobs
                drained.jobs with
              | .ok scheduler => pure scheduler
              | .error error => throw (.scheduler error)
            settleLoop definition driver limit remaining scheduler run.shared
              drained.store logs

private def settle
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (driver : Scheduler.StatefulDriver Program Action.Action Result Shared)
    (scheduler : Scheduler.Scheduler Program Result)
    (shared : Shared)
    (store : Store) :
    Except (Error DefinitionError) (Settled Program Result Shared) :=
  settleLoop definition driver definition.maxLocalTurns
    definition.maxLocalTurns scheduler shared store #[]

private def sortedInteractionDefinitions
    (definitions : Array
      _root_.temporal.api.sdk.v1.WorkflowInteractionDefinition) :
    Array _root_.temporal.api.sdk.v1.WorkflowInteractionDefinition :=
  (definitions.toList.mergeSort fun left right => left.name < right.name).toArray

private def metadataQueryOutcome
    (definition : WorkflowMetadataDefinition)
    (scheduler : Scheduler.Scheduler Program Result)
    (workflowType : String) : Activation.QueryOutcome :=
  let reserved : _root_.temporal.api.sdk.v1.WorkflowInteractionDefinition := {
    name := "__temporal_workflow_metadata"
    description := "Metadata about the workflow"
  }
  let metadata : _root_.temporal.api.sdk.v1.WorkflowMetadata := {
    definition := some {
      type := workflowType
      query_definitions := sortedInteractionDefinitions
        ((definition.query_definitions.filter
          (·.name != "__temporal_workflow_metadata")).push reserved)
      signal_definitions := sortedInteractionDefinitions
        definition.signal_definitions
      update_definitions := sortedInteractionDefinitions
        definition.update_definitions
    }
    current_details := scheduler.currentDetails
  }
  match _root_.temporal.api.sdk.v1.WorkflowMetadata.encode metadata with
  | .ok data => .answered {
      payloads := #[{
        metadata := ({} : Std.HashMap String ByteArray).insert
          "encoding" "binary/protobuf".toUTF8
        data
      }]
    }
  | .error _ => .failed <| Payloads.failureOf
      "Workflow metadata protobuf encoding failed"

private def answerQuery
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (shared : Shared)
    (workflowType : String)
    (query : Activation.WorkflowQuery) :
    Except (Error DefinitionError) Activation.QueryResult := do
  let outcome := if query.name == "__temporal_workflow_metadata" then
      metadataQueryOutcome definition.metadata scheduler workflowType
    else match definition.query with
      | none => Activation.QueryOutcome.failed <|
          Payloads.failureOf s!"No Workflow query handler is registered for '{query.name}'"
      | some handler =>
          match handler scheduler shared query with
          | .ok outcome => outcome
          | .error error => .failed (definition.queryFailure error)
  pure { id := query.id, outcome }

private def answerQueries
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (shared : Shared)
    (workflowType : String)
    (queries : Array Activation.WorkflowQuery) :
    Except (Error DefinitionError) (Array Activation.QueryResult) :=
  queries.mapM (answerQuery definition scheduler shared workflowType)

private structure SynchronousUpdateAnswer (Shared : Type) where
  shared : Shared
  admission : Activation.UpdateResult
  completion : Option Activation.UpdateResult := none

private def answerUpdate
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (shared : Shared)
    (update : Activation.WorkflowUpdate) :
    SynchronousUpdateAnswer Shared :=
  let updateName := update.request.input.map
    (fun input : _root_.temporal.api.update.v1.Input => input.name)
    |>.getD ""
  let (nextShared, response) := match definition.update with
    | none => (shared, UpdateHandlerResult.reject <|
        Payloads.failureOf
          s!"No Workflow update handler is registered for '{updateName}'")
    | some handler =>
        match handler scheduler shared update with
        | .ok (candidate, response) =>
            match response with
            | .reject _ => (shared, response)
            | .completeSuccess _ | .completeFailure _ =>
                (candidate, response)
        | .error error =>
            (shared, .reject (definition.updateFailure error))
  match response with
  | .reject failure => {
      shared := nextShared
      admission := { update, response := .reject failure }
    }
  | .completeSuccess result => {
      shared := nextShared
      admission := { update, response := .accept }
      completion := some { update, response := .completeSuccess result }
    }
  | .completeFailure failure => {
      shared := nextShared
      admission := { update, response := .accept }
      completion := some { update, response := .completeFailure failure }
    }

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

private def takePendingSignal
    (fiberId : Scheduler.FiberId) :
    List (PendingSignal Result) →
      Option (PendingSignal Result × List (PendingSignal Result))
  | [] => none
  | pending :: rest =>
      if pending.fiberId == fiberId then
        some (pending, rest)
      else
        match takePendingSignal fiberId rest with
        | none => none
        | some (found, remaining) => some (found, pending :: remaining)

private structure AsyncCompletionState (Result : Type) where
  updates : List (PendingUpdate Result)
  signals : List (PendingSignal Result)
  results : Array Activation.UpdateResult := #[]

private def completeAsyncHandler
    (state : AsyncCompletionState Result)
    (finished : Scheduler.RetainedFiberExit Result) :
    Except (Error DefinitionError) (AsyncCompletionState Result) := do
  match takePendingUpdate finished.fiberId state.updates with
  | some (pending, remaining) =>
      let response := match finished.exit with
        | .failed failure => Activation.UpdateResponse.completeFailure failure
        | .completed result =>
            match pending.complete result with
            | .ok payloads => .completeSuccess payloads
            | .error failure => .completeFailure failure
      pure {
        state with
        updates := remaining
        results := state.results.push { update := pending.update, response }
      }
  | none =>
      let some (pending, remaining) :=
          takePendingSignal finished.fiberId state.signals
        | throw (.unknownRetainedHandlerExit finished.fiberId)
      match finished.exit with
      | .failed failure =>
          throw (.signalHandlerFailed pending.signal.name failure.«message»)
      | .completed result =>
          match pending.complete result with
          | .error failure =>
              throw (.signalHandlerFailed pending.signal.name failure.«message»)
          | .ok () => pure { state with signals := remaining }

private def drainAsyncHandlerCompletions
    (scheduler : Scheduler.Scheduler Program Result)
    (updates : List (PendingUpdate Result))
    (signals : List (PendingSignal Result)) :
    Except (Error DefinitionError)
      (Scheduler.Scheduler Program Result ×
        List (PendingUpdate Result) × List (PendingSignal Result) ×
          Array Activation.UpdateResult) := do
  let (scheduler, exits) := scheduler.drainRetainedExits
  let completed ← exits.foldlM completeAsyncHandler { updates, signals }
  pure (scheduler, completed.updates, completed.signals, completed.results)

private structure ProcessingState (Program Result Shared : Type) where
  scheduler : Scheduler.Scheduler Program Result
  shared : Shared
  store : Store
  pending : List (PendingUpdate Result)
  pendingSignals : List (PendingSignal Result)
  results : Array Activation.UpdateResult := #[]
  synchronousCompletions : Array Activation.UpdateResult := #[]
  outcome : Scheduler.Outcome Result := .blocked
  logs : Array Temporal.Logging.Event := #[]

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
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (driver : Scheduler.StatefulDriver Program Action.Action Result Shared)
    (state : ProcessingState Program Result Shared) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let settled ← settle definition driver state.scheduler state.shared state.store
  let (scheduler, pending, pendingSignals, completed) ←
    drainAsyncHandlerCompletions settled.scheduler state.pending
      state.pendingSignals
  let store ← reserveUpdateResultCommands settled.store completed
  pure {
    state with
    scheduler
    shared := settled.shared
    store
    pending
    pendingSignals
    results := state.results ++ completed
    outcome := settled.outcome
    logs := state.logs ++ settled.logs
  }

private def stageAcceptedUpdate
    (state : ProcessingState Program Result Shared)
    (update : Activation.WorkflowUpdate)
    (accepted : AsyncUpdateProgram Program Result)
    (unfinishedPolicy : HandlerUnfinishedPolicy) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let result : Activation.UpdateResult := { update, response := .accept }
  let store ← reserveUpdateResultCommand state.store result
  let updateName := update.request.input.map
    (fun input : _root_.temporal.api.update.v1.Input => input.name)
    |>.getD ""
  let (scheduler, fiberId) := state.scheduler.enqueueRetained accepted.program
    (some { id := update.protocolInstanceId, name := updateName })
  pure {
    state with
    scheduler
    store
    pending := state.pending ++ [{
      fiberId
      update
      complete := accepted.complete
      unfinishedPolicy
    }]
    results := state.results.push result
  }

private def rejectUpdate
    (state : ProcessingState Program Result Shared)
    (update : Activation.WorkflowUpdate)
    (failure : Activation.Failure) : ProcessingState Program Result Shared := {
  state with results := state.results.push (rejectedResult update failure)
}

private def stageAsyncUpdate
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (handler : StatefulAsyncUpdateDefinition
      Program Result Shared DefinitionError)
    (state : ProcessingState Program Result Shared)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let validation ← if update.replayAccepted then
    pure AsyncUpdateValidation.accept
  else
    match handler.validate state.scheduler state.shared update with
    | .ok validation => pure validation
    | .error error =>
        return rejectUpdate state update (definition.updateFailure error)
  match validation with
  | .reject failure => pure (rejectUpdate state update failure)
  | .accept =>
      let accepted ← match handler.start state.scheduler state.shared update with
        | .ok accepted => pure accepted
        | .error error =>
            if update.replayAccepted then
              throw (.definition error)
            else
              return rejectUpdate state update (definition.updateFailure error)
      stageAcceptedUpdate state update accepted handler.unfinishedPolicy

private def stageAsyncSignal
    (handler : StatefulAsyncSignalDefinition
      Program Result Shared DefinitionError)
    (state : ProcessingState Program Result Shared)
    (signal : Activation.WorkflowSignal) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let accepted ← match handler.start state.scheduler state.shared signal with
    | .ok accepted => pure accepted
    | .error error => throw (.definition error)
  let (scheduler, fiberId) := state.scheduler.enqueueRetained accepted.program
  pure {
    state with
    scheduler
    pendingSignals := state.pendingSignals ++ [{
      fiberId
      signal
      complete := accepted.complete
      unfinishedPolicy := handler.unfinishedPolicy
    }]
  }

private def addSynchronousUpdate
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (state : ProcessingState Program Result Shared)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let answer := answerUpdate definition state.scheduler state.shared update
  let store ← reserveUpdateResultCommand state.store answer.admission
  pure {
    state with
    shared := answer.shared
    store
    results := state.results.push answer.admission
    synchronousCompletions := match answer.completion with
      | some completion => state.synchronousCompletions.push completion
      | none => state.synchronousCompletions
  }

private def publishSynchronousCompletions
    (state : ProcessingState Program Result Shared) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  let store ← reserveUpdateResultCommands state.store
    state.synchronousCompletions
  pure {
    state with
    store
    results := state.results ++ state.synchronousCompletions
    synchronousCompletions := #[]
  }

private def addUpdate
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (state : ProcessingState Program Result Shared)
    (update : Activation.WorkflowUpdate) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) :=
  match definition.asyncUpdate with
  | some handler => stageAsyncUpdate definition handler state update
  | none => addSynchronousUpdate definition state update

private def ingestOrderedJob
    (state : ProcessingState Program Result Shared)
    (job : Activation.Job) :
    Except (Error DefinitionError) (ProcessingState Program Result Shared) := do
  if state.scheduler.rootExit.isSome then
    pure state
  else
    let scheduler ← match state.scheduler.ingestActivationJobs #[job] with
      | .ok scheduler => pure scheduler
      | .error error => throw (.scheduler error)
    let store ← match job.variant with
      | .cancelWorkflow cancellation =>
          match Machine.Store.cancelRootOperations state.store cancellation with
          | .ok store => pure store
          | .error error => throw (.action (.store error))
      | _ => pure state.store
    pure { state with scheduler, store }

private def processPhasedJobs
    (definition : StatefulDefinition Program Result Shared DefinitionError) :
    List Activation.Job → ProcessingState Program Result Shared →
      Except (Error DefinitionError) (ProcessingState Program Result Shared)
  | [], state => pure state
  | job :: rest, state => do
      let state ← match job.variant with
        | .startWorkflow _ | .updateRandomSeed _ | .queryWorkflow _ =>
            pure state
        | .updateWorkflow update => addUpdate definition state update
        | .signalWorkflow signal =>
            match definition.asyncSignal with
            | some handler => stageAsyncSignal handler state signal
            | none => ingestOrderedJob state job
        | _ => ingestOrderedJob state job
      processPhasedJobs definition rest state

private def selectTerminal
    (definition : StatefulDefinition Program Result Shared DefinitionError)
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

private def unfinishedHandlerWarnings
    (terminalWasSelected terminalSelected : Bool)
    (updates : List (PendingUpdate Result))
    (signals : List (PendingSignal Result)) : Array String :=
  if terminalWasSelected || !terminalSelected then
    #[]
  else
    let updateWarning (unfinished : PendingUpdate Result) : List String :=
      if unfinished.unfinishedPolicy == .warnAndAbandon then
        [s!"Workflow exited while Update handler '{unfinished.update.protocolInstanceId}' was still running; the handler was abandoned"]
      else []
    let signalWarning (unfinished : PendingSignal Result) : List String :=
      if unfinished.unfinishedPolicy == .warnAndAbandon then
        [s!"Workflow exited while Signal handler '{unfinished.signal.name}' was still running; the handler was abandoned"]
      else []
    let rec merge : List (PendingUpdate Result) → List (PendingSignal Result) →
        List String
      | [], remaining => remaining.flatMap signalWarning
      | remaining, [] => remaining.flatMap updateWarning
      | update :: remainingUpdates, signal :: remainingSignals =>
          if update.fiberId.value < signal.fiberId.value then
            updateWarning update ++ merge remainingUpdates (signal :: remainingSignals)
          else
            signalWarning signal ++ merge (update :: remainingUpdates) remainingSignals
    (merge updates signals).toArray

private def validateSideEffectSequences :
    Nat → List Activation.SideEffectMarker →
      Except (Error DefinitionError) Nat
  | expected, [] => pure expected
  | expected, marker :: rest => do
      unless marker.sequence == expected do
        throw (.sideEffectLedgerSequenceMismatch expected marker.sequence)
      validateSideEffectSequences (expected + 1) rest

private def activate
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (state : StatefulState Program Result Shared)
    (store : Store)
    (activation : Activation.WorkflowActivation) :
    Except (Error DefinitionError)
      (Engine.FrontendTurn (StatefulState Program Result Shared)) := do
  let classified ← classifyJobs activation.jobs
  if activation.metadata.workflowTaskStartedEventId.isNone then
    unless !classified.start.isSome && classified.schedulerJobs.isEmpty &&
        classified.updates.isEmpty &&
        activation.sideEffects.isEmpty && activation.patches.isEmpty &&
        activation.mutableSideEffects.isEmpty do
      throw (.invalidQuerySnapshotActivation classified.start.isSome
        classified.schedulerJobs.size activation.sideEffects.size
        activation.patches.size activation.mutableSideEffects.size)
    let some scheduler := state.scheduler
      | throw .missingWorkflowStart
    let some shared := state.shared
      | throw .inconsistentWorkflowState
    let queryResults ← answerQueries definition scheduler shared
      activation.metadata.workflowType
      classified.queries
    return {
      state
      store
      queryResults
      forceCreateNewWorkflowTask := false
    }
  let (scheduler, shared) ←
    initializeScheduler definition state classified.start
  let scheduler := match activationRandomnessSeed? activation.jobs with
    | some randomnessSeed =>
        scheduler.replaceRandomnessSeed randomnessSeed
    | none => scheduler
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
  let processed ← processPhasedJobs definition
      (Activation.jobsInCorePhaseOrder activation.jobs).toList {
      scheduler
      shared
      store
      pending := state.pendingUpdates
      pendingSignals := state.pendingSignals
    }
  let processed ← publishSynchronousCompletions processed
  let processed := {
    processed with
    scheduler := (boundary.resume processed.scheduler).prioritizeRetainedRoots
      processed.scheduler.retainedRoots
  }
  let settled ← settleProcessing definition driver processed
  if activation.metadata.replaying then
    unless settled.scheduler.nextSideEffectValue == expectedSideEffectEnd do
      throw (.sideEffectLedgerConsumptionMismatch expectedSideEffectEnd
        settled.scheduler.nextSideEffectValue)
    let expectedMutableSideEffectEnd := activation.mutableSideEffects.size + 1
    unless settled.scheduler.nextMutableSideEffectMarkerSequence ==
        expectedMutableSideEffectEnd do
      throw (.mutableSideEffectLedgerConsumptionMismatch
        expectedMutableSideEffectEnd
        settled.scheduler.nextMutableSideEffectMarkerSequence)
  let queryResults ← answerQueries definition settled.scheduler settled.shared
    activation.metadata.workflowType
    classified.queries
  let (store, terminalSelected) ← selectTerminal definition
    state.terminalSelected settled.store settled.outcome
  let forceCreateNewWorkflowTask := match settled.outcome with
    | .quiescent => true
    | .blocked | .completed _ => false
  pure {
    state := {
      scheduler := some settled.scheduler
      shared := some settled.shared
      pendingUpdates := if terminalSelected then [] else settled.pending
      pendingSignals := if terminalSelected then [] else settled.pendingSignals
      terminalSelected
      warnings := unfinishedHandlerWarnings state.terminalSelected
        terminalSelected settled.pending settled.pendingSignals
    }
    store
    queryResults
    updateResults := settled.results
    logs := settled.logs
    forceCreateNewWorkflowTask
  }

private def isLocalActivityResumeJob (job : Activation.Job) : Bool :=
  match job.variant with
  | .advanceWorkflowTime _ | .resolveLocalActivity _ => true
  | _ => false

/-- Continue the same logical activation after worker-local execution. -/
private def resumeLocal
    (definition : StatefulDefinition Program Result Shared DefinitionError)
    (state : StatefulState Program Result Shared)
    (store : Store)
    (activation : Activation.WorkflowActivation)
    (jobs : Array Activation.Job) :
    Except (Error DefinitionError)
      (Engine.FrontendTurn (StatefulState Program Result Shared)) := do
  unless jobs.all isLocalActivityResumeJob do
    throw .invalidLocalActivityResumeJob
  let some scheduler := state.scheduler
    | throw .missingWorkflowStart
  let some shared := state.shared
    | throw .inconsistentWorkflowState
  let driver := match definition.driverForActivation with
    | some select => select activation
    | none => definition.driver
  let processed ← processPhasedJobs definition
      (Activation.jobsInCorePhaseOrder jobs).toList {
    scheduler
    shared
    store
    pending := state.pendingUpdates
    pendingSignals := state.pendingSignals
  }
  let processed ← publishSynchronousCompletions processed
  let settled ← settleProcessing definition driver processed
  let (store, terminalSelected) ← selectTerminal definition
    state.terminalSelected settled.store settled.outcome
  let forceCreateNewWorkflowTask := match settled.outcome with
    | .quiescent => true
    | .blocked | .completed _ => false
  pure {
    state := {
      scheduler := some settled.scheduler
      shared := some settled.shared
      pendingUpdates := if terminalSelected then [] else settled.pending
      pendingSignals := if terminalSelected then [] else settled.pendingSignals
      terminalSelected
      warnings := unfinishedHandlerWarnings state.terminalSelected
        terminalSelected settled.pending settled.pendingSignals
    }
    store
    updateResults := settled.results
    logs := settled.logs
    forceCreateNewWorkflowTask
  }

/-- Expose a stateful deterministic definition through the Engine frontend. -/
def StatefulDefinition.frontend
    (definition : StatefulDefinition Program Result Shared DefinitionError) :
    Engine.Frontend
      (StatefulState Program Result Shared) (Error DefinitionError) := {
  initial := {}
  activate := activate definition
  resumeLocal := some (resumeLocal definition)
}

private def AsyncUpdateDefinition.toStateful
    (definition : AsyncUpdateDefinition Program Result DefinitionError) :
    StatefulAsyncUpdateDefinition Program Result Unit DefinitionError := {
  validate := fun scheduler _ update => definition.validate scheduler update
  start := fun scheduler _ update => definition.start scheduler update
  unfinishedPolicy := definition.unfinishedPolicy
}

private def AsyncSignalDefinition.toStateful
    (definition : AsyncSignalDefinition Program Result DefinitionError) :
    StatefulAsyncSignalDefinition Program Result Unit DefinitionError := {
  start := fun scheduler _ signal => definition.start scheduler signal
  unfinishedPolicy := definition.unfinishedPolicy
}

/-- Lift a legacy stateless definition into the typed-state execution core. -/
def Definition.toStateful
    (definition : Definition Program Result DefinitionError) :
    StatefulDefinition Program Result Unit DefinitionError := {
  metadata := definition.metadata
  start := fun start => do
    pure { program := ← definition.start start, shared := () }
  driver := definition.driver.toStateful
  driverForActivation := definition.driverForActivation.map fun select activation =>
    (select activation).toStateful
  terminal := definition.terminal
  query := definition.query.map fun handler scheduler _ query =>
    handler scheduler query
  update := definition.update.map fun handler scheduler _ update => do
    pure ((), ← handler scheduler update)
  asyncUpdate := definition.asyncUpdate.map (·.toStateful)
  asyncSignal := definition.asyncSignal.map (·.toStateful)
  queryFailure := definition.queryFailure
  updateFailure := definition.updateFailure
  schedulerConfig := definition.schedulerConfig
  maxLocalTurns := definition.maxLocalTurns
}

/-- Expose a backwards-compatible stateless definition through the same core. -/
def Definition.frontend
    (definition : Definition Program Result DefinitionError) :
    Engine.Frontend (State Program Result) (Error DefinitionError) := {
  initial := {}
  activate := fun state store activation => do
    let stateful : StatefulState Program Result Unit := {
      scheduler := state.scheduler
      shared := state.scheduler.map fun _ => ()
      pendingUpdates := state.pendingUpdates
      pendingSignals := state.pendingSignals
      terminalSelected := state.terminalSelected
      warnings := state.warnings
    }
    let turn ← activate definition.toStateful stateful store activation
    pure {
      state := {
        scheduler := turn.state.scheduler
        pendingUpdates := turn.state.pendingUpdates
        pendingSignals := turn.state.pendingSignals
        terminalSelected := turn.state.terminalSelected
        warnings := turn.state.warnings
      }
      store := turn.store
      queryResults := turn.queryResults
      updateResults := turn.updateResults
      logs := turn.logs
      forceCreateNewWorkflowTask := turn.forceCreateNewWorkflowTask
    }
  resumeLocal := some fun state store activation jobs => do
    let stateful : StatefulState Program Result Unit := {
      scheduler := state.scheduler
      shared := state.scheduler.map fun _ => ()
      pendingUpdates := state.pendingUpdates
      pendingSignals := state.pendingSignals
      terminalSelected := state.terminalSelected
      warnings := state.warnings
    }
    let turn ← resumeLocal definition.toStateful stateful store activation jobs
    pure {
      state := {
        scheduler := turn.state.scheduler
        pendingUpdates := turn.state.pendingUpdates
        pendingSignals := turn.state.pendingSignals
        terminalSelected := turn.state.terminalSelected
        warnings := turn.state.warnings
      }
      store := turn.store
      queryResults := turn.queryResults
      updateResults := turn.updateResults
      logs := turn.logs
      forceCreateNewWorkflowTask := turn.forceCreateNewWorkflowTask
    }
}

end Temporal.Workflow.Deterministic
