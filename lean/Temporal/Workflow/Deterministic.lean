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

abbrev Store := Machine.Store.Store

/-- Persistent deterministic frontend state reconstructed by non-sticky replay. -/
structure State (Program Result : Type) where
  scheduler : Option (Scheduler.Scheduler Program Result) := none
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
    (timestamp : Activation.WorkflowTimestamp)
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
            let scheduler ← match run.scheduler.ingestAt timestamp
                drained.jobs with
              | .ok scheduler => pure scheduler
              | .error error => throw (.scheduler error)
            settleLoop definition driver timestamp limit remaining scheduler
              drained.store

private def settle
    (definition : Definition Program Result DefinitionError)
    (driver : Scheduler.Driver Program Action.Action Result)
    (timestamp : Activation.WorkflowTimestamp)
    (scheduler : Scheduler.Scheduler Program Result)
    (store : Store) :
    Except (Error DefinitionError) (Settled Program Result) :=
  settleLoop definition driver timestamp definition.maxLocalTurns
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

private def answerUpdates
    (definition : Definition Program Result DefinitionError)
    (scheduler : Scheduler.Scheduler Program Result)
    (updates : Array Activation.WorkflowUpdate) :
    Array Activation.UpdateResult :=
  updates.foldl
    (fun results update => results ++ answerUpdate definition scheduler update) #[]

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
  let scheduler ← match scheduler.ingestAt activation.metadata.timestamp
      classified.schedulerJobs with
    | .ok scheduler => pure scheduler
    | .error error => throw (.scheduler error)
  let driver := match definition.driverForActivation with
    | some select => select activation
    | none => definition.driver
  let sideEffectStart := scheduler.nextSideEffectValue
  let expectedSideEffectEnd ← validateSideEffectSequences sideEffectStart
    activation.sideEffects.toList
  let settled ← settle definition driver activation.metadata.timestamp
    scheduler store
  if activation.metadata.replaying then
    unless settled.scheduler.nextSideEffectValue == expectedSideEffectEnd do
      throw (.sideEffectLedgerConsumptionMismatch expectedSideEffectEnd
        settled.scheduler.nextSideEffectValue)
  let queryResults ← answerQueries definition settled.scheduler
    classified.queries
  let updateResults := answerUpdates definition settled.scheduler
    classified.updates
  let (store, terminalSelected) ← selectTerminal definition
    state.terminalSelected settled.store settled.outcome
  let forceCreateNewWorkflowTask := match settled.outcome with
    | .quiescent => true
    | .blocked | .completed _ => false
  pure {
    state := {
      scheduler := some settled.scheduler
      terminalSelected
    }
    store
    queryResults
    updateResults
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
