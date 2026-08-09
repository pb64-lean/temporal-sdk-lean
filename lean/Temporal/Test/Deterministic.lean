import Temporal.Workflow.Deterministic

namespace Temporal.Test.Deterministic

open Temporal.Workflow
open Temporal.Workflow.Deterministic

abbrev Event := History.Event

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private inductive DefinitionError where
  | invalidStart
  | invalidTerminal
  | invalidQuery
deriving BEq, DecidableEq, Repr

private abbrev RunError :=
  Engine.Error (Deterministic.Error DefinitionError)

private def getOk (detail : String) : Except RunError α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def event (eventId : Int64) (eventType : Int32) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  workflow_execution_started_event_attributes := some {
    workflow_type := some { name := "DeterministicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  }
}

private def workflowTaskScheduled : Event := {
  event 2 Temporal.Proto.eventWorkflowTaskScheduled with
  workflow_task_scheduled_event_attributes := some { attempt := 1 }
}

private def workflowTaskStarted : Event := {
  event 3 Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000, nanos := 7 }
  workflow_task_started_event_attributes := some {
    scheduled_event_id := 2
  }
}

private abbrev WireQuery := _root_.temporal.api.query.v1.WorkflowQuery

private def currentTask
    (queries : Std.HashMap String WireQuery := {}) : Engine.WorkflowTask := {
  task_token := bytes #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "DeterministicWorkflow" }
  started_event_id := 3
  history := some {
    events := #[workflowStarted, workflowTaskScheduled, workflowTaskStarted]
  }
  queries
}

private def queryTask : Engine.WorkflowTask :=
  currentTask <| (Std.HashMap.emptyWithCapacity 1).insert "state-request" {
    query_type := "state"
  }

private def mixedQueryTask : Engine.WorkflowTask :=
  currentTask <| (Std.HashMap.emptyWithCapacity 2)
    |>.insert "state-request" { query_type := "state" }
    |>.insert "unknown-request" { query_type := "unknown" }

private inductive Program where
  | begin
  | beginDetached
  | createTimer (seq : Activation.OperationSeq)
  | cancelTimer (seq : Activation.OperationSeq)
  | createDetachedTimer (seq : Activation.OperationSeq)
  | cancelDetachedTimer (seq : Activation.OperationSeq)
  | waitTimer (seq : Activation.OperationSeq)
  | completed (seq : Activation.OperationSeq)
  | failRoot

private def timerAttributes : Command.StartTimerAttributes := {
  timer_id := "local-timer"
  start_to_fire_timeout := some { seconds := 10 }
}

private def driver :
    Scheduler.Driver Program Action.Action Nat :=
  fun _ _ program => match program with
  | .begin =>
      .allocateOperation .timer fun seq => .createTimer seq
  | .beginDetached =>
      .allocateOperation .timer fun seq => .createDetachedTimer seq
  | .createTimer seq =>
      .emit (.createTimer seq timerAttributes) (.cancelTimer seq)
  | .cancelTimer seq =>
      .emit (.cancelTimer seq) (.waitTimer seq)
  | .createDetachedTimer seq =>
      .emit (.createTimer seq timerAttributes) (.cancelDetachedTimer seq)
  | .cancelDetachedTimer seq =>
      .emit (.cancelTimer seq) (.completed seq)
  | .waitTimer seq =>
      .waitTimer seq fun resolution =>
        match resolution with
        | .canceled => .completed seq
        | .fired => .failRoot
  | .completed seq => .complete seq.value
  | .failRoot => .fail { «message» := "root failed" }

private def workflowDefinition :
    Definition Program Nat DefinitionError := {
  start := fun start =>
    if start.attempt == 1 then pure .begin else throw .invalidStart
  driver
  terminal := fun operationValue =>
    if operationValue == 1 then pure (.completeWorkflow {})
    else throw .invalidTerminal
  query := some fun scheduler query =>
    if query.name != "state" || scheduler.rootExit.isNone then
      throw .invalidQuery
    else
      pure (.answered none)
  queryFailure := fun
    | .invalidQuery => Payloads.failureOf "unknown Workflow query"
    | _ => Payloads.failureOf "Workflow query definition failed"
  maxLocalTurns := 4
}

private def testLocalResolutionReachesOneTerminal : IO Unit := do
  let result ← getOk "deterministic Engine execution failed" <|
    Engine.run "payments" workflowDefinition.frontend queryTask
  expect (result.activationCount == 1)
    "one current Workflow Task produced multiple public activations"
  expect result.finalState.terminalSelected
    "root completion was not retained in deterministic state"
  let some scheduler := result.finalState.scheduler
    | fail "deterministic state did not retain its scheduler"
  match scheduler.rootExit with
  | some (.completed value) =>
      expect (value == 1)
        "scheduler/store operation allocation lost the global sequence"
  | _ => fail "local Timer cancellation did not complete the root"
  expect (result.completion.intents.size == 1 &&
      result.completion.commands.size == 1)
    "same-turn Timer create/cancel was not elided"
  let some intent := result.completion.intents[0]?
    | fail "terminal intent was missing"
  match intent with
  | .completeWorkflow _ => pure ()
  | _ => fail "root result did not map to Workflow completion"
  let some queryResult := result.completion.queryResults.get? "state-request"
    | fail "read-only query result was not returned"
  expect (queryResult.result_type == 1)
    "read-only query used the wrong wire result variant"
  expect (!result.completion.forceCreateNewWorkflowTask)
    "completed root requested a spurious follow-up task"

private def testLocalTurnBound : IO Unit := do
  let bounded := { workflowDefinition with maxLocalTurns := 1 }
  match Engine.run "payments" bounded.frontend (currentTask) with
  | .error (.frontendFailure 3 (.localTurnLimitExceeded 1)) => pure ()
  | .error error => fail s!"local-turn bound error changed: {repr error}"
  | .ok _ => fail "local action/resolution work escaped its turn bound"

private def testRootClosureDiscardsUnobservableLocalJobs : IO Unit := do
  let detached := {
    workflowDefinition with
    start := fun _ => pure Program.beginDetached
    query := none
  }
  let result ← getOk "root closure retained an unobservable local job" <|
    Engine.run "payments" detached.frontend currentTask
  expect (result.completion.intents.size == 1)
    "detached local cancellation changed terminal command count"
  let some intent := result.completion.intents[0]?
    | fail "detached local cancellation lost the terminal intent"
  match intent with
  | .completeWorkflow _ => pure ()
  | _ => fail "detached local cancellation changed the terminal family"

private def testStartErrorsAndPerQueryFailures : IO Unit := do
  let invalidStart := {
    workflowDefinition with
    start := fun _ => throw DefinitionError.invalidStart
  }
  match Engine.run "payments" invalidStart.frontend currentTask with
  | .error (.frontendFailure 3 (.definition .invalidStart)) => pure ()
  | .error error => fail s!"typed start error changed: {repr error}"
  | .ok _ => fail "a failed start callback initialized the scheduler"

  let noQueries := { workflowDefinition with query := none }
  let missing ← getOk "missing query handler failed the Workflow Task" <|
    Engine.run "payments" noQueries.frontend queryTask
  let some missingResult :=
      missing.completion.queryResults.get? "state-request"
    | fail "missing query handler omitted its per-query result"
  expect (missingResult.result_type == 2 && missingResult.failure.isSome)
    "missing query handler did not become a failed query result"
  expect (missing.completion.intents.size == 1)
    "failed query prevented Workflow command completion"

  let mixed ← getOk "one failed keyed query poisoned its siblings" <|
    Engine.run "payments" workflowDefinition.frontend mixedQueryTask
  let some answered := mixed.completion.queryResults.get? "state-request"
    | fail "mixed query completion omitted the answered query"
  let some failed := mixed.completion.queryResults.get? "unknown-request"
    | fail "mixed query completion omitted the failed query"
  expect (answered.result_type == 1)
    "valid keyed query changed result type beside a failed query"
  expect (failed.result_type == 2)
    "query handler Except.error did not become a failed query result"
  let some queryFailure := failed.failure
    | fail "failed query result omitted its Failure"
  expect (queryFailure.«message» == "unknown Workflow query")
    "query error conversion lost its typed failure detail"
  expect (mixed.completion.intents.size == 1)
    "mixed query results prevented Workflow command completion"

private def failedDefinition :
    Definition Program Nat DefinitionError := {
  workflowDefinition with
  start := fun _ => pure .failRoot
  query := none
}

private def testRootFailureBecomesTerminalIntent : IO Unit := do
  let result ← getOk "root failure did not become a valid completion" <|
    Engine.run "payments" failedDefinition.frontend currentTask
  expect (result.completion.intents.size == 1)
    "root failure produced more than one terminal intent"
  let some intent := result.completion.intents[0]?
    | fail "root failure terminal intent was missing"
  match intent with
  | .failWorkflow attributes =>
      let some failure := attributes.failure
        | fail "root failure terminal intent omitted its Failure"
      expect (failure.«message» == "root failed")
        "root failure detail changed"
  | _ => fail "root failure did not map to FailWorkflow"

def runTests : IO Unit := do
  testLocalResolutionReachesOneTerminal
  testLocalTurnBound
  testRootClosureDiscardsUnobservableLocalJobs
  testStartErrorsAndPerQueryFailures
  testRootFailureBecomesTerminalIntent
  IO.println "Temporal deterministic Workflow frontend tests passed"

end Temporal.Test.Deterministic

def main : IO Unit :=
  Temporal.Test.Deterministic.runTests
