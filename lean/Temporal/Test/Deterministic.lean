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

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "DeterministicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled : Event := {
  event 2 Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 })
}

private def workflowTaskStarted : Event := {
  event 3 Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000, nanos := 7 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := 2
  })
}

private def workflowTaskCompleted : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
  })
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

private def directQueryTask : Engine.WorkflowTask := {
  currentTask with
  previous_started_event_id := 3
  started_event_id := 0
  history := some {
    events := #[workflowStarted, workflowTaskScheduled, workflowTaskStarted,
      workflowTaskCompleted]
  }
  query := some { query_type := "state" }
}

private inductive Program where
  | begin
  | beginDetached
  | beginQuiescentCancellation
  | createTimer (seq : Activation.OperationSeq)
  | cancelTimer (seq : Activation.OperationSeq)
  | createDetachedTimer (seq : Activation.OperationSeq)
  | cancelDetachedTimer (seq : Activation.OperationSeq)
  | createQuiescentTimer (seq : Activation.OperationSeq)
  | cancelQuiescentTimer (seq : Activation.OperationSeq)
  | quiesceAfterLocalResolution
  | waitTimer (seq : Activation.OperationSeq)
  | completed (seq : Activation.OperationSeq)
  | failRoot
  | queryCheckpoint
  | completeAfterQuery
  | completeAfterLocalResolution
  | spin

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
  | .beginQuiescentCancellation =>
      .allocateOperation .timer fun seq => .createQuiescentTimer seq
  | .createTimer seq =>
      .emit (.createTimer seq timerAttributes) (.cancelTimer seq)
  | .cancelTimer seq =>
      .emit (.cancelTimer seq) (.waitTimer seq)
  | .createDetachedTimer seq =>
      .emit (.createTimer seq timerAttributes) (.cancelDetachedTimer seq)
  | .cancelDetachedTimer seq =>
      .emit (.cancelTimer seq) (.completed seq)
  | .createQuiescentTimer seq =>
      .emit (.createTimer seq timerAttributes) (.cancelQuiescentTimer seq)
  | .cancelQuiescentTimer seq =>
      .emit (.cancelTimer seq) .quiesceAfterLocalResolution
  | .quiesceAfterLocalResolution =>
      .quiesce .completeAfterLocalResolution
  | .waitTimer seq =>
      .waitTimer seq fun resolution =>
        match resolution with
        | .canceled => .completed seq
        | .fired => .failRoot
  | .completed seq => .complete seq.value
  | .failRoot => .fail { «message» := "root failed" }
  | .queryCheckpoint => .quiesce .completeAfterQuery
  | .completeAfterQuery => .complete 2
  | .completeAfterLocalResolution => .complete 3
  | .spin => .yieldNow .spin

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
      pure (.answered {})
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
  expect (queryResult.result_type == Temporal.Proto.queryResultTypeAnswered &&
      queryResult.answer.isSome)
    "read-only query did not encode a valid answered result"
  expect (!result.completion.forceCreateNewWorkflowTask)
    "completed root requested a spurious follow-up task"

private def testLocalTurnBound : IO Unit := do
  let bounded := { workflowDefinition with maxLocalTurns := 1 }
  match Engine.run "payments" bounded.frontend (currentTask) with
  | .error (.frontendFailure 3 (.localTurnLimitExceeded 1)) => pure ()
  | .error error => fail s!"local-turn bound error changed: {repr error}"
  | .ok _ => fail "local action/resolution work escaped its turn bound"

private def testSchedulerStepBound : IO Unit := do
  let bounded := {
    workflowDefinition with
    start := fun _ => pure Program.spin
    schedulerConfig := { maxSteps := 4 }
    query := none
  }
  match Engine.run "payments" bounded.frontend currentTask with
  | .error (.frontendFailure 3 (.scheduler (.stepLimitExceeded 4))) => pure ()
  | .error error => fail s!"scheduler-step bound error changed: {repr error}"
  | .ok _ => fail "endless deterministic yields escaped the scheduler-step bound"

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

private def testLocalResolutionDoesNotResumeQuiescence : IO Unit := do
  let definition := {
    workflowDefinition with
    start := fun _ => pure Program.beginQuiescentCancellation
    terminal := fun _ => pure (.completeWorkflow {})
    query := none
  }
  let result ← getOk "local resolution resumed explicit quiescence" <|
    Engine.run "payments" definition.frontend currentTask
  expect (!result.finalState.terminalSelected &&
      result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty &&
      result.completion.forceCreateNewWorkflowTask)
    "same-turn Timer cancellation advanced the quiesced continuation"
  let some scheduler := result.finalState.scheduler
    | fail "local-resolution quiescence lost scheduler state"
  expect (scheduler.rootExit.isNone && scheduler.readyCount == 0 &&
      scheduler.quiescent.length == 1)
    "local resolution did not leave the continuation parked for a later activation"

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
  expect (missingResult.result_type == Temporal.Proto.queryResultTypeFailed &&
      missingResult.failure.isSome)
    "missing query handler did not become a failed query result"
  expect (missing.completion.intents.size == 1)
    "failed query prevented Workflow command completion"

  let mixed ← getOk "one failed keyed query poisoned its siblings" <|
    Engine.run "payments" workflowDefinition.frontend mixedQueryTask
  let some answered := mixed.completion.queryResults.get? "state-request"
    | fail "mixed query completion omitted the answered query"
  let some failed := mixed.completion.queryResults.get? "unknown-request"
    | fail "mixed query completion omitted the failed query"
  expect (answered.result_type == Temporal.Proto.queryResultTypeAnswered)
    "valid keyed query changed result type beside a failed query"
  expect (failed.result_type == Temporal.Proto.queryResultTypeFailed)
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

private def querySnapshotDefinition :
    Definition Program Nat DefinitionError := {
  workflowDefinition with
  start := fun _ => pure .queryCheckpoint
  terminal := fun _ => pure (.completeWorkflow {})
  query := some fun scheduler query =>
    if query.name != "state" then
      throw .invalidQuery
    else
      let value := if scheduler.rootExit.isNone then "waiting" else "advanced"
      pure (.answered {
        payloads := #[Payloads.stringPayload value]
      })
}

private def testDirectQueryDoesNotResumeQuiescentWorkflow : IO Unit := do
  let result ← getOk "direct query advanced a quiescent Workflow" <|
    Engine.run "payments" querySnapshotDefinition.frontend directQueryTask
  expect (result.activationCount == 2)
    "direct query did not remain an isolated ancillary activation"
  expect (result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty &&
      !result.completion.forceCreateNewWorkflowTask)
    "direct query emitted ordinary Workflow completion work"
  let some queryResult := result.completion.legacyQueryResult
    | fail "direct query omitted its legacy result"
  let some answer := queryResult.answer
    | fail "direct query omitted its answer payload"
  let answerValue ← match Payloads.stringAt answer.payloads 0 "query result" with
    | .ok value => pure value
    | .error error => fail s!"direct query answer was malformed: {repr error}"
  expect (answerValue == "waiting")
    "direct query observed state after the quiesced continuation resumed"
  let some scheduler := result.finalState.scheduler
    | fail "direct query lost the replayed scheduler"
  expect (scheduler.rootExit.isNone && scheduler.quiescent.length == 1)
    "direct query advanced or removed the replayed quiescent fiber"

private structure SharedState where
  value : Nat
  trace : List String := []
deriving BEq, Repr

private inductive StatefulTestProgram where
  | modify
      (label : String) (amount : Nat) (next : StatefulTestProgram)
  | wait

private def statefulTestDriver :
    Scheduler.StatefulDriver StatefulTestProgram Action.Action Nat SharedState :=
  fun _ _ program => match program with
  | .modify label amount next => .modifyState fun shared =>
      ({
        value := shared.value + amount
        trace := shared.trace ++ [label]
      }, next)
  | .wait => .waitSignal "advance" fun _ =>
      .modify "signal" 100 .wait

private def statefulDefinition :
    StatefulDefinition StatefulTestProgram Nat SharedState DefinitionError := {
  start := fun _ => pure {
    program := .modify "initialized" 1 .wait
    shared := { value := 10 }
  }
  driver := statefulTestDriver
  terminal := fun _ => pure (.completeWorkflow {})
  query := some fun _ shared query =>
    if query.name == "state" then
      pure (.answered {
        payloads := #[Payloads.stringPayload s!"{shared.value}"]
      })
    else
      throw .invalidQuery
  update := some fun _ shared update =>
    match update.request.input.map (·.name) with
    | some "increment" =>
        pure ({
          value := shared.value + 7
          trace := shared.trace ++ ["committed-update"]
        }, .completeSuccess {})
    | some "reject" =>
        pure ({ value := 999, trace := shared.trace ++ ["rejected-update"] },
          .reject (Payloads.failureOf "rejected"))
    | _ => throw .invalidQuery
  updateFailure := fun _ => Payloads.failureOf "invalid stateful update"
}

private def activationEventId (value : Int64) : Activation.EventId :=
  (Activation.EventId.ofInt64? value).getD
    (panic! "invalid activation Event ID")

private def activationTimestamp
    (seconds : Int64) : Activation.WorkflowTimestamp :=
  (Activation.WorkflowTimestamp.ofParts? seconds 0).getD
    (panic! "invalid activation timestamp")

private def statefulActivation
    (startedEventId : Int64) (jobs : Array Activation.Job)
    (replaying : Bool := false) : Except String Activation.WorkflowActivation :=
  match Activation.WorkflowActivation.create? {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "DeterministicWorkflow"
    workflowTaskStartedEventId := some (activationEventId startedEventId)
    timestamp := activationTimestamp startedEventId
    replaying
  } jobs with
  | some activation => pure activation
  | none => throw "invalid stateful test activation"

private def statefulStartJob : Activation.Job := {
  sourceEventId := some (activationEventId 1)
  variant := .startWorkflow {
    originalExecutionRunId := "run-1"
    firstExecutionRunId := "run-1"
    attempt := 1
  }
}

private def statefulUpdate
    (eventId : Int64) (id name : String) : Activation.WorkflowUpdate := {
  requestMessageId := s!"{id}/request"
  protocolInstanceId := id
  sequencingEventId := activationEventId eventId
  request := {
    «meta» := some { update_id := id, identity := "client" }
    input := some { name }
    request_id := s!"{id}-request"
  }
}

private def statefulUpdateJob
    (eventId : Int64) (id name : String) : Activation.Job := {
  sourceEventId := some (activationEventId eventId)
  variant := .updateWorkflow (statefulUpdate eventId id name)
}

private def statefulQueryJob : Activation.Job := {
  sourceEventId := none
  variant := .queryWorkflow {
    id := .request "state-request"
    name := "state"
  }
}

private def getFrontendOk
    (detail : String) :
    Except (Deterministic.Error DefinitionError) α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getActivation
    (detail : String) : Except String Activation.WorkflowActivation →
      IO Activation.WorkflowActivation
  | .ok activation => pure activation
  | .error error => fail s!"{detail}: {error}"

private def queryAnswerString
    (detail : String) (result : Activation.QueryResult) : IO String := do
  let payloads ← match result.outcome with
    | .answered payloads => pure payloads
    | .failed failure => fail s!"{detail}: {failure.«message»}"
  match Payloads.stringAt payloads.payloads 0 detail with
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def testStatefulInitializationUpdatesAndQueries : IO Unit := do
  let frontend := statefulDefinition.frontend
  let initialActivation ← getActivation "stateful initialization" <|
    statefulActivation 1 #[statefulStartJob]
  let initialized ← getFrontendOk "stateful initialization failed" <|
    frontend.activate frontend.initial Machine.Store.empty
      initialActivation
  let some initialShared := initialized.state.shared
    | fail "stateful initialization omitted shared state"
  expect (initialShared == {
      value := 11
      trace := ["initialized"]
    }) "initial state did not persist through the scheduler turn"
  let updateActivation ← getActivation "stateful Update activation" <|
    statefulActivation 4 #[
      statefulUpdateJob 2 "commit" "increment",
      statefulUpdateJob 3 "rollback" "reject",
      statefulQueryJob
    ]
  let turn ← getFrontendOk "stateful Update activation failed" <|
    frontend.activate initialized.state initialized.store updateActivation
  let some shared := turn.state.shared
    | fail "stateful Update activation omitted shared state"
  expect (shared == {
      value := 18
      trace := ["initialized", "committed-update"]
    }) "Update commit or rejection rollback produced the wrong shared state"
  expect (turn.updateResults.size == 3)
    "stateful synchronous Updates emitted the wrong response sequence"
  let responses : Array Activation.UpdateResponse :=
    turn.updateResults.map (·.response)
  match responses[0]?, responses[1]?, responses[2]? with
  | some Activation.UpdateResponse.accept,
      some (Activation.UpdateResponse.reject failure),
      some (Activation.UpdateResponse.completeSuccess _) =>
      expect (failure.«message» == "rejected")
        "stateful Update rejection lost its failure"
  | _, _, _ => fail "stateful synchronous Update responses changed order"
  let some queryResult := turn.queryResults[0]?
    | fail "stateful post-Update query result was missing"
  expect ((← queryAnswerString "stateful query answer" queryResult) == "18")
    "query did not observe committed state after rejected-state rollback"

private def testInconsistentStatefulInvariant : IO Unit := do
  let frontend := statefulDefinition.frontend
  let initialActivation ← getActivation "stateful invariant setup" <|
    statefulActivation 1 #[statefulStartJob]
  let initialized ← getFrontendOk "stateful invariant setup failed" <|
    frontend.activate frontend.initial Machine.Store.empty
      initialActivation
  let inconsistent := {
    initialized.state with shared := none
  }
  let emptyActivation ← getActivation "stateful invariant activation" <|
    statefulActivation 2 #[]
  match frontend.activate inconsistent initialized.store emptyActivation with
  | .error .inconsistentWorkflowState => pure ()
  | .error error =>
      fail s!"inconsistent stateful invariant returned {repr error}"
  | .ok _ => fail "scheduler state without shared state was accepted"

private def workflowTaskScheduledAt (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 })
}

private def workflowTaskStartedAt
    (eventId scheduledEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000 + eventId, nanos := 0 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowSignaled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "advance"
    identity := "replay-test"
  })
}

private def statefulReplayTask : Engine.WorkflowTask := {
  currentTask ((Std.HashMap.emptyWithCapacity 1).insert "state-request" {
    query_type := "state"
  }) with
  previous_started_event_id := 3
  started_event_id := 7
  history := some { events := #[
    workflowStarted,
    workflowTaskScheduled,
    workflowTaskStarted,
    workflowTaskCompleted,
    workflowSignaled 5,
    workflowTaskScheduledAt 6,
    workflowTaskStartedAt 7 6
  ] }
}

private def testStatefulEngineReplayReconstruction : IO Unit := do
  let result ← getOk "stateful Engine replay failed" <|
    Engine.run "payments" statefulDefinition.frontend statefulReplayTask
  expect (result.activationCount == 2)
    "stateful replay did not process replay and current activations"
  let some shared := result.finalState.shared
    | fail "stateful Engine replay omitted reconstructed state"
  expect (shared == {
      value := 111
      trace := ["initialized", "signal"]
    }) "Engine replay did not reconstruct typed shared state deterministically"
  let some queryResult := result.completion.queryResults.get? "state-request"
    | fail "stateful replay completion omitted its query result"
  let some answer := queryResult.answer
    | fail "stateful replay query omitted its answer"
  let answerValue ← match Payloads.stringAt answer.payloads 0
      "stateful replay query" with
    | .ok value => pure value
    | .error error => fail s!"stateful replay query was malformed: {repr error}"
  expect (answerValue == "111")
    "current query did not observe state reconstructed during replay"

private structure RandomShared where
  draws : Array UInt64 := #[]
deriving BEq, Repr

private inductive RandomProgram where
  | draw
  | record (value : UInt64)
  | allocateTimer (value : UInt64)
  | createTimer (value : UInt64) (seq : Activation.OperationSeq)
  | waitTimer (seq : Activation.OperationSeq)
  | failed

private def randomTimerId (value : UInt64) : String :=
  s!"random-{value}"

private def randomTimerAttributes
    (value : UInt64) : Command.StartTimerAttributes := {
  timer_id := randomTimerId value
  start_to_fire_timeout := some { seconds := 5 }
}

private def randomDriver :
    Scheduler.StatefulDriver RandomProgram Action.Action Unit RandomShared :=
  fun _ _ program => match program with
  | .draw => .randomUInt64 .record
  | .record value => .modifyState fun shared =>
      ({ shared with draws := shared.draws.push value }, .allocateTimer value)
  | .allocateTimer value =>
      .allocateOperation .timer fun seq => .createTimer value seq
  | .createTimer value seq =>
      .emit (.createTimer seq (randomTimerAttributes value)) (.waitTimer seq)
  | .waitTimer seq => .waitTimer seq fun resolution =>
      match resolution with
      | .fired => .draw
      | .canceled => .failed
  | .failed => .fail { «message» := "random replay Timer was canceled" }

private def randomDefinition :
    StatefulDefinition RandomProgram Unit RandomShared DefinitionError := {
  start := fun _ => pure { program := .draw, shared := {} }
  driver := randomDriver
  terminal := fun _ => pure (.completeWorkflow {})
  update := some fun _ shared _ =>
    pure (shared, .completeSuccess {})
}

private def randomValuesForRun (runId : String) : UInt64 × UInt64 :=
  let generator := Temporal.Workflow.Random.Generator.seed <|
    Temporal.Workflow.Random.seedOfRunId runId
  let (first, generator) := generator.nextUInt64
  let (second, _) := generator.nextUInt64
  (first, second)

private def workflowTaskCompletedAt
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskResetAt
    (eventId scheduledEventId startedEventId : Int64)
    (newRunId : String) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
    cause := .WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW
    base_run_id := "run-1"
    new_run_id := newRunId
  })
}

private def timerStartedAt
    (eventId workflowTaskCompletedEventId : Int64)
    (timerId : String) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFiredAt
    (eventId startedEventId : Int64) (timerId : String) : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def resetRunId : String :=
  "reset-run"

private def randomResetHistory : Array Event :=
  let initialValue := (randomValuesForRun "run-1").1
  #[
    workflowStarted,
    workflowTaskScheduled,
    workflowTaskStarted,
    workflowTaskCompletedAt 4 2 3,
    timerStartedAt 5 4 (randomTimerId initialValue),
    timerFiredAt 6 5 (randomTimerId initialValue),
    workflowTaskScheduledAt 7,
    workflowTaskStartedAt 8 7,
    workflowTaskResetAt 9 7 8 resetRunId,
    workflowTaskScheduledAt 10,
    workflowTaskStartedAt 11 10
  ]

private def randomAdvanceHistory : Array Event :=
  let resetValue := (randomValuesForRun resetRunId).1
  #[
    workflowTaskCompletedAt 12 10 11,
    timerStartedAt 13 12 (randomTimerId resetValue),
    timerFiredAt 14 13 (randomTimerId resetValue),
    workflowTaskScheduledAt 15,
    workflowTaskStartedAt 16 15
  ]

private def randomTask
    (events : Array Event) (previousStartedEventId startedEventId : Int64) :
    Engine.WorkflowTask := {
  currentTask with
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := resetRunId
  }
  previous_started_event_id := previousStartedEventId
  started_event_id := startedEventId
  history := some { events }
  queries := {}
}

private def encodeWireCommand
    (detail : String) (command : Engine.WireCommand) : IO ByteArray :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .ok encoded => pure encoded
  | .error _ => fail detail

private def testRandomResetPrecedesUpdateSettlement : IO Unit := do
  let initialSeed := Temporal.Workflow.Random.seedOfRunId "run-1"
  let replacementSeed := Temporal.Workflow.Random.seedOfRunId resetRunId
  let initialActivation ← getActivation "random reset ordering start" <|
    statefulActivation 1 #[{
      sourceEventId := some (activationEventId 1)
      variant := .startWorkflow {
        randomnessSeed := initialSeed
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    }]
  let frontend := randomDefinition.frontend
  let initialized ← getFrontendOk "random reset ordering start failed" <|
    frontend.activate frontend.initial Machine.Store.empty initialActivation
  let orderedActivation ← getActivation "random reset ordering activation" <|
    statefulActivation 5 #[
      {
        sourceEventId := some (activationEventId 2)
        variant := .resolveTimer {
          seq := Activation.OperationSeq.ofNat 1
          resolution := .fired
        }
      },
      statefulUpdateJob 3 "before-reset" "noop",
      {
        sourceEventId := some (activationEventId 4)
        variant := .updateRandomSeed replacementSeed
      }
    ]
  let settled ← getFrontendOk "random reset ordering activation failed" <|
    frontend.activate initialized.state initialized.store orderedActivation
  let some shared := settled.state.shared
    | fail "random reset ordering activation omitted shared state"
  let initialValue := (randomValuesForRun "run-1").1
  let replacementValue := (randomValuesForRun resetRunId).1
  expect (shared.draws == #[initialValue, replacementValue])
    "Update settlement consumed randomness before activation-wide reset reseeding"

private def testRandomResetRetainedReplayEquivalence : IO Unit := do
  let initialValue := (randomValuesForRun "run-1").1
  let (resetFirst, resetSecond) := randomValuesForRun resetRunId
  let started ← getOk "reset randomness retained-session start failed" <|
    Engine.startSession "payments" randomDefinition.frontend <|
      randomTask randomResetHistory 8 11
  let some startedShared := started.finalState.shared
    | fail "reset randomness start omitted shared state"
  expect (startedShared.draws == #[initialValue, resetFirst])
    "reset did not replace the initial random stream before Timer resumption"
  let some startedIntent := started.completion.intents[0]?
    | fail "reset randomness start omitted its current Timer"
  match startedIntent with
  | .startTimer attributes =>
      expect (attributes.timer_id == randomTimerId resetFirst)
        "reset randomness selected the wrong current Timer"
  | _ => fail "reset randomness start emitted the wrong command family"

  let advanced ← getOk "retained randomness advance failed" <|
    Engine.advanceSession "payments" started.session <|
      randomTask randomAdvanceHistory 11 16
  let some advancedShared := advanced.finalState.shared
    | fail "retained randomness advance omitted shared state"
  expect (advancedShared.draws == #[initialValue, resetFirst, resetSecond])
    "retained random stream did not continue from the reset seed"

  let replayed ← getOk "full randomness replay failed" <|
    Engine.run "payments" randomDefinition.frontend <|
      randomTask (randomResetHistory ++ randomAdvanceHistory) 11 16
  let some replayedShared := replayed.finalState.shared
    | fail "full randomness replay omitted shared state"
  expect (replayedShared == advancedShared)
    "retained random state diverged from full replay"
  expect (advanced.completion.commands.size == 1 &&
      replayed.completion.commands.size == 1)
    "random replay comparison produced the wrong current command count"
  let incrementalBytes ← encodeWireCommand
    "retained random Timer did not encode" advanced.completion.commands[0]!
  let replayBytes ← encodeWireCommand
    "full-replay random Timer did not encode" replayed.completion.commands[0]!
  expect (incrementalBytes == replayBytes)
    "retained randomness did not produce byte-identical replay output"
  let some replayIntent := replayed.completion.intents[0]?
    | fail "full randomness replay omitted its current Timer"
  match replayIntent with
  | .startTimer attributes =>
      expect (attributes.timer_id == randomTimerId resetSecond)
        "full randomness replay advanced the wrong stream"
  | _ => fail "full randomness replay emitted the wrong command family"

def runTests : IO Unit := do
  testLocalResolutionReachesOneTerminal
  testLocalTurnBound
  testSchedulerStepBound
  testRootClosureDiscardsUnobservableLocalJobs
  testLocalResolutionDoesNotResumeQuiescence
  testStartErrorsAndPerQueryFailures
  testRootFailureBecomesTerminalIntent
  testDirectQueryDoesNotResumeQuiescentWorkflow
  testStatefulInitializationUpdatesAndQueries
  testInconsistentStatefulInvariant
  testStatefulEngineReplayReconstruction
  testRandomResetPrecedesUpdateSettlement
  testRandomResetRetainedReplayEquivalence
  IO.println "Temporal deterministic Workflow frontend tests passed"

end Temporal.Test.Deterministic

def main : IO Unit :=
  Temporal.Test.Deterministic.runTests
