import Temporal.Workflow.API

namespace Temporal.Test.WorkflowAPI

open Temporal.Workflow

abbrev Event := History.Event
abbrev RunError := Engine.Error (Deterministic.Error RegistrationError)

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except RunError α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then
      pure ()
    else
      throw (.payloadCount "workflow input" 0 payloads.payloads.size)
}

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "workflow input" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "workflow input"
}

private def event (eventId : Int64) (eventType : Int32) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted
    (input : Option Activation.Payloads := none) : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  workflow_execution_started_event_attributes := some {
    input
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  }
}

private def workflowSignaled : Event := {
  event 2 Temporal.Proto.eventWorkflowExecutionSignaled with
  workflow_execution_signaled_event_attributes := some {
    signal_name := "ready"
    identity := "sender"
  }
}

private def cancellationRequested : Event := {
  event 3 Temporal.Proto.eventWorkflowExecutionCancelRequested with
  workflow_execution_cancel_requested_event_attributes := some {
    cause := "operator request"
    identity := "operator"
  }
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  workflow_task_scheduled_event_attributes := some { attempt := 1 }
}

private def workflowTaskStarted
    (eventId scheduledEventId seconds : Int64)
    (nanos : Int32 := 0) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos }
  workflow_task_started_event_attributes := some {
    scheduled_event_id := scheduledEventId
  }
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  workflow_task_completed_event_attributes := some {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  }
}

private def childInitiated
    (eventId workflowTaskCompletedEventId : Int64)
    (control : String) : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  start_child_workflow_execution_initiated_event_attributes := some {
    «namespace» := "payments"
    workflow_id := "child-1"
    workflow_type := some { name := "ChildWorkflow" }
    control
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  }
}

private abbrev WireQuery := _root_.temporal.api.query.v1.WorkflowQuery

private def task
    (events : Array Event)
    (startedEventId : Int64)
    (queries : Std.HashMap String WireQuery := {}) : Engine.WorkflowTask := {
  task_token := bytes #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "PublicWorkflow" }
  started_event_id := startedEventId
  history := some { events }
  queries
}

private def firstTask
    (input : Option Activation.Payloads := none) : Engine.WorkflowTask :=
  task #[
    workflowStarted input,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] 3

private def timerAttributes : Command.StartTimerAttributes := {
  timer_id := "timer-1"
  start_to_fire_timeout := some { seconds := 10 }
}

private def activityAttributes : Command.ScheduleActivityAttributes := {
  activity_id := "activity-1"
  activity_type := some { name := "ExampleActivity" }
}

private def childAttributes : Command.StartChildWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "child-1"
  workflow_type := some { name := "ChildWorkflow" }
}

private def signalAttributes : Command.SignalExternalWorkflowAttributes := {
  «namespace» := "payments"
  execution := some {
    workflow_id := "external-1"
    run_id := "external-run"
  }
  signal_name := "wake"
}

private def cancellationAttributes :
    Command.RequestCancelExternalWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "external-2"
  run_id := "external-cancel-run"
}

private def markerAttributes : Command.RecordMarkerAttributes := {
  marker_name := "checkpoint"
}

private def searchAttributes : Command.UpsertSearchAttributes := {}

private def propertiesAttributes :
    Command.ModifyWorkflowPropertiesAttributes := {}

private inductive CommandKind where
  | timer
  | marker
  | activity
  | searchAttributes
  | child
  | properties
  | signal
  | cancellation
  | terminal
  | other
deriving BEq, DecidableEq, Repr

private def commandKind : Command.Intent → CommandKind
  | .startTimer _ => .timer
  | .recordMarker _ => .marker
  | .scheduleActivity _ => .activity
  | .upsertSearchAttributes _ => .searchAttributes
  | .startChildWorkflow _ => .child
  | .modifyWorkflowProperties _ => .properties
  | .signalExternalWorkflow _ => .signal
  | .requestCancelExternalWorkflow _ => .cancellation
  | .completeWorkflow _ | .failWorkflow _ | .cancelWorkflow _ |
      .continueAsNew _ => .terminal
  | _ => .other

private def orderingWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Timer.start timerAttributes
  Workflow.recordMarker markerAttributes
  let _ ← Activity.start .tryCancel activityAttributes
  Workflow.upsertSearchAttributes searchAttributes
  let _ ← Child.start childAttributes
  Workflow.modifyProperties propertiesAttributes
  let _ ← External.signal signalAttributes
  let _ ← External.requestCancellation cancellationAttributes
  Workflow.quiesce

private def orderingRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := orderingWorkflow
}

private def testOperationOrdering : IO Unit := do
  let result ← getOk "public operation ordering failed" <|
    Engine.run "payments" orderingRegistration.frontend firstTask
  expect (result.completion.intents.map commandKind == #[
      .timer, .marker, .activity, .searchAttributes, .child, .properties,
      .signal, .cancellation
    ]) "public operations did not retain Workflow program order"
  let some scheduler := result.finalState.scheduler
    | fail "public frontend did not retain its scheduler"
  expect (scheduler.nextOperationValue == 6)
    "public operations did not share one scheduler allocation sequence"
  expect result.completion.forceCreateNewWorkflowTask
    "explicit quiescence did not request another Workflow Task"

private def invalidMarkerWorkflow (_ : Unit) : Workflow Unit := do
  Workflow.recordMarker {}

private def invalidMarkerRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := invalidMarkerWorkflow
}

private def testImmediateCommandValidation : IO Unit := do
  match Engine.run "payments" invalidMarkerRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.action (.store (.command (.missingIdentity .markerName))))) => pure ()
  | .error error => fail s!"marker-name validation error changed: {repr error}"
  | .ok _ => fail "an unnamed marker bypassed Engine command validation"

private def timeWorkflow (inputValue : String) : Workflow String := do
  let timestamp ← Workflow.now
  Workflow.yieldNow
  let signal ← Workflow.waitSignal "ready"
  let cancellation ← Workflow.waitCancellation
  pure s!"{inputValue}:{timestamp.seconds}:{timestamp.nanos}:{signal.identity}:{cancellation.reason}"

private def timeRegistration : Registered String String := {
  inputCodec := stringCodec
  resultCodec := stringCodec
  workflow := timeWorkflow
  query := some fun scheduler query =>
    if query.name == "logical-time" && scheduler.workflowTime.isSome then
      pure (.answered (some (stringCodec.encode "available")))
    else
      throw "unsupported query"
}

private def timeTask : Engine.WorkflowTask :=
  let queries := (Std.HashMap.emptyWithCapacity 2)
    |>.insert "time-request" { query_type := "logical-time" }
    |>.insert "unknown-request" { query_type := "unknown" }
  task #[
    workflowStarted (some (stringCodec.encode "input")),
    workflowSignaled,
    cancellationRequested,
    workflowTaskScheduled 4,
    workflowTaskStarted 5 4 1_700_000_123 456
  ] 5 queries

private def testCodecsTimeAndEventWaits : IO Unit := do
  let result ← getOk "codec-backed public Workflow failed" <|
    Engine.run "payments" timeRegistration.frontend timeTask
  expect (result.completion.intents.size == 1)
    "completed public Workflow emitted a nonterminal command"
  let some intent := result.completion.intents[0]?
    | fail "completed public Workflow omitted its terminal command"
  match intent with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "result codec output was omitted"
      let value ← match stringCodec.decode payloads with
        | .ok value => pure value
        | .error error => fail s!"result codec output was invalid: {repr error}"
      expect (value == "input:1700000123:456:sender:operator request")
        "Workflow.now or buffered event waits were nondeterministic"
  | _ => fail "typed result did not map to CompleteWorkflow"
  let some queryResult := result.completion.queryResults.get? "time-request"
    | fail "registered read-only query did not produce a result"
  let some answer := queryResult.answer
    | fail "registered read-only query omitted its payload"
  let queryValue ← match stringCodec.decode answer with
    | .ok value => pure value
    | .error error => fail s!"query payload was invalid: {repr error}"
  expect (queryValue == "available")
    "registered query did not observe the settled scheduler"
  let some failedQuery :=
      result.completion.queryResults.get? "unknown-request"
    | fail "mixed query completion omitted its failed query"
  expect (failedQuery.result_type == 2)
    "query Except.error did not become a per-query failure"
  let some queryFailure := failedQuery.failure
    | fail "failed registered query omitted its Failure"
  expect (queryFailure.«message» == "unsupported query")
    "registered query failure lost its handler detail"
  expect (result.completion.queryResults.size == 2)
    "one failed keyed query prevented a sibling answer"

private def requireActivityCanceled :
    Activation.ActivityResolution → Workflow Unit
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "Activity cancellation did not resolve"

private def requireChildStartCanceled :
    Activation.ChildStartResolution → Workflow Unit
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "Child start cancellation did not resolve"

private def requireChildCanceled :
    Activation.ChildResolution → Workflow Unit
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "Child result cancellation did not resolve"

private def requireExternalCanceled :
    Activation.ExternalResolution → Workflow Unit
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "external Signal cancellation did not resolve"

private def localCancellationWorkflow (_ : Unit) : Workflow String := do
  let timer ← Timer.start timerAttributes
  Timer.cancel timer
  let timerResult ← Timer.await timer
  unless timerResult == .canceled do
    Workflow.failMessage "Timer cancellation did not resolve"

  let activity ← Activity.start .tryCancel activityAttributes
  Activity.cancel activity
  requireActivityCanceled (← Activity.await activity)

  let child ← Child.start childAttributes
  Child.cancel child
  requireChildStartCanceled (← Child.awaitStarted child)

  let signal ← External.signal signalAttributes
  External.cancelSignal signal
  requireExternalCanceled (← External.awaitSignal signal)
  pure "all canceled"

private def localCancellationRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := localCancellationWorkflow
}

private def testTypedOperationWaits : IO Unit := do
  let result ← getOk "typed local cancellation Workflow failed" <|
    Engine.run "payments" localCancellationRegistration.frontend firstTask
  expect (result.completion.intents.size == 1)
    "locally canceled operations leaked commands"
  let some intent := result.completion.intents[0]?
    | fail "locally canceled operations lost root completion"
  match intent with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "locally canceled Workflow omitted its result"
      match stringCodec.decode payloads with
      | .ok value =>
        expect (value == "all canceled")
          "typed operation awaits resumed with the wrong result"
      | .error error => fail s!"local Workflow result was invalid: {repr error}"
  | _ => fail "local operation Workflow did not complete successfully"

private def childResultWorkflow (_ : Unit) : Workflow String := do
  let child ← Child.start childAttributes
  Workflow.quiesce
  Child.cancel child "parent canceled"
  requireChildStartCanceled (← Child.awaitStarted child)
  requireChildCanceled (← Child.awaitResult child)
  pure "child canceled"

private def childResultRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := childResultWorkflow
}

private def childResultTask : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1",
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_100 8
  ] 7
  { current with previous_started_event_id := 3 }

private def testChildStartAndResultWaits : IO Unit := do
  let result ← getOk "Child start/result public waits failed" <|
    Engine.run "payments" childResultRegistration.frontend childResultTask
  expect (result.completion.intents.map commandKind == #[
      .cancellation, .terminal
    ]) "post-initiation Child cancellation changed command ordering"
  let some terminal := result.completion.intents[1]?
    | fail "Child result wait omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "Child result wait omitted its codec-backed result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "child canceled")
            "Child result wait resumed with the wrong value"
      | .error error => fail s!"Child result payload was invalid: {repr error}"
  | _ => fail "Child result wait selected the wrong terminal family"

private def failingWorkflow (_ : Unit) : Workflow String :=
  Workflow.failMessage "explicit workflow failure"

private def failingRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := failingWorkflow
}

private def testExplicitFailureAndDecodeFailure : IO Unit := do
  let result ← getOk "explicit public Workflow failure was rejected" <|
    Engine.run "payments" failingRegistration.frontend firstTask
  let some intent := result.completion.intents[0]?
    | fail "explicit public Workflow failure omitted its terminal intent"
  match intent with
  | .failWorkflow attributes =>
      let some failureValue := attributes.failure
        | fail "explicit public Workflow failure omitted its Failure"
      expect (failureValue.«message» == "explicit workflow failure")
        "explicit public Workflow failure detail changed"
  | _ => fail "explicit public Workflow failure did not map to FailWorkflow"

  match Engine.run "payments" timeRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.definition (.inputDecode (.payloadCount _ 1 0)))) => pure ()
  | .error error => fail s!"input codec error changed: {repr error}"
  | .ok _ => fail "invalid Workflow start arguments bypassed the input codec"

def runTests : IO Unit := do
  testOperationOrdering
  testImmediateCommandValidation
  testCodecsTimeAndEventWaits
  testTypedOperationWaits
  testChildStartAndResultWaits
  testExplicitFailureAndDecodeFailure
  IO.println "Temporal public deterministic Workflow API tests passed"

end Temporal.Test.WorkflowAPI

def main : IO Unit :=
  Temporal.Test.WorkflowAPI.runTests
