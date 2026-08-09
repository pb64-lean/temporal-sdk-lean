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

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted
    (input : Option Activation.Payloads := none) : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    input
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowSignaled : Event := {
  event 2 Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
    identity := "sender"
  })
}

private def cancellationRequested : Event := {
  event 3 Temporal.Proto.eventWorkflowExecutionCancelRequested with
  attributes := some (.workflow_execution_cancel_requested_event_attributes {
    cause := "operator request"
    identity := "operator"
  })
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 })
}

private def workflowTaskStarted
    (eventId scheduledEventId seconds : Int64)
    (nanos : Int32 := 0) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def childInitiated
    (eventId workflowTaskCompletedEventId : Int64)
    (control : String) : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := "payments"
    workflow_id := "child-1"
    workflow_type := some { name := "ChildWorkflow" }
    control
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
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

private def recordedCancellation
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCanceled with
  attributes := some (.workflow_execution_canceled_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def recordedContinueAsNew
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
  attributes := some (.workflow_execution_continued_as_new_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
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
      pure (.answered (stringCodec.encode "available"))
    else
      throw "unsupported query"
}

private def updateWorkflow (_ : Unit) : Workflow Unit :=
  Workflow.quiesce

private def updateRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := updateWorkflow
  update := some fun _ update => do
    let some input := update.request.input
      | throw "Workflow update input is missing"
    unless input.name == "set-status" do
      throw s!"unsupported Workflow update '{input.name}'"
    let arguments := input.args.getD { payloads := #[] }
    let status ← stringCodec.decode arguments
      |>.mapError fun error => s!"invalid Workflow update input: {repr error}"
    pure (.completeSuccess (stringCodec.encode s!"updated:{status}"))
}

private def updateActivation
    (name : String := "set-status") : IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid Workflow start Event ID was rejected"
  let some sequencingEventId := Activation.EventId.ofInt64? 2
    | fail "valid Update sequencing Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_123 456
    | fail "valid Workflow timestamp was rejected"
  let request : _root_.temporal.api.update.v1.Request := {
    «meta» := some {
      update_id := "update-1"
      identity := "client-1"
    }
    input := some {
      name
      args := some (stringCodec.encode "ready")
    }
    request_id := "request-1"
  }
  let update : Activation.WorkflowUpdate := {
    requestMessageId := "request-message-1"
    protocolInstanceId := "update-1"
    sequencingEventId
    request
  }
  let jobs : Array Activation.Job := #[
    {
      sourceEventId := some startEventId
      variant := .startWorkflow {
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    },
    {
      sourceEventId := some sequencingEventId
      variant := .updateWorkflow update
    }
  ]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PublicWorkflow"
    workflowTaskStartedEventId := some sequencingEventId
    timestamp
    replaying := false
    historyLength := 2
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "ordered public Update activation was rejected"
  pure activation

private def assertUpdateCorrelation
    (result : Activation.UpdateResult) (detail : String) : IO Unit := do
  expect (result.update.requestMessageId == "request-message-1" &&
      result.update.protocolInstanceId == "update-1" &&
      result.update.sequencingEventId.toInt64 == 2 &&
      result.update.request.request_id == "request-1" &&
      result.update.request.«meta».map (·.update_id) == some "update-1")
    detail

private def activateUpdate
    (name : String := "set-status") :
    IO (Engine.FrontendTurn
      (Deterministic.State Internal.Program Internal.ResultEnvelope)) := do
  let activation ← updateActivation name
  let frontend := updateRegistration.frontend
  match frontend.activate frontend.initial Machine.Store.empty activation with
  | .ok turn => pure turn
  | .error error => fail s!"public Workflow Update activation failed: {repr error}"

private def testSynchronousWorkflowUpdate : IO Unit := do
  let turn ← activateUpdate
  expect (turn.updateResults.size == 2)
    "completed public Workflow Update did not emit accept then complete"
  let some accepted := turn.updateResults[0]?
    | fail "public Workflow Update omitted acceptance"
  assertUpdateCorrelation accepted
    "public Workflow Update acceptance lost request correlation"
  match accepted.response with
  | .accept => pure ()
  | _ => fail "public Workflow Update did not accept before completion"
  let some completed := turn.updateResults[1]?
    | fail "public Workflow Update omitted completion"
  assertUpdateCorrelation completed
    "public Workflow Update completion lost request correlation"
  match completed.response with
  | .completeSuccess payloads =>
      let value ← match stringCodec.decode payloads with
        | .ok value => pure value
        | .error error =>
            fail s!"public Workflow Update result was invalid: {repr error}"
      expect (value == "updated:ready")
        "public Workflow Update changed its codec-backed result"
  | _ => fail "public Workflow Update did not complete successfully"

  let rejected ← activateUpdate "unsupported"
  expect (rejected.updateResults.size == 1)
    "failed public Workflow Update emitted more than one response"
  let some rejection := rejected.updateResults[0]?
    | fail "failed public Workflow Update omitted its rejection"
  assertUpdateCorrelation rejection
    "public Workflow Update rejection lost request correlation"
  match rejection.response with
  | .reject failure =>
      expect (failure.«message» ==
          "unsupported Workflow update 'unsupported'")
        "public Workflow Update handler error changed its rejection failure"
  | _ => fail "public Workflow Update handler error was not rejected"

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
  expect (failedQuery.result_type == Temporal.Proto.queryResultTypeFailed)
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

private def cancelingWorkflow (_ : Unit) : Workflow String := do
  Workflow.cancel {
    details := some (stringCodec.encode "canceled by workflow")
  }
  -- The terminal operation must discard this continuation before it can emit.
  Workflow.recordMarker {}
  pure "unreachable"

private def cancelingRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := cancelingWorkflow
}

private def continueAttributes : Command.ContinueAsNewAttributes := {
  workflow_type := some { name := "NextWorkflow" }
  input := some (stringCodec.encode "next input")
}

private def continuingWorkflow (_ : Unit) : Workflow String := do
  Workflow.continueAsNew continueAttributes
  -- Invalid if reached, which makes continuation reachability observable.
  Workflow.recordMarker {}
  pure "unreachable"

private def continuingRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := continuingWorkflow
}

private def expectTerminalReplay
    (intents : Array Command.Intent) (recorded : Event)
    (detail : String) : IO Unit := do
  let replayMatches ← match Replay.matchRecordedCommands intents 4 #[recorded] with
    | .ok replayMatches => pure replayMatches
    | .error error => fail s!"{detail}: {repr error}"
  expect (replayMatches.size == 1)
    s!"{detail}: replay did not consume exactly one terminal command"

private def testRootTerminalOperations : IO Unit := do
  let canceled ← getOk "public Workflow.cancel failed" <|
    Engine.run "payments" cancelingRegistration.frontend firstTask
  expect (canceled.completion.intents.size == 1)
    "Workflow.cancel resumed commands after its terminal operation"
  let some cancelIntent := canceled.completion.intents[0]?
    | fail "Workflow.cancel omitted its terminal intent"
  match cancelIntent with
  | .cancelWorkflow attributes =>
      let some details := attributes.details
        | fail "Workflow.cancel omitted its details"
      let detail ← match stringCodec.decode details with
        | .ok value => pure value
        | .error error => fail s!"Workflow.cancel details were invalid: {repr error}"
      expect (detail == "canceled by workflow")
        "Workflow.cancel changed its command attributes"
  | _ => fail "Workflow.cancel selected the wrong terminal family"
  expectTerminalReplay canceled.completion.intents
    (recordedCancellation 5 4) "Workflow.cancel replay failed"

  let continued ← getOk "public Workflow.continueAsNew failed" <|
    Engine.run "payments" continuingRegistration.frontend firstTask
  expect (continued.completion.intents.size == 1)
    "Workflow.continueAsNew resumed commands after its terminal operation"
  let some continueIntent := continued.completion.intents[0]?
    | fail "Workflow.continueAsNew omitted its terminal intent"
  match continueIntent with
  | .continueAsNew attributes =>
      expect (attributes.workflow_type.map (fun value => value.name) ==
          some "NextWorkflow")
        "Workflow.continueAsNew changed its Workflow type"
      let some input := attributes.input
        | fail "Workflow.continueAsNew omitted its input"
      let value ← match stringCodec.decode input with
        | .ok value => pure value
        | .error error =>
            fail s!"Workflow.continueAsNew input was invalid: {repr error}"
      expect (value == "next input")
        "Workflow.continueAsNew changed its command input"
  | _ => fail "Workflow.continueAsNew selected the wrong terminal family"
  expectTerminalReplay continued.completion.intents
    (recordedContinueAsNew 5 4) "Workflow.continueAsNew replay failed"

private def childFiber
    (markerName value : String) : Workflow String := do
  Workflow.recordMarker { marker_name := markerName }
  Workflow.yieldNow
  pure value

private def fiberWorkflow (_ : Unit) : Workflow String := do
  let first ← Fiber.spawn stringCodec (childFiber "fiber-first" "left")
  let second ← Fiber.spawn stringCodec (childFiber "fiber-second" "right")
  let left ← match ← Fiber.join first with
    | .completed value => pure value
    | .failed failure => Workflow.fail failure
  let right ← Fiber.joinOrFail second
  pure s!"{left}:{right}"

private def fiberRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fiberWorkflow
}

private def testTypedFibers : IO Unit := do
  let result ← getOk "typed deterministic fibers failed" <|
    Engine.run "payments" fiberRegistration.frontend firstTask
  expect (result.completion.intents.map commandKind == #[
      .marker, .marker, .terminal
    ]) "child fibers changed deterministic command order"
  match result.completion.intents[0]?, result.completion.intents[1]? with
  | some (Command.Intent.recordMarker first),
      some (Command.Intent.recordMarker second) =>
      expect (first.marker_name == "fiber-first" &&
          second.marker_name == "fiber-second")
        "child fibers did not run in deterministic FIFO order"
  | _, _ => fail "child fiber marker commands changed family"
  let some terminal := result.completion.intents[2]?
    | fail "joined child fibers omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "joined child fibers omitted their typed result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "left:right")
            "typed Fiber.join decoded the wrong child values"
      | .error error => fail s!"joined fiber result was invalid: {repr error}"
  | _ => fail "joined child fibers selected the wrong root terminal"
  let some scheduler := result.finalState.scheduler
    | fail "typed fiber execution did not retain its scheduler"
  expect (scheduler.nextFiberValue == 3)
    "Fiber.spawn did not use the scheduler-owned ID sequence"

private def recoveringFiberWorkflow (_ : Unit) : Workflow String := do
  let child ← Fiber.spawn stringCodec
    (Workflow.failMessage "recoverable child failure")
  match ← Fiber.join child with
  | .completed _ => Workflow.failMessage "failed child completed"
  | .failed failure => pure failure.«message»

private def propagatingFiberWorkflow (_ : Unit) : Workflow String := do
  let child ← Fiber.spawn stringCodec
    (Workflow.failMessage "propagated child failure")
  Fiber.joinOrFail child

private def recoveringFiberRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := recoveringFiberWorkflow
}

private def propagatingFiberRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := propagatingFiberWorkflow
}

private def testFiberFailureValues : IO Unit := do
  let recovered ← getOk "Fiber.join could not recover a child failure" <|
    Engine.run "payments" recoveringFiberRegistration.frontend firstTask
  let some recoveredIntent := recovered.completion.intents[0]?
    | fail "recovered child failure omitted root completion"
  match recoveredIntent with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "recovered child failure omitted its result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "recoverable child failure")
            "Fiber.join lost the child application failure"
      | .error error => fail s!"recovered child result was invalid: {repr error}"
  | _ => fail "Fiber.join turned a recoverable child failure into root failure"

  let propagated ← getOk "Fiber.joinOrFail rejected child failure handling" <|
    Engine.run "payments" propagatingFiberRegistration.frontend firstTask
  let some propagatedIntent := propagated.completion.intents[0]?
    | fail "Fiber.joinOrFail omitted root failure"
  match propagatedIntent with
  | .failWorkflow attributes =>
      let some failureValue := attributes.failure
        | fail "Fiber.joinOrFail omitted child failure details"
      expect (failureValue.«message» == "propagated child failure")
        "Fiber.joinOrFail changed child failure details"
  | _ => fail "Fiber.joinOrFail did not propagate child failure"

private def rejectingStringCodec : Payloads.Codec String := {
  encode := stringCodec.encode
  decode := fun _ => throw (.invalidResult "fiber result")
}

private def malformedFiberWorkflow (_ : Unit) : Workflow String := do
  let child ← Fiber.spawn rejectingStringCodec (pure "invalid")
  Fiber.joinOrFail child

private def malformedFiberRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := malformedFiberWorkflow
}

private def childTerminalWorkflow
    (continueAsNew : Bool) (_ : Unit) : Workflow String := do
  let child ← Fiber.spawn stringCodec <|
    if continueAsNew then
      Workflow.continueAsNew {}
    else
      Workflow.cancel {}
  Fiber.joinOrFail child

private def childTerminalRegistration
    (continueAsNew : Bool) : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := childTerminalWorkflow continueAsNew
}

private def expectRootOnlyChildAbort
    (continueAsNew : Bool) (label : String) : IO Unit := do
  match Engine.run "payments"
      (childTerminalRegistration continueAsNew).frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.nondeterminism detail)))) =>
      expect (detail.contains "root-only")
        s!"{label}: root-only diagnostic changed"
  | .error error => fail s!"{label}: task-processing error changed: {repr error}"
  | .ok _ => fail s!"{label}: child selected a root terminal command"

private def testFiberTaskProcessingErrors : IO Unit := do
  match Engine.run "payments" malformedFiberRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "fiber 1")
        "malformed child result diagnostic omitted its fiber"
  | .error error =>
      fail s!"malformed child result error changed: {repr error}"
  | .ok _ => fail "malformed child result became a Workflow application result"
  expectRootOnlyChildAbort false "Workflow.cancel in child"
  expectRootOnlyChildAbort true "Workflow.continueAsNew in child"

def runTests : IO Unit := do
  testOperationOrdering
  testImmediateCommandValidation
  testSynchronousWorkflowUpdate
  testCodecsTimeAndEventWaits
  testTypedOperationWaits
  testChildStartAndResultWaits
  testExplicitFailureAndDecodeFailure
  testRootTerminalOperations
  testTypedFibers
  testFiberFailureValues
  testFiberTaskProcessingErrors
  IO.println "Temporal public deterministic Workflow API tests passed"

end Temporal.Test.WorkflowAPI

def main : IO Unit :=
  Temporal.Test.WorkflowAPI.runTests
