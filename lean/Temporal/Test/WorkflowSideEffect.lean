import Temporal.Workflow.API

namespace Temporal.Test.WorkflowSideEffect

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
      throw (.payloadCount "side effect" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "side effect"
}

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "SideEffectWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {
    attempt := 1
  })
}

private def workflowTaskStarted
    (eventId scheduledEventId seconds : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 7 }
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

private def markerRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (name : String)
    (details : Std.HashMap String Activation.Payloads) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := name
    details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def sideEffectMarker
    (eventId : Int64) (value : Activation.Payloads) : Event :=
  markerRecorded eventId 4 SideEffect.markerName <|
    (Std.HashMap.emptyWithCapacity 1).insert SideEffect.valueKey value

private def compatibleSideEffectMarker
    (eventId : Int64) (value : Activation.Payloads) : Event :=
  markerRecorded eventId 4 SideEffect.markerName <|
    (Std.HashMap.emptyWithCapacity 2)
      |>.insert SideEffect.valueKey value
      |>.insert "side-effect-id" (stringCodec.encode "1")

private def upsertRecorded (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := 4
  })
}

private def timerStarted (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := "timer-1"
    workflow_task_completed_event_id := 4
  })
}

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) :
    Engine.WorkflowTask := {
  task_token := bytes #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "SideEffectWorkflow" }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def firstTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000
  ] 0 3

private def replayTask
    (recorded : Array Event)
    (scheduledEventId startedEventId : Int64) : Engine.WorkflowTask :=
  task (#[]
    |>.push workflowStarted
    |>.push (workflowTaskScheduled 2)
    |>.push (workflowTaskStarted 3 2 1_700_000_000)
    |>.push (workflowTaskCompleted 4 2 3)
    |>.append recorded
    |>.push (workflowTaskScheduled scheduledEventId)
    |>.push (workflowTaskStarted startedEventId
      scheduledEventId 1_700_000_100))
    3 startedEventId

private def captureWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.sideEffect stringCodec (fun _ => "one")
  let second ← Workflow.sideEffect stringCodec (fun _ => "two")
  Workflow.quiesce
  pure s!"{first}|{second}"

private def replayWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.sideEffect stringCodec
    (fun _ => panic! "replay evaluated the first snapshot")
  let second ← Workflow.sideEffect stringCodec
    (fun _ => panic! "replay evaluated the second snapshot")
  Workflow.quiesce
  pure s!"{first}|{second}"

private def captureRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := captureWorkflow
}

private def rejectingProvider : SideEffect.Provider := {
  capture := fun _ _ =>
    throw "replay invoked the live side-effect provider"
}

private def replayRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := replayWorkflow
  sideEffectProvider := rejectingProvider
}

private def markerValue
    (intent : Command.Intent) : Except String String := do
  let .recordMarker attributes := intent
    | throw "side effect did not emit RecordMarker"
  unless attributes.marker_name == SideEffect.markerName do
    throw "side effect used a nonstandard marker name"
  unless attributes.details.size == 1 do
    throw "side effect marker detail count changed"
  let some payloads := attributes.details.get? SideEffect.valueKey
    | throw "side effect marker omitted data"
  match stringCodec.decode payloads with
  | .ok value => pure value
  | .error error => throw s!"side effect marker data was invalid: {repr error}"

private def testCurrentCaptureAndReplayBypass : IO Unit := do
  let current ← getOk "current side-effect capture failed" <|
    Engine.run "payments" captureRegistration.frontend firstTask
  expect (current.completion.intents.size == 2)
    "current side effects emitted the wrong command count"
  let values ← current.completion.intents.mapM fun intent =>
    match markerValue intent with
    | .ok value => pure value
    | .error detail => fail detail
  expect (values == #["one", "two"])
    "current side effects changed call-site order"
  let some scheduler := current.finalState.scheduler
    | fail "current side effects lost their scheduler"
  expect (scheduler.nextSideEffectValue == 3)
    "side effects did not use a distinct monotone call-site sequence"

  let history := replayTask #[
    compatibleSideEffectMarker 5 (stringCodec.encode "one"),
    sideEffectMarker 6 (stringCodec.encode "two")
  ] 7 8
  let replayed ← getOk "recorded side-effect replay failed" <|
    Engine.run "payments" replayRegistration.frontend history
  expect (replayed.matchedCommands.size == 2)
    "normal command replay did not match both SideEffect markers"
  expect (replayed.completion.intents.size == 1)
    "replayed side effects leaked marker commands into the current task"
  let some terminal := replayed.completion.intents[0]?
    | fail "replayed side effects omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "replayed side effects omitted the workflow result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "one|two")
            "replay did not return the recorded side-effect values"
      | .error error => fail s!"replay result was invalid: {repr error}"
  | _ => fail "replayed side effects selected a non-completion terminal"

private def expectNondeterminismAbort
    (result : Except RunError α) (detail : String) : IO Unit :=
  match result with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.nondeterminism _)))) => pure ()
  | .error error => fail s!"{detail}: wrong error: {repr error}"
  | .ok _ => fail s!"{detail}: invalid replay produced a completion"

private def testMissingAndWrongNameFailTask : IO Unit := do
  let missing := replayTask #[upsertRecorded 5] 6 7
  expectNondeterminismAbort
    (Engine.run "payments" replayRegistration.frontend missing)
    "missing SideEffect marker"

  let wrongName := replayTask #[markerRecorded 5 4 "NotSideEffect"
    ((Std.HashMap.emptyWithCapacity 1).insert SideEffect.valueKey
      (stringCodec.encode "one"))] 6 7
  expectNondeterminismAbort
    (Engine.run "payments" replayRegistration.frontend wrongName)
    "wrong SideEffect marker name"

private def testMalformedLedgerAndCodecFailTask : IO Unit := do
  let malformedDetails := replayTask #[
    markerRecorded 5 4 SideEffect.markerName {}
  ] 6 7
  match Engine.run "payments" replayRegistration.frontend malformedDetails with
  | .error (.sideEffectLedger (.malformedDetails 5)) => pure ()
  | .error error => fail s!"malformed marker ledger error changed: {repr error}"
  | .ok _ => fail "malformed marker ledger produced a completion"

  let malformedPayload := replayTask #[
    sideEffectMarker 5 { payloads := #[] }
  ] 6 7
  match Engine.run "payments" replayRegistration.frontend malformedPayload with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.malformedData _)))) => pure ()
  | .error error => fail s!"malformed marker payload error changed: {repr error}"
  | .ok _ => fail "malformed marker payload produced a completion"

private def maskedWorkflow (_ : Unit) : Workflow String := do
  Workflow.recordMarker
    (SideEffect.markerAttributes (stringCodec.encode "one"))
  Workflow.quiesce
  pure "masked"

private def maskedRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := maskedWorkflow
}

private def testExactLedgerConsumption : IO Unit := do
  let history := replayTask #[
    sideEffectMarker 5 (stringCodec.encode "one")
  ] 6 7
  match Engine.run "payments" maskedRegistration.frontend history with
  | .error (.frontendFailure 3
      (.sideEffectLedgerConsumptionMismatch 2 1)) => pure ()
  | .error error => fail s!"unused side-effect ledger error changed: {repr error}"
  | .ok _ => fail "a raw marker masked a deleted side-effect call"

private def timerAttributes : Command.StartTimerAttributes := {
  timer_id := "timer-1"
  start_to_fire_timeout := some { seconds := 1 }
}

private def orderedWorkflow (_ : Unit) : Workflow String := do
  let _ ← Timer.start timerAttributes
  let value ← Workflow.sideEffect stringCodec
    (fun _ => panic! "replay evaluated the ordered snapshot")
  Workflow.quiesce
  pure value

private def orderedRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := orderedWorkflow
  sideEffectProvider := rejectingProvider
}

private def testOutOfOrderLedgerFailsReplay : IO Unit := do
  let history := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompleted 4 2 3,
    sideEffectMarker 5 (stringCodec.encode "recorded"),
    timerStarted 6,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100
  ] 3 8
  match Engine.run "payments" orderedRegistration.frontend history with
  | .error (.commandReplay (.commandKindMismatch 5 0
      .startTimer .recordMarker)) => pure ()
  | .error error => fail s!"out-of-order ledger error changed: {repr error}"
  | .ok _ => fail "out-of-order SideEffect command history was accepted"

private def providerFailureRegistration : Registered Unit String := {
  replayRegistration with
  workflow := captureWorkflow
}

private def testProviderFailureFailsTask : IO Unit := do
  match Engine.run "payments" providerFailureRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure _)))) => pure ()
  | .error error => fail s!"provider failure error changed: {repr error}"
  | .ok _ => fail "provider failure selected an application terminal"

def runTests : IO Unit := do
  testCurrentCaptureAndReplayBypass
  testMissingAndWrongNameFailTask
  testMalformedLedgerAndCodecFailTask
  testExactLedgerConsumption
  testOutOfOrderLedgerFailsReplay
  testProviderFailureFailsTask
  IO.println "Temporal deterministic side-effect marker tests passed"

end Temporal.Test.WorkflowSideEffect

def main : IO Unit :=
  Temporal.Test.WorkflowSideEffect.runTests
