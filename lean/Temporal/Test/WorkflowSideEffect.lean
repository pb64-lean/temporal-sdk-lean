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

private def timerFired (eventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := "timer-1"
    started_event_id := startedEventId
  })
}

private def mutableSideEffectMarker
    (eventId workflowTaskCompletedEventId : Int64)
    (id : String) (skipCount : Nat) (value : Activation.Payloads) : Event :=
  let attributes := MutableSideEffect.markerAttributes id skipCount value
  markerRecorded eventId workflowTaskCompletedEventId attributes.marker_name
    attributes.details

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

private def mutableWorkflow (replaySnapshots : Bool) (_ : Unit) : Workflow String := do
  let snapshot := fun value : String => fun _ =>
    if replaySnapshots then panic! "replay evaluated a Mutable Side Effect snapshot"
    else value
  let equals := fun left right : String =>
    if replaySnapshots then panic! "replay evaluated Mutable Side Effect equality"
    else left == right
  let first ← Workflow.mutableSideEffect "dynamic-config" stringCodec
    (snapshot "one") equals
  let resolution ← Timer.sleep timerAttributes
  unless resolution == .fired do
    Workflow.failMessage "Mutable Side Effect Timer did not fire"
  let unchanged ← Workflow.mutableSideEffect "dynamic-config" stringCodec
    (snapshot "one") equals
  let changed ← Workflow.mutableSideEffect "dynamic-config" stringCodec
    (snapshot "two") equals
  Workflow.quiesce
  pure s!"{first}|{unchanged}|{changed}"

private def mutableCaptureRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mutableWorkflow false
}

private def rejectingMutableProvider : MutableSideEffect.Provider := {
  capture := fun _ _ => throw "replay invoked Mutable Side Effect provider"
}

private def mutableReplayRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mutableWorkflow true
  mutableSideEffectProvider := rejectingMutableProvider
}

private def mutableFirstDeltaTask : Engine.WorkflowTask :=
  task #[
    workflowTaskCompleted 4 2 3,
    mutableSideEffectMarker 5 4 "dynamic-config" 0
      (stringCodec.encode "one"),
    timerStarted 6,
    timerFired 7 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100
  ] 3 9

private def mutableSecondDeltaTask : Engine.WorkflowTask :=
  task #[
    workflowTaskCompleted 10 8 9,
    mutableSideEffectMarker 11 10 "dynamic-config" 1
      (stringCodec.encode "two"),
    workflowTaskScheduled 12,
    workflowTaskStarted 13 12 1_700_000_200
  ] 9 13

private def mutableFullTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompleted 4 2 3,
    mutableSideEffectMarker 5 4 "dynamic-config" 0
      (stringCodec.encode "one"),
    timerStarted 6,
    timerFired 7 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100,
    workflowTaskCompleted 10 8 9,
    mutableSideEffectMarker 11 10 "dynamic-config" 1
      (stringCodec.encode "two"),
    workflowTaskScheduled 12,
    workflowTaskStarted 13 12 1_700_000_200
  ] 9 13

private def mutableMarkerProjection
    (intent : Command.Intent) : IO (String × Nat × String) := do
  let .recordMarker attributes := intent
    | fail "Mutable Side Effect emitted a non-marker command"
  expect (attributes.marker_name == MutableSideEffect.markerName)
    "Mutable Side Effect used the wrong marker name"
  let indexed ← match MutableSideEffect.index 4 #[markerRecorded 5 4
      attributes.marker_name attributes.details] with
    | .ok markers => pure markers
    | .error error => fail s!"Mutable Side Effect marker was invalid: {repr error}"
  let some marker := indexed[0]?
    | fail "Mutable Side Effect marker was not indexed"
  let value ← match stringCodec.decode marker.value with
    | .ok value => pure value
    | .error error => fail s!"Mutable Side Effect value was invalid: {repr error}"
  pure (marker.id, marker.skipCount, value)

private def testMutableSideEffectStickyAndFullReplay : IO Unit := do
  let started ← getOk "Mutable Side Effect session start failed" <|
    Registered.startSession mutableCaptureRegistration "payments" firstTask
  expect (started.completion.intents.size == 2)
    "initial Mutable Side Effect changed its command count"
  let some initialIntent := started.completion.intents[0]?
    | fail "initial Mutable Side Effect marker was omitted"
  let initialMarker ← mutableMarkerProjection initialIntent
  expect (initialMarker == ("dynamic-config", 0, "one"))
    "initial Mutable Side Effect marker changed"

  let changed ← getOk "Mutable Side Effect sticky change failed" <|
    Registered.advanceSession "payments" started.session mutableFirstDeltaTask
  expect (changed.completion.intents.size == 1 &&
      changed.completion.forceCreateNewWorkflowTask)
    "unchanged Mutable Side Effect emitted a marker or lost quiescence"
  let some changedIntent := changed.completion.intents[0]?
    | fail "changed Mutable Side Effect marker was omitted"
  let changedMarker ← mutableMarkerProjection changedIntent
  expect (changedMarker == ("dynamic-config", 1, "two"))
    "changed Mutable Side Effect did not preserve its skipped-call count"

  let sticky ← getOk "Mutable Side Effect sticky completion failed" <|
    Registered.advanceSession "payments" changed.session mutableSecondDeltaTask
  let replayed ← getOk "Mutable Side Effect full replay failed" <|
    Engine.run "payments" mutableReplayRegistration.frontend mutableFullTask
  expect (changed.matchedCommands.map (·.eventId) == #[5, 6] &&
      sticky.matchedCommands.map (·.eventId) == #[11] &&
      replayed.matchedCommands.map (·.eventId) == #[5, 6, 11] &&
      sticky.completion.intents.size == 1 &&
      replayed.completion.intents.size == 1)
    "Mutable Side Effect command replay diverged across retained and full state"
  for (label, result) in #[
      ("sticky", sticky.completion.intents),
      ("full replay", replayed.completion.intents)] do
    let some intent := result[0]?
      | fail s!"{label} Mutable Side Effect omitted completion"
    let attributes ← match intent with
      | .completeWorkflow attributes => pure attributes
      | _ => fail s!"{label} Mutable Side Effect selected the wrong terminal"
    let some payloads := attributes.result
      | fail s!"{label} Mutable Side Effect omitted result"
    let value ← match stringCodec.decode payloads with
      | .ok value => pure value
      | .error error => fail s!"{label} result was invalid: {repr error}"
    expect (value == "one|one|two")
      s!"{label} Mutable Side Effect returned the wrong durable values"

private def interleavedMutableWorkflow
    (replaying : Bool) (_ : Unit) : Workflow Unit := do
  let snapshot := fun value : String => fun _ =>
    if replaying then panic! "interleaved replay evaluated a snapshot" else value
  let equals := fun left right : String =>
    if replaying then panic! "interleaved replay evaluated equality"
    else left == right
  let _ ← Workflow.mutableSideEffect "a" stringCodec (snapshot "one") equals
  let _ ← Workflow.mutableSideEffect "b" stringCodec (snapshot "x") equals
  let _ ← Workflow.mutableSideEffect "a" stringCodec (snapshot "one") equals
  let _ ← Workflow.mutableSideEffect "b" stringCodec (snapshot "y") equals
  Workflow.quiesce

private def interleavedCaptureRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := interleavedMutableWorkflow false
}

private def interleavedReplayRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := interleavedMutableWorkflow true
  mutableSideEffectProvider := rejectingMutableProvider
}

private def testInterleavedMutableSideEffectIds : IO Unit := do
  let current ← getOk "interleaved Mutable Side Effect capture failed" <|
    Engine.run "payments" interleavedCaptureRegistration.frontend firstTask
  expect (current.completion.intents.size == 3)
    "unchanged interleaved Mutable Side Effect emitted a marker"
  let projections ← current.completion.intents.mapM mutableMarkerProjection
  expect (projections == #[
      ("a", 0, "one"), ("b", 0, "x"), ("b", 0, "y")])
    "interleaved Mutable Side Effect marker order changed"
  let history := replayTask #[
    mutableSideEffectMarker 5 4 "a" 0 (stringCodec.encode "one"),
    mutableSideEffectMarker 6 4 "b" 0 (stringCodec.encode "x"),
    mutableSideEffectMarker 7 4 "b" 0 (stringCodec.encode "y")
  ] 8 9
  let replayed ← getOk "interleaved Mutable Side Effect replay failed" <|
    Engine.run "payments" interleavedReplayRegistration.frontend history
  expect (replayed.matchedCommands.map (·.eventId) == #[5, 6, 7] &&
      replayed.completion.intents.size == 1 &&
      !replayed.completion.forceCreateNewWorkflowTask)
    "interleaved Mutable Side Effect IDs did not replay exactly"

private def maskedMutableWorkflow (_ : Unit) : Workflow Unit := do
  Workflow.recordMarker (MutableSideEffect.markerAttributes
    "dynamic-config" 0 (stringCodec.encode "one"))
  Workflow.quiesce

private def maskedMutableRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := maskedMutableWorkflow
}

private def testMutableSideEffectLedgerValidation : IO Unit := do
  let malformed := replayTask #[markerRecorded 5 4
    MutableSideEffect.markerName
    ((Std.HashMap.emptyWithCapacity 2)
      |>.insert MutableSideEffect.idKey (stringCodec.encode "dynamic-config")
      |>.insert MutableSideEffect.valueKey (stringCodec.encode "one"))
  ] 6 7
  match Engine.run "payments" mutableReplayRegistration.frontend malformed with
  | .error (.mutableSideEffectLedger (.malformedSkipCount 5)) => pure ()
  | .error error => fail s!"malformed Mutable Side Effect error changed: {repr error}"
  | .ok _ => fail "malformed Mutable Side Effect marker was accepted"

  let unused := replayTask #[mutableSideEffectMarker 5 4
    "dynamic-config" 0 (stringCodec.encode "one")] 6 7
  match Engine.run "payments" maskedMutableRegistration.frontend unused with
  | .error (.frontendFailure 3
      (.mutableSideEffectLedgerConsumptionMismatch 2 1)) => pure ()
  | .error error => fail s!"unused Mutable Side Effect error changed: {repr error}"
  | .ok _ => fail "raw marker masked a deleted Mutable Side Effect call"

private def testSummarizedRetainedSequence : IO Unit := do
  let summary := "lookup"
  let metadata : Command.UserMetadata := {
    summary := some (Payloads.stringPayload summary)
  }
  let registration : Registered Unit String := {
    inputCodec := unitCodec
    resultCodec := stringCodec
    workflow := fun _ => do
      let first ← Workflow.sideEffect stringCodec (fun _ => "one")
      let second ← Workflow.sideEffectWithOptions stringCodec
        (fun _ => "two") { summary }
      Workflow.quiesce
      let third ← Workflow.sideEffectWithOptions stringCodec
        (fun _ => "live-only") { summary }
      Workflow.quiesce
      pure s!"{first}|{second}|{third}"
  }
  let started ← getOk "summarized sticky session start failed" <|
    Registered.startSession registration "payments" firstTask
  -- The delta settles two live calls, then replays a committed third call.
  let third := SideEffect.markerAttributes (stringCodec.encode "three")
  let delta := task #[
    workflowTaskCompleted 4 2 3,
    sideEffectMarker 5 (stringCodec.encode "one"),
    { sideEffectMarker 6 (stringCodec.encode "two") with
      user_metadata := some metadata },
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100,
    workflowTaskCompleted 9 7 8,
    { markerRecorded 10 9 third.marker_name third.details with
      user_metadata := some metadata },
    workflowTaskScheduled 11,
    workflowTaskStarted 12 11 1_700_000_200
  ] 8 12
  let replayed ← getOk "summarized sticky marker sequencing failed" <|
    Registered.advanceSession "payments" started.session delta
  expect (replayed.matchedCommands.map (·.eventId) == #[5, 6, 10] &&
      replayed.finalState.scheduler.map (·.nextSideEffectValue) == some 4)
    "retained execution did not sequence the third marker after both live markers"
  let some (Command.Intent.completeWorkflow completion) := replayed.completion.intents[0]?
    | fail "summarized sticky replay omitted completion"
  let some result := completion.result | fail "sticky replay omitted result"
  match stringCodec.decode result with
  | .ok value =>
      expect (value == "one|two|three") "sticky replay lost the third recorded value"
  | .error error => fail s!"sticky replay result was invalid: {repr error}"

private def metadataWorkflow
    (sideSummary mutableSummary : String) (_ : Unit) : Workflow Unit := do
  let _ ← Workflow.sideEffectWithOptions stringCodec (fun _ => "fixed")
    { summary := sideSummary }
  let _ ← Workflow.mutableSideEffectWithOptions "config" stringCodec
    (fun _ => "value") (fun left right => left == right)
    { summary := mutableSummary }
  Workflow.quiesce

private def metadataRegistration
    (sideSummary mutableSummary : String) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := metadataWorkflow sideSummary mutableSummary
}

private def testSideEffectUserMetadata : IO Unit := do
  let summary := "deterministic lookup"
  let metadata : Command.UserMetadata := {
    summary := some (Payloads.stringPayload summary)
  }
  let captured ← getOk "side-effect metadata capture failed" <|
    Engine.run "payments" (metadataRegistration summary summary).frontend firstTask
  expect (captured.completion.intents.size == 2)
    "side-effect metadata changed marker cardinality"
  for intent in captured.completion.intents do
    match intent with
    | .withUserMetadata actual (.recordMarker _) =>
        expect actual.summary.isSome "side-effect marker omitted its summary"
    | _ => fail "side-effect summary changed its marker command"

  let side := {
    sideEffectMarker 5 (stringCodec.encode "fixed") with
    user_metadata := some metadata
  }
  let mutable := {
    mutableSideEffectMarker 6 4 "config" 0 (stringCodec.encode "value") with
    user_metadata := some metadata
  }
  let history := replayTask #[side, mutable] 7 8
  let replayed ← getOk "side-effect metadata replay failed" <|
    Engine.run "payments" (metadataRegistration summary summary).frontend history
  expect (replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "side-effect metadata did not replay its exact markers"
  match Engine.run "payments"
      (metadataRegistration "changed summary" summary).frontend history with
  | .error (.frontendFailure 3 (.scheduler (.driverAbort
      (.nondeterminism detail)))) =>
      expect (detail.contains "summary changed")
        "side-effect metadata mismatch lost provenance"
  | .error error => fail s!"side-effect metadata mismatch changed: {repr error}"
  | .ok _ => fail "changing side-effect summary during replay was accepted"
  match Engine.run "payments"
      (metadataRegistration summary "changed summary").frontend history with
  | .error (.frontendFailure 3 (.scheduler (.driverAbort
      (.nondeterminism detail)))) =>
      expect (detail.contains "mutable side effect" &&
          detail.contains "summary changed")
        "Mutable Side Effect metadata mismatch lost provenance"
  | .error error =>
      fail s!"Mutable Side Effect metadata mismatch changed: {repr error}"
  | .ok _ =>
      fail "changing Mutable Side Effect summary during replay was accepted"

def runTests : IO Unit := do
  testCurrentCaptureAndReplayBypass
  testMissingAndWrongNameFailTask
  testMalformedLedgerAndCodecFailTask
  testExactLedgerConsumption
  testOutOfOrderLedgerFailsReplay
  testProviderFailureFailsTask
  testMutableSideEffectStickyAndFullReplay
  testInterleavedMutableSideEffectIds
  testMutableSideEffectLedgerValidation
  testSideEffectUserMetadata
  testSummarizedRetainedSequence
  IO.println "Temporal deterministic side-effect marker tests passed"

end Temporal.Test.WorkflowSideEffect

def main : IO Unit :=
  Temporal.Test.WorkflowSideEffect.runTests
