import Temporal.Workflow.API

namespace Temporal.Test.EngineLocalActivityDrive

open Temporal.Workflow

abbrev Event := History.Event
abbrev Request := Workflow.LocalActivity.Request
abbrev Completion := Workflow.LocalActivity.Completion
abbrev ExecutionResult := Workflow.LocalActivity.ActivityExecutionResult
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

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "LocalActivityWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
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
    (eventId scheduledEventId startedEventId : Int64)
    (coreUsedFlags : Array UInt32 := #[]) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
    sdk_metadata := some { core_used_flags := coreUsedFlags }
  })
}

private def markerRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (attributes : Workflow.LocalActivity.RecordMarkerAttributes) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := attributes.marker_name
    details := attributes.details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    header := attributes.header
    failure := attributes.failure
  })
}

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) :
    Engine.WorkflowTask := {
  task_token := bytes #[0x01, 0x02]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "LocalActivityWorkflow" }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def timestamp (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Timestamp := {
  seconds
  nanos
}

private def duration (seconds : Int64) : Workflow.LocalActivity.Duration := {
  seconds
}

private def request (number : Nat) : Request := {
  activity_id := s!"activity-{number}"
  activity_type := "example.Local"
  arguments := #[Temporal.Payloads.stringPayload s!"input-{number}"]
  schedule_to_close_timeout := some (duration 30)
  start_to_close_timeout := some (duration 10)
}

private def completedResult (value : String) : ExecutionResult := {
  status := some (.completed {
    result := some (Temporal.Payloads.stringPayload value)
  })
}

private def canceledResult : ExecutionResult := {
  status := some (.cancelled {
    failure := some {
      «message» := "Activity cancelled"
      failure_info := some (.canceled_failure_info {})
    }
  })
}

private def completion
    (request : Request) (value : String)
    (completeSeconds : Int64) (completeNanos : Int32 := 0) : Completion := {
  data := {
    seq := request.seq
    attempt := request.attempt
    activity_id := request.activity_id
    activity_type := request.activity_type
    complete_time := some (timestamp completeSeconds completeNanos)
    original_schedule_time := some (timestamp 1_700_000_000 123)
  }
  result := completedResult value
}

private def canceledCompletion
    (request : Request) (waitForConfirmation : Bool) : Completion := {
  data := {
    seq := request.seq
    attempt := request.attempt
    activity_id := request.activity_id
    activity_type := request.activity_type
    complete_time :=
      if waitForConfirmation then some (timestamp 1_700_000_000 123)
      else none
    original_schedule_time := some (timestamp 1_700_000_001 456)
  }
  result := canceledResult
}

private def localStep (number : Nat) : Workflow Unit := do
  let _ ← LocalActivity.executeOnce (request number)
  pure ()

private def stagedWorkflow (_ : Unit) : Workflow Unit := do
  let first ← Fiber.spawn unitCodec (localStep 1)
  let second ← Fiber.spawn unitCodec (localStep 2)
  let _ ← Fiber.joinOrFail first
  let _ ← Fiber.joinOrFail second
  let _ ← LocalActivity.executeOnce (request 3)
  Workflow.quiesce

private def registration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := stagedWorkflow
}

private def cancellationWorkflow
    (policy : Workflow.LocalActivity.CancellationType)
    (_ : Unit) : Workflow Unit := do
  let handle ← LocalActivity.start {
    request 10 with cancellation_type := policy
  }
  LocalActivity.cancel handle
  let _ ← LocalActivity.await handle
  Workflow.quiesce

private def cancellationRegistration
    (policy : Workflow.LocalActivity.CancellationType) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := cancellationWorkflow policy
}

private def initialTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123
  ] 0 3

private def markerAttributesAt
    (intents : Array Command.Intent) (index : Nat) :
    IO Workflow.LocalActivity.RecordMarkerAttributes :=
  match intents[index]? with
  | some (.recordMarker attributes) => pure attributes
  | some _ => fail s!"intent {index} was not a Local Activity marker"
  | none => fail s!"Local Activity marker intent {index} was missing"

private def executableRequests
    (work : Array Workflow.LocalActivity.Work) : IO (Array Request) :=
  work.mapM fun item =>
    match item with
    | .execute request => pure request
    | .cancelBeforeStart request =>
        fail s!"unexpected queued cancellation for {request.activity_id}"

private def testStagedLiveDriveAndReplay : IO Unit := do
  let initial ← getOk "initial Local Activity drive failed" <|
    Engine.runDriven "payments" registration.frontend initialTask
  let firstSuspension ← match initial.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "live execution completed without its first suspension"
  let firstRequests ← executableRequests firstSuspension.work
  expect (firstRequests.map (fun value => value.activity_id) ==
      #["activity-1", "activity-2"] &&
      firstRequests.map (fun value => value.seq) == #[1, 2])
    "first suspension changed deterministic request order or identity"
  expect (firstSuspension.workflowTime.seconds == 1_700_000_000 &&
      firstSuspension.workflowTime.nanos == 123)
    "first suspension did not expose Workflow Task time"

  let firstRequest := firstRequests[0]!
  let secondRequest := firstRequests[1]!
  let firstCompletion := completion firstRequest "one" 1_700_000_011 800
  let secondCompletion := completion secondRequest "two" 1_700_000_022 900
  match Engine.resumeLocalActivities firstSuspension #[firstCompletion] with
  | .error (.machineFinalization (.localActivityOutstanding 2)) => pure ()
  | .error error =>
      fail s!"partial execution batch produced the wrong error: {repr error}"
  | .ok _ => fail "a partial Local Activity execution batch was accepted"

  let afterFirstBatch ← getOk "exact Local Activity batch did not resume" <|
    Engine.resumeLocalActivities firstSuspension
      #[secondCompletion, firstCompletion]
  let secondSuspension ← match afterFirstBatch.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "resumed execution omitted its second suspension"
  let secondRequests ← executableRequests secondSuspension.work
  expect (secondRequests.size == 1 &&
      secondRequests[0]!.activity_id == "activity-3" &&
      secondRequests[0]!.seq == 3)
    "second suspension changed its newly scheduled Local Activity"
  expect (secondSuspension.workflowTime.seconds == 1_700_000_022 &&
      secondSuspension.workflowTime.nanos == 900)
    "second suspension did not max-fold prior completion time"

  let thirdCompletion := completion secondRequests[0]!
    "three" 1_700_000_025 100
  let finishedDrive ← getOk "second Local Activity batch did not resume" <|
    Engine.resumeLocalActivities secondSuspension #[thirdCompletion]
  let finished ← match finishedDrive.view with
    | .complete result => pure result
    | .suspended suspension =>
        fail s!"live execution unexpectedly requested {suspension.work.size} more Local Activities"

  expect (finished.activationCount == 1 &&
      finished.completion.forceCreateNewWorkflowTask)
    "staged Local Activities changed logical activation accounting"
  expect (finished.completion.intents.size == 3 &&
      finished.completion.commands.size == 3 &&
      finished.completion.commands.all fun command =>
        command.command_type == Temporal.Proto.commandRecordMarker)
    "live completion did not emit exactly three canonical marker commands"
  expect (finished.completion.coreUsedFlags == #[1])
    "first live Local Activity use did not introduce Core flag 1"

  let secondMarker ← markerAttributesAt finished.completion.intents 0
  let firstMarker ← markerAttributesAt finished.completion.intents 1
  let thirdMarker ← markerAttributesAt finished.completion.intents 2
  let markerEvents := #[
    markerRecorded 5 4 secondMarker,
    markerRecorded 6 4 firstMarker,
    markerRecorded 7 4 thirdMarker
  ]
  let indexed ← match Workflow.LocalActivity.index 4 markerEvents with
    | .ok indexed => pure indexed
    | .error error => fail s!"live marker intents were not canonical: {repr error}"
  expect (indexed.map (fun recorded => recorded.data.seq) == #[2, 1, 3])
    "marker intents did not preserve observed completion order"

  let replayHistory := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123,
    workflowTaskCompleted 4 2 3 #[1]
  ] ++ markerEvents ++ #[
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100 456
  ]
  let replayDrive ← getOk "Local Activity marker replay failed" <|
    Engine.runDriven "payments" registration.frontend (task replayHistory 3 9)
  let replayed ← match replayDrive.view with
    | .complete result => pure result
    | .suspended suspension =>
        fail s!"replay dispatched {suspension.work.size} Local Activity bodies"
  expect (replayed.activationCount == 2 &&
      replayed.matchedCommands.isEmpty)
    "replay did not consume Local Activity markers in their owned ledger"
  expect (replayed.completion.intents.size == 1 &&
      replayed.completion.coreUsedFlags.isEmpty)
    "replay leaked Local Activity markers or reintroduced Core flag 1"
  match replayed.completion.intents[0]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "current activation did not resume past replay quiescence"

private def testQueuedCancellationDriveAndReplay : IO Unit := do
  let cases : Array (String × Workflow.LocalActivity.CancellationType × Bool) := #[
    ("wait", .WAIT_CANCELLATION_COMPLETED, true),
    ("try", .TRY_CANCEL, false),
    ("abandon", .ABANDON, false)
  ]
  for (label, policy, waitForConfirmation) in cases do
    let registration := cancellationRegistration policy
    let initial ← getOk s!"{label} cancellation drive failed" <|
      Engine.runDriven "payments" registration.frontend initialTask
    let suspension ← match initial.view with
      | .suspended suspension => pure suspension
      | .complete _ =>
          fail s!"{label} cancellation completed without Worker materialization"
    expect (suspension.work.size == 1)
      s!"{label} cancellation produced the wrong work count"
    let canceledRequest ← match suspension.work[0]? with
      | some (Workflow.LocalActivity.Work.cancelBeforeStart request) => pure request
      | some (Workflow.LocalActivity.Work.execute request) =>
          fail s!"{label} cancellation tried to execute {request.activity_id}"
      | none => fail s!"{label} cancellation work was missing"
    expect (canceledRequest.seq == 1 &&
        canceledRequest.cancellation_type == policy)
      s!"{label} cancellation changed request identity or policy"

    let finishedDrive ← getOk s!"{label} cancellation did not resume" <|
      Engine.resumeLocalActivities suspension #[
        canceledCompletion canceledRequest waitForConfirmation
      ]
    let finished ← match finishedDrive.view with
      | .complete result => pure result
      | .suspended next =>
          fail s!"{label} cancellation requested {next.work.size} extra work items"
    expect (finished.completion.intents.size == 1 &&
        finished.completion.commands.size == 1)
      s!"{label} cancellation did not emit exactly one marker"
    let marker ← markerAttributesAt finished.completion.intents 0
    let indexed ← match Workflow.LocalActivity.index 4 #[
        markerRecorded 5 4 marker
      ] with
      | .ok indexed => pure indexed
      | .error error =>
          fail s!"{label} cancellation marker was invalid: {repr error}"
    let some recorded := indexed[0]?
      | fail s!"{label} cancellation marker was not indexed"
    expect (recorded.data.seq == 1 &&
        recorded.data.complete_time.isSome == waitForConfirmation)
      s!"{label} cancellation marker changed sequence or completion-time policy"
    match recorded.result.status with
    | some (.cancelled value) =>
        match value.failure.bind (·.failure_info) with
        | some (.canceled_failure_info _) => pure ()
        | _ => fail s!"{label} marker omitted canceled failure info"
    | _ => fail s!"{label} marker did not contain a canceled result"

    let replayHistory := #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 123,
      workflowTaskCompleted 4 2 3 #[1],
      markerRecorded 5 4 marker,
      workflowTaskScheduled 6,
      workflowTaskStarted 7 6 1_700_000_100 456
    ]
    let replay ← getOk s!"{label} cancellation replay failed" <|
      Engine.runDriven "payments" registration.frontend (task replayHistory 3 7)
    let replayed ← match replay.view with
      | .complete result => pure result
      | .suspended unexpected =>
          fail s!"{label} cancellation replay dispatched {unexpected.work.size} work items"
    expect (replayed.completion.intents.size == 1)
      s!"{label} cancellation replay leaked or duplicated its marker"
    match replayed.completion.intents[0]? with
    | some (Command.Intent.completeWorkflow _) => pure ()
    | _ => fail s!"{label} cancellation replay did not resume the Workflow"

def main : IO Unit := do
  testStagedLiveDriveAndReplay
  testQueuedCancellationDriveAndReplay
  IO.println "Engine Local Activity drive tests passed"

end Temporal.Test.EngineLocalActivityDrive

def main : IO Unit :=
  Temporal.Test.EngineLocalActivityDrive.main
