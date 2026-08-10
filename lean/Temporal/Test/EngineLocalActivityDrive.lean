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
    (nanos : Int32 := 0)
    (historySizeBytes : Int64 := 0)
    (continueAsNewSuggested : Bool := false)
    (reasons : Array Activation.SuggestContinueAsNewReason := #[])
    (targetWorkerDeploymentVersionChanged : Bool := false) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
    history_size_bytes := historySizeBytes
    suggest_continue_as_new := continueAsNewSuggested
    suggest_continue_as_new_reasons := reasons
    target_worker_deployment_version_changed :=
      targetWorkerDeploymentVersionChanged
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

private def timerStarted
    (eventId workflowTaskCompletedEventId : Int64)
    (timerId : String) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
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

private def workflowCompleted
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCompleted with
  attributes := some (.workflow_execution_completed_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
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

private def checkpointWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Timer.start {
    timer_id := "before-local"
    start_to_fire_timeout := some (duration 60)
  }
  let _ ← LocalActivity.executeOnce (request 1)
  Workflow.quiesce

private def contextTimerId (context : Temporal.Workflow.Context) : String :=
  let reason := context.suggestContinueAsNewReasons[0]?
    |>.map (·.toInt32.toInt) |>.getD (-1)
  s!"context-{context.historyLength}-{context.historySizeBytes}-\
{context.continueAsNewSuggested}-{context.targetWorkerDeploymentVersionChanged}-\
{reason}"

private def contextRefreshWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← LocalActivity.executeOnce (request 1)
  let context ← Workflow.context
  let _ ← Timer.start {
    timer_id := contextTimerId context
    start_to_fire_timeout := some (duration 60)
  }
  Workflow.quiesce

private def checkpointRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := checkpointWorkflow
}

private def contextRefreshRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := contextRefreshWorkflow
}

private def registration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := stagedWorkflow
}

private def terminalQueuedRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← LocalActivity.start (request 20)
    pure ()
}

private def terminalCancellationRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← LocalActivity.start (request 21) .TRY_CANCEL
    LocalActivity.cancel handle
    pure ()
}

private def cancellationWorkflow
    (policy : Workflow.LocalActivity.CancellationType)
    (_ : Unit) : Workflow Unit := do
  let handle ← LocalActivity.start (request 10) policy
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

private def canonicalMarker
    (request : Request) (completion : Completion) :
    IO Workflow.LocalActivity.RecordMarkerAttributes :=
  match Workflow.LocalActivity.markerAttributes request completion with
  | .ok attributes => pure attributes
  | .error error => fail s!"canonical Local Activity marker failed: {repr error}"

private def executableRequests
    (work : Array Workflow.LocalActivity.Work) : IO (Array Request) :=
  work.mapM fun item =>
    match item with
    | .execute request => pure request
    | .cancelBeforeStart request =>
        fail s!"unexpected queued cancellation for {request.activity_id}"
    | .cancelAfterStart request =>
        fail s!"unexpected in-flight cancellation for {request.activity_id}"

private def testTerminalDropsQueuedLiveAndReplay : IO Unit := do
  let driven ← getOk "terminal Local Activity live drive failed" <|
    Engine.runDriven "payments" terminalQueuedRegistration.frontend initialTask
  let completed ← match driven.view with
    | .complete result => pure result
    | .suspended suspension =>
        fail s!"terminal Workflow dispatched {suspension.work.size} Local Activities"
  expect (Machine.Store.isTerminating completed.finalStore &&
      Machine.Store.outstandingLocalActivityCount completed.finalStore == 0 &&
      completed.completion.intents.size == 1)
    "terminal Workflow retained its queued Local Activity"
  match completed.completion.intents[0]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "terminal Workflow omitted its completion command"

  let closed : Engine.ClosedHistory := {
    execution := {
      workflow_id := "workflow-1"
      run_id := "run-1"
    }
    workflowType := { name := "LocalActivityWorkflow" }
    history := { events := #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 123,
      workflowTaskCompleted 4 2 3 completed.completion.coreUsedFlags,
      workflowCompleted 5 4
    ] }
  }
  let replayed ← getOk "terminal Local Activity replay failed" <|
    Engine.replayClosed "payments" terminalQueuedRegistration.frontend closed
  expect (replayed.activationCount == 1 && replayed.terminalEventId == 5 &&
      replayed.matchedCommands.map (fun matched => matched.eventId) == #[5] &&
      Machine.Store.isTerminating replayed.finalStore &&
      Machine.Store.outstandingLocalActivityCount replayed.finalStore == 0)
    "terminal replay demanded a missing Local Activity marker"

private def testTerminalDrivesReservedCancellationMarker : IO Unit := do
  let driven ← getOk "terminal cancellation drive failed" <|
    Engine.runDriven "payments" terminalCancellationRegistration.frontend
      initialTask
  let suspension ← match driven.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "reserved terminal cancellation was abandoned"
  expect (suspension.work.size == 1 && suspension.heartbeatCheckpoint.isNone)
    "reserved terminal cancellation exposed an unsafe checkpoint"
  let request ← match suspension.work[0]? with
    | some (Workflow.LocalActivity.Work.cancelBeforeStart request) => pure request
    | _ => fail "reserved terminal cancellation did not produce synthetic work"
  let resumed ← getOk "reserved terminal cancellation did not resume" <|
    Engine.resumeLocalActivities suspension #[canceledCompletion request false]
  let completed ← match resumed.view with
    | .complete result => pure result
    | .suspended next =>
        fail s!"reserved terminal cancellation requested {next.work.size} more work"
  expect (completed.completion.intents.size == 2 &&
      Machine.Store.outstandingLocalActivityCount completed.finalStore == 0)
    "reserved terminal cancellation did not settle exactly once"
  let _ ← markerAttributesAt completed.completion.intents 0
  match completed.completion.intents[1]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "reserved cancellation marker did not precede Workflow completion"

private def testStagedLiveDriveAndReplay : IO Unit := do
  let initial ← getOk "initial Local Activity drive failed" <|
    Engine.runDriven "payments" registration.frontend initialTask
  let firstSuspension ← match initial.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "live execution completed without its first suspension"
  let firstRequests ← executableRequests firstSuspension.work
  expect (firstRequests.map (fun value => value.activity_id) ==
      #["activity-1", "activity-2"] &&
      firstRequests.map (fun value => value.seq) == #[1, 2] &&
      firstRequests.all fun value =>
        value.cancellation_type == .TRY_CANCEL)
    "first suspension changed deterministic identity or SDK cancellation default"
  expect (firstSuspension.workflowTime.seconds == 1_700_000_000 &&
      firstSuspension.workflowTime.nanos == 123)
    "first suspension did not expose Workflow Task time"
  let some initialCheckpoint := firstSuspension.heartbeatCheckpoint
    | fail "first suspension omitted its heartbeat checkpoint"
  expect (initialCheckpoint.completion.forceCreateNewWorkflowTask &&
      Machine.Store.outstandingLocalActivityCount initialCheckpoint.finalStore == 2)
    "heartbeat checkpoint did not force rollover or retain both machines"

  let firstRequest := firstRequests[0]!
  let secondRequest := firstRequests[1]!
  let firstCompletion := completion firstRequest "one" 1_700_000_011 800
  let secondCompletion := completion secondRequest "two" 1_700_000_022 900
  let partialDrive ← getOk "partial Local Activity delivery failed" <|
    Engine.resumeLocalActivities firstSuspension #[firstCompletion]
  let partialSuspension ← match partialDrive.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "partial Local Activity delivery completed the drive"
  expect partialSuspension.work.isEmpty
    "partial delivery transferred an already worker-owned Local Activity again"
  let some partialCheckpoint := partialSuspension.heartbeatCheckpoint
    | fail "partial delivery omitted its heartbeat checkpoint"
  expect (partialCheckpoint.completion.forceCreateNewWorkflowTask &&
      partialCheckpoint.completion.intents.size == 1 &&
      Machine.Store.outstandingLocalActivityCount partialCheckpoint.finalStore == 1)
    "partial checkpoint lost its marker or unresolved machine"
  match Engine.resumeLocalActivities firstSuspension
      #[firstCompletion, firstCompletion] with
  | .error (.machineFinalization (.duplicateLocalActivityCompletion seq)) =>
      expect (seq == firstCompletion.data.seq)
        "duplicate completion reported the wrong sequence"
  | .error error =>
      fail s!"duplicate execution delivery produced the wrong error: {repr error}"
  | .ok _ => fail "duplicate Local Activity completion delivery was accepted"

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

private def testCommandBearingHeartbeatCheckpoint : IO Unit := do
  let driven ← getOk "command-bearing Local Activity drive failed" <|
    Engine.startSessionDriven "payments" checkpointRegistration.frontend initialTask
  let suspension ← match driven.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "command-bearing drive did not suspend"
  let some checkpoint := suspension.heartbeatCheckpoint
    | fail "command-bearing suspension omitted its checkpoint"
  expect (checkpoint.completion.forceCreateNewWorkflowTask &&
      checkpoint.completion.intents.size == 1 &&
      checkpoint.completion.commands.size == 1 &&
      checkpoint.completion.coreUsedFlags == #[1] &&
      Machine.Store.outstandingLocalActivityCount checkpoint.finalStore == 1)
    "heartbeat checkpoint did not retain commands, flag, and unresolved machine"
  match checkpoint.completion.intents[0]? with
  | some (Command.Intent.startTimer attributes) =>
      expect (attributes.timer_id == "before-local")
        "heartbeat checkpoint changed its ready Timer command"
  | _ => fail "heartbeat checkpoint omitted its ready Timer command"

  let replacementTask := task #[
    workflowTaskCompleted 4 2 3 #[1],
    timerStarted 5 4 "before-local",
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_030
  ] 3 7
  let advanced ← getOk "accepted heartbeat session did not advance" <|
    Engine.advanceSessionDriven "payments" checkpoint.session replacementTask
  let replacementSuspension ← match advanced.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "replacement task lost its outstanding Local Activity"
  expect replacementSuspension.work.isEmpty
    "replacement task transferred an already worker-owned execution"
  let some replacementCheckpoint := replacementSuspension.heartbeatCheckpoint
    | fail "replacement task omitted its heartbeat checkpoint"
  expect (replacementCheckpoint.activationCount == 0 &&
      replacementCheckpoint.matchedCommands.map (fun matched => matched.eventId) ==
        #[5] && replacementCheckpoint.completion.intents.isEmpty)
    "heartbeat replacement reactivated workflow code or repeated prior commands"

  let requests ← executableRequests suspension.work
  let resumed ← getOk "replacement task did not accept retained completion" <|
    Engine.resumeLocalActivities replacementSuspension #[
      completion requests[0]! "done" 1_700_000_040
    ]
  let resumed ← match resumed.view with
    | .complete result => pure result
    | .suspended next =>
        fail s!"retained completion requested {next.work.size} more activities"
  expect (resumed.completion.intents.size == 1 &&
      resumed.completion.forceCreateNewWorkflowTask)
    "retained completion did not emit its marker and quiescence rollover"
  let _ ← markerAttributesAt resumed.completion.intents 0
  pure ()

private def testHeartbeatReplayChain : IO Unit := do
  let assignedRequest := {
    request 1 with
    seq := 2
    attempt := 1
    original_schedule_time := some (timestamp 1_700_000_000 123)
  }
  let completed := completion assignedRequest "done" 1_700_000_090 500
  let marker ← canonicalMarker assignedRequest completed
  let history := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123,
    workflowTaskCompleted 4 2 3 #[1],
    timerStarted 5 4 "before-local",
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_030,
    workflowTaskCompleted 8 6 7,
    workflowTaskScheduled 9,
    workflowTaskStarted 10 9 1_700_000_060,
    workflowTaskCompleted 11 9 10,
    markerRecorded 12 11 marker,
    workflowTaskScheduled 13,
    workflowTaskStarted 14 13 1_700_000_100
  ]
  let driven ← getOk "Local Activity heartbeat-chain replay failed" <|
    Engine.runDriven "payments" checkpointRegistration.frontend
      (task history 10 14)
  let replayed ← match driven.view with
    | .complete result => pure result
    | .suspended suspension =>
        fail s!"heartbeat-chain replay dispatched {suspension.work.size} activities"
  expect (replayed.activationCount == 2 &&
      replayed.matchedCommands.map (fun matched => matched.eventId) == #[5])
    "heartbeat replacements activated the frontend or changed command matching"
  expect (replayed.completion.intents.size == 1 &&
      replayed.completion.coreUsedFlags.isEmpty)
    "heartbeat replay leaked its Local Activity marker or repeated Core flag 1"
  match replayed.completion.intents[0]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "heartbeat replay did not resume past explicit quiescence"

private def testHeartbeatRefreshesWorkflowContext : IO Unit := do
  let initial := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123
      (historySizeBytes := 30)
  ] 0 3
  let first ← getOk "context heartbeat start failed" <|
    Engine.startSessionDriven "payments" contextRefreshRegistration.frontend
      initial
  let firstSuspension ← match first.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "context heartbeat start did not suspend"
  let requests ← executableRequests firstSuspension.work
  expect (requests.size == 1)
    "context heartbeat start changed its Local Activity work"
  let some firstCheckpoint := firstSuspension.heartbeatCheckpoint
    | fail "context heartbeat start omitted its checkpoint"

  let reason :=
    _root_.temporal.api.enums.v1.SuggestContinueAsNewReason.fromInt32 9001
  let middleTask := task #[
    workflowTaskCompleted 4 2 3 #[1],
    workflowTaskScheduled 5,
    workflowTaskStarted 6 5 1_700_000_030
      (historySizeBytes := 60)
  ] 3 6
  let middle ← getOk "first context heartbeat replacement failed" <|
    Engine.advanceSessionDriven "payments" firstCheckpoint.session middleTask
  let middleSuspension ← match middle.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "first context heartbeat replacement did not suspend"
  expect (middleSuspension.work.isEmpty &&
      middleSuspension.heartbeatCheckpoint.isSome)
    "first context heartbeat replacement retransferred Local Activity work"
  let some middleCheckpoint := middleSuspension.heartbeatCheckpoint
    | fail "first context heartbeat replacement omitted its checkpoint"

  let latestTask := task #[
    workflowTaskCompleted 7 5 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_060
      (historySizeBytes := 90)
      (continueAsNewSuggested := true)
      (reasons := #[reason])
      (targetWorkerDeploymentVersionChanged := true)
  ] 6 9
  let latest ← getOk "second context heartbeat replacement failed" <|
    Engine.advanceSessionDriven "payments" middleCheckpoint.session latestTask
  let latestSuspension ← match latest.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "second context heartbeat replacement did not suspend"
  expect (latestSuspension.work.isEmpty &&
      latestSuspension.heartbeatCheckpoint.isSome)
    "second context heartbeat replacement retransferred Local Activity work"

  let resumed ← getOk "latest context heartbeat completion failed" <|
    Engine.resumeLocalActivities latestSuspension #[
      completion requests[0]! "done" 1_700_000_070
    ]
  let resumed ← match resumed.view with
    | .complete result => pure result
    | .suspended next =>
        fail s!"context heartbeat requested {next.work.size} extra activities"
  let expectedTimerId := "context-9-90-true-true-9001"
  let timerIds := resumed.completion.intents.filterMap fun
    | .startTimer attributes => some attributes.timer_id
    | _ => none
  expect (resumed.activationCount == 0 && timerIds == #[expectedTimerId])
    "Local Activity resume observed stale physical Workflow context"
  let marker ← markerAttributesAt resumed.completion.intents 0

  let replayHistory := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123
      (historySizeBytes := 30),
    workflowTaskCompleted 4 2 3 #[1],
    workflowTaskScheduled 5,
    workflowTaskStarted 6 5 1_700_000_030
      (historySizeBytes := 60),
    workflowTaskCompleted 7 5 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_060
      (historySizeBytes := 90)
      (continueAsNewSuggested := true)
      (reasons := #[reason])
      (targetWorkerDeploymentVersionChanged := true),
    workflowTaskCompleted 10 8 9,
    markerRecorded 11 10 marker,
    timerStarted 12 10 expectedTimerId,
    workflowTaskScheduled 13,
    workflowTaskStarted 14 13 1_700_000_100
      (historySizeBytes := 140)
  ]
  let replay ← getOk "context heartbeat replay failed" <|
    Engine.runDriven "payments" contextRefreshRegistration.frontend
      (task replayHistory 9 14)
  let replayed ← match replay.view with
    | .complete result => pure result
    | .suspended unexpected =>
        fail s!"context heartbeat replay dispatched {unexpected.work.size} work"
  expect (replayed.activationCount == 2 &&
      replayed.matchedCommands.map (fun matched => matched.eventId) == #[12])
    "context heartbeat replay used a later or earlier physical boundary"
  match replayed.completion.intents.back? with
  | some (.completeWorkflow _) => pure ()
  | _ => fail "context heartbeat replay did not finish on the current task"

private def testHeartbeatCrashRedispatch : IO Unit := do
  let history := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 123,
    workflowTaskCompleted 4 2 3 #[1],
    timerStarted 5 4 "before-local",
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_030,
    workflowTaskCompleted 8 6 7,
    workflowTaskScheduled 9,
    workflowTaskStarted 10 9 1_700_000_060
  ]
  let driven ← getOk "markerless heartbeat replay failed" <|
    Engine.runDriven "payments" checkpointRegistration.frontend
      (task history 7 10)
  let suspension ← match driven.view with
    | .suspended suspension => pure suspension
    | .complete _ => fail "markerless replay did not redispatch at the live frontier"
  let requests ← executableRequests suspension.work
  expect (requests.size == 1 && requests[0]!.seq == 2 &&
      requests[0]!.activity_id == "activity-1")
    "crash redispatch changed or duplicated the retained Local Activity"
  let some checkpoint := suspension.heartbeatCheckpoint
    | fail "crash redispatch omitted its current-task checkpoint"
  expect (checkpoint.activationCount == 1 &&
      checkpoint.completion.intents.isEmpty &&
      checkpoint.completion.forceCreateNewWorkflowTask &&
      Machine.Store.outstandingLocalActivityCount checkpoint.finalStore == 1)
    "crash redispatch reactivated workflow code or repeated prior commands"
  let resumed ← getOk "crash redispatch completion failed" <|
    Engine.resumeLocalActivities suspension #[
      completion requests[0]! "redispatched" 1_700_000_070
    ]
  let resumed ← match resumed.view with
    | .complete result => pure result
    | .suspended next =>
        fail s!"crash redispatch requested {next.work.size} extra activities"
  expect (resumed.activationCount == 1 &&
      resumed.completion.intents.size == 1 &&
      resumed.completion.forceCreateNewWorkflowTask)
    "crash redispatch completion changed activation ownership or marker output"
  let _ ← markerAttributesAt resumed.completion.intents 0
  pure ()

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
      | some (Workflow.LocalActivity.Work.cancelAfterStart request) =>
          fail s!"{label} cancellation unexpectedly targeted {request.activity_id} after handoff"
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
  testTerminalDropsQueuedLiveAndReplay
  testTerminalDrivesReservedCancellationMarker
  testStagedLiveDriveAndReplay
  testCommandBearingHeartbeatCheckpoint
  testHeartbeatReplayChain
  testHeartbeatRefreshesWorkflowContext
  testHeartbeatCrashRedispatch
  testQueuedCancellationDriveAndReplay
  IO.println "Engine Local Activity drive tests passed"

end Temporal.Test.EngineLocalActivityDrive

def main : IO Unit :=
  Temporal.Test.EngineLocalActivityDrive.main
