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

private def encodeWireCommand
    (detail : String) (command : Engine.WireCommand) : IO ByteArray :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .ok encoded => pure encoded
  | .error _ => fail detail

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
    (input : Option Activation.Payloads := none)
    (header : Option Activation.Header := none) : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    input
    header
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowSignaled
    (input : Option Activation.Payloads := none)
    (header : Option Activation.Header := none) : Event := {
  event 2 Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
    input
    header
    identity := "sender"
  })
}

private def cancellationRequestedAt
    (eventId : Int64)
    (cause : String := "operator request") : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCancelRequested with
  attributes := some (.workflow_execution_cancel_requested_event_attributes {
    cause
    identity := "operator"
  })
}

private def cancellationRequested : Event :=
  cancellationRequestedAt 3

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

private abbrev SuggestContinueAsNewReason :=
  _root_.temporal.api.enums.v1.SuggestContinueAsNewReason

private def contextualWorkflowTaskStarted
    (eventId scheduledEventId seconds : Int64)
    (historySizeBytes : Int64)
    (continueAsNewSuggested : Bool)
    (reasons : Array SuggestContinueAsNewReason)
    (targetWorkerDeploymentVersionChanged : Bool)
    (nanos : Int32 := 0) : Event := {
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
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def markerRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (markerName : String) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := markerName
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerStarted
    (eventId workflowTaskCompletedEventId : Int64)
    (timerId : String := "timer-1") : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (eventId startedEventId : Int64)
    (timerId : String := "timer-1") : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def childInitiated
    (eventId workflowTaskCompletedEventId : Int64)
    (control : String) (workflowId : String := "child-1") : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := "ChildWorkflow" }
    control
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def childStarted
    (eventId initiatedEventId : Int64)
    (workflowId : String := "child-1")
    (runId : String := "child-run") : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionStarted with
  attributes := some (.child_workflow_execution_started_event_attributes {
    «namespace» := "payments"
    initiated_event_id := initiatedEventId
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    workflow_type := some { name := "ChildWorkflow" }
  })
}

private def childCompleted
    (eventId initiatedEventId startedEventId : Int64)
    (workflowId : String := "child-1")
    (runId : String := "child-run")
    (result : Option Activation.Payloads := none) : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionCompleted with
  attributes := some (.child_workflow_execution_completed_event_attributes {
    result
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := initiatedEventId
    started_event_id := startedEventId
  })
}

private def childFailed
    (eventId initiatedEventId startedEventId : Int64)
    (detail : String)
    (workflowId : String := "child-1")
    (runId : String := "child-run") : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionFailed with
  attributes := some (.child_workflow_execution_failed_event_attributes {
    failure := some { «message» := detail }
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := initiatedEventId
    started_event_id := startedEventId
    retry_state := .RETRY_STATE_NON_RETRYABLE_FAILURE
  })
}

private def childCanceled
    (eventId initiatedEventId startedEventId : Int64)
    (workflowId : String := "child-1")
    (runId : String := "child-run")
    (details : Option Activation.Payloads := none) : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionCanceled with
  attributes := some (.child_workflow_execution_canceled_event_attributes {
    details
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := initiatedEventId
    started_event_id := startedEventId
  })
}

private def childStartFailed
    (eventId initiatedEventId workflowTaskCompletedEventId : Int64)
    (control : String)
    (workflowId : String := "child-1") : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionFailed with
  attributes := some (.start_child_workflow_execution_failed_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := "ChildWorkflow" }
    cause :=
      .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS
    control
    initiated_event_id := initiatedEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def childCancelInitiated
    (eventId workflowTaskCompletedEventId : Int64)
    (control workflowId runId : String) : Event := {
  event eventId
    Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated with
  attributes := some
    (.request_cancel_external_workflow_execution_initiated_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    control
    child_workflow_only := true
  })
}

private def childCancelRequested
    (eventId initiatedEventId : Int64)
    (workflowId runId : String) : Event := {
  event eventId Temporal.Proto.eventExternalWorkflowExecutionCancelRequested with
  attributes := some
    (.external_workflow_execution_cancel_requested_event_attributes {
    initiated_event_id := initiatedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
  })
}

private def typedActivityScheduled
    (eventId workflowTaskCompletedEventId : Int64)
    (activityId : String := "1") : Event := {
  event eventId Temporal.Proto.eventActivityTaskScheduled with
  attributes := some (.activity_task_scheduled_event_attributes {
    activity_id := activityId
    activity_type := some { name := "TypedActivity" }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def typedActivityStarted
    (eventId scheduledEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventActivityTaskStarted with
  attributes := some (.activity_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def typedActivityCompleted
    (eventId scheduledEventId startedEventId : Int64)
    (result : Option Activation.Payloads) : Event := {
  event eventId Temporal.Proto.eventActivityTaskCompleted with
  attributes := some (.activity_task_completed_event_attributes {
    result
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def typedActivityFailed
    (eventId scheduledEventId startedEventId : Int64)
    (detail : String) : Event := {
  event eventId Temporal.Proto.eventActivityTaskFailed with
  attributes := some (.activity_task_failed_event_attributes {
    failure := some { «message» := detail }
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def typedActivityTimedOut
    (eventId scheduledEventId startedEventId : Int64)
    (detail : String) : Event := {
  event eventId Temporal.Proto.eventActivityTaskTimedOut with
  attributes := some (.activity_task_timed_out_event_attributes {
    failure := some { «message» := detail }
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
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

private def typedActivityDefinition :
    _root_.Temporal.Activity.Definition String String := {
  name := "TypedActivity"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def typedActivityEnvelopeStage :
    _root_.Temporal.PayloadCodec.Stage := {
  name := "typed-activity-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "A".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "A".toUTF8 do
      throw "typed Activity envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def typedEncodedActivityDefinition :
    _root_.Temporal.Activity.Definition String String := {
  typedActivityDefinition with
  payloadCodecs := match _root_.Temporal.PayloadCodec.Chain.create
      #[typedActivityEnvelopeStage] with
    | .ok chain => chain
    | .error _ => .empty
}

private def typedUnitActivityDefinition :
    _root_.Temporal.Activity.Definition String Unit := {
  name := "TypedActivity"
  inputCodec := stringCodec
  outputCodec := unitCodec
}

private def duration
    (seconds : Int64) (nanos : Int32 := 0) :
    _root_.google.protobuf.Duration := {
  seconds
  nanos
}

private def typedActivityHeader : Activation.Header := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "trace" (Payloads.stringPayload "trace-value")
}

private def typedActivityRetryPolicy : Activity.RetryPolicy := {
  initial_interval := some (duration 1 2)
  backoff_coefficient := 2.5
  maximum_interval := some (duration 3 4)
  maximum_attempts := 5
  non_retryable_error_types := #["Fatal"]
}

private def typedActivityPriority : Activity.Priority := {
  priority_key := 7
  fairness_key := "tenant"
  fairness_weight := 1.5
}

private def typedActivityOptions : Activity.Options := {
  closeTimeouts := .startToClose (duration 30)
}

private def childAttributes : Command.StartChildWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "child-1"
  workflow_type := some { name := "ChildWorkflow" }
}

private def nexusAttributes : Nexus.ScheduleAttributes := {
  endpoint := "billing-endpoint"
  service := "payments"
  operation := "charge"
  input := some (Payloads.stringPayload "request")
  schedule_to_close_timeout := some (duration 30)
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

private def nexusScheduled
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
  attributes := some (.nexus_operation_scheduled_event_attributes {
    endpoint := nexusAttributes.endpoint
    service := nexusAttributes.service
    operation := nexusAttributes.operation
    input := nexusAttributes.input
    schedule_to_close_timeout := nexusAttributes.schedule_to_close_timeout
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    request_id := "nexus-request-1"
  })
}

private def nexusCompleted
    (eventId scheduledEventId : Int64) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_COMPLETED with
  attributes := some (.nexus_operation_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    result := some (Payloads.stringPayload "nexus-result")
    request_id := "nexus-request-1"
  })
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
  | nexus
  | properties
  | signal
  | cancellation
  | terminal
  | other
deriving BEq, DecidableEq, Repr

private def commandKind : Command.Intent → CommandKind
  | .withUserMetadata _ intent => commandKind intent
  | .startTimer _ => .timer
  | .recordMarker _ => .marker
  | .scheduleActivity _ => .activity
  | .upsertSearchAttributes _ => .searchAttributes
  | .startChildWorkflow _ => .child
  | .scheduleNexusOperation _ => .nexus
  | .modifyWorkflowProperties _ => .properties
  | .signalExternalWorkflow _ => .signal
  | .requestCancelExternalWorkflow _ => .cancellation
  | .completeWorkflow _ | .failWorkflow _ | .cancelWorkflow _ |
      .continueAsNew _ => .terminal
  | _ => .other

private inductive UpdateCommandKind where
  | accepted (protocolInstanceId : String)
  | completed (protocolInstanceId : String)
deriving BEq, DecidableEq, Repr

private def updateCommandKind? : Command.Intent → Option UpdateCommandKind
  | .protocolMessage protocol =>
      match protocol.expectedEvent with
      | .updateAccepted protocolInstanceId _ _ =>
          some (.accepted protocolInstanceId)
      | .updateCompleted protocolInstanceId =>
          some (.completed protocolInstanceId)
  | _ => none

private def orderingWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Timer.start timerAttributes
  Workflow.recordMarker markerAttributes
  let _ ← Activity.start .TRY_CANCEL activityAttributes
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

private def durationTimerWorkflow (_ : Unit) : Workflow Unit := do
  let resolution ← Timer.sleepFor { seconds := 2, nanos := 3 }
    .detached
  match resolution with
  | .fired => pure ()
  | .canceled => Workflow.failMessage "duration Timer was canceled"

private def durationTimerRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := durationTimerWorkflow
}

private def testDurationTimerAPI : IO Unit := do
  let initial ← getOk "duration Timer start failed" <|
    Engine.run "payments" durationTimerRegistration.frontend firstTask
  let some intent := initial.completion.intents[0]?
    | fail "duration Timer omitted its start command"
  match intent with
  | .startTimer attributes =>
      let timeoutMatches := match attributes.start_to_fire_timeout with
        | some timeout => timeout.seconds == 2 && timeout.nanos == 3
        | none => false
      expect (attributes.timer_id == "temporal-lean-timer-1" && timeoutMatches)
        "duration Timer changed its deterministic ID or timeout"
  | _ => fail "duration Timer emitted the wrong command family"
  match initial.finalStore.timers[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached)
        "duration Timer lost its cancellation scope"
  | none => fail "duration Timer omitted its operation machine"

  let replayTask := {
    task #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      timerStarted 5 4 "temporal-lean-timer-1",
      timerFired 6 5 "temporal-lean-timer-1",
      workflowTaskScheduled 7,
      workflowTaskStarted 8 7 1_700_000_100 8
    ] 8 with previous_started_event_id := 3
  }
  let replayed ← getOk "duration Timer replay failed" <|
    Engine.run "payments" durationTimerRegistration.frontend replayTask
  expect (replayed.matchedCommands.map (·.eventId) == #[5] &&
      replayed.completion.intents.map commandKind == #[.terminal])
    "duration Timer did not preserve its generated identity across replay"

  let expectInvalid
      (label : String) (workflow : Workflow Unit) : IO Unit :=
    let registration : Registered Unit Unit := {
      inputCodec := unitCodec
      resultCodec := unitCodec
      workflow := fun _ => workflow
    }
    match Engine.run "payments" registration.frontend firstTask with
    | .error (.frontendFailure 3
        (.scheduler (.driverAbort (.handlerFailure detail)))) =>
        expect (detail.contains "Timer" &&
            (detail.contains "duration" || detail.contains "timeout"))
          s!"{label}: validation provenance changed"
    | .error error => fail s!"{label}: validation error changed: {repr error}"
    | .ok _ => fail s!"{label}: invalid Timer allocated an operation"
  expectInvalid "zero duration Timer" do
    let _ ← Timer.startFor {}
    Workflow.quiesce
  expectInvalid "non-canonical duration Timer" do
    let _ ← Timer.startFor { seconds := 1, nanos := 1_000_000_000 }
    Workflow.quiesce

  let maximumRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := fun _ => do
      let _ ← Timer.startFor {
        seconds := 315_576_000_000, nanos := 999_999_999
      }
      Workflow.quiesce
  }
  let maximum ← getOk "canonical maximum Timer duration failed" <|
    Engine.run "payments" maximumRegistration.frontend firstTask
  let some maximumIntent := maximum.completion.intents[0]?
    | fail "canonical maximum Timer duration omitted its command"
  match maximumIntent with
  | .startTimer attributes =>
      expect (attributes.start_to_fire_timeout.map
          (fun timeout => (timeout.seconds, timeout.nanos)) ==
        some (315_576_000_000, 999_999_999))
        "canonical maximum Timer duration changed"
  | _ => fail "canonical maximum Timer duration omitted its command"

private def metadataTimerWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Timer.startForWithOptions { seconds := 4 }
    { summary := "wait for settlement" } .detached
  Workflow.quiesce

private def explicitMetadataTimerWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Timer.startWithOptions {
    timer_id := "external-timer"
    start_to_fire_timeout := some { seconds := 4 }
  } { summary := "external sleep" } .detached
  Workflow.quiesce

private def metadataTimerRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := metadataTimerWorkflow
}

private def testTimerMetadataOptions : IO Unit := do
  let result ← getOk "Timer metadata option failed" <|
    Engine.run "payments" metadataTimerRegistration.frontend firstTask
  match result.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.startTimer attributes)) =>
      expect (attributes.timer_id == "temporal-lean-timer-1" &&
          metadata.summary.map (fun payload => payload.data) ==
            some (Payloads.stringPayload "wait for settlement").data)
        "Timer metadata option changed its command or summary"
  | _ => fail "Timer metadata option omitted its annotated start command"

  let explicitRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := explicitMetadataTimerWorkflow
  }
  let explicit ← getOk "explicit Timer metadata option failed" <|
    Engine.run "payments" explicitRegistration.frontend firstTask
  match explicit.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.startTimer attributes)) =>
      expect (attributes.timer_id == "external-timer" &&
          metadata.summary.map (fun payload => payload.data) ==
            some (Payloads.stringPayload "external sleep").data)
        "explicit Timer metadata changed its identity or summary"
  | _ => fail "explicit Timer metadata omitted its annotated start command"

private def localCancellationScopeWorkflow (_ : Unit) : Workflow Unit := do
  let scope ← CancellationScope.create
  let _ ← Timer.startFor { seconds := 1 }
    (CancellationScope.operationScope scope)
  CancellationScope.cancel scope "local stop"
  let _ ← Timer.startFor { seconds := 2 }
    (CancellationScope.operationScope scope)
  let _ ← Timer.startFor { seconds := 3 } .detached

private def localCancellationScopeRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := localCancellationScopeWorkflow
}

private def testLocalCancellationScopeAPI : IO Unit := do
  let result ← getOk "local cancellation scope Workflow failed" <|
    Engine.run "payments" localCancellationScopeRegistration.frontend firstTask
  expect (result.completion.intents.map commandKind == #[.timer, .terminal])
    "local cancellation scope did not elide current and late scoped Timers"
  expect (result.finalStore.localCancellations.map (fun entry => entry.1) == [1])
    "local cancellation scope did not retain its deterministic identity"
  match result.finalStore.localCancellations with
  | [(_, cancellation)] =>
      expect (cancellation.reason == "local stop")
        "local cancellation scope changed its reason"
  | _ => fail "local cancellation scope registry changed shape"
  match result.finalStore.timers[0]?, result.finalStore.timers[1]?,
      result.finalStore.timers[2]? with
  | some first, some second, some third =>
      expect (first.cancellationScope == .local 1 true &&
          second.cancellationScope == .local 1 true &&
          third.cancellationScope == .detached)
        "public Timer starts lost their local cancellation scope"
  | _, _, _ => fail "local cancellation scope omitted Timer machines"
  let some scheduler := result.finalState.scheduler
    | fail "local cancellation scope lost its scheduler"
  expect (scheduler.nextCancellationScopeValue == 2 &&
      scheduler.nextOperationValue == 4)
    "local scope allocation consumed or changed the global operation sequence"

private def typedSearchAttributeWorkflow (_ : Unit) : Workflow Unit := do
  let tenant ← match Temporal.SearchAttributes.keywordKey "Tenant" with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed key failed: {repr error}"
  let enabled ← match Temporal.SearchAttributes.boolKey "Enabled" with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed key failed: {repr error}"
  let tenantValue ← match tenant.value "tenant-a" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"typed value failed: {repr error}"
  unless (← Workflow.getSearchAttribute tenant).isNone do
    Workflow.failMessage "absent initial Search Attribute became present"
  Workflow.upsertTypedSearchAttributes #[tenantValue.update, enabled.unset]
  unless (← Workflow.getSearchAttribute tenant) == some "tenant-a" do
    Workflow.failMessage "same-turn Search Attribute set was not visible"
  unless (← Workflow.getSearchAttribute enabled).isNone do
    Workflow.failMessage "same-turn Search Attribute unset remained visible"
  let current ← Workflow.currentSearchAttributes
  unless current.indexed_fields.get? "Tenant" |>.isSome do
    Workflow.failMessage "current Search Attributes omitted a same-turn set"
  Workflow.quiesce

private def typedSearchAttributeRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedSearchAttributeWorkflow
}

private def testTypedSearchAttributeWorkflowAPI : IO Unit := do
  let result ← getOk "typed Search Attribute Workflow failed" <|
    Engine.run "payments" typedSearchAttributeRegistration.frontend firstTask
  let some intent := result.completion.intents[0]?
    | fail "typed Search Attribute Workflow omitted its upsert command"
  let attributes ← match intent with
    | Command.Intent.upsertSearchAttributes attributes => pure attributes
    | _ => fail "typed Search Attribute Workflow emitted the wrong command"
  let some fields := attributes.search_attributes
    | fail "typed Search Attribute Workflow omitted its generated message"
  let some tenant := fields.indexed_fields.get? "Tenant"
    | fail "typed Search Attribute Workflow omitted its set"
  let some enabled := fields.indexed_fields.get? "Enabled"
    | fail "typed Search Attribute Workflow omitted its unset"
  expect (tenant.metadata.get? "type" == some "Keyword".toUTF8 &&
      String.fromUTF8? tenant.data == some "\"tenant-a\"" &&
      Temporal.Payloads.isNullPayload enabled)
    "typed Search Attribute Workflow changed its set or unset envelopes"

private def seededSearchAttributeWorkflow (_ : Unit) : Workflow Unit := do
  let tenant ← match Temporal.SearchAttributes.keywordKey "Tenant" with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed key failed: {repr error}"
  unless (← Workflow.getSearchAttribute tenant) == some "seed" do
    Workflow.failMessage "started Search Attribute was not visible"
  let changed ← match tenant.value "changed" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"typed value failed: {repr error}"
  Workflow.upsertTypedSearchAttributes #[changed.update]
  unless (← Workflow.getSearchAttribute tenant) == some "changed" do
    Workflow.failMessage "updated Search Attribute was not visible"
  Workflow.quiesce

private def seededSearchAttributeRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := seededSearchAttributeWorkflow
}

private def searchAttributeStartEvent
    (attributes : Activation.SearchAttributes) : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
    search_attributes := some attributes
  })
}

private def searchAttributesUpsertedEvent
    (attributes : Activation.SearchAttributes) : Event := {
  event 5 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := 4
    search_attributes := some attributes
  })
}

private def testCurrentSearchAttributesReplay : IO Unit := do
  let tenant ← match Temporal.SearchAttributes.keywordKey "Tenant" with
    | .ok key => pure key
    | .error error => fail s!"typed replay key failed: {repr error}"
  let seed ← match tenant.value "seed" with
    | .ok value => pure value
    | .error error => fail s!"typed replay seed failed: {repr error}"
  let changed ← match tenant.value "changed" with
    | .ok value => pure value
    | .error error => fail s!"typed replay update failed: {repr error}"
  let initial := Temporal.SearchAttributes.ofValues #[seed]
  let update := Temporal.SearchAttributes.ofUpdates #[changed.update]
  let replayTask := task #[] 7
  let replayTask := { replayTask with
    history := some { events := #[
      searchAttributeStartEvent initial,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      searchAttributesUpsertedEvent update,
      workflowTaskScheduled 6,
      workflowTaskStarted 7 6 1_700_000_001 7
    ] }
    previous_started_event_id := 3
  }
  let result ← getOk "current Search Attributes replay failed" <|
    Engine.run "payments" seededSearchAttributeRegistration.frontend replayTask
  expect (result.activationCount == 2 &&
      result.completion.intents.map commandKind == #[.terminal] &&
      result.matchedCommands.map (·.eventId) == #[5])
    "current Search Attributes diverged across replay and same-turn update"

private def typedMemoWorkflow (_ : Unit) : Workflow Unit := do
  let note ← match Temporal.Memo.key "Note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed Memo key failed: {repr error}"
  let removed ← match Temporal.Memo.key "Removed" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed Memo key failed: {repr error}"
  unless (← Workflow.getMemo note) == some "seed" do
    Workflow.failMessage "started Memo was not visible"
  let changed ← match note.value "changed" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"typed Memo value failed: {repr error}"
  Workflow.upsertMemo #[changed.update, removed.unset]
  unless (← Workflow.getMemo note) == some "changed" do
    Workflow.failMessage "same-turn Memo set was not visible"
  unless (← Workflow.getMemo removed).isNone do
    Workflow.failMessage "same-turn Memo deletion remained visible"
  let current ← Workflow.currentMemo
  unless current.fields.size == 1 && current.fields.contains "Note" do
    Workflow.failMessage "current Memo did not expose the merged view"
  Workflow.quiesce

private def typedMemoRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedMemoWorkflow
}

private def memoStartEvent (memo : Activation.Memo) : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
    memo := some memo
  })
}

private def testCurrentMemoWorkflowAPI : IO Unit := do
  let initial : Activation.Memo := {
    fields := ({} : Std.HashMap String _root_.temporal.api.common.v1.Payload)
      |>.insert "Note" (Payloads.stringPayload "seed")
      |>.insert "Removed" (Payloads.stringPayload "old")
  }
  let memoTask := task #[] 3
  let memoTask := { memoTask with history := some { events := #[
    memoStartEvent initial,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] } }
  let result ← getOk "current Memo Workflow failed" <|
    Engine.run "payments" typedMemoRegistration.frontend memoTask
  expect (result.completion.intents.map commandKind == #[.properties])
    "current Memo Workflow emitted an unexpected command"

private def malformedMemoWorkflow (_ : Unit) : Workflow Unit := do
  let note ← match Temporal.Memo.key "Note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"typed Memo key failed: {repr error}"
  let _ ← Workflow.getMemo note

private def malformedMemoRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := malformedMemoWorkflow
}

private def testMalformedCurrentMemo : IO Unit := do
  let initial : Activation.Memo := {
    fields := ({} : Std.HashMap String _root_.temporal.api.common.v1.Payload)
      |>.insert "Note" (Payloads.jsonPayload "not-a-string-codec-payload")
  }
  let memoTask := task #[] 3
  let memoTask := { memoTask with history := some { events := #[
    memoStartEvent initial,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] } }
  match Engine.run "payments" malformedMemoRegistration.frontend memoTask with
  | .error (.frontendFailure 3 (.scheduler (.driverAbort (.malformedData _)))) => pure ()
  | .error error => fail s!"malformed current Memo error changed: {repr error}"
  | .ok _ => fail "malformed current Memo was decoded"

private def invalidMarkerWorkflow (_ : Unit) : Workflow Unit := do
  Workflow.recordMarker {}

private def testDeterministicMapKeys : IO Unit := do
  let first := (Std.HashMap.emptyWithCapacity 4 : Std.HashMap String Nat)
    |>.insert "charlie" 3 |>.insert "alpha" 1 |>.insert "bravo" 2
  let second := (Std.HashMap.emptyWithCapacity 4 : Std.HashMap String Nat)
    |>.insert "bravo" 2 |>.insert "charlie" 3 |>.insert "alpha" 1
  let expected := #["alpha", "bravo", "charlie"]
  expect (Workflow.deterministicKeys first == expected &&
      Workflow.deterministicKeys second == expected)
    "deterministic map keys depended on HashMap insertion order"
  expect (Workflow.deterministicKeysWith first (fun left right => right < left) ==
      #["charlie", "bravo", "alpha"])
    "custom deterministic map key ordering was ignored"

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

private def deterministicRandomWorkflow : Workflow String := do
  let first ← Workflow.randomUInt64
  let second ← Workflow.randomUInt64
  let uuid ← Workflow.uuid4
  pure s!"{first}:{second}:{uuid}"

private def testDeterministicRandomLanguageAPI : IO Unit := do
  let seed : UInt64 := 0x0123456789abcdef
  let generator := Random.Generator.seed seed
  let (first, generator) := generator.nextUInt64
  let (second, generator) := generator.nextUInt64
  let (uuid, _) := generator.nextUuidV4
  let root := deterministicRandomWorkflow.run fun value =>
    .done (.value (stringCodec.encode value))
  let result ← match
      (Scheduler.Scheduler.create root seed).run (Internal.driver {}) with
    | .ok value => pure value
    | .error error => fail s!"deterministic random Workflow failed: {repr error}"
  expect (result.steps == 5)
    "public random draws did not each consume one scheduler step"
  match result.outcome with
  | .completed (.completed (.value payloads)) =>
      match stringCodec.decode payloads with
      | .ok actual =>
          expect (actual == s!"{first}:{second}:{uuid}")
            "public random values or UUID word ordering changed"
      | .error error =>
          fail s!"deterministic random Workflow result was invalid: {repr error}"
  | _ => fail "deterministic random Workflow did not complete"

private def readySignalDefinition : SignalDefinition Unit := {
  name := "ready"
  inputCodec := unitCodec
}

private def timeWorkflow (inputValue : String) : Workflow String := do
  let timestamp ← Workflow.now
  Workflow.yieldNow
  let signal ← Workflow.waitSignalTyped readySignalDefinition
  let cancellation ← Workflow.waitCancellation
  pure s!"{inputValue}:{timestamp.seconds}:{timestamp.nanos}:{signal.identity}:{cancellation.reason}"

private def queryEnvelopeStage : _root_.Temporal.PayloadCodec.Stage := {
  name := "query-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "Q".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "Q".toUTF8 do
      throw "Query envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def queryEnvelopeChain : _root_.Temporal.PayloadCodec.Chain :=
  match _root_.Temporal.PayloadCodec.Chain.create #[queryEnvelopeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def encodedReadySignal : SignalDefinition String := {
  name := "ready"
  inputCodec := stringCodec
  payloadCodecs := queryEnvelopeChain
}

private def typedSignalRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => do
    let signal ← Workflow.waitSignalTyped encodedReadySignal
    pure s!"{signal.value}:{signal.identity}:{signal.headers.isSome}"
}

private def testTypedSignalWait : IO Unit := do
  let encoded ← match encodedReadySignal.inputConverter.encode "buffered" with
    | .ok payloads => pure payloads
    | .error error => fail s!"typed Signal fixture encoding failed: {repr error}"
  let successfulTask := task #[
    workflowStarted,
    workflowSignaled (some encoded) (some {}),
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3 1_700_000_000 7
  ] 4
  let successful ← getOk "typed buffered Signal failed" <|
    Engine.run "payments" typedSignalRegistration.frontend successfulTask
  let some intent := successful.completion.intents[0]?
    | fail "typed buffered Signal omitted Workflow completion"
  match intent with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "typed buffered Signal omitted result payloads"
      match stringCodec.decode payloads with
      | .ok "buffered:sender:true" => pure ()
      | .ok value => fail s!"typed buffered Signal returned {value}"
      | .error error => fail s!"typed buffered Signal result failed: {repr error}"
  | _ => fail "typed buffered Signal did not complete the Workflow"

  let malformedTask := task #[
    workflowStarted,
    workflowSignaled (some (stringCodec.encode "missing envelope")),
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3 1_700_000_000 7
  ] 4
  match Engine.run "payments" typedSignalRegistration.frontend malformedTask with
  | .error (.frontendFailure 4
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "ready" && detail.contains "query-envelope" &&
          detail.contains "Query envelope is absent")
        "typed Signal decode failure lost definition or stage provenance"
  | .error error => fail s!"typed Signal decode failure changed: {repr error}"
  | .ok _ => fail "malformed typed Signal reached Workflow code"

private def deterministicInterceptor (suffix : String) : Interceptor := {
  start := fun start => pure { start with attempt := start.attempt + 1 }
  signal := fun signal => pure {
    signal with identity := signal.identity ++ suffix
  }
  query := fun query => pure { query with name := query.name ++ suffix }
  outbound := fun
    | .createTimer seq attributes scope => pure (.createTimer seq {
        attributes with timer_id := attributes.timer_id ++ suffix
      } scope)
    | action => pure action
}

private def interceptedWorkflow (_ : Unit) : Workflow Unit := do
  let signal ← Workflow.waitSignal "ready"
  let _ ← Timer.start {
    timer_id := signal.identity
    start_to_fire_timeout := some { seconds := 1 }
  }
  Workflow.quiesce

private def interceptedRegistration
    (interceptors : Array Interceptor) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  interceptors
  workflow := interceptedWorkflow
  workflowWithStart? := some fun start input =>
    if start.attempt == 3 then interceptedWorkflow input
    else Workflow.failMessage "start interceptors did not run"
}

private def interceptedTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowSignaled,
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3 1_700_000_000 7
  ] 4

private def testDeterministicInterceptors : IO Unit := do
  let interceptors := #[deterministicInterceptor ":one",
    deterministicInterceptor ":two"]
  let start ← match Interceptor.interceptStart interceptors {
      originalExecutionRunId := "run-1"
      firstExecutionRunId := "run-1"
      attempt := 1
    } with
    | .ok start => pure start
    | .error detail => fail s!"start interception failed: {detail}"
  expect (start.attempt == 3)
    "deterministic start interceptors did not run in declaration order"
  let query ← match Interceptor.interceptQuery interceptors {
      id := .request "query"
      name := "state"
    } with
    | .ok query => pure query
    | .error detail => fail s!"query interception failed: {detail}"
  expect (query.name == "state:one:two")
    "deterministic Query interceptors did not compose in declaration order"

  let result ← getOk "intercepted Workflow failed" <|
    Engine.run "payments" (interceptedRegistration interceptors).frontend
      interceptedTask
  let some intent := result.completion.intents[0]?
    | fail "intercepted Workflow omitted Timer command"
  match intent with
  | .startTimer attributes =>
      expect (attributes.timer_id == "sender:one:two:one:two")
        "Signal or outbound interceptors changed nesting order"
  | _ => fail "intercepted Workflow emitted the wrong command"

  let rejecting : Interceptor := {
    outbound := fun _ => throw "policy denied Timer"
  }
  match Engine.run "payments"
      (interceptedRegistration (interceptors.push rejecting)).frontend
      interceptedTask with
  | .error (.frontendFailure 4
      (.scheduler (.driverAbort (.handlerFailure detail)))) =>
      expect (detail.contains "outbound interceptor" &&
          detail.contains "policy denied Timer")
        "outbound interceptor rejection lost typed task failure provenance"
  | .error error => fail s!"outbound interceptor rejection changed: {repr error}"
  | .ok _ => fail "outbound interceptor rejection emitted a Timer"

  let terminalInterceptor : Interceptor := {
    terminal := fun _ => pure (.cancelWorkflow {})
  }
  let terminalRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    interceptors := #[terminalInterceptor]
    workflow := fun _ => pure ()
  }
  let terminal ← getOk "terminal interceptor failed" <|
    Engine.run "payments" terminalRegistration.frontend firstTask
  let some terminalIntent := terminal.completion.intents[0]?
    | fail "terminal interceptor omitted its command"
  match terminalIntent with
  | .cancelWorkflow _ => pure ()
  | _ => fail "terminal interceptor did not transform Workflow completion"

private def timeQueryDefinition : QueryDefinition Unit String := {
  name := "logical-time"
  inputCodec := unitCodec
  outputCodec := stringCodec
  payloadCodecs := queryEnvelopeChain
}

private def timeRegistration : Registered String String := {
  inputCodec := stringCodec
  resultCodec := stringCodec
  workflow := timeWorkflow
  query := some <| QueryHandler.typed timeQueryDefinition fun scheduler _ =>
    if scheduler.workflowTime.isSome then pure "available"
    else throw "logical time is unavailable"
}

private def failingQueryEncodeStage : _root_.Temporal.PayloadCodec.Stage := {
  name := "failing-query-result"
  encode := fun _ => throw "intentional Query result failure"
  decode := pure
}

private def failingQueryEncodeChain : _root_.Temporal.PayloadCodec.Chain :=
  match _root_.Temporal.PayloadCodec.Chain.create
      #[failingQueryEncodeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def malformedInputQuery : QueryDefinition String String := {
  name := "malformed-input"
  inputCodec := stringCodec
  outputCodec := stringCodec
  payloadCodecs := queryEnvelopeChain
}

private def failingOutputQuery : QueryDefinition Unit String := {
  name := "failing-output"
  inputCodec := unitCodec
  outputCodec := stringCodec
  payloadCodecs := failingQueryEncodeChain
}

private def malformedInputQueryRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  query := some <| QueryHandler.typed malformedInputQuery fun _ input =>
    pure input
}

private def failingOutputQueryRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  query := some <| QueryHandler.typed failingOutputQuery fun _ _ =>
    pure "unencodable"
}

private def updateWorkflow (_ : Unit) : Workflow Unit :=
  Workflow.quiesce

private def setStatusUpdate : UpdateDefinition String String := {
  name := "set-status"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def updateRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := updateWorkflow
  update := some <| UpdateHandler.typed setStatusUpdate fun _ status =>
    pure s!"updated:{status}"
}

private def workflowUpdateRequest
    (name : String := "set-status")
    (updateId : String := "update-1")
    (requestId : String := "request-1") :
    _root_.temporal.api.update.v1.Request := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name
    args := some (stringCodec.encode "ready")
  }
  request_id := requestId
}

private def replaceUpdateInput
    (value : String) (update : Activation.WorkflowUpdate) :
    Activation.WorkflowUpdate := {
  update with
  request := {
    update.request with
    input := update.request.input.map fun input => {
      input with args := some (stringCodec.encode value)
    }
  }
}

private def updateActivation
    (name : String := "set-status")
    (replayAccepted : Bool := false) : IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid Workflow start Event ID was rejected"
  let some sequencingEventId := Activation.EventId.ofInt64? 2
    | fail "valid Update sequencing Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_123 456
    | fail "valid Workflow timestamp was rejected"
  let request := workflowUpdateRequest name
  let update : Activation.WorkflowUpdate := {
    requestMessageId := "request-message-1"
    protocolInstanceId := "update-1"
    sequencingEventId
    request
    replayAccepted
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

private def multipleUpdateActivation : IO Activation.WorkflowActivation := do
  let first ← updateActivation "fail"
  let some firstJob := first.jobs[1]?
    | fail "first Update job was missing"
  let .updateWorkflow firstUpdate := firstJob.variant
    | fail "first Update job changed kind"
  let secondRequest := {
    firstUpdate.request with
    «meta» := firstUpdate.request.«meta».map fun metadata => {
      metadata with update_id := "update-2"
    }
    input := some {
      name := "reject"
      args := some (stringCodec.encode "ignored")
    }
    request_id := "request-2"
  }
  let secondUpdate : Activation.WorkflowUpdate := {
    firstUpdate with
    requestMessageId := "request-message-2"
    protocolInstanceId := "update-2"
    request := secondRequest
  }
  let jobs := first.jobs.push {
    sourceEventId := some firstUpdate.sequencingEventId
    variant := .updateWorkflow secondUpdate
  }
  let some activation := Activation.WorkflowActivation.create? first.metadata jobs
    | fail "ordered multiple-Update activation was rejected"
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

private def failingUpdateEncodeStage : _root_.Temporal.PayloadCodec.Stage := {
  name := "failing-update-output"
  encode := fun _ => throw "intentional typed Update output failure"
  decode := pure
}

private def failingUpdateEncodeChain : _root_.Temporal.PayloadCodec.Chain :=
  match _root_.Temporal.PayloadCodec.Chain.create
      #[failingUpdateEncodeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def malformedInputUpdate : UpdateDefinition String String := {
  name := "malformed-update-input"
  inputCodec := stringCodec
  outputCodec := stringCodec
  payloadCodecs := queryEnvelopeChain
}

private def failingOutputUpdate : UpdateDefinition String String := {
  name := "failing-update-output"
  inputCodec := stringCodec
  outputCodec := stringCodec
  payloadCodecs := failingUpdateEncodeChain
}

private def typedSyncUpdateRegistration
    (definition : UpdateDefinition String String) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := updateWorkflow
  update := some <| UpdateHandler.typed definition fun _ input => pure input
}

private def expectTypedUpdateRejection
    (definition : UpdateDefinition String String)
    (expectedStage expectedDetail : String) : IO Unit := do
  let activation ← updateActivation definition.name
  let registration := typedSyncUpdateRegistration definition
  let turn ← match registration.frontend.activate registration.frontend.initial
      Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"typed Update rejection failed: {repr error}"
  let some result := turn.updateResults[0]?
    | fail "typed Update rejection omitted its result"
  match result.response with
  | .reject failure =>
      expect (failure.«message».contains expectedStage &&
          failure.«message».contains expectedDetail)
        "typed Update rejection lost codec-stage provenance"
  | _ => fail "typed Update conversion failure was accepted"

private def testTypedUpdateConversionFailures : IO Unit := do
  expectTypedUpdateRejection malformedInputUpdate "query-envelope"
    "Query envelope is absent"
  expectTypedUpdateRejection failingOutputUpdate "failing-update-output"
    "intentional typed Update output failure"

private def asynchronousUpdateRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    Workflow.recordMarker { marker_name := "before-update" }
    Workflow.quiesce
    pure ()
  query := some fun scheduler query =>
    if query.name == "update-settled" then
      let settled := scheduler.retainedRoots.isEmpty
      pure (.answered (stringCodec.encode <|
        if settled then "settled" else "pending"))
    else
      throw "unsupported query"
  asyncUpdate := some {
    validate := fun scheduler update => do
      let some input := update.request.input
        | throw "Workflow update input is missing"
      if input.name == "reject" then
        pure (.reject (Payloads.failureOf "Update validator rejected request"))
      else if input.name == "phase-check" then
        if scheduler.resolutions.isEmpty then
          pure .accept
        else
          pure (.reject <| Payloads.failureOf
            "ordinary resolution was applied before Update validation")
      else if input.name == "fail" || input.name == "set-status" then
        pure .accept
      else
        throw s!"unsupported Workflow update '{input.name}'"
    handle := fun _ update => do
      let some input := update.request.input
        | throw "Workflow update input is missing"
      if input.name == "fail" then
        pure (Workflow.failMessage "accepted Update failed")
      else if input.name == "set-status" then
        pure (AsyncUpdateHandler.resultWith stringCodec do
          let resolution ← Timer.sleep timerAttributes
          unless resolution == .fired do
            Workflow.failMessage "Update Timer did not fire"
          pure "updated:ready")
      else if input.name == "phase-check" then
        pure (pure (stringCodec.encode "phase-ordered"))
      else if input.name == "reject" then
        -- Accepted replay skips the current validator and reconstructs the
        -- handler directly.
        pure (pure (stringCodec.encode "accepted-on-replay"))
      else
        throw s!"unsupported Workflow update '{input.name}'"
  }
}

private def handlerDrainRegistration : Registered Unit Unit := {
  asynchronousUpdateRegistration with
  workflow := fun _ => do
    if ← Workflow.allHandlersFinished then
      Workflow.failMessage "accepted handler was not visible to root"
    Workflow.waitAllHandlersFinished
    unless ← Workflow.allHandlersFinished do
      Workflow.failMessage "handler drain resumed before settlement"
}

private def asyncSignalHandlerRegistration
    (policy : HandlerUnfinishedPolicy := .warnAndAbandon) :
    Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  interceptors := #[deterministicInterceptor "-intercepted"]
  workflow := fun _ => Workflow.waitAllHandlersFinished
  asyncSignal := some {
    (AsyncSignalHandler.typedWithDelivery encodedReadySignal fun _ delivery =>
      pure do
        let resolution ← Timer.sleep timerAttributes
        unless resolution == .fired do
          Workflow.failMessage "Signal-handler Timer did not fire"
        Workflow.recordMarker {
          marker_name :=
            s!"signal:{delivery.value}:{delivery.identity}:{delivery.headers.isSome}"
        }) with
    unfinishedPolicy := policy
  }
}

private def failingAsyncSignalHandlerRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  asyncSignal := some <| AsyncSignalHandler.typed encodedReadySignal fun _ _ =>
    pure (Workflow.failMessage "Signal handler failed")
}

private def statefulAsyncSignalHandlerRegistration :
    StatefulRegistered Unit String String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => {
    state := "root"
    workflow := do
      Workflow.waitAllHandlersFinished
      WorkflowState.get
  }
  asyncSignal := some <| StatefulAsyncSignalHandler.typed encodedReadySignal
    fun _ snapshot value => do
      unless snapshot == "root" do
        throw s!"Signal factory observed unexpected state '{snapshot}'"
      pure do
        WorkflowState.modify (· ++ s!":signal:{value}")
        let resolution ← Timer.sleep timerAttributes
        unless resolution == .fired do
          Workflow.failMessage "stateful Signal-handler Timer did not fire"
}

private def replayTypedAsyncUpdate : UpdateDefinition String String := {
  name := "typed-replay"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def replayTypedAsyncRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  interceptors := #[{
    validateUpdate := fun update =>
      pure (replaceUpdateInput "intercepted" update)
    handleUpdate := fun update =>
      pure (replaceUpdateInput "intercepted" update)
  }]
  workflow := fun _ => Workflow.quiesce
  asyncUpdate := some <| AsyncUpdateHandler.typed replayTypedAsyncUpdate
    (fun _ input => pure (pure s!"replayed:{input}"))
    (fun _ _ => pure (.reject (Payloads.failureOf "live validation ran")))
}

private def updateInfoDefinition : UpdateDefinition String String := {
  name := "update-info"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def updateInfoRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    if (← Workflow.currentUpdateInfo).isSome then
      Workflow.failMessage "ordinary Workflow fiber inherited Update context"
    Workflow.quiesce
  asyncUpdate := some <| AsyncUpdateHandler.typedWithInfo updateInfoDefinition
    (fun _ factoryInfo _ => pure do
        let some info ← Workflow.currentUpdateInfo
          | Workflow.failMessage "Update handler omitted current Update info"
        let child ← Fiber.spawn stringCodec do
          let some childInfo ← Workflow.currentUpdateInfo
            | Workflow.failMessage "Update child omitted inherited Update info"
          pure s!"{childInfo.id}/{childInfo.name}"
        let childId ← Fiber.joinOrFail child
        pure s!"{factoryInfo.id}/{factoryInfo.name}:{info.id}/{info.name}:{childId}")
    (fun _ validationInfo _ =>
      if validationInfo.id == "update-1" &&
          validationInfo.name == updateInfoDefinition.name then pure .accept
      else pure (.reject (Payloads.failureOf "Update validator identity changed")))
}

private def synchronousUpdateInfoRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  update := some <| UpdateHandler.typedWithInfo updateInfoDefinition
    fun _ info _ => pure s!"{info.id}/{info.name}"
}

private def statefulSynchronousUpdateInfoRegistration :
    StatefulRegistered Unit String Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => { state := "state", workflow := Workflow.quiesce }
  update := some <| StatefulUpdateHandler.typedWithInfo updateInfoDefinition
    fun _ state info _ => pure (state, s!"{state}:{info.id}/{info.name}")
}

private def statefulAsyncUpdateInfoRegistration :
    StatefulRegistered Unit String Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => { state := "state", workflow := Workflow.quiesce }
  asyncUpdate := some <| StatefulAsyncUpdateHandler.typedWithInfo
    updateInfoDefinition
    (fun _ state info _ =>
      pure (pure s!"{state}:{info.id}/{info.name}"))
    (fun _ state info _ =>
      if state == "state" && info.id == "update-1" &&
          info.name == updateInfoDefinition.name then pure .accept
      else pure (.reject (Payloads.failureOf "stateful Update info changed")))
}

private def expectUpdateInfoCompletion
    (label expected : String) (results : Array Activation.UpdateResult) : IO Unit := do
  let some completion := results[1]?
    | fail s!"{label} omitted completion"
  match completion.response with
  | .completeSuccess payloads =>
      match stringCodec.decode payloads with
      | .ok value => expect (value == expected) s!"{label} returned '{value}'"
      | .error error => fail s!"{label} result failed: {repr error}"
  | _ => fail s!"{label} did not complete successfully"

private def testCurrentUpdateInfo : IO Unit := do
  let activation ← updateActivation "update-info"
  let frontend := updateInfoRegistration.frontend
  let turn ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"current Update info activation failed: {repr error}"
  let some completion := turn.updateResults[1]?
    | fail "current Update info omitted completion"
  match completion.response with
  | .completeSuccess payloads =>
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value ==
              "update-1/update-info:update-1/update-info:update-1/update-info")
            s!"current Update info returned {value}"
      | .error error => fail s!"current Update info result failed: {repr error}"
  | _ => fail "current Update info did not complete successfully"
  let some scheduler := turn.state.scheduler
    | fail "current Update info completion lost scheduler state"
  expect scheduler.updateContexts.isEmpty
    "completed Update handler leaked fiber-local Update context"
  let replayActivation ← updateActivation "update-info" true
  let replay ← match frontend.activate frontend.initial Machine.Store.empty
      replayActivation with
    | .ok turn => pure turn
    | .error error => fail s!"replayed current Update info failed: {repr error}"
  let some replayCompletion := replay.updateResults[1]?
    | fail "replayed current Update info omitted completion"
  match replayCompletion.response with
  | .completeSuccess payloads =>
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value ==
              "update-1/update-info:update-1/update-info:update-1/update-info")
            "replayed current Update info changed identity"
      | .error error =>
          fail s!"replayed current Update info result failed: {repr error}"
  | _ => fail "replayed current Update info did not complete successfully"

  let synchronousFrontend := synchronousUpdateInfoRegistration.frontend
  let synchronous ← match synchronousFrontend.activate
      synchronousFrontend.initial Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"synchronous Update info failed: {repr error}"
  expectUpdateInfoCompletion "synchronous Update info"
    "update-1/update-info" synchronous.updateResults

  let statefulFrontend := statefulSynchronousUpdateInfoRegistration.frontend
  let stateful ← match statefulFrontend.activate statefulFrontend.initial
      Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error =>
        fail s!"stateful synchronous Update info failed: {repr error}"
  expectUpdateInfoCompletion "stateful synchronous Update info"
    "state:update-1/update-info" stateful.updateResults

  let statefulAsyncFrontend := statefulAsyncUpdateInfoRegistration.frontend
  let statefulAsync ← match statefulAsyncFrontend.activate
      statefulAsyncFrontend.initial Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"stateful async Update info failed: {repr error}"
  expectUpdateInfoCompletion "stateful async Update info"
    "state:update-1/update-info" statefulAsync.updateResults

private def testTypedAsyncUpdateReplayValidation : IO Unit := do
  let liveActivation ← updateActivation replayTypedAsyncUpdate.name
  let frontend := replayTypedAsyncRegistration.frontend
  let live ← match frontend.activate frontend.initial
      Machine.Store.empty liveActivation with
    | .ok turn => pure turn
    | .error error => fail s!"live typed Update validation failed: {repr error}"
  let some liveResult := live.updateResults[0]?
    | fail "live typed Update validation omitted its result"
  match liveResult.response with
  | .reject failure =>
      expect (failure.«message» == "live validation ran")
        "live typed Update changed its validator rejection"
  | _ => fail "live typed Update skipped validation"

  let replayActivation ← updateActivation replayTypedAsyncUpdate.name true
  let replay ← match frontend.activate frontend.initial
      Machine.Store.empty replayActivation with
    | .ok turn => pure turn
    | .error error => fail s!"replayed typed Update failed: {repr error}"
  let some completion := replay.updateResults[1]?
    | fail "replayed typed Update omitted completion"
  match completion.response with
  | .completeSuccess payloads =>
      match replayTypedAsyncUpdate.outputConverter.decode payloads with
      | .ok "replayed:intercepted" => pure ()
      | .ok value => fail s!"replayed typed Update returned {value}"
      | .error error => fail s!"replayed typed Update result failed: {repr error}"
  | _ => fail "replayed typed Update reran live validation"

private def updateResultStage (failEncoding : Bool := false) :
    _root_.Temporal.PayloadCodec.Stage := {
  name :=
    if failEncoding then "failing-update-result"
    else "update-result-envelope"
  encode := fun payloads =>
    if failEncoding then throw "intentional Update result failure"
    else pure <| payloads.map fun payload =>
      { payload with data := "U".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "U".toUTF8 do
      throw "Update result envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def updateResultConverter (failEncoding : Bool := false) :
    _root_.Temporal.PayloadCodec.DataConverter String :=
  .withPayloadCodecs stringCodec <|
    match _root_.Temporal.PayloadCodec.Chain.create
        #[updateResultStage failEncoding] with
    | .ok chain => chain
    | .error _ => .empty

private def converterUpdateRegistration (failEncoding : Bool) :
    Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  asyncUpdate := some {
    handle := fun _ _ => pure <|
      AsyncUpdateHandler.resultWithConverter
        (updateResultConverter failEncoding) (pure "converted")
  }
}

private def testAsyncUpdateResultConverter : IO Unit := do
  let activation ← updateActivation "converted"
  let registration := converterUpdateRegistration false
  let completed ← match registration.frontend.activate
      registration.frontend.initial Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error =>
        fail s!"converter-aware Update result failed: {repr error}"
  let some completion := completed.updateResults[1]?
    | fail "converter-aware Update result omitted completion"
  match completion.response with
  | .completeSuccess payloads =>
      match (updateResultConverter false).decode payloads with
      | .ok "converted" => pure ()
      | .ok value => fail s!"converter-aware Update returned {value}"
      | .error error =>
          fail s!"converter-aware Update result did not decode: {repr error}"
  | _ => fail "converter-aware Update did not complete successfully"

  let failing := converterUpdateRegistration true
  match failing.frontend.activate failing.frontend.initial
      Machine.Store.empty activation with
  | .error (.scheduler (.driverAbort (.handlerFailure detail))) =>
      expect (detail.contains "failing-update-result" &&
          detail.contains "intentional Update result failure")
        "Update result codec failure lost stage provenance"
  | .error error =>
      fail s!"Update result codec failure changed classification: {repr error}"
  | .ok _ => fail "Update result codec failure emitted a completion"

private def followupUpdateActivation : IO Activation.WorkflowActivation := do
  let some startedEventId := Activation.EventId.ofInt64? 3
    | fail "valid follow-up Workflow Task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_124 456
    | fail "valid follow-up Workflow timestamp was rejected"
  let jobs : Array Activation.Job := #[
    {
      sourceEventId := none
      variant := .resolveTimer {
        seq := Activation.OperationSeq.ofNat 1
        resolution := .fired
      }
    },
    {
      sourceEventId := none
      variant := .queryWorkflow {
        id := .request "settled-query"
        name := "update-settled"
      }
    }
  ]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PublicWorkflow"
    workflowTaskStartedEventId := some startedEventId
    timestamp
    replaying := false
    historyLength := 3
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "ordered follow-up Update activation was rejected"
  pure activation

private def asyncSignalActivation
    (arguments : Activation.Payloads)
    (replaying : Bool := false) : IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid Signal-handler start Event ID was rejected"
  let some signalEventId := Activation.EventId.ofInt64? 2
    | fail "valid Signal-handler delivery Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 3
    | fail "valid Signal-handler Workflow Task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_123 456
    | fail "valid Signal-handler timestamp was rejected"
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
      sourceEventId := some signalEventId
      variant := .signalWorkflow {
        name := encodedReadySignal.name
        arguments := some arguments
        headers := some {}
        identity := "sender"
      }
    }
  ]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PublicWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying
    historyLength := 3
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "Signal-handler activation was rejected"
  pure activation

private def asyncSignalFollowupActivation : IO Activation.WorkflowActivation := do
  let some taskEventId := Activation.EventId.ofInt64? 4
    | fail "valid Signal-handler follow-up Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_124 456
    | fail "valid Signal-handler follow-up timestamp was rejected"
  let jobs : Array Activation.Job := #[{
    sourceEventId := none
    variant := .resolveTimer {
      seq := Activation.OperationSeq.ofNat 1
      resolution := .fired
    }
  }]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PublicWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying := false
    historyLength := 4
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "Signal-handler follow-up activation was rejected"
  pure activation

private def timerFirstSourceUpdateActivation :
    IO Activation.WorkflowActivation := do
  let template ← updateActivation "phase-check"
  let some templateJob := template.jobs[1]?
    | fail "later Update template job was missing"
  let .updateWorkflow templateUpdate := templateJob.variant
    | fail "later Update template changed family"
  let request := {
    templateUpdate.request with
    «meta» := templateUpdate.request.«meta».map fun metadata => {
      metadata with update_id := "update-2"
    }
    request_id := "request-2"
  }
  let update : Activation.WorkflowUpdate := {
    templateUpdate with
    requestMessageId := "request-message-2"
    protocolInstanceId := "update-2"
    request
  }
  let followup ← followupUpdateActivation
  let some timerJob := followup.jobs[0]?
    | fail "earlier Update Timer resolution was missing"
  let jobs := #[timerJob, {
    sourceEventId := none
    variant := .updateWorkflow update
  }]
  let some activation := Activation.WorkflowActivation.create?
      followup.metadata jobs
    | fail "completion-before-admission activation was rejected"
  pure activation

private def activateAsyncUpdate
    (name : String) :
    IO (Engine.FrontendTurn
      (Deterministic.State Internal.Program Internal.ResultEnvelope)) := do
  let activation ← updateActivation name
  let frontend := asynchronousUpdateRegistration.frontend
  match frontend.activate frontend.initial Machine.Store.empty activation with
  | .ok turn => pure turn
  | .error error =>
      fail s!"asynchronous Workflow Update activation failed: {repr error}"

private inductive AsyncRootTerminalKind where
  | complete
  | fail
  | cancel
  | continueAsNew

private def asyncRootTerminalWorkflow :
    AsyncRootTerminalKind → Unit → Workflow Unit
  | .complete, _ => pure ()
  | .fail, _ => Workflow.failMessage "root failed"
  | .cancel, _ => Workflow.cancel {}
  | .continueAsNew, _ => Workflow.continueAsNew {}

private def rootTerminalUpdateRegistration
    (kind : AsyncRootTerminalKind) : Registered Unit Unit := {
  asynchronousUpdateRegistration with
  workflow := asyncRootTerminalWorkflow kind
}

private def expectRootTerminalAbandonsUpdate
    (kind : AsyncRootTerminalKind) (label : String) : IO Unit := do
  let activation ← updateActivation "set-status"
  let frontend := (rootTerminalUpdateRegistration kind).frontend
  let turn ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"{label} failed: {repr error}"
  expect (turn.updateResults.size == 1 && turn.state.terminalSelected &&
      turn.state.pendingUpdates.isEmpty &&
      Machine.Store.commandPlanSize turn.store == 3)
    s!"{label} was deferred or lost Update acceptance"
  expect (turn.state.warnings.size == 1 &&
      turn.state.warnings[0]!.contains "update-1" &&
      turn.state.warnings[0]!.contains "abandoned")
    s!"{label} omitted the default unfinished-handler warning"
  let some acceptance := turn.updateResults[0]?
    | fail s!"{label} omitted Update acceptance"
  match acceptance.response with
  | .accept => pure ()
  | _ => fail s!"{label} changed accepted Update into another response"
  let some scheduler := turn.state.scheduler
    | fail s!"{label} lost scheduler state"
  expect (scheduler.rootExit.isSome && scheduler.retainedFibers.isEmpty &&
      scheduler.retainedRoots.isEmpty &&
      scheduler.retainedRootExits.isEmpty &&
      scheduler.operationWaitCount == 0 && scheduler.knownOperations.isEmpty)
    s!"{label} retained an accepted Update program or owned wait"
  let encoded ← match UpdateBoundary.advance UpdateBoundary.State.empty
      { updates := #[acceptance.update] } turn.updateResults with
    | .ok (_, encoded) => pure encoded
    | .error error => fail s!"{label} Update encoding failed: {repr error}"
  let protocolStore ← encoded.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error => fail s!"{label} protocol emission failed: {repr error}")
    turn.store
  let finalized ← match Machine.Store.finalizeCommands protocolStore with
    | .ok finalized => pure finalized
    | .error error => fail s!"{label} terminal finalization failed: {repr error}"
  let some handlerCommand := finalized.commands[1]?
    | fail s!"{label} omitted accepted Update handler work"
  match handlerCommand with
  | .startTimer _ => pure ()
  | _ => fail s!"{label} did not run the accepted Update before main"
  let some terminal := finalized.commands[2]?
    | fail s!"{label} omitted its terminal command"
  match kind, terminal with
  | .complete, .completeWorkflow _
  | .fail, .failWorkflow _
  | .cancel, .cancelWorkflow _
  | .continueAsNew, .continueAsNew _ => pure ()
  | _, _ => fail s!"{label} selected the wrong terminal command"

private def testAsyncUpdateDoesNotDeferRootTerminal : IO Unit := do
  expectRootTerminalAbandonsUpdate .complete "root completion"
  expectRootTerminalAbandonsUpdate .fail "root failure"
  expectRootTerminalAbandonsUpdate .cancel "root cancellation"
  expectRootTerminalAbandonsUpdate .continueAsNew "root continue-as-new"

  let registration := rootTerminalUpdateRegistration .complete
  let some handler := registration.asyncUpdate
    | fail "root terminal registration omitted its asynchronous handler"
  let registration := {
    registration with
    asyncUpdate := some { handler with unfinishedPolicy := .abandon }
  }
  let activation ← updateActivation "set-status"
  let frontend := registration.frontend
  let turn ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"silent handler abandonment failed: {repr error}"
  expect (turn.state.terminalSelected && turn.state.warnings.isEmpty)
    "explicit abandon policy emitted an unfinished-handler warning"


private def testAsynchronousWorkflowUpdateCompletion : IO Unit := do
  let admitted ← activateAsyncUpdate "set-status"
  expect (admitted.updateResults.size == 1 &&
      admitted.state.pendingUpdates.length == 1 &&
      Machine.Store.commandPlanSize admitted.store == 3)
    "suspending Workflow Update did not remain accepted and pending"
  let some acceptance := admitted.updateResults[0]?
    | fail "asynchronous Workflow Update omitted acceptance"
  match acceptance.response with
  | .accept => pure ()
  | _ => fail "asynchronous Workflow Update completed before its Timer fired"
  let some admittedScheduler := admitted.state.scheduler
    | fail "asynchronous Workflow Update lost scheduler state"
  expect (admittedScheduler.rootExit.isNone &&
      !admitted.state.terminalSelected &&
      admittedScheduler.retainedRoots.length == 1 &&
      admittedScheduler.operationWaitCount == 1)
    "accepted Workflow Update was not retained beside the open root"

  let encoded ← match UpdateBoundary.advance UpdateBoundary.State.empty
      { updates := #[acceptance.update] } admitted.updateResults with
    | .ok (_, encoded) => pure encoded
    | .error error => fail s!"Update acceptance encoding failed: {repr error}"
  let protocolStore ← encoded.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error => fail s!"Update acceptance emission failed: {repr error}")
    admitted.store
  let finalized ← match Machine.Store.finalizeCommands protocolStore with
    | .ok finalized => pure finalized
    | .error error => fail s!"Update Timer finalization failed: {repr error}"
  let followup ← followupUpdateActivation
  let frontend := asynchronousUpdateRegistration.frontend
  let completed ← match frontend.activate admitted.state finalized.store followup with
    | .ok turn => pure turn
    | .error error => fail s!"asynchronous Update completion failed: {repr error}"
  expect (completed.updateResults.size == 1 &&
      completed.state.pendingUpdates.isEmpty &&
      completed.state.terminalSelected)
    "later activation did not complete exactly one accepted Update"
  let some completion := completed.updateResults[0]?
    | fail "later activation omitted the Update completion"
  match completion.response with
  | .completeSuccess payloads =>
      let value ← match stringCodec.decode payloads with
        | .ok value => pure value
        | .error error => fail s!"async Update result was invalid: {repr error}"
      expect (value == "updated:ready")
        "async Update completion changed its Workflow result"
  | _ => fail "accepted Update did not complete successfully after its Timer"
  let some query := completed.queryResults[0]?
    | fail "Update follow-up activation omitted its query result"
  match query.outcome with
  | .answered payloads =>
      let value ← match stringCodec.decode payloads with
        | .ok value => pure value
        | .error error => fail s!"post-Update query was invalid: {repr error}"
      expect (value == "settled")
        "query ran before the accepted Update's second scheduler settle"
  | .failed failure =>
      fail s!"post-Update query failed: {failure.«message»}"

private def testAsynchronousWorkflowUpdateFailureAndReplay : IO Unit := do
  let rejected ← activateAsyncUpdate "reject"
  expect (rejected.updateResults.size == 1 &&
      rejected.state.pendingUpdates.isEmpty)
    "pre-accept Update rejection created retained work"
  let some rejection := rejected.updateResults[0]?
    | fail "pre-accept Update rejection was missing"
  match rejection.response with
  | .reject failure =>
      expect (failure.«message» == "Update validator rejected request")
        "pre-accept Update rejection changed its failure"
  | _ => fail "Update validator rejection was not emitted before acceptance"

  let failed ← activateAsyncUpdate "fail"
  expect (failed.updateResults.size == 2 &&
      failed.state.pendingUpdates.isEmpty)
    "accepted Update failure did not terminate its retained lifecycle"
  let some failedAcceptance := failed.updateResults[0]?
    | fail "failed Update omitted acceptance"
  let some failedCompletion := failed.updateResults[1]?
    | fail "failed Update omitted completion"
  match failedAcceptance.response, failedCompletion.response with
  | .accept, .completeFailure failure =>
      expect (failure.«message» == "accepted Update failed")
        "post-accept Workflow failure changed its completion failure"
  | _, _ => fail "post-accept Workflow failure became rejection or Task failure"

  let replayActivation ← updateActivation "reject" true
  let frontend := asynchronousUpdateRegistration.frontend
  let replayRejected ← match frontend.activate frontend.initial
      Machine.Store.empty replayActivation with
    | .ok turn => pure turn
    | .error error => fail s!"replay Update rejection failed: {repr error}"
  expect (replayRejected.updateResults.size == 2)
    "accepted replay Update did not skip validation and run its handler"
  let some replayAcceptance := replayRejected.updateResults[0]?
    | fail "accepted replay Update omitted reconstructed acceptance"
  let some replayCompletion := replayRejected.updateResults[1]?
    | fail "accepted replay Update omitted reconstructed completion"
  expect replayAcceptance.update.replayAccepted
    "accepted replay Update lost its replay-admission marker"
  match replayAcceptance.response, replayCompletion.response with
  | .accept, .completeSuccess _ => pure ()
  | _, _ => fail "accepted replay reran validation or lost handler completion"

  let multipleActivation ← multipleUpdateActivation
  let multiple ← match frontend.activate frontend.initial Machine.Store.empty
      multipleActivation with
    | .ok turn => pure turn
    | .error error => fail s!"multiple Workflow Updates failed: {repr error}"
  expect (multiple.updateResults.size == 3)
    "multiple Updates emitted the wrong lifecycle response count"
  let some firstAdmission := multiple.updateResults[0]?
    | fail "first Update admission was missing"
  let some secondAdmission := multiple.updateResults[1]?
    | fail "second Update admission was missing"
  let some firstCompletion := multiple.updateResults[2]?
    | fail "first Update completion was missing"
  expect (firstAdmission.update.protocolInstanceId == "update-1" &&
      secondAdmission.update.protocolInstanceId == "update-2" &&
      firstCompletion.update.protocolInstanceId == "update-1")
    "multiple Update responses changed deterministic admission/completion order"
  match firstAdmission.response, secondAdmission.response,
      firstCompletion.response with
  | .accept, .reject _, .completeFailure _ => pure ()
  | _, _, _ =>
      fail "multiple Updates crossed or collapsed their lifecycle transitions"

private def testWorkflowHandlerDrain : IO Unit := do
  let activation ← updateActivation "set-status"
  let frontend := handlerDrainRegistration.frontend
  let admitted ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"handler-drain admission failed: {repr error}"
  let some scheduler := admitted.state.scheduler
    | fail "handler-drain admission lost scheduler state"
  expect (!admitted.state.terminalSelected &&
      scheduler.retainedRoots.length == 1 &&
      scheduler.handlerWaiters.length == 1)
    "root did not park behind the accepted asynchronous handler"
  let some acceptance := admitted.updateResults[0]?
    | fail "handler-drain admission omitted Update acceptance"
  let encoded ← match UpdateBoundary.advance UpdateBoundary.State.empty
      { updates := #[acceptance.update] } admitted.updateResults with
    | .ok (_, encoded) => pure encoded
    | .error error => fail s!"handler-drain acceptance encoding failed: {repr error}"
  let protocolStore ← encoded.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error =>
        fail s!"handler-drain acceptance emission failed: {repr error}")
    admitted.store
  let finalized ← match Machine.Store.finalizeCommands protocolStore with
    | .ok finalized => pure finalized
    | .error error => fail s!"handler-drain Timer finalization failed: {repr error}"
  let followup ← followupUpdateActivation
  let completed ← match frontend.activate admitted.state finalized.store
      followup with
    | .ok turn => pure turn
    | .error error => fail s!"handler-drain completion failed: {repr error}"
  let some scheduler := completed.state.scheduler
    | fail "handler-drain completion lost scheduler state"
  expect (completed.state.terminalSelected && scheduler.rootExit.isSome &&
      scheduler.retainedRoots.isEmpty && scheduler.handlerWaiters.isEmpty &&
      completed.state.warnings.isEmpty)
    "settled handler did not wake and complete the parked root"

private def testAsyncSignalHandlers : IO Unit := do
  let encoded ← match encodedReadySignal.inputConverter.encode "ready" with
    | .ok payloads => pure payloads
    | .error error => fail s!"Signal-handler fixture encoding failed: {repr error}"
  let activation ← asyncSignalActivation encoded
  let registration := asyncSignalHandlerRegistration
  let frontend := registration.frontend
  let admitted ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-handler admission failed: {repr error}"
  let some scheduler := admitted.state.scheduler
    | fail "Signal-handler admission lost scheduler state"
  expect (!admitted.state.terminalSelected &&
      admitted.state.pendingSignals.length == 1 &&
      scheduler.retainedRoots.length == 1 &&
      scheduler.handlerWaiters.length == 1 &&
      scheduler.operationWaitCount == 1 && admitted.state.warnings.isEmpty)
    "suspending Signal handler was not retained beside its draining root"
  let finalized ← match Machine.Store.finalizeCommands admitted.store with
    | .ok finalized => pure finalized
    | .error error => fail s!"Signal-handler Timer finalization failed: {repr error}"
  expect (finalized.commands.size == 1)
    "Signal-handler admission emitted the wrong command count"
  let followup ← asyncSignalFollowupActivation
  let completed ← match frontend.activate admitted.state finalized.store followup with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-handler completion failed: {repr error}"
  let some scheduler := completed.state.scheduler
    | fail "Signal-handler completion lost scheduler state"
  expect (completed.state.terminalSelected &&
      completed.state.pendingSignals.isEmpty &&
      scheduler.retainedRoots.isEmpty && scheduler.handlerWaiters.isEmpty &&
      completed.state.warnings.isEmpty)
    "settled Signal handler did not wake and complete the draining root"
  let finalized ← match Machine.Store.finalizeCommands completed.store with
    | .ok finalized => pure finalized
    | .error error => fail s!"Signal-handler completion finalization failed: {repr error}"
  expect (finalized.commands.size == 2)
    "Signal-handler completion omitted marker or root terminal"
  let some markerCommand := finalized.commands[0]?
    | fail "Signal-handler completion omitted its marker"
  let some terminalCommand := finalized.commands[1]?
    | fail "Signal-handler completion omitted its terminal"
  match markerCommand with
  | .recordMarker marker =>
      expect (marker.marker_name ==
          "signal:ready:sender-intercepted:true")
        "typed Signal handler lost conversion, metadata, or interception"
  | _ => fail "Signal-handler completion changed marker ordering"
  match terminalCommand with
  | .completeWorkflow _ => pure ()
  | _ => fail "Signal-handler completion changed terminal ordering"

  let statefulFrontend := statefulAsyncSignalHandlerRegistration.frontend
  let statefulAdmitted ← match statefulFrontend.activate
      statefulFrontend.initial Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"stateful Signal-handler admission failed: {repr error}"
  expect (statefulAdmitted.state.shared == some "root:signal:ready" &&
      statefulAdmitted.state.pendingSignals.length == 1)
    "stateful Signal handler did not commit its deterministic transition"
  let statefulFinalized ← match
      Machine.Store.finalizeCommands statefulAdmitted.store with
    | .ok finalized => pure finalized
    | .error error =>
        fail s!"stateful Signal-handler Timer finalization failed: {repr error}"
  let statefulCompleted ← match statefulFrontend.activate
      statefulAdmitted.state statefulFinalized.store followup with
    | .ok turn => pure turn
    | .error error => fail s!"stateful Signal-handler completion failed: {repr error}"
  let statefulCommands ← match
      Machine.Store.finalizeCommands statefulCompleted.store with
    | .ok finalized => pure finalized.commands
    | .error error =>
        fail s!"stateful Signal-handler terminal finalization failed: {repr error}"
  let some statefulTerminal := statefulCommands[0]?
    | fail "stateful Signal handler omitted Workflow completion"
  match statefulTerminal with
  | .completeWorkflow attributes =>
      let some result := attributes.result
        | fail "stateful Signal handler omitted Workflow result"
      match stringCodec.decode result with
      | .ok "root:signal:ready" => pure ()
      | .ok value => fail s!"stateful Signal handler returned '{value}'"
      | .error error =>
          fail s!"stateful Signal-handler result was invalid: {repr error}"
  | _ => fail "stateful Signal handler changed Workflow terminal kind"

  let replayActivation ← asyncSignalActivation encoded true
  let replayed ← match frontend.activate frontend.initial Machine.Store.empty
      replayActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-handler replay admission failed: {repr error}"
  expect (replayed.state.pendingSignals.length == 1 &&
      replayed.state.scheduler.map (·.retainedRoots.length) == some 1 &&
      Machine.Store.commandPlanSize replayed.store ==
        Machine.Store.commandPlanSize admitted.store)
    "Signal-handler replay changed retained admission"

  let malformed ← asyncSignalActivation (stringCodec.encode "missing envelope")
  match frontend.activate frontend.initial Machine.Store.empty malformed with
  | .error (.definition (.signal detail)) =>
      expect (detail.contains "ready" && detail.contains "query-envelope")
        "typed Signal-handler decode failure lost converter provenance"
  | .error error =>
      fail s!"typed Signal-handler decode failure changed: {repr error}"
  | .ok _ => fail "malformed typed Signal entered a handler lineage"

  let failingFrontend := failingAsyncSignalHandlerRegistration.frontend
  match failingFrontend.activate failingFrontend.initial Machine.Store.empty
      activation with
  | .error (.signalHandlerFailed "ready" "Signal handler failed") => pure ()
  | .error error => fail s!"Signal-handler failure changed: {repr error}"
  | .ok _ => fail "failed Signal handler did not fail Workflow Task processing"

  let rootExitRegistration := {
    asyncSignalHandlerRegistration with
    workflow := fun _ => pure ()
  }
  let rootExitFrontend := rootExitRegistration.frontend
  let abandoned ← match rootExitFrontend.activate rootExitFrontend.initial
      Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-handler abandonment failed: {repr error}"
  expect (abandoned.state.terminalSelected &&
      abandoned.state.pendingSignals.isEmpty &&
      abandoned.state.warnings.size == 1 &&
      abandoned.state.warnings[0]!.contains "Signal handler 'ready'")
    "default Signal-handler abandonment omitted its warning"

  let silentRegistration := {
    asyncSignalHandlerRegistration .abandon with
    workflow := fun _ => pure ()
  }
  let silentFrontend := silentRegistration.frontend
  let silent ← match silentFrontend.activate silentFrontend.initial
      Machine.Store.empty activation with
    | .ok turn => pure turn
    | .error error => fail s!"silent Signal-handler abandonment failed: {repr error}"
  expect (silent.state.terminalSelected && silent.state.warnings.isEmpty)
    "explicit Signal-handler abandon policy emitted a warning"

private def testUpdateAdmissionBeforeHandlerCompletions : IO Unit := do
  let admitted ← activateAsyncUpdate "set-status"
  let some acceptance := admitted.updateResults[0]?
    | fail "earlier Update omitted acceptance"
  let (updateState, acceptanceEffects) ← match
      UpdateBoundary.advance UpdateBoundary.State.empty
        { updates := #[acceptance.update] } admitted.updateResults with
    | .ok advanced => pure advanced
    | .error error =>
        fail s!"earlier Update acceptance encoding failed: {repr error}"
  let store ← acceptanceEffects.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error =>
        fail s!"earlier Update acceptance emission failed: {repr error}")
    admitted.store
  let first ← match Machine.Store.finalizeCommands store with
    | .ok finalized => pure finalized
    | .error error => fail s!"earlier Update finalization failed: {repr error}"

  let activation ← timerFirstSourceUpdateActivation
  let frontend := asynchronousUpdateRegistration.frontend
  let turn ← match frontend.activate admitted.state first.store activation with
    | .ok turn => pure turn
    | .error error =>
        fail s!"phase-interleaved Update activation failed: {repr error}"
  let some laterAcceptance := turn.updateResults[0]?
    | fail "later Update acceptance was missing"
  let some earlierCompletion := turn.updateResults[1]?
    | fail "earlier Update completion was missing"
  let some laterCompletion := turn.updateResults[2]?
    | fail "later Update completion was missing"
  match laterAcceptance.response, earlierCompletion.response,
      laterCompletion.response with
  | .accept, .completeSuccess _, .completeSuccess _ => pure ()
  | _, _, _ => fail "cross-Update lifecycle result order changed"

  let (_, encoded) ← match UpdateBoundary.advance updateState
      { updates := #[laterAcceptance.update] } turn.updateResults with
    | .ok advanced => pure advanced
    | .error error =>
        fail s!"cross-Update lifecycle encoding failed: {repr error}"
  let store ← encoded.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error =>
        fail s!"cross-Update protocol emission failed: {repr error}") turn.store
  let finalized ← match Machine.Store.finalizeCommands store with
    | .ok finalized => pure finalized
    | .error error =>
        fail s!"cross-Update command finalization failed: {repr error}"
  expect (finalized.commands.filterMap updateCommandKind? == #[
      .accepted "update-2", .completed "update-1", .completed "update-2"
    ]) "phase application or retained handler priority changed Update order"
  expect (finalized.messages.map (·.id) == #[
      "request-message-2/accept", "request-message-1/complete",
      "request-message-2/complete"
    ]) "cross-Update messages changed causal result order"

private def updateAdmittedEvent (eventId : Int64) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED with
  attributes := some (.workflow_execution_update_admitted_event_attributes {
    request := some workflowUpdateRequest
  })
}

private def updateAcceptedEvent
    (eventId sequencingEventId : Int64) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED with
  attributes := some (.workflow_execution_update_accepted_event_attributes {
    protocol_instance_id := "update-1"
    accepted_request_message_id := "update-1/request"
    accepted_request_sequencing_event_id := sequencingEventId
    accepted_request := some workflowUpdateRequest
  })
}

private def testAsynchronousUpdateEngineReplay : IO Unit := do
  let admittedHistory := #[
    workflowStarted,
    updateAdmittedEvent 2,
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3 1_700_000_123
  ]
  let admitted ← getOk "Engine async Update admission failed" <|
    Engine.run "payments" asynchronousUpdateRegistration.frontend
      (task admittedHistory 4)
  let admittedKinds := admitted.completion.intents.map Replay.kindOfIntent
  expect (admittedKinds == #[
      .protocolMessage, .startTimer, .recordMarker
    ]) s!"Update acceptance, handler work, and main work changed priority: {repr admittedKinds}"
  expect (admitted.completion.messages.map (·.id) ==
      #["update-1/request/accept"])
    "Engine async Update admission emitted the wrong protocol message"

  let completionHistory := admittedHistory ++ #[
    workflowTaskCompleted 5 3 4,
    updateAcceptedEvent 6 2,
    timerStarted 7 5,
    markerRecorded 8 5 "before-update",
    timerFired 9 7,
    workflowTaskScheduled 10,
    workflowTaskStarted 11 10 1_700_000_124
  ]
  let currentTask := {
    task completionHistory 11 with previous_started_event_id := 4
  }
  let completed ← getOk "Engine async Update completion failed" <|
    Engine.run "payments" asynchronousUpdateRegistration.frontend currentTask
  expect (completed.matchedCommands.map (·.eventId) == #[6, 7, 8] &&
      completed.matchedCommands.map (·.kind) == #[
        .protocolMessage, .startTimer, .recordMarker
      ])
    "Engine replay changed async Update admission command ordering"
  expect (completed.completion.intents.map Replay.kindOfIntent == #[
      .protocolMessage, .completeWorkflow
    ] && completed.completion.messages.map (·.id) ==
      #["update-1/request/complete"])
    "later Timer activation did not complete the Update before the root"

private def orderedUpdateActivation
    (signalFirst : Bool) : IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid ordered start Event ID was rejected"
  let signalEventValue : Int64 := if signalFirst then 2 else 3
  let updateEventValue : Int64 := if signalFirst then 3 else 2
  let some signalEventId := Activation.EventId.ofInt64? signalEventValue
    | fail "valid ordered Signal Event ID was rejected"
  let some updateEventId := Activation.EventId.ofInt64? updateEventValue
    | fail "valid ordered Update Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 4
    | fail "valid ordered Workflow Task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_125 456
    | fail "valid ordered Workflow timestamp was rejected"
  let start : Activation.Job := {
    sourceEventId := some startEventId
    variant := .startWorkflow {
      originalExecutionRunId := "run-1"
      firstExecutionRunId := "run-1"
      attempt := 1
    }
  }
  let signal : Activation.Job := {
    sourceEventId := some signalEventId
    variant := .signalWorkflow {
      name := "before-validation"
      identity := "sender"
    }
  }
  let update : Activation.Job := {
    sourceEventId := some updateEventId
    variant := .updateWorkflow {
      requestMessageId := "ordered-update/request"
      protocolInstanceId := "ordered-update"
      sequencingEventId := updateEventId
      request := workflowUpdateRequest "set-status" "ordered-update"
        "ordered-request"
    }
  }
  let jobs := if signalFirst then #[start, signal, update]
    else #[start, update, signal]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PublicWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying := false
    historyLength := 4
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "ordered Signal/Update activation was rejected"
  pure activation

private def orderedUpdateRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.quiesce
  asyncUpdate := some {
    validate := fun scheduler _ =>
      if scheduler.signalBuffer.isEmpty then
        pure .accept
      else
        pure (.reject (Payloads.failureOf "earlier Signal observed"))
    handle := fun _ _ => pure (pure {})
  }
}

private def testUpdateSignalEventOrdering : IO Unit := do
  let frontend := orderedUpdateRegistration.frontend
  let updateFirstActivation ← orderedUpdateActivation false
  let updateFirst ← match frontend.activate frontend.initial
      Machine.Store.empty updateFirstActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Update-first activation failed: {repr error}"
  expect (updateFirst.updateResults.size == 2)
    "a later Signal changed the earlier Update validator snapshot"
  let some firstResponse := updateFirst.updateResults[0]?
    | fail "Update-first activation omitted acceptance"
  let some secondResponse := updateFirst.updateResults[1]?
    | fail "Update-first activation omitted completion"
  match firstResponse.response, secondResponse.response with
  | .accept, .completeSuccess _ => pure ()
  | _, _ => fail "Update-first activation did not accept and complete"

  let signalFirstActivation ← orderedUpdateActivation true
  let signalFirst ← match frontend.activate frontend.initial
      Machine.Store.empty signalFirstActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-first activation failed: {repr error}"
  let some rejection := signalFirst.updateResults[0]?
    | fail "Signal-first activation omitted its Update result"
  match rejection.response with
  | .reject failure =>
      expect (failure.«message» == "earlier Signal observed")
        "Update validator did not observe the earlier Signal"
  | _ => fail "Signal-first activation accepted against the wrong snapshot"

  let mixedRegistration := {
    rootTerminalUpdateRegistration .complete with
    asyncSignal := some {
      handle := fun _ _ => pure do
        let _ ← Timer.sleep { timerAttributes with timer_id := "signal-timer" }
        pure ()
    }
  }
  for signalFirst in [true, false] do
    let activation ← orderedUpdateActivation signalFirst
    let mixedFrontend := mixedRegistration.frontend
    let mixed ← match mixedFrontend.activate mixedFrontend.initial
        Machine.Store.empty activation with
      | .ok turn => pure turn
      | .error error => fail s!"mixed handler abandonment failed: {repr error}"
    expect (mixed.state.warnings.size == 2)
      "mixed handler abandonment emitted the wrong warning count"
    let expectedFirst := if signalFirst then "Signal handler" else "Update handler"
    let expectedSecond := if signalFirst then "Update handler" else "Signal handler"
    expect (mixed.state.warnings[0]!.contains expectedFirst &&
        mixed.state.warnings[1]!.contains expectedSecond)
      "mixed unfinished-handler warnings changed delivery order"

private structure CounterState where
  value : Nat
  trace : List String := []
deriving BEq, Repr

private def incrementCounter
    (label : String) (amount : Nat := 1) :
    StatefulWorkflow CounterState Unit :=
  WorkflowState.modify fun state => {
    state with
    value := state.value + amount
    trace := state.trace ++ [label]
  }

private def sameTurnConditionWorkflow
    (_ : Unit) : StatefulWorkflowStart CounterState Unit := {
  state := { value := 0 }
  workflow := do
    let waiter ← Fiber.spawn unitCodec do
      WorkflowState.await fun state => state.value >= 2
      incrementCounter "condition-ready"
    let first ← Fiber.spawn unitCodec (incrementCounter "first")
    let second ← Fiber.spawn unitCodec (incrementCounter "second")
    let _ ← Fiber.joinOrFail first
    let _ ← Fiber.joinOrFail second
    Fiber.joinOrFail waiter
}

private def sameTurnConditionRegistration :
    StatefulRegistered Unit CounterState Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := sameTurnConditionWorkflow
}

private def laterActivationConditionWorkflow
    (_ : Unit) : StatefulWorkflowStart CounterState Unit := {
  state := { value := 0 }
  workflow := do
    let waiter ← Fiber.spawn unitCodec do
      WorkflowState.await fun state => state.value == 1
      incrementCounter "condition-ready" 10
    let _ ← Workflow.waitSignal "condition"
    incrementCounter "signal"
    Fiber.joinOrFail waiter
}

private def laterActivationConditionRegistration :
    StatefulRegistered Unit CounterState Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := laterActivationConditionWorkflow
}

private def conditionSignalEvent (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "condition"
    identity := "condition-test"
  })
}

private def testWorkflowStateAwait : IO Unit := do
  let statelessRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := fun _ => do
      WorkflowState.await fun _ => false
      Workflow.quiesce
  }
  let stateless ← getOk "stateless WorkflowState.await failed" <|
    Engine.run "payments" statelessRegistration.frontend firstTask
  let some statelessScheduler := stateless.finalState.scheduler
    | fail "stateless WorkflowState.await lost its scheduler"
  expect (statelessScheduler.conditionWaitCount == 1 &&
      stateless.completion.intents.isEmpty &&
      !stateless.completion.forceCreateNewWorkflowTask)
    "stateless WorkflowState.await became a spin or explicit quiescence"

  let sameTurn ← getOk "same-turn WorkflowState.await failed" <|
    Engine.run "payments" sameTurnConditionRegistration.frontend firstTask
  let some sameTurnState := sameTurn.finalState.shared
    | fail "same-turn WorkflowState.await lost typed state"
  expect (sameTurnState.value == 3 &&
      sameTurnState.trace == ["first", "second", "condition-ready"] &&
      sameTurn.finalState.scheduler.all
        (fun scheduler => scheduler.conditionWaitCount == 0))
    "WorkflowState.await did not recheck after same-turn atomic mutations"

  let laterTask := {
    task #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      conditionSignalEvent 5,
      workflowTaskScheduled 6,
      workflowTaskStarted 7 6 1_700_000_100 8
    ] 7 with previous_started_event_id := 3
  }
  let later ← getOk "later-activation WorkflowState.await failed" <|
    Engine.run "payments" laterActivationConditionRegistration.frontend
      laterTask
  let some laterState := later.finalState.shared
    | fail "later-activation WorkflowState.await lost typed state"
  expect (later.activationCount == 2 && laterState.value == 11 &&
      laterState.trace == ["signal", "condition-ready"] &&
      later.completion.intents.map commandKind == #[.terminal])
    "WorkflowState.await did not re-arm across a replay activation boundary"

private def conditionTimeoutWorkflow
    (mode : String) : StatefulWorkflowStart CounterState Unit := {
  state := { value := 0 }
  workflow := do
    let modifier ← if mode == "condition" then
      Fiber.spawn unitCodec do
        Workflow.yieldNow
        incrementCounter "condition-signal"
    else
      Fiber.spawn unitCodec (pure ())
    let result ← WorkflowState.awaitFor { seconds := 10 }
      (fun state => state.value > 0)
    let _ ← Fiber.joinOrFail modifier
    let expected := if mode == "condition" then .satisfied
      else if mode == "canceled" then .canceled else .timedOut
    unless result == expected do
      Workflow.failMessage
        s!"condition timeout returned {repr result}, expected {repr expected}"
}

private def conditionTimeoutRegistration
    (mode : String) : StatefulRegistered Unit CounterState Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => conditionTimeoutWorkflow mode
}

private def annotatedConditionTimeoutRegistration :
    StatefulRegistered Unit CounterState Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => {
    state := { value := 0 }
    workflow := do
      let result ← WorkflowState.awaitForWithOptions {
          timeout := { seconds := 10 }
          timerOptions := { summary := "wait for settlement" }
        } (fun state => state.value > 0)
      unless result == .timedOut do
        Workflow.failMessage "annotated condition wait did not time out"
  }
}

private def immediateConditionTimeoutRegistration :
    StatefulRegistered Unit CounterState Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => {
    state := { value := 1 }
    workflow := do
      let result ← WorkflowState.awaitFor { seconds := 10 }
        (fun state => state.value > 0)
      unless result == .satisfied do
        Workflow.failMessage "already-satisfied condition started a Timer"
  }
}

private def testWorkflowStateAwaitFor : IO Unit := do
  let immediate ← getOk "immediate WorkflowState.awaitFor failed" <|
    Engine.run "payments" immediateConditionTimeoutRegistration.frontend
      firstTask
  expect (immediate.completion.intents.map commandKind == #[.terminal] &&
      immediate.finalStore.timers.isEmpty)
    "already-satisfied WorkflowState.awaitFor allocated a Timer"

  let condition ← getOk "condition-winning WorkflowState.awaitFor failed" <|
    Engine.run "payments" (conditionTimeoutRegistration "condition").frontend
      firstTask
  let some conditionScheduler := condition.finalState.scheduler
    | fail "condition-winning WorkflowState.awaitFor lost its scheduler"
  expect (condition.completion.intents.map commandKind == #[.terminal] &&
      conditionScheduler.conditionWaitCount == 0 &&
      conditionScheduler.operationWaitCount == 0)
    "condition-winning WorkflowState.awaitFor leaked its Timer race"

  let timeoutInitial ← getOk "timeout WorkflowState.awaitFor start failed" <|
    Engine.run "payments" (conditionTimeoutRegistration "timeout").frontend
      firstTask
  match timeoutInitial.completion.intents[0]? with
  | some (Command.Intent.startTimer attributes) =>
      expect (attributes.timer_id == "temporal-lean-timer-1")
        "WorkflowState.awaitFor changed its durable Timer identity"
  | _ => fail "WorkflowState.awaitFor omitted its timeout Timer"
  let timeoutTask := {
    task #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      timerStarted 5 4 "temporal-lean-timer-1",
      timerFired 6 5 "temporal-lean-timer-1",
      workflowTaskScheduled 7,
      workflowTaskStarted 8 7 1_700_000_100 8
    ] 8 with previous_started_event_id := 3
  }
  let timeout ← getOk "timeout WorkflowState.awaitFor replay failed" <|
    Engine.run "payments" (conditionTimeoutRegistration "timeout").frontend
      timeoutTask
  let some timeoutScheduler := timeout.finalState.scheduler
    | fail "timeout WorkflowState.awaitFor lost its scheduler"
  expect (timeout.completion.intents.map commandKind == #[.terminal] &&
      timeoutScheduler.conditionWaitCount == 0 &&
      timeoutScheduler.operationWaitCount == 0)
    "Timer-winning WorkflowState.awaitFor retained its condition waiter"

  let canceledTask := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    cancellationRequestedAt 3 "condition timeout cancellation",
    workflowTaskStarted 4 2 1_700_000_000 7
  ] 4
  let canceled ← getOk "canceled WorkflowState.awaitFor failed" <|
    Engine.run "payments" (conditionTimeoutRegistration "canceled").frontend
      canceledTask
  let some canceledScheduler := canceled.finalState.scheduler
    | fail "canceled WorkflowState.awaitFor lost its scheduler"
  expect (canceled.completion.intents.map commandKind == #[.terminal] &&
      canceledScheduler.conditionWaitCount == 0 &&
      canceledScheduler.operationWaitCount == 0)
    "canceled WorkflowState.awaitFor leaked one side of its race"

  let annotated ← getOk "annotated WorkflowState.awaitFor start failed" <|
    Engine.run "payments" annotatedConditionTimeoutRegistration.frontend firstTask
  match annotated.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.startTimer attributes)) =>
      expect (attributes.timer_id == "temporal-lean-timer-1" &&
          metadata.summary.map (fun payload => payload.data) ==
            some "\"wait for settlement\"".toUTF8)
        "WorkflowState.awaitForWithOptions changed its Timer metadata"
  | _ => fail "WorkflowState.awaitForWithOptions omitted annotated Timer"

private def counterWorkflow
    (input : String) : StatefulWorkflowStart CounterState Unit := {
  state := { value := input.length, trace := [s!"initial:{input}"] }
  workflow := do
    let first ← Fiber.spawn unitCodec (incrementCounter "child-1")
    let second ← Fiber.spawn unitCodec (incrementCounter "child-2")
    let _ ← Fiber.joinOrFail first
    let _ ← Fiber.joinOrFail second
    let signal ← Workflow.waitSignal "counter"
    incrementCounter s!"signal:{signal.identity}" 10
    Workflow.quiesce
}

private def counterQueryDefinition : QueryDefinition Unit String := {
  name := "counter"
  inputCodec := unitCodec
  outputCodec := stringCodec
}

private def counterQuery : StatefulQueryHandler CounterState :=
  StatefulQueryHandler.typed counterQueryDefinition fun _ state _ =>
    pure s!"{state.value}"

private def counterRegistration :
    StatefulRegistered String CounterState Unit := {
  inputCodec := stringCodec
  resultCodec := unitCodec
  workflow := counterWorkflow
  query := some counterQuery
  update := some fun _ state update =>
    let name := update.request.input.map (·.name) |>.getD ""
    if name == "increment" then
      pure ({ state with
        value := state.value + 1
        trace := state.trace ++ ["update"]
      }, .completeSuccess (stringCodec.encode s!"observed:{state.value}"))
    else if name == "reject" then
      pure ({ value := 999, trace := ["must-not-commit"] },
        .reject (Payloads.failureOf "stateful Update rejected"))
    else
      throw s!"unsupported stateful Update '{name}'"
}

private def counterActivation
    (signalFirst : Bool) (updateName : String) :
    IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid stateful start Event ID was rejected"
  let signalEventValue : Int64 := if signalFirst then 2 else 3
  let updateEventValue : Int64 := if signalFirst then 3 else 2
  let some signalEventId := Activation.EventId.ofInt64? signalEventValue
    | fail "valid stateful Signal Event ID was rejected"
  let some updateEventId := Activation.EventId.ofInt64? updateEventValue
    | fail "valid stateful Update Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 4
    | fail "valid stateful Workflow Task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_126 456
    | fail "valid stateful Workflow timestamp was rejected"
  let start : Activation.Job := {
    sourceEventId := some startEventId
    variant := .startWorkflow {
      arguments := some (stringCodec.encode "seed")
      originalExecutionRunId := "run-1"
      firstExecutionRunId := "run-1"
      attempt := 1
    }
  }
  let signal : Activation.Job := {
    sourceEventId := some signalEventId
    variant := .signalWorkflow {
      name := "counter"
      identity := "sender"
    }
  }
  let update : Activation.Job := {
    sourceEventId := some updateEventId
    variant := .updateWorkflow {
      requestMessageId := "counter-update/request"
      protocolInstanceId := "counter-update"
      sequencingEventId := updateEventId
      request := workflowUpdateRequest updateName "counter-update"
        "counter-request"
    }
  }
  let query : Activation.Job := {
    sourceEventId := none
    variant := .queryWorkflow {
      id := .request "counter-query"
      name := "counter"
    }
  }
  let ordered := if signalFirst then #[start, signal, update]
    else #[start, update, signal]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "StatefulCounterWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying := false
    historyLength := 4
  }
  let some activation := Activation.WorkflowActivation.create?
      metadata (ordered.push query)
    | fail "stateful Signal/Update activation was rejected"
  pure activation

private abbrev CounterFrontendState :=
  Deterministic.StatefulState
    (Internal.StatefulProgram CounterState) Internal.ResultEnvelope CounterState

private def decodedQuery
    (turn : Engine.FrontendTurn CounterFrontendState)
    (detail : String) : IO String := do
  let some result := turn.queryResults[0]?
    | fail s!"{detail}: query result was missing"
  match result.outcome with
  | .answered payloads =>
      match stringCodec.decode payloads with
      | .ok value => pure value
      | .error error => fail s!"{detail}: query result was invalid: {repr error}"
  | .failed failure => fail s!"{detail}: query failed: {failure.«message»}"

private def workflowMetadataRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    Workflow.setCurrentDetails "Waiting for settlement approval"
    let details ← Workflow.currentDetails
    unless details == "Waiting for settlement approval" do
      Workflow.failMessage "current Workflow details were not retained"
    Workflow.quiesce
  metadata := {
    query_definitions := #[
      { name := "status", description := "Current settlement status" }
    ]
    signal_definitions := #[
      { name := "approve", description := "Approve settlement" }
    ]
    update_definitions := #[
      { name := "revise", description := "Revise settlement" }
    ]
  }
}

private def workflowMetadataActivation : IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid Workflow metadata start Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 3
    | fail "valid Workflow metadata task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_125 456
    | fail "valid Workflow metadata timestamp was rejected"
  let jobs : Array Activation.Job := #[
    {
      sourceEventId := some startEventId
      variant := .startWorkflow {
        arguments := some (unitCodec.encode ())
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    },
    {
      sourceEventId := none
      variant := .queryWorkflow {
        id := .request "metadata-query"
        name := "__temporal_workflow_metadata"
      }
    }
  ]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "SettlementWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying := false
    historyLength := 3
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "Workflow metadata activation was rejected"
  pure activation

private def testWorkflowMetadataQuery : IO Unit := do
  let activation ← workflowMetadataActivation
  let frontend := workflowMetadataRegistration.frontend
  let turn ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"Workflow metadata query failed: {repr error}"
  let some result := turn.queryResults[0]?
    | fail "Workflow metadata query result was missing"
  let payloads ← match result.outcome with
    | .answered payloads => pure payloads
    | .failed failure =>
        fail s!"Workflow metadata query failed: {failure.«message»}"
  let some payload := payloads.payloads[0]?
    | fail "Workflow metadata query payload was missing"
  expect (payload.metadata.get? "encoding" ==
      some "binary/protobuf".toUTF8)
    "Workflow metadata query used the wrong payload encoding"
  let decoded ← match _root_.temporal.api.sdk.v1.WorkflowMetadata.decode
      payload.data with
    | .ok decoded => pure decoded
    | .error error => fail s!"Workflow metadata payload was invalid: {repr error}"
  let some definition := decoded.definition
    | fail "Workflow metadata omitted its definition"
  expect (definition.type == "SettlementWorkflow" &&
      decoded.current_details == "Waiting for settlement approval" &&
      definition.query_definitions.map (·.name) ==
        #["__temporal_workflow_metadata", "status"] &&
      definition.query_definitions[1]!.description ==
        "Current settlement status" &&
      definition.signal_definitions.map (·.name) == #["approve"] &&
      definition.update_definitions.map (·.name) == #["revise"])
    s!"Workflow metadata changed its type, details, descriptions, or ordering: type={definition.type}, details={decoded.current_details}, queries={repr (definition.query_definitions.map (·.name))}, signals={repr (definition.signal_definitions.map (·.name))}, updates={repr (definition.update_definitions.map (·.name))}"

private def previousRunRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    unless ← Workflow.hasLastCompletionResult do
      Workflow.failMessage "previous completion result was reported absent"
    let result ← Workflow.getLastCompletionResult stringCodec
    unless result == some "prior-result" do
      Workflow.failMessage "previous completion result changed"
    let failure ← Workflow.getLastError
    unless failure.map (·.«message») == some "prior failure" do
      Workflow.failMessage "previous failure changed"
}

private def firstRunRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    if ← Workflow.hasLastCompletionResult then
      Workflow.failMessage "first run reported a previous completion"
    unless (← Workflow.getLastCompletionResult stringCodec).isNone do
      Workflow.failMessage "first run returned a previous completion"
    unless (← Workflow.getLastError).isNone do
      Workflow.failMessage "first run returned a previous failure"
}

private def previousRunActivation
    (replaying : Bool) (completion : Option Activation.Payloads)
    (failure : Option Activation.Failure :=
      some { «message» := "prior failure" }) :
    IO Activation.WorkflowActivation := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid previous-run start Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 3
    | fail "valid previous-run task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_125 789
    | fail "valid previous-run timestamp was rejected"
  let jobs : Array Activation.Job := #[{
    sourceEventId := some startEventId
    variant := .startWorkflow {
      arguments := some (unitCodec.encode ())
      lastCompletionResult := completion
      continuedFailure := failure
      originalExecutionRunId := "run-1"
      firstExecutionRunId := "run-1"
      attempt := 1
    }
  }]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "PreviousRunWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying
    historyLength := 3
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "previous-run activation was rejected"
  pure activation

private def testPreviousRunAccessors : IO Unit := do
  for replaying in [false, true] do
    let activation ← previousRunActivation replaying
      (some (stringCodec.encode "prior-result"))
    let frontend := previousRunRegistration.frontend
    let turn ← match frontend.activate frontend.initial Machine.Store.empty
        activation with
      | .ok turn => pure turn
      | .error error =>
          fail s!"previous-run access failed (replaying={replaying}): {repr error}"
    expect (turn.state.terminalSelected &&
        turn.queryResults.isEmpty && turn.updateResults.isEmpty)
      "previous-run accessors changed Workflow completion"

  let firstActivation ← previousRunActivation false none none
  let firstFrontend := firstRunRegistration.frontend
  match firstFrontend.activate firstFrontend.initial Machine.Store.empty
      firstActivation with
  | .ok turn =>
      expect turn.state.terminalSelected
        "first-run absence accessors changed Workflow completion"
  | .error error => fail s!"first-run absence access failed: {repr error}"

  let malformed ← previousRunActivation false (some {
    payloads := #[Payloads.jsonPayload "17"]
  })
  let frontend := previousRunRegistration.frontend
  match frontend.activate frontend.initial Machine.Store.empty malformed with
  | .error (.scheduler (.driverAbort (.malformedData detail))) =>
      expect (detail.contains "last completion result")
        "malformed previous-run data lost its boundary provenance"
  | .error error =>
      fail s!"malformed previous-run data changed classification: {repr error}"
  | .ok _ => fail "malformed previous-run data was accepted"

private def unhandledSignalsRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    unless (← Workflow.unhandledSignalNames) == #["alpha", "beta"] do
      Workflow.failMessage "initial unhandled Signal names changed"
    let _ ← Workflow.waitSignal "alpha"
    unless (← Workflow.unhandledSignalNames) == #["alpha", "beta"] do
      Workflow.failMessage "Signal inspection consumed or reordered a Signal"
    let _ ← Workflow.waitSignal "alpha"
    unless (← Workflow.unhandledSignalNames) == #["beta"] do
      Workflow.failMessage "consumed Signal name remained unhandled"
    let _ ← Workflow.waitSignal "beta"
    unless (← Workflow.unhandledSignalNames).isEmpty do
      Workflow.failMessage "drained Signals remained unhandled"
}

private def testUnhandledSignalNames : IO Unit := do
  let some startEventId := Activation.EventId.ofInt64? 1
    | fail "valid unhandled-Signal start Event ID was rejected"
  let some alphaOneEventId := Activation.EventId.ofInt64? 2
    | fail "valid first Signal Event ID was rejected"
  let some alphaTwoEventId := Activation.EventId.ofInt64? 3
    | fail "valid second Signal Event ID was rejected"
  let some betaEventId := Activation.EventId.ofInt64? 4
    | fail "valid third Signal Event ID was rejected"
  let some taskEventId := Activation.EventId.ofInt64? 5
    | fail "valid unhandled-Signal task Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_126 123
    | fail "valid unhandled-Signal timestamp was rejected"
  let jobs : Array Activation.Job := #[
    {
      sourceEventId := some startEventId
      variant := .startWorkflow {
        arguments := some (unitCodec.encode ())
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    },
    { sourceEventId := some alphaOneEventId
      variant := .signalWorkflow { name := "alpha", identity := "one" } },
    { sourceEventId := some alphaTwoEventId
      variant := .signalWorkflow { name := "alpha", identity := "two" } },
    { sourceEventId := some betaEventId
      variant := .signalWorkflow { name := "beta", identity := "three" } }
  ]
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "UnhandledSignalsWorkflow"
    workflowTaskStartedEventId := some taskEventId
    timestamp
    replaying := false
    historyLength := 5
  }
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "unhandled-Signal activation was rejected"
  let frontend := unhandledSignalsRegistration.frontend
  match frontend.activate frontend.initial Machine.Store.empty activation with
  | .ok turn =>
      expect turn.state.terminalSelected
        "unhandled Signal inspection changed Workflow completion"
  | .error error => fail s!"unhandled Signal inspection failed: {repr error}"

private def completedUpdateValue
    (turn : Engine.FrontendTurn CounterFrontendState)
    (detail : String) : IO String := do
  let some result := turn.updateResults.find? fun result =>
      match result.response with
      | .completeSuccess _ => true
      | _ => false
    | fail s!"{detail}: successful Update completion was missing"
  let .completeSuccess payloads := result.response
    | fail s!"{detail}: selected Update result changed kind"
  match stringCodec.decode payloads with
  | .ok value => pure value
  | .error error => fail s!"{detail}: Update result was invalid: {repr error}"

private def testStatefulSignalUpdateAndQuery : IO Unit := do
  let frontend := counterRegistration.frontend
  let signalFirstActivation ← counterActivation true "increment"
  let signalFirst ← match frontend.activate frontend.initial
      Machine.Store.empty signalFirstActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Signal-first stateful activation failed: {repr error}"
  let some signalFirstState := signalFirst.state.shared
    | fail "Signal-first stateful activation lost application state"
  expect (signalFirstState.value == 17 &&
      signalFirstState.trace == ["initial:seed", "update", "child-1",
        "child-2", "signal:sender"])
    "Signal-first execution lost initial, child, Signal, or Update state"
  expect ((← completedUpdateValue signalFirst "Signal-first stateful Update") ==
      "observed:4")
    "Signal-first Update did not run before the initial main routine"
  expect ((← decodedQuery signalFirst "Signal-first stateful query") == "17")
    "stateful query did not read the committed Update state"

  let updateFirstActivation ← counterActivation false "increment"
  let updateFirst ← match frontend.activate frontend.initial
      Machine.Store.empty updateFirstActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Update-first stateful activation failed: {repr error}"
  let some updateFirstState := updateFirst.state.shared
    | fail "Update-first stateful activation lost application state"
  expect (updateFirstState.value == 17)
    "Update-first execution lost a deterministic state transition"
  expect ((← completedUpdateValue updateFirst "Update-first stateful Update") ==
      "observed:4")
    "Update-first handler did not run before the initial main routine"
  expect ((← decodedQuery updateFirst "Update-first stateful query") == "17")
    "stateful query changed final state across equivalent job orders"

  let rejectedActivation ← counterActivation true "reject"
  let rejected ← match frontend.activate frontend.initial
      Machine.Store.empty rejectedActivation with
    | .ok turn => pure turn
    | .error error => fail s!"Rejected stateful activation failed: {repr error}"
  let some rejectedState := rejected.state.shared
    | fail "rejected stateful activation lost application state"
  expect (rejectedState.value == 16 &&
      !rejectedState.trace.contains "must-not-commit")
    "rejected synchronous Update committed its candidate state"
  expect ((← decodedQuery rejected "post-rejection stateful query") == "16")
    "query did not observe rollback after Update rejection"
  let some rejection := rejected.updateResults[0]?
    | fail "stateful Update rejection was missing"
  match rejection.response with
  | .reject failure =>
      expect (failure.«message» == "stateful Update rejected")
        "stateful Update rejection changed its failure"
  | _ => fail "stateful Update rejection became an accepted completion"

private def replaySignalEvent (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "counter"
    identity := "replay-sender"
  })
}

private def counterReplayTask : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted (some (stringCodec.encode "seed")),
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_126,
    workflowTaskCompleted 4 2 3,
    replaySignalEvent 5,
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_127
  ] 7
  { current with previous_started_event_id := 3 }

private def testStatefulNonStickyReplay : IO Unit := do
  let first ← getOk "first stateful non-sticky reconstruction failed" <|
    Engine.run "payments" counterRegistration.frontend counterReplayTask
  let second ← getOk "second stateful non-sticky reconstruction failed" <|
    Engine.run "payments" counterRegistration.frontend counterReplayTask
  let some firstState := first.finalState.shared
    | fail "first non-sticky reconstruction lost application state"
  let some secondState := second.finalState.shared
    | fail "second non-sticky reconstruction lost application state"
  expect (first.activationCount == 2 && second.activationCount == 2 &&
      firstState == secondState && firstState.value == 16 &&
      firstState.trace == ["initial:seed", "child-1", "child-2",
        "signal:replay-sender"])
    "non-sticky replay did not reconstruct the same typed Workflow state"

private def asyncCounterUpdate : UpdateDefinition String String := {
  name := "async"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def asyncCounterInterceptor : Interceptor := {
  validateUpdate := fun update => pure (replaceUpdateInput "intercepted" update)
  handleUpdate := fun update => pure (replaceUpdateInput "intercepted" update)
}

private def asyncCounterRegistration :
    StatefulRegistered String CounterState Unit := {
  inputCodec := stringCodec
  resultCodec := unitCodec
  interceptors := #[asyncCounterInterceptor]
  workflow := fun input => {
    state := { value := input.length, trace := [s!"initial:{input}"] }
    workflow := do
      Workflow.quiesce
      Workflow.quiesce
  }
  query := some counterQuery
  asyncUpdate := some <| StatefulAsyncUpdateHandler.typed asyncCounterUpdate
    (fun _ state input => do
      unless state.value == 4 do
        throw "asynchronous handler observed the wrong admission snapshot"
      unless input == "intercepted" do
        throw "asynchronous handler decoded the wrong typed input"
      pure (do
        incrementCounter "async-before-timer" 20
        let resolution ← Timer.sleep timerAttributes
        unless resolution == .fired do
          Workflow.failMessage "stateful Update Timer did not fire"
        incrementCounter "async-after-timer" 30
        let settled ← WorkflowState.get
        pure s!"async:{settled.value}"))
    (fun _ state input =>
      if state.value == 4 && input == "intercepted" then pure .accept
      else pure (.reject (Payloads.failureOf "unexpected typed admission")))
}

private def asyncCounterActivation : IO Activation.WorkflowActivation := do
  let base ← counterActivation false "async"
  let some start := base.jobs[0]?
    | fail "stateful async start job was missing"
  let some update := base.jobs[1]?
    | fail "stateful async Update job was missing"
  let some activation := Activation.WorkflowActivation.create?
      base.metadata #[start, update]
    | fail "stateful asynchronous Update activation was rejected"
  pure activation

private def asyncCounterFollowup : IO Activation.WorkflowActivation := do
  let some startedEventId := Activation.EventId.ofInt64? 5
    | fail "valid stateful async follow-up Event ID was rejected"
  let some timestamp := Activation.WorkflowTimestamp.ofParts?
      1_700_000_128 456
    | fail "valid stateful async follow-up timestamp was rejected"
  let metadata : Activation.Metadata := {
    temporalNamespace := "payments"
    workflowId := "workflow-1"
    runId := "run-1"
    workflowType := "StatefulAsyncCounterWorkflow"
    workflowTaskStartedEventId := some startedEventId
    timestamp
    replaying := false
    historyLength := 5
  }
  let jobs : Array Activation.Job := #[
    {
      sourceEventId := none
      variant := .resolveTimer {
        seq := Activation.OperationSeq.ofNat 1
        resolution := .fired
      }
    },
    {
      sourceEventId := none
      variant := .queryWorkflow {
        id := .request "async-counter-query"
        name := "counter"
      }
    }
  ]
  let some activation := Activation.WorkflowActivation.create? metadata jobs
    | fail "stateful async follow-up activation was rejected"
  pure activation

private def testStatefulAsyncUpdateAcrossSuspension : IO Unit := do
  let frontend := asyncCounterRegistration.frontend
  let activation ← asyncCounterActivation
  let admitted ← match frontend.activate frontend.initial Machine.Store.empty
      activation with
    | .ok turn => pure turn
    | .error error => fail s!"stateful async Update admission failed: {repr error}"
  let some admittedState := admitted.state.shared
    | fail "stateful async Update admission lost application state"
  expect (admittedState.value == 24 &&
      admittedState.trace == ["initial:seed", "async-before-timer"] &&
      admitted.state.pendingUpdates.length == 1)
    "stateful async Update did not retain its pre-suspension mutation"
  let some acceptance := admitted.updateResults[0]?
    | fail "stateful async Update omitted acceptance"
  match acceptance.response with
  | .accept => pure ()
  | _ => fail "stateful async Update completed before suspension"
  let encoded ← match UpdateBoundary.advance UpdateBoundary.State.empty
      { updates := #[acceptance.update] } admitted.updateResults with
    | .ok (_, encoded) => pure encoded
    | .error error => fail s!"stateful async acceptance encoding failed: {repr error}"
  let protocolStore ← encoded.effects.foldlM (fun store effect =>
    match Machine.Store.emitProtocol store effect with
    | .ok store => pure store
    | .error error =>
        fail s!"stateful async acceptance emission failed: {repr error}")
    admitted.store
  let finalized ← match Machine.Store.finalizeCommands protocolStore with
    | .ok finalized => pure finalized
    | .error error => fail s!"stateful async Timer finalization failed: {repr error}"
  let followup ← asyncCounterFollowup
  let completed ← match frontend.activate admitted.state finalized.store
      followup with
    | .ok turn => pure turn
    | .error error => fail s!"stateful async Update completion failed: {repr error}"
  let some completedState := completed.state.shared
    | fail "stateful async Update completion lost application state"
  expect (completedState.value == 54 &&
      completedState.trace == ["initial:seed", "async-before-timer",
        "async-after-timer"] && completed.state.pendingUpdates.isEmpty)
    "stateful async Update lost its live state across suspension"
  expect ((← completedUpdateValue completed "stateful async Update") ==
      "async:54")
    "stateful async Update completed from a stale state snapshot"
  expect ((← decodedQuery completed "post-async stateful query") == "54")
    "query did not observe the async Update's committed live state"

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
  let queryValue ← match timeQueryDefinition.outputConverter.decode answer with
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
  expect (queryFailure.«message» == "unsupported Workflow query 'unknown'")
    "registered query failure lost its handler detail"
  expect (result.completion.queryResults.size == 2)
    "one failed keyed query prevented a sibling answer"

private def testTypedQueryConversionFailures : IO Unit := do
  let malformedQueries := (Std.HashMap.emptyWithCapacity 1).insert
    "malformed" {
      query_type := malformedInputQuery.name
      query_args := some (stringCodec.encode "missing envelope")
    }
  let malformedTask := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] 3 malformedQueries
  let malformed ← getOk "malformed typed Query task failed" <|
    Engine.run "payments" malformedInputQueryRegistration.frontend malformedTask
  let some malformedResult :=
      malformed.completion.queryResults.get? "malformed"
    | fail "malformed typed Query omitted its result"
  let some malformedFailure := malformedResult.failure
    | fail "malformed typed Query omitted its failure"
  expect (malformedFailure.«message».contains "query-envelope" &&
      malformedFailure.«message».contains "Query envelope is absent")
    "typed Query input failure lost codec-stage provenance"

  let outputQueries := (Std.HashMap.emptyWithCapacity 1).insert
    "failing-output" { query_type := failingOutputQuery.name }
  let outputTask := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] 3 outputQueries
  let output ← getOk "failing typed Query output task failed" <|
    Engine.run "payments" failingOutputQueryRegistration.frontend outputTask
  let some outputResult :=
      output.completion.queryResults.get? "failing-output"
    | fail "failing typed Query output omitted its result"
  let some outputFailure := outputResult.failure
    | fail "failing typed Query output omitted its failure"
  expect (outputFailure.«message».contains "failing-query-result" &&
      outputFailure.«message».contains "intentional Query result failure")
    "typed Query output failure lost codec-stage provenance"

private def typedOptionsWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Activity.startTyped typedActivityDefinition "configured-input" {
    closeTimeouts := .both (duration 10 1) (duration 11 2)
    summary := "charge customer"
    activityId := "configured-id"
    taskQueue := some "activity-queue"
    header := some typedActivityHeader
    scheduleToStartTimeout := some (duration 12 3)
    heartbeatTimeout := some (duration 13 4)
    retryPolicy := some typedActivityRetryPolicy
    requestEagerExecution := false
    useWorkflowBuildId := true
    priority := some typedActivityPriority
    cancellationPolicy := .ABANDON
  }
  let _ ← Timer.start timerAttributes
  let _ ← Activity.startTyped typedActivityDefinition "default-input" {
    closeTimeouts := .startToClose (duration 20 5)
  }
  let _ ← Activity.startTyped typedActivityDefinition "wait-input" {
    closeTimeouts := .scheduleToClose (duration 21 6)
    activityId := "wait-id"
    cancellationPolicy := .WAIT_CANCELLATION_COMPLETED
  }
  Workflow.quiesce

private def typedOptionsRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedOptionsWorkflow
}

private def explicitRawQueueWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Activity.start .TRY_CANCEL {
    activity_id := "raw-id"
    activity_type := some { name := "RawActivity" }
    task_queue := some { name := "raw-activity-queue" }
  }
  Workflow.quiesce

private def explicitRawQueueRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := explicitRawQueueWorkflow
}

private def durationValue
    (value : Option _root_.google.protobuf.Duration) :
    Option (Int64 × Int32) :=
  value.map fun timeout => (timeout.seconds, timeout.nanos)

private def decodedActivityInput
    (attributes : Command.ScheduleActivityAttributes)
    (detail : String) : IO String := do
  let some input := attributes.input
    | fail s!"{detail}: input was omitted"
  match stringCodec.decode input with
  | .ok value => pure value
  | .error error => fail s!"{detail}: input was invalid: {repr error}"

private def scheduledActivityAt
    (intents : Array Command.Intent) (index : Nat)
    (detail : String) : IO Command.ScheduleActivityAttributes := do
  let some intent := intents[index]?
    | fail s!"{detail}: command was omitted"
  match intent with
  | .withUserMetadata _ (.scheduleActivity attributes) => pure attributes
  | .scheduleActivity attributes => pure attributes
  | _ => fail s!"{detail}: command family changed"

private def testTypedActivityOptions : IO Unit := do
  let parentQueueTask := {
    firstTask with
    workflow_execution_task_queue := some {
      name := "workflow-queue"
      kind := Temporal.Proto.taskQueueKindNormal
    }
  }
  let result ← getOk "typed Activity option projection failed" <|
    Engine.run "payments" typedOptionsRegistration.frontend parentQueueTask
  expect (result.completion.intents.map commandKind == #[
      .activity, .timer, .activity, .activity
    ]) "typed Activity scheduling did not preserve interleaved operation order"

  let configured ← scheduledActivityAt result.completion.intents 0
    "configured typed Activity"
  match result.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.scheduleActivity _)) =>
      expect (metadata.summary.map (fun payload => payload.data) ==
          some (Payloads.stringPayload "charge customer").data)
        "typed Activity changed its UI summary"
  | _ => fail "typed Activity omitted its UI metadata"
  expect (configured.activity_id == "configured-id" &&
      configured.activity_type.map (fun value => value.name) ==
        some "TypedActivity" &&
      configured.task_queue.map (fun value => value.name) ==
        some "activity-queue" &&
      configured.task_queue.map (fun value => value.kind) ==
        some Temporal.Proto.taskQueueKindNormal)
    "typed Activity changed its configured identities"
  expect ((← decodedActivityInput configured "configured typed Activity") ==
      "configured-input")
    "typed Activity input codec changed its command payload"
  expect (durationValue configured.schedule_to_close_timeout ==
      some (10, 1) &&
      durationValue configured.start_to_close_timeout == some (11, 2) &&
      durationValue configured.schedule_to_start_timeout == some (12, 3) &&
      durationValue configured.heartbeat_timeout == some (13, 4))
    "typed Activity changed its four timeout fields"
  expect (!configured.request_eager_execution &&
      configured.use_workflow_build_id)
    "typed Activity changed its eager/build-ID options"
  let some header := configured.header
    | fail "typed Activity omitted its Header"
  let some trace := header.fields.get? "trace"
    | fail "typed Activity Header omitted its field"
  expect (header.fields.size == 1 &&
      trace.data == (Payloads.stringPayload "trace-value").data)
    "typed Activity changed its Header"
  let some retryPolicy := configured.retry_policy
    | fail "typed Activity omitted its RetryPolicy"
  expect (durationValue retryPolicy.initial_interval == some (1, 2) &&
      retryPolicy.backoff_coefficient == 2.5 &&
      durationValue retryPolicy.maximum_interval == some (3, 4) &&
      retryPolicy.maximum_attempts == 5 &&
      retryPolicy.non_retryable_error_types == #["Fatal"])
    "typed Activity changed its RetryPolicy"
  let some priority := configured.priority
    | fail "typed Activity omitted its Priority"
  expect (priority.priority_key == 7 &&
      priority.fairness_key == "tenant" &&
      priority.fairness_weight == 1.5)
    "typed Activity changed its Priority"

  let defaults ← scheduledActivityAt result.completion.intents 2
    "default typed Activity"
  expect (defaults.activity_id == "3")
    "blank Activity ID did not use the decimal shared operation sequence"
  expect ((← decodedActivityInput defaults "default typed Activity") ==
      "default-input")
    "default typed Activity changed its encoded input"
  expect (defaults.task_queue.map (fun value => value.name) ==
      some "workflow-queue" &&
      defaults.task_queue.map (fun value => value.kind) ==
        some Temporal.Proto.taskQueueKindNormal && defaults.header.isNone &&
      defaults.schedule_to_close_timeout.isNone &&
      durationValue defaults.start_to_close_timeout == some (20, 5) &&
      defaults.schedule_to_start_timeout.isNone &&
      defaults.heartbeat_timeout.isNone && defaults.retry_policy.isNone &&
      defaults.request_eager_execution &&
      !defaults.use_workflow_build_id && defaults.priority.isNone)
    "typed Activity defaults changed"

  let waiting ← scheduledActivityAt result.completion.intents 3
    "wait-cancellation typed Activity"
  expect (durationValue waiting.schedule_to_close_timeout == some (21, 6) &&
      waiting.start_to_close_timeout.isNone)
    "schedule-to-close-only Activity emitted the wrong close timeout"
  expect (result.finalStore.activities.size == 3)
    "typed Activity scheduling retained the wrong number of machines"
  let some configuredMachine := result.finalStore.activities[0]?
    | fail "configured Activity machine was omitted"
  let some defaultMachine := result.finalStore.activities[1]?
    | fail "default Activity machine was omitted"
  let some waitingMachine := result.finalStore.activities[2]?
    | fail "wait-cancellation Activity machine was omitted"
  expect (configuredMachine.machine.policy == .ABANDON &&
      defaultMachine.machine.policy == .TRY_CANCEL &&
      waitingMachine.machine.policy == .WAIT_CANCELLATION_COMPLETED)
    "typed Activity cancellation policies changed"

  let raw ← getOk "explicit raw Activity queue projection failed" <|
    Engine.run "payments" explicitRawQueueRegistration.frontend parentQueueTask
  let rawAttributes ← scheduledActivityAt raw.completion.intents 0
    "explicit raw Activity"
  let some rawQueue := rawAttributes.task_queue
    | fail "explicit raw Activity queue was omitted"
  expect (rawQueue.name == "raw-activity-queue" &&
      rawQueue.kind.toInt32 == 0)
    "parent queue inheritance changed an explicit raw Activity queue"

private def typedActivityResultTask (terminal : Event) : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    workflowTaskCompleted 4 2 3,
    typedActivityScheduled 5 4,
    typedActivityStarted 6 5,
    terminal,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100 8
  ] 9
  { current with previous_started_event_id := 3 }

private def typedResultWorkflow (_ : Unit) : Workflow String := do
  match ← Activity.executeTyped typedActivityDefinition
      "request" typedActivityOptions with
  | .completed value => pure s!"completed:{value}"
  | .failed failure => pure s!"failed:{failure.«message»}"
  | .timedOut failure => pure s!"timed-out:{failure.«message»}"
  | .canceled failure => pure s!"canceled:{failure.«message»}"

private def typedResultRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedResultWorkflow
}

private def typedEncodedResultWorkflow (_ : Unit) : Workflow String := do
  match ← Activity.executeTyped typedEncodedActivityDefinition
      "request" typedActivityOptions with
  | .completed value => pure s!"completed:{value}"
  | .failed failure => pure s!"failed:{failure.«message»}"
  | .timedOut failure => pure s!"timed-out:{failure.«message»}"
  | .canceled failure => pure s!"canceled:{failure.«message»}"

private def typedEncodedResultRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedEncodedResultWorkflow
}

private def terminalString
    (intents : Array Command.Intent) (detail : String) : IO String := do
  let some intent := intents[0]?
    | fail s!"{detail}: terminal command was omitted"
  match intent with
  | .completeWorkflow attributes =>
      let some result := attributes.result
        | fail s!"{detail}: Workflow result was omitted"
      match stringCodec.decode result with
      | .ok value => pure value
      | .error error =>
          fail s!"{detail}: Workflow result was invalid: {repr error}"
  | _ => fail s!"{detail}: Workflow did not complete successfully"

private def contextHistorySizeReason : SuggestContinueAsNewReason :=
  .SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE

private def contextUpdateCountReason : SuggestContinueAsNewReason :=
  .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES

private def unknownContextReason (raw : Int32) : SuggestContinueAsNewReason :=
  _root_.temporal.api.enums.v1.SuggestContinueAsNewReason.fromInt32 raw

private def contextInitialStarted : Event :=
  contextualWorkflowTaskStarted 3 2 1_700_000_000
    (-17) true #[contextHistorySizeReason, unknownContextReason 9001] true 7

private def contextCurrentStarted : Event :=
  contextualWorkflowTaskStarted 8 7 1_700_000_100
    8192 false #[contextUpdateCountReason, unknownContextReason 9002] false 8

private def contextTask
    (events : Array Event) (previousStartedEventId startedEventId : Int64) :
    Engine.WorkflowTask :=
  let current := task events startedEventId
  { current with
    previous_started_event_id := previousStartedEventId
    workflow_execution_task_queue := some {
      name := "context-queue"
      kind := Temporal.Proto.taskQueueKindNormal
    }
  }

private def contextInitialHistory : Array Event := #[
  { workflowStarted with
    event_time := some { seconds := 1_700_200_300, nanos := 400 }
    attributes := some (.workflow_execution_started_event_attributes {
      workflow_type := some { name := "PublicWorkflow" }
      original_execution_run_id := "run-original"
      first_execution_run_id := "run-first"
      continued_execution_run_id := "run-previous"
      initiator := .CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE
      identity := "starter-client"
      attempt := 4
      workflow_execution_expiration_time := some {
        seconds := 1_700_207_500, nanos := 500
      }
      workflow_execution_timeout := some { seconds := 7200 }
      workflow_run_timeout := some { seconds := 900 }
      workflow_task_timeout := some { seconds := 15 }
      cron_schedule := "15 * * * *"
      first_workflow_task_backoff := some { seconds := 45 }
      parent_workflow_namespace := "parent-space"
      parent_workflow_execution := some {
        workflow_id := "parent-id", run_id := "parent-run"
      }
      root_workflow_execution := some {
        workflow_id := "root-id", run_id := "root-run"
      }
      retry_policy := some { maximum_attempts := 6 }
      priority := some {
        priority_key := 2, fairness_key := "tenant-a", fairness_weight := 3.5
      }
    })
  },
  workflowTaskScheduled 2,
  contextInitialStarted
]

private def contextDeltaHistory : Array Event := #[
  workflowTaskCompleted 4 2 3,
  timerStarted 5 4,
  timerFired 6 5,
  workflowTaskScheduled 7,
  contextCurrentStarted
]

private def contextInitialTask : Engine.WorkflowTask :=
  contextTask contextInitialHistory 0 3

private def contextDeltaTask : Engine.WorkflowTask :=
  contextTask contextDeltaHistory 3 8

private def contextFullTask : Engine.WorkflowTask :=
  contextTask (contextInitialHistory ++ contextDeltaHistory) 3 8

private def renderContextReasons
    (reasons : Array SuggestContinueAsNewReason) : String :=
  String.intercalate "," <| reasons.toList.map fun reason =>
    toString reason.toInt32

/-- Render only replay-stable fields; `isReplaying` is tested separately. -/
private def renderStableContext
    (context : Temporal.Workflow.Context) : String :=
  String.intercalate "|" [
    context.temporalNamespace,
    context.workflowId,
    context.runId,
    context.workflowType,
    context.taskQueue,
    context.originalExecutionRunId,
    context.firstExecutionRunId,
    context.continuedExecutionRunId,
    toString context.initiator.toInt32,
    context.identity,
    toString context.attempt,
    toString (Option.map
      (fun timestamp : Activation.WorkflowTimestamp => timestamp.seconds)
      context.workflowStartTime),
    toString (Option.map
      (fun timestamp : Activation.WorkflowTimestamp => timestamp.seconds)
      context.workflowExecutionExpirationTime),
    toString (context.workflowExecutionTimeout.map fun duration => duration.seconds),
    toString (context.workflowRunTimeout.map fun duration => duration.seconds),
    toString (context.workflowTaskTimeout.map fun duration => duration.seconds),
    context.cronSchedule,
    toString (context.firstWorkflowTaskBackoff.map fun duration => duration.seconds),
    context.parentWorkflowNamespace,
    toString (context.parentWorkflowExecution.map fun execution => execution.workflow_id),
    toString (context.rootWorkflowExecution.map fun execution => execution.run_id),
    toString (context.retryPolicy.map fun policy => policy.maximum_attempts),
    toString (context.priority.map fun priority : Activation.Priority =>
      priority.priority_key),
    toString (context.priority.map fun priority : Activation.Priority =>
      priority.fairness_key),
    toString context.historyLength,
    toString context.historySizeBytes,
    toString context.continueAsNewSuggested,
    renderContextReasons context.suggestContinueAsNewReasons,
    toString context.targetWorkerDeploymentVersionChanged
  ]

private def expectedInitialContext
    (isReplaying : Bool) : Temporal.Workflow.Context := {
  temporalNamespace := "payments"
  workflowId := "workflow-1"
  runId := "run-1"
  workflowType := "PublicWorkflow"
  taskQueue := "context-queue"
  originalExecutionRunId := "run-original"
  firstExecutionRunId := "run-first"
  continuedExecutionRunId := "run-previous"
  initiator := .CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE
  identity := "starter-client"
  attempt := 4
  workflowStartTime := Activation.WorkflowTimestamp.ofParts? 1_700_200_300 400
  workflowExecutionExpirationTime :=
    Activation.WorkflowTimestamp.ofParts? 1_700_207_500 500
  workflowExecutionTimeout := some { seconds := 7200 }
  workflowRunTimeout := some { seconds := 900 }
  workflowTaskTimeout := some { seconds := 15 }
  cronSchedule := "15 * * * *"
  firstWorkflowTaskBackoff := some { seconds := 45 }
  parentWorkflowNamespace := "parent-space"
  parentWorkflowExecution := some {
    workflow_id := "parent-id", run_id := "parent-run"
  }
  rootWorkflowExecution := some {
    workflow_id := "root-id", run_id := "root-run"
  }
  retryPolicy := some { maximum_attempts := 6 }
  priority := some {
    priority_key := 2, fairness_key := "tenant-a", fairness_weight := 3.5
  }
  isReplaying
  historyLength := 3
  historySizeBytes := 0
  continueAsNewSuggested := true
  suggestContinueAsNewReasons :=
    #[contextHistorySizeReason, unknownContextReason 9001]
  targetWorkerDeploymentVersionChanged := true
}

private def expectedCurrentContext : Temporal.Workflow.Context := {
  temporalNamespace := "payments"
  workflowId := "workflow-1"
  runId := "run-1"
  workflowType := "PublicWorkflow"
  taskQueue := "context-queue"
  originalExecutionRunId := "run-original"
  firstExecutionRunId := "run-first"
  continuedExecutionRunId := "run-previous"
  initiator := .CONTINUE_AS_NEW_INITIATOR_CRON_SCHEDULE
  identity := "starter-client"
  attempt := 4
  workflowStartTime := Activation.WorkflowTimestamp.ofParts? 1_700_200_300 400
  workflowExecutionExpirationTime :=
    Activation.WorkflowTimestamp.ofParts? 1_700_207_500 500
  workflowExecutionTimeout := some { seconds := 7200 }
  workflowRunTimeout := some { seconds := 900 }
  workflowTaskTimeout := some { seconds := 15 }
  cronSchedule := "15 * * * *"
  firstWorkflowTaskBackoff := some { seconds := 45 }
  parentWorkflowNamespace := "parent-space"
  parentWorkflowExecution := some {
    workflow_id := "parent-id", run_id := "parent-run"
  }
  rootWorkflowExecution := some {
    workflow_id := "root-id", run_id := "root-run"
  }
  retryPolicy := some { maximum_attempts := 6 }
  priority := some {
    priority_key := 2, fairness_key := "tenant-a", fairness_weight := 3.5
  }
  isReplaying := false
  historyLength := 8
  historySizeBytes := 8192
  continueAsNewSuggested := false
  -- Preserve advisory reasons independently from the suggestion flag and keep
  -- the generated open-enum representation of an unknown future reason.
  suggestContinueAsNewReasons :=
    #[contextUpdateCountReason, unknownContextReason 9002]
  targetWorkerDeploymentVersionChanged := false
}

private def contextProjectionWorkflow (_ : Unit) : Workflow String := do
  let initial ← Workflow.context
  let attributes :=
    if renderStableContext initial ==
        renderStableContext (expectedInitialContext initial.isReplaying) then
      timerAttributes
    else
      { timerAttributes with timer_id := "context-projection-mismatch" }
  let _ ← Timer.sleep attributes
  let current ← Workflow.context
  pure s!"{renderStableContext initial}\n{renderStableContext current}"

private def contextProjectionRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := contextProjectionWorkflow
}

private def expectedStableContextProjection : String :=
  renderStableContext (expectedInitialContext false) ++ "\n" ++
    renderStableContext expectedCurrentContext

private structure ContextReplayObservation where
  initial : Option Bool := none
  resumed : Option Bool := none
deriving BEq, Repr

private def contextReplayObservationWorkflow
    (_ : Unit) : StatefulWorkflowStart ContextReplayObservation Unit := {
  state := {}
  workflow := do
    let initial ← Workflow.isReplaying
    WorkflowState.modify fun state => {
      state with initial := some initial
    }
    let _ ← Timer.sleep timerAttributes
    let resumed ← Workflow.isReplaying
    WorkflowState.modify fun state => {
      state with resumed := some resumed
    }
}

private def contextReplayObservationRegistration :
    StatefulRegistered Unit ContextReplayObservation Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := contextReplayObservationWorkflow
}

private def contextDoesNotAllocateWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Workflow.context
  let _ ← Workflow.isReplaying
  let _ ← Timer.start timerAttributes
  Workflow.quiesce

private def contextDoesNotAllocateRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := contextDoesNotAllocateWorkflow
}

private def testWorkflowContextProjectionAndRefresh : IO Unit := do
  let started ← getOk "Workflow.context retained start failed" <|
    Registered.startSession contextProjectionRegistration "payments"
      contextInitialTask
  expect (started.completion.intents.size == 1)
    "Workflow.context retained start emitted an extra command"
  match started.completion.intents[0]? with
  | some (Command.Intent.startTimer attributes) =>
      expect (attributes.timer_id == "timer-1")
        "Workflow.context projected the initial activation incorrectly"
  | _ => fail "Workflow.context retained start omitted its Timer"

  let advanced ← getOk "Workflow.context retained advance failed" <|
    Registered.advanceSession "payments" started.session contextDeltaTask
  expect (advanced.completion.intents.size == 1)
    "Workflow.context retained advance emitted an extra command"
  expect ((← terminalString advanced.completion.intents
      "Workflow.context retained projection") == expectedStableContextProjection)
    "Workflow.context did not refresh exact metadata after blocking"

  let replayed ← getOk "Workflow.context full replay failed" <|
    Engine.run "payments" contextProjectionRegistration.frontend contextFullTask
  expect (replayed.matchedCommands.map (fun command => command.eventId) == #[5])
    "Workflow.context used current advisory data for a historical decision"
  expect ((← terminalString replayed.completion.intents
      "Workflow.context replay projection") == expectedStableContextProjection)
    "Workflow.context stable projection changed between retained execution and replay"

private def buildIdentityWorkflow (_ : Unit) : Workflow String := do
  let initial ← Workflow.context
  let _ ← Timer.sleep timerAttributes
  let current ← Workflow.context
  pure s!"{initial.currentBuildId}:{current.currentBuildId}"

private def buildIdentityRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := buildIdentityWorkflow
}

private def buildIdentityCompleted : Event := {
  workflowTaskCompleted 4 2 3 with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    worker_version := some { build_id := "recorded-build" }
    binary_checksum := "legacy-build"
  })
}

private def legacyBuildIdentityCompleted : Event := {
  workflowTaskCompleted 4 2 3 with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    binary_checksum := "legacy-build"
  })
}

private def testWorkflowCurrentBuildId : IO Unit := do
  let live ← getOk "live Workflow build identity failed" <|
    Engine.run "payments" buildIdentityRegistration.frontend firstTask
      "recorded-build"
  expect (live.completion.intents.map commandKind == #[.timer])
    "live Workflow build identity changed the initial command"
  let replayTask := task #[] 8
  let replayTask := { replayTask with
    history := some { events := #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      buildIdentityCompleted,
      timerStarted 5 4,
      timerFired 6 5,
      workflowTaskScheduled 7,
      workflowTaskStarted 8 7 1_700_000_001 7
    ] }
    previous_started_event_id := 3
  }
  let replayed ← getOk "replayed Workflow build identity failed" <|
    Engine.run "payments" buildIdentityRegistration.frontend replayTask
      "current-build"
  expect ((← terminalString replayed.completion.intents
      "Workflow build identity") == "recorded-build:current-build")
    "Workflow build identity did not distinguish replayed and live tasks"
  let legacyTask := { replayTask with history := some { events := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    legacyBuildIdentityCompleted,
    timerStarted 5 4,
    timerFired 6 5,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_001 7
  ] } }
  let legacy ← getOk "legacy Workflow build identity failed" <|
    Engine.run "payments" buildIdentityRegistration.frontend legacyTask
      "current-build"
  expect ((← terminalString legacy.completion.intents
      "legacy Workflow build identity") == "legacy-build:current-build")
    "Workflow build identity did not retain legacy completion provenance"

private def testWorkflowContextReplayDiagnostic : IO Unit := do
  let live ← getOk "live Workflow.context diagnostic failed" <|
    StatefulRegistered.startSession contextReplayObservationRegistration
      "payments" contextInitialTask
  let some liveObservation := live.finalState.shared
    | fail "live Workflow.context diagnostic lost typed state"
  expect (liveObservation == {
      initial := some false
      resumed := none
    }) "live Workflow.context reported replay mode"

  let replayed ← getOk "replayed Workflow.context diagnostic failed" <|
    Engine.run "payments" contextReplayObservationRegistration.frontend
      contextFullTask
  let some replayObservation := replayed.finalState.shared
    | fail "replayed Workflow.context diagnostic lost typed state"
  expect (replayObservation == {
      initial := some true
      resumed := some false
    }) "Workflow.context did not expose replay/current mode diagnostically"
  expect (replayed.completion.intents.map commandKind == #[.terminal])
    "diagnostic replay mode observation changed durable command selection"

private def testWorkflowContextDoesNotAllocate : IO Unit := do
  let result ← getOk "non-allocating Workflow.context failed" <|
    Engine.run "payments" contextDoesNotAllocateRegistration.frontend
      contextInitialTask
  expect (result.completion.intents.map commandKind == #[.timer])
    "Workflow.context emitted a command or changed command ordering"
  match result.completion.intents[0]? with
  | some (Command.Intent.startTimer attributes) =>
      expect (attributes.timer_id == "timer-1")
        "Workflow.context changed the following Timer"
  | _ => fail "effect-free Workflow.context omitted the following Timer"
  let some scheduler := result.finalState.scheduler
    | fail "effect-free Workflow.context lost scheduler state"
  expect (scheduler.nextOperationValue == 2 &&
      scheduler.nextSideEffectValue == 1 && scheduler.nextFiberValue == 1 &&
      result.finalStore.nextOperationSeq == 2)
    "Workflow.context consumed an operation, SideEffect, or Fiber sequence"

private def expectTypedActivityResult
    (label expected : String) (terminal : Event) : IO Unit := do
  let result ← getOk s!"{label} typed Activity replay failed" <|
    Engine.run "payments" typedResultRegistration.frontend
      (typedActivityResultTask terminal)
  expect (result.matchedCommands.size == 1)
    s!"{label}: replay did not match the generated Activity schedule"
  expect (result.completion.intents.size == 1)
    s!"{label}: typed Activity result emitted extra commands"
  let actual ← terminalString result.completion.intents label
  expect (actual == expected)
    s!"{label}: expected '{expected}', got '{actual}'"

private def absentActivityResultWorkflow (_ : Unit) : Workflow String := do
  match ← Activity.executeTyped typedUnitActivityDefinition
      "request" typedActivityOptions with
  | .completed () => pure "completed:empty"
  | .failed failure => pure s!"failed:{failure.«message»}"
  | .timedOut failure => pure s!"timed-out:{failure.«message»}"
  | .canceled failure => pure s!"canceled:{failure.«message»}"

private def absentActivityResultRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := absentActivityResultWorkflow
}

private def typedCancellationWorkflow (_ : Unit) : Workflow String := do
  let handle ← Activity.startTyped typedActivityDefinition
    "request" typedActivityOptions
  Activity.cancelTyped handle (some (stringCodec.encode "cancel-detail"))
  match ← Activity.awaitTyped handle with
  | .canceled failure =>
      match failure.failure_info, failure.cause with
      | some (.activity_failure_info _), some cause =>
        match cause.failure_info with
        | some (.canceled_failure_info info) =>
          if info.details.isSome then pure "canceled:details"
          else Workflow.failMessage "typed Activity cancellation lost details"
        | _ => Workflow.failMessage "typed Activity cancellation lost canceled_failure_info"
      | _, _ => Workflow.failMessage "typed Activity cancellation lost ActivityFailureInfo"
  | _ => Workflow.failMessage "typed Activity cancellation changed family"

private def typedCancellationRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedCancellationWorkflow
}

private def typedOrFailWorkflow (_ : Unit) : Workflow String :=
  Activity.executeTypedOrFail typedActivityDefinition
    "request" typedActivityOptions

private def typedOrFailRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedOrFailWorkflow
}

private def testTypedActivityResults : IO Unit := do
  expectTypedActivityResult "completed" "completed:response" <|
    typedActivityCompleted 7 5 6
      (some (stringCodec.encode "response"))
  expectTypedActivityResult "failed" "failed:Activity task failed" <|
    typedActivityFailed 7 5 6 "activity failed"
  expectTypedActivityResult "timed out" "timed-out:Activity task timed out" <|
    typedActivityTimedOut 7 5 6 "activity timed out"

  let absent ← getOk "absent typed Activity result failed" <|
    Engine.run "payments" absentActivityResultRegistration.frontend
      (typedActivityResultTask (typedActivityCompleted 7 5 6 none))
  expect (absent.matchedCommands.size == 1 &&
      (← terminalString absent.completion.intents "absent Activity result") ==
        "completed:empty")
    "absent Activity result did not decode as empty Payloads"

  let canceled ← getOk "typed Activity local cancellation failed" <|
    Engine.run "payments" typedCancellationRegistration.frontend firstTask
  expect (canceled.completion.intents.size == 1 &&
      (← terminalString canceled.completion.intents
        "typed Activity cancellation") == "canceled:details")
    "typed Activity cancellation did not preserve its result family"

  let failedOrFail ← getOk "typed Activity OrFail replay failed" <|
    Engine.run "payments" typedOrFailRegistration.frontend
      (typedActivityResultTask
        (typedActivityFailed 7 5 6 "propagated Activity failure"))
  let some orFailIntent := failedOrFail.completion.intents[0]?
    | fail "typed Activity OrFail omitted Workflow failure"
  match orFailIntent with
  | .failWorkflow attributes =>
      let some failureValue := attributes.failure
        | fail "typed Activity OrFail omitted failure details"
      expect (failureValue.«message» == "Activity task failed" &&
          failureValue.cause.map (fun cause => cause.«message») ==
            some "propagated Activity failure")
        "typed Activity OrFail changed failure details"
  | _ => fail "typed Activity OrFail did not propagate its failure"

private def testTypedActivityPayloadCodecs : IO Unit := do
  let started ← getOk "payload-codec Activity start failed" <|
    Engine.run "payments" typedEncodedResultRegistration.frontend firstTask
  let scheduled ← scheduledActivityAt started.completion.intents 0
    "payload-codec typed Activity"
  let some encodedInput := scheduled.input
    | fail "payload-codec typed Activity omitted input"
  expect (encodedInput.payloads.all fun payload =>
      payload.data.extract 0 1 == "A".toUTF8)
    "typed server Activity input bypassed its payload-codec chain"
  let encodedOutput ← match
      typedEncodedActivityDefinition.outputConverter.encode "response" with
    | .ok payloads => pure payloads
    | .error error => fail s!"typed Activity result encoding failed: {repr error}"
  let replayed ← getOk "payload-codec Activity result replay failed" <|
    Engine.run "payments" typedEncodedResultRegistration.frontend
      (typedActivityResultTask <| typedActivityCompleted 7 5 6
        (some encodedOutput))
  expect ((← terminalString replayed.completion.intents
      "payload-codec typed Activity") == "completed:response")
    "typed server Activity result bypassed reverse payload-codec decoding"

private def testMalformedTypedActivityResult : IO Unit := do
  match Engine.run "payments" typedResultRegistration.frontend
      (typedActivityResultTask (typedActivityCompleted 7 5 6 none)) with
  | .error (.frontendFailure 9
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "TypedActivity" &&
          detail.contains "result data is invalid")
        "malformed typed Activity diagnostic lost its context"
  | .error error =>
      fail s!"malformed typed Activity error changed: {repr error}"
  | .ok _ =>
      fail "malformed typed Activity result became an application result"

private def invalidTypedTimeoutRegistration
    (closeTimeouts : Activity.CloseTimeouts) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Activity.startTyped typedActivityDefinition "request" {
      closeTimeouts
    }
    Workflow.quiesce
}

private def testInvalidTypedActivityCloseTimeouts : IO Unit := do
  let invalid : Array Activity.CloseTimeouts := #[
    .scheduleToClose (duration 0),
    .startToClose (duration (-1)),
    .both (duration 10) (duration 0 1_000_000_000),
    .scheduleToClose (duration 315_576_000_001)
  ]
  for closeTimeouts in invalid do
    match Engine.run "payments"
        (invalidTypedTimeoutRegistration closeTimeouts).frontend firstTask with
    | .error (.frontendFailure 3
        (.scheduler (.driverAbort (.handlerFailure detail)))) =>
        expect (detail.contains "TypedActivity" &&
            detail.contains "positive canonical protobuf durations")
          "invalid typed Activity timeout diagnostic lost its context"
    | .error error =>
        fail s!"invalid typed Activity timeout error changed: {repr error}"
    | .ok _ =>
        fail "invalid typed Activity close timeout emitted a command"

private def invalidTypedActivityOptionsRegistration
    (definition : Temporal.Activity.Definition String String)
    (options : Activity.Options) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Activity.startTyped definition "request" options
    Workflow.quiesce
}

private def testInvalidTypedActivityOptions : IO Unit := do
  let base : Activity.Options := {
    closeTimeouts := .startToClose (duration 10)
  }
  let cases : Array (String × Activity.Options) := #[
    (" ID", { base with activityId := "bad\nactivity" }),
    ("task queue", { base with taskQueue := some " " }),
    ("schedule-to-start", {
      base with scheduleToStartTimeout := some (duration 0) }),
    ("heartbeat", {
      base with heartbeatTimeout := some (duration 1 1_000_000_000) }),
    ("RetryPolicy durations", { base with retryPolicy := some {
      initial_interval := some (duration 0)
    } }),
    ("backoff coefficient", { base with retryPolicy := some {
      backoff_coefficient := 0.5
    } }),
    ("maximum attempts", { base with retryPolicy := some {
      maximum_attempts := -1
    } }),
    ("maximum interval", { base with retryPolicy := some {
      initial_interval := some (duration 2)
      maximum_interval := some (duration 1)
    } }),
    ("unknown timeout failure type", { base with retryPolicy := some {
      non_retryable_error_types := #["TemporalTimeout:bogus"]
    } }),
    ("Priority key", { base with priority := some {
      priority_key := -1
    } }),
    ("fairness key", { base with priority := some {
      fairness_key := String.ofList (List.replicate 65 'x')
    } }),
    ("fairness weight", { base with priority := some {
      fairness_weight := -1.0
    } })
  ]
  for (expected, options) in cases do
    match Engine.run "payments"
        (invalidTypedActivityOptionsRegistration typedActivityDefinition options).frontend
        firstTask with
    | .error (.frontendFailure 3
        (.scheduler (.driverAbort (.handlerFailure detail)))) =>
        expect (detail.contains "TypedActivity" && detail.contains expected)
          s!"invalid typed Activity {expected} diagnostic lost its provenance"
    | .error error =>
        fail s!"invalid typed Activity {expected} error changed: {repr error}"
    | .ok _ =>
        fail s!"invalid typed Activity {expected} allocated an operation"

  let invalidDefinition := { typedActivityDefinition with name := " " }
  match Engine.run "payments"
      (invalidTypedActivityOptionsRegistration invalidDefinition base).frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure detail)))) =>
      expect (detail.contains "Activity type" && detail.contains "identity")
        "invalid typed Activity type diagnostic lost its provenance"
  | .error error =>
      fail s!"invalid typed Activity type error changed: {repr error}"
  | .ok _ => fail "invalid typed Activity type allocated an operation"

private def requireActivityCanceled :
    Activation.ActivityResolution → Workflow Unit
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "Activity cancellation did not resolve"

private def requireChildStartCanceled :
    Except Child.StartError Child.Resolution → Workflow Unit
  | .error (.cancelled _) => pure ()
  | _ => Workflow.failMessage "Child start cancellation did not resolve"

private def requireChildStarted :
    Except Child.StartError Child.Started → Workflow Child.Started
  | .ok started => pure started
  | .error _ => Workflow.failMessage "Child did not start successfully"

private def requireChildCanceled
    (resolution : Child.Resolution) : Workflow Unit :=
  match resolution.result with
  | some result =>
      match result.status with
      | some (.cancelled cancelled) =>
          if cancelled.failure.isSome then pure ()
          else Workflow.failMessage
            "Child result cancellation omitted its canonical Failure"
      | _ => Workflow.failMessage "Child result cancellation did not resolve"
  | none => Workflow.failMessage "Child result cancellation did not resolve"

private def requireChildCanceledOutcome :
    Except Child.StartError Child.Resolution → Workflow Unit
  | .ok resolution => requireChildCanceled resolution
  | .error _ =>
      Workflow.failMessage "Child cancellation did not win before start"

private def requireChildCompleted
    (resolution : Child.Resolution) : Workflow Unit :=
  match resolution.result with
  | some result =>
      match result.status with
      | some (.completed _) => pure ()
      | _ => Workflow.failMessage "Child terminal completion did not resolve"
  | none => Workflow.failMessage "Child terminal completion did not resolve"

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

  let activity ← Activity.start .TRY_CANCEL activityAttributes
  Activity.cancel activity
  requireActivityCanceled (← Activity.await activity)

  let child ← Child.start childAttributes
  Child.cancel child
  requireChildStartCanceled (← Child.awaitOutcome child)

  let signal ← External.signal signalAttributes
  External.cancelSignal signal
  requireExternalCanceled (← External.awaitSignal signal)
  pure "all canceled"

private def localCancellationRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := localCancellationWorkflow
}

private def rootCancellationScopeWorkflow (_ : Unit) : Workflow Unit := do
  let inherited ← Activity.startTyped typedActivityDefinition "inherited" {
    typedActivityOptions with cancellationScope := .inherit
  }
  let detached ← Activity.startTyped typedActivityDefinition "detached" {
    typedActivityOptions with cancellationScope := .detached
  }
  match ← Activity.awaitTyped inherited with
  | .canceled _ => pure ()
  | _ => Workflow.failMessage "inherited Activity survived root cancellation"
  let cancellation ← Workflow.waitCancellation
  unless cancellation.reason == "pre-start cancellation" do
    Workflow.failMessage "late cancellation waiter lost the root reason"
  let _ := detached
  Workflow.quiesce

private def rootCancellationScopeRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := rootCancellationScopeWorkflow
}

private def rootCancellationScopeTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    cancellationRequestedAt 3 "pre-start cancellation",
    workflowTaskStarted 4 2 1_700_000_000 7
  ] 4

private def testRootCancellationScopes : IO Unit := do
  let result ← getOk "root cancellation scope Workflow failed" <|
    Engine.run "payments" rootCancellationScopeRegistration.frontend
      rootCancellationScopeTask
  expect (result.completion.intents.map commandKind == #[.activity])
    "root cancellation emitted inherited Activity work"
  let detached ← scheduledActivityAt result.completion.intents 0
    "detached Activity after root cancellation"
  expect (detached.activity_id == "2" &&
      (← decodedActivityInput detached
        "detached Activity after root cancellation") == "detached")
    "detached Activity lost its deterministic identity or input"
  expect (result.finalStore.activities.size == 2 &&
      result.completion.forceCreateNewWorkflowTask)
    "root cancellation did not retain both scoped machines at quiescence"
  match result.finalStore.activities[0]?, result.finalStore.activities[1]? with
  | some inherited, some detached =>
      expect (inherited.cancellationScope == .inherit &&
          detached.cancellationScope == .detached &&
          inherited.machine.state.kind == .terminal &&
          detached.machine.state.kind == .scheduled)
        "root cancellation scope was not retained by Activity machines"
  | _, _ => fail "root cancellation scope machines were omitted"

private def retainedRootCancellationWorkflow (_ : Unit) : Workflow Unit := do
  let inherited ← Activity.startTyped typedActivityDefinition "inherited" {
    typedActivityOptions with cancellationScope := .inherit
  }
  let _detached ← Activity.startTyped typedActivityDefinition "detached" {
    typedActivityOptions with cancellationScope := .detached
  }
  Workflow.quiesce
  match ← Activity.awaitTyped inherited with
  | .canceled _ => Workflow.quiesce
  | _ => Workflow.failMessage "durable inherited Activity survived cancellation"

private def retainedRootCancellationRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := retainedRootCancellationWorkflow
}

private def retainedRootCancellationInitialHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_000_000 7
]

private def retainedRootCancellationDeltaHistory : Array Event := #[
  workflowTaskCompleted 4 2 3,
  typedActivityScheduled 5 4 "1",
  typedActivityScheduled 6 4 "2",
  cancellationRequestedAt 7 "durable cancellation",
  workflowTaskScheduled 8,
  workflowTaskStarted 9 8 1_700_000_100 8
]

private def retainedRootCancellationInitialTask : Engine.WorkflowTask :=
  task retainedRootCancellationInitialHistory 3

private def retainedRootCancellationDeltaTask : Engine.WorkflowTask :=
  let current := task retainedRootCancellationDeltaHistory 9
  { current with previous_started_event_id := 3 }

private def retainedRootCancellationFullTask : Engine.WorkflowTask :=
  let current := task
    (retainedRootCancellationInitialHistory ++
      retainedRootCancellationDeltaHistory) 9
  { current with previous_started_event_id := 3 }

private def testRetainedRootCancellationMatchesReplay : IO Unit := do
  let started ← getOk "root cancellation session start failed" <|
    Registered.startSession retainedRootCancellationRegistration "payments"
      retainedRootCancellationInitialTask
  expect (started.completion.intents.map commandKind == #[.activity, .activity])
    "root cancellation session did not schedule both scoped Activities"
  let advanced ← getOk "root cancellation session advance failed" <|
    Registered.advanceSession "payments" started.session
      retainedRootCancellationDeltaTask
  let replayed ← getOk "root cancellation full replay failed" <|
    Engine.run "payments" retainedRootCancellationRegistration.frontend
      retainedRootCancellationFullTask
  expect (advanced.completion.intents.map commandKind == #[.other] &&
      replayed.completion.intents.map commandKind == #[.other])
    "durable root cancellation emitted an unexpected command family"
  match (advanced.completion.intents[0]? : Option Command.Intent) with
  | some (.requestCancelActivity attributes) =>
      expect (attributes.scheduled_event_id == 5)
        "root cancellation targeted the detached Activity"
  | _ => fail "root cancellation omitted its Activity cancellation request"
  expect (advanced.matchedCommands.map (·.eventId) == #[5, 6] &&
      replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "retained and full replay matched different scoped Activity schedules"
  let incrementalBytes ← encodeWireCommand
    "incremental root cancellation command did not encode"
    advanced.completion.commands[0]!
  let replayBytes ← encodeWireCommand
    "full-replay root cancellation command did not encode"
    replayed.completion.commands[0]!
  expect (incrementalBytes == replayBytes)
    "retained root cancellation was not byte-identical to full replay"
  match advanced.finalStore.activities[0]?, advanced.finalStore.activities[1]? with
  | some inherited, some detached =>
      expect (inherited.cancellationScope == .inherit &&
          detached.cancellationScope == .detached &&
          inherited.machine.state.kind == .cancelRequested &&
          detached.machine.state.kind == .scheduled)
        "retained root cancellation changed scoped Activity lifecycle state"
  | _, _ => fail "retained root cancellation lost an Activity machine"
  let some scheduler := advanced.finalState.scheduler
    | fail "retained root cancellation lost its scheduler"
  expect (scheduler.workflowCancellation?.map (·.reason) ==
      some "durable cancellation")
    "retained root cancellation lost its durable reason"

private def localBackoffRequest : Workflow.LocalActivity.Request := {
  activity_id := "backoff-local"
  activity_type := "example.Backoff"
}

private def localBackoffWorkflow
    (cancellationScope : CancellationScope) : Workflow String := do
  let resolution ← LocalActivity.execute localBackoffRequest .TRY_CANCEL
    cancellationScope
  match resolution.status with
  | some (.cancelled cancellation) =>
      match cancellation.failure with
      | some failure =>
          match failure.failure_info with
          | some (.canceled_failure_info _) => pure failure.«message»
          | _ => Workflow.failMessage "backoff cancellation lost canceled info"
      | none => Workflow.failMessage "backoff cancellation lost its Failure"
  | _ => Workflow.failMessage "backoff cancellation returned another status"

private def internalTimestamp (seconds : Int64) : Activation.WorkflowTimestamp :=
  (Activation.WorkflowTimestamp.ofParts? seconds 0).getD
    (panic! "invalid internal test timestamp")

private def testLocalActivityBackoffCancellationScope : IO Unit := do
  for cancellationScope in [CancellationScope.inherit, .detached] do
    let root := (localBackoffWorkflow cancellationScope).run fun value =>
      .done (.value (stringCodec.encode value))
    let first ← match
        (Scheduler.Scheduler.create root).run (Internal.driver {}) with
      | .ok result => pure result
      | .error error => fail s!"Local Activity did not reach first wait: {repr error}"
    match (first.actions[0]? : Option Action.Action) with
    | some (.createLocalActivity operationSeq request actualScope) =>
        expect (operationSeq.value == 1 &&
            request.cancellation_type == .TRY_CANCEL &&
            actualScope == cancellationScope)
          "Local Activity start lost its default policy or cancellation scope"
    | _ => fail "Local Activity start emitted the wrong machine action"
    let afterBackoff ← match first.scheduler.ingestAt
        (internalTimestamp 10) #[{
          sourceEventId := none
          variant := .resolveLocalActivity {
            seq := .ofNat 1
            resolution := {
              status := some (.backoff {
                attempt := 2
                backoff_duration := some { seconds := 5 }
              })
            }
          }
        }] with
      | .ok scheduler => pure scheduler
      | .error error => fail s!"Local Activity backoff was rejected: {repr error}"
    let waitingTimer ← match afterBackoff.run (Internal.driver {}) with
      | .ok result => pure result
      | .error error => fail s!"Local Activity backoff Timer failed: {repr error}"
    match (waitingTimer.actions[0]? : Option Action.Action) with
    | some (.createTimer operationSeq _ actualScope) =>
        expect (operationSeq.value == 2 && actualScope == cancellationScope)
          "Local Activity backoff Timer lost its cancellation scope"
    | _ => fail "Local Activity backoff did not create its private Timer"
    let timerResolution :=
      if cancellationScope == .inherit then
        Activation.TimerResolution.canceled
      else
        Activation.TimerResolution.fired
    let resumed ← match waitingTimer.scheduler.ingestAt
        (internalTimestamp 11) #[{
          sourceEventId := none
          variant := .resolveTimer {
            seq := .ofNat 2
            resolution := timerResolution
          }
        }] with
      | .ok scheduler => pure scheduler
      | .error error => fail s!"Local Activity backoff Timer result failed: {repr error}"
    let final ← match resumed.run (Internal.driver {}) with
      | .ok result => pure result
      | .error error => fail s!"Local Activity backoff resume failed: {repr error}"
    if cancellationScope == .inherit then
      match final.outcome with
      | .completed (.completed (.value payloads)) =>
          match stringCodec.decode payloads with
          | .ok value =>
              expect (value == "Activity cancelled")
                "backoff cancellation returned the wrong canonical Failure"
          | .error error => fail s!"backoff cancellation result was invalid: {repr error}"
      | _ => fail "canceled Local Activity backoff did not complete"
    else
      match (final.actions[0]? : Option Action.Action) with
      | some (.createLocalActivity operationSeq request actualScope) =>
          expect (operationSeq.value == 3 && request.attempt == 2 &&
              request.original_schedule_time.isNone &&
              actualScope == .detached)
            "detached Local Activity backoff did not preserve its retry chain"
      | _ => fail "fired detached backoff did not create its next attempt"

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

private def nexusSynchronousWorkflow (_ : Unit) : Workflow String := do
  let handle ← Nexus.start nexusAttributes .detached
  let startOutcome ← Nexus.awaitStarted handle
  let started ← match startOutcome with
    | .ok started => pure started
    | .error failure => Workflow.fail failure
  let start := started.resolution
  unless start.seq == 1 do
    Workflow.failMessage "Nexus start resolved the wrong operation sequence"
  match start.status with
  | some (.started_sync true) => pure ()
  | _ => Workflow.failMessage "Nexus operation did not start synchronously"
  let resolution ← Nexus.awaitResult started
  unless resolution.seq == start.seq do
    Workflow.failMessage "Nexus result resolved a different operation sequence"
  let some result := resolution.result
    | Workflow.failMessage "Nexus result message was missing"
  match result.status with
  | some (.completed payload) =>
      unless payload.data == (Payloads.stringPayload "nexus-result").data do
        Workflow.failMessage "Nexus completion payload changed"
      pure "nexus completed"
  | _ => Workflow.failMessage "Nexus operation did not complete"

private def nexusSynchronousRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := nexusSynchronousWorkflow
}

private def typedNexusDefinition :
    _root_.Temporal.Nexus.Definition String String := {
  service := "payments"
  operation := "charge"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def typedNexusWorkflow (_ : Unit) : Workflow String := do
  let handle ← Nexus.startTyped typedNexusDefinition "request" {
    endpoint := "billing-endpoint"
    scheduleToCloseTimeout := duration 30
    cancellationScope := .detached
  }
  match ← Nexus.awaitTyped handle with
  | .completed output => pure output
  | .failed failure | .canceled failure | .timedOut failure =>
      Workflow.fail failure

private def typedNexusRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedNexusWorkflow
}

private def metadataNexusWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Nexus.startTyped typedNexusDefinition "request" {
    endpoint := "billing-endpoint"
    summary := "charge through billing"
    scheduleToCloseTimeout := duration 30
  }
  Workflow.quiesce

private def metadataNexusRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := metadataNexusWorkflow
}

private def invalidTypedNexusRegistration
    (options : Nexus.Options) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Nexus.startTyped typedNexusDefinition "request" options
    Workflow.quiesce
}

private def testInvalidTypedNexusOptions : IO Unit := do
  let base : Nexus.Options := {
    endpoint := "billing-endpoint"
    scheduleToCloseTimeout := duration 30
  }
  let invalidHeader := (Std.HashMap.emptyWithCapacity 1).insert
    "bad\nheader" "value"
  let invalid : Array Nexus.Options := #[
    { base with header := invalidHeader },
    { base with cancellationType := .«Unknown.Value» 99 }
  ]
  for options in invalid do
    match Engine.run "payments"
        (invalidTypedNexusRegistration options).frontend firstTask with
    | .error (.frontendFailure 3
        (.scheduler (.driverAbort (.handlerFailure detail)))) =>
        expect (detail.contains "Nexus" &&
            (detail.contains "header" || detail.contains "cancellation"))
          "invalid typed Nexus diagnostic lost its provenance"
    | .error error =>
        fail s!"invalid typed Nexus option error changed: {repr error}"
    | .ok _ => fail "invalid typed Nexus options allocated an operation"

private def nexusInitialHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_000_000 7
]

private def nexusResolutionDelta : Array Event := #[
  workflowTaskCompleted 4 2 3,
  nexusScheduled 5 4,
  nexusCompleted 6 5,
  workflowTaskScheduled 7,
  workflowTaskStarted 8 7 1_700_000_100 8
]

private def nexusInitialTask : Engine.WorkflowTask :=
  task nexusInitialHistory 3

private def nexusResolutionDeltaTask : Engine.WorkflowTask :=
  let current := task nexusResolutionDelta 8
  { current with previous_started_event_id := 3 }

private def nexusResolutionFullTask : Engine.WorkflowTask :=
  let current := task (nexusInitialHistory ++ nexusResolutionDelta) 8
  { current with previous_started_event_id := 3 }

private def locallyCanceledNexusWorkflow (_ : Unit) : Workflow String := do
  let handle ← Nexus.start nexusAttributes
    (cancellationType := .TRY_CANCEL)
  Nexus.cancel handle
  match ← Nexus.awaitStarted handle with
  | .error failure =>
      match failure.failure_info with
      | some (.nexus_operation_execution_failure_info _) =>
          pure "nexus canceled"
      | _ => Workflow.failMessage "Nexus cancellation lost failure provenance"
  | .ok _ => Workflow.failMessage "Nexus cancellation unexpectedly started"

private def locallyCanceledNexusRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := locallyCanceledNexusWorkflow
}

private def testRawNexusAPI : IO Unit := do
  let started ← getOk "Nexus API session start failed" <|
    Registered.startSession nexusSynchronousRegistration "payments"
      nexusInitialTask
  expect (started.completion.intents.map commandKind == #[.nexus])
    "Nexus.start did not emit one canonical schedule command"
  match started.finalStore.nexusOperations[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached &&
          entry.machine.cancellationType == .WAIT_CANCELLATION_COMPLETED)
        "Nexus.start lost its scope or generated default cancellation policy"
  | none => fail "Nexus.start did not retain its operation machine"

  let sticky ← getOk "Nexus API sticky resolution failed" <|
    Registered.advanceSession "payments" started.session nexusResolutionDeltaTask
  let replayed ← getOk "Nexus API full replay failed" <|
    Engine.run "payments" nexusSynchronousRegistration.frontend
      nexusResolutionFullTask
  expect (sticky.completion.intents.map commandKind == #[.terminal] &&
      replayed.completion.intents.map commandKind == #[.terminal])
    "Nexus start/result waits did not complete through both replay modes"
  expect ((← terminalString sticky.completion.intents
      "sticky Nexus result") == "nexus completed" &&
    (← terminalString replayed.completion.intents
      "full Nexus result") == "nexus completed")
    "Nexus canonical start/result messages changed across replay modes"

  let canceled ← getOk "local Nexus API cancellation failed" <|
    Engine.run "payments" locallyCanceledNexusRegistration.frontend firstTask
  expect (canceled.completion.intents.map commandKind == #[.terminal])
    "Nexus.cancel leaked a schedule command before server custody"
  expect ((← terminalString canceled.completion.intents
      "locally canceled Nexus result") == "nexus canceled")
    "Nexus.cancel did not resume its canonical failed-start waiter"

private def testTypedNexusAPI : IO Unit := do
  let started ← getOk "typed Nexus session start failed" <|
    Registered.startSession typedNexusRegistration "payments" nexusInitialTask
  expect (started.completion.intents.map commandKind == #[.nexus])
    "typed Nexus start did not emit one schedule command"
  match started.finalStore.nexusOperations[0]? with
  | some entry =>
      let attributes := entry.machine.scheduleAttributes
      expect (attributes.endpoint == "billing-endpoint" &&
          attributes.service == "payments" && attributes.operation == "charge" &&
          attributes.schedule_to_close_timeout.map (·.seconds) == some 30 &&
          entry.cancellationScope == .detached)
        "typed Nexus start changed its identity, timeout, or scope"
      let some input := attributes.input
        | fail "typed Nexus start omitted converted input"
      match Payloads.stringAt #[input] 0 "typed Nexus input" with
      | .ok "request" => pure ()
      | _ => fail "typed Nexus start changed converted input"
  | none => fail "typed Nexus start did not retain its operation machine"

  let metadataResult ← getOk "typed Nexus metadata option failed" <|
    Engine.run "payments" metadataNexusRegistration.frontend firstTask
  match metadataResult.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.scheduleNexusOperation _)) =>
      expect (metadata.summary.map (fun payload => payload.data) ==
          some (Payloads.stringPayload "charge through billing").data)
        "typed Nexus start changed its UI summary"
  | _ => fail "typed Nexus start omitted its UI metadata"
  let replayed ← getOk "typed Nexus replay failed" <|
    Engine.run "payments" typedNexusRegistration.frontend nexusResolutionFullTask
  expect ((← terminalString replayed.completion.intents
      "typed Nexus result") == "nexus-result")
    "typed Nexus result did not decode through its shared definition"

private def typedChildDefinition :
    _root_.Temporal.Workflow.Definition String String := {
  name := "ChildWorkflow"
  inputCodec := stringCodec
  resultCodec := stringCodec
}

private def typedUnitChildDefinition :
    _root_.Temporal.Workflow.Definition Unit Unit := {
  name := "ChildWorkflow"
  inputCodec := unitCodec
  resultCodec := unitCodec
}

private def rejectingChildResultCodec : Payloads.Codec String := {
  encode := stringCodec.encode
  decode := fun _ => throw (.invalidResult "typed Child result")
}

private def rejectingChildDefinition :
    _root_.Temporal.Workflow.Definition String String := {
  name := "ChildWorkflow"
  inputCodec := stringCodec
  resultCodec := rejectingChildResultCodec
}

private def typedChildMemo : Child.Memo := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "note" (Payloads.stringPayload "memo-value")
}

private def typedChildSearchAttributes : Child.SearchAttributes := {
  indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
    "Tenant" (Payloads.stringPayload "tenant-value")
}

private def typedChildVersioningOverride : Child.VersioningOverride := {
  override := some (.auto_upgrade true)
}

private def defaultTypedChildOptions : Child.Options := {
  workflowId := "child-1"
}

private def typedOutboundSignal : SignalDefinition String := {
  name := "typed-wake"
  inputCodec := stringCodec
}

private def typedExternalSignalWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← External.signalTyped typedOutboundSignal "external-input" {
    execution := {
      workflow_id := "external-typed"
      run_id := "external-run"
    }
    temporalNamespace := "payments"
    header := some typedActivityHeader
    cancellationScope := .detached
  }
  Workflow.quiesce

private def typedExternalSignalRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedExternalSignalWorkflow
}

private def typedExternalCancellationWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← External.requestCancellationFor {
    execution := {
      workflow_id := "external-cancel-typed"
      run_id := "external-cancel-run"
    }
    temporalNamespace := "payments"
    childWorkflowOnly := true
    reason := "typed cancellation"
  }
  Workflow.quiesce

private def typedExternalCancellationRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedExternalCancellationWorkflow
}

private def typedChildSignalWorkflow (_ : Unit) : Workflow Unit := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  let _ ← match ← Child.signalHandleTyped handle typedOutboundSignal
      "child-input" (some typedActivityHeader) .detached with
    | .ok signal => pure signal
    | .error _ => Workflow.failMessage "typed Child did not start"
  Workflow.quiesce

private def typedChildSignalRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedChildSignalWorkflow
}

private def typedChildStartedTask : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1",
    childStarted 6 5,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100 8
  ] 8
  { current with previous_started_event_id := 3 }

private def expectTypedOutboundSignal
    (intent : Command.Intent) (workflowId runId input detail : String)
    (childOnly : Bool) : IO Unit := do
  let attributes ← match intent with
    | .signalExternalWorkflow attributes => pure attributes
    | _ => fail s!"{detail}: command family changed"
  let some execution := attributes.execution
    | fail s!"{detail}: execution was omitted"
  let some payloads := attributes.input
    | fail s!"{detail}: input was omitted"
  let decoded ← match stringCodec.decode payloads with
    | .ok value => pure value
    | .error error => fail s!"{detail}: input was invalid: {repr error}"
  let some header := attributes.header
    | fail s!"{detail}: Header was omitted"
  expect (attributes.signal_name == "typed-wake" &&
      execution.workflow_id == workflowId && execution.run_id == runId &&
      decoded == input && attributes.child_workflow_only == childOnly &&
      header.fields.contains "trace")
    s!"{detail}: typed identities, input, Header, or routing changed"

private def testTypedOutboundSignals : IO Unit := do
  let external ← getOk "typed external Signal failed" <|
    Engine.run "payments" typedExternalSignalRegistration.frontend firstTask
  expect (external.completion.intents.size == 1)
    "typed external Signal changed its command count"
  let some externalIntent := external.completion.intents[0]?
    | fail "typed external Signal was omitted"
  expectTypedOutboundSignal externalIntent "external-typed" "external-run"
    "external-input" "typed external Signal" false
  match external.finalStore.externalSignals[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached)
        "typed external Signal lost its cancellation scope"
  | none => fail "typed external Signal omitted its operation machine"

  let cancellation ← getOk "typed external cancellation failed" <|
    Engine.run "payments" typedExternalCancellationRegistration.frontend
      firstTask
  let some cancellationIntent := cancellation.completion.intents[0]?
    | fail "typed external cancellation omitted its command"
  match cancellationIntent with
  | .requestCancelExternalWorkflow attributes =>
      expect (attributes.«namespace» == "payments" &&
          attributes.workflow_id == "external-cancel-typed" &&
          attributes.run_id == "external-cancel-run" &&
          attributes.child_workflow_only &&
          attributes.reason == "typed cancellation")
        "typed external cancellation changed its routing or reason"
  | _ => fail "typed external cancellation changed command family"
  expect (cancellation.finalStore.externalCancels.size == 1)
    "typed external cancellation omitted its operation machine"

  let child ← getOk "typed Child Signal failed" <|
    Engine.run "payments" typedChildSignalRegistration.frontend
      typedChildStartedTask
  expect (child.matchedCommands.map (·.eventId) == #[5] &&
      child.completion.intents.size == 1)
    "typed Child Signal did not replay its start before signaling"
  let some childIntent := child.completion.intents[0]?
    | fail "typed Child Signal was omitted"
  expectTypedOutboundSignal childIntent "child-1" "child-run" "child-input"
    "typed Child Signal" true
  match child.finalStore.externalSignals[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached)
        "typed Child Signal lost its cancellation scope"
  | none => fail "typed Child Signal omitted its operation machine"

  let failedStartTask := {
    task #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      childInitiated 5 4 "temporal-lean-child-1",
      childStartFailed 6 5 4 "temporal-lean-child-1",
      workflowTaskScheduled 7,
      workflowTaskStarted 8 7 1_700_000_100 8
    ] 8 with previous_started_event_id := 3
  }
  let failedStart ← getOk "typed Child Signal start failure failed" <|
    Engine.run "payments" typedChildSignalRegistration.frontend
      failedStartTask
  expect (failedStart.matchedCommands.map (·.eventId) == #[5] &&
      failedStart.completion.intents.map commandKind == #[.terminal] &&
      failedStart.finalStore.externalSignals.isEmpty)
    "typed Child Signal allocated external work after start failure"

  let invalidRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := fun _ => do
      let _ ← External.signalTyped typedOutboundSignal "invalid" {
        execution := { workflow_id := " " }
      }
      Workflow.quiesce
  }
  match Engine.run "payments" invalidRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure _)))) => pure ()
  | .error error => fail s!"invalid typed Signal error changed: {repr error}"
  | .ok _ => fail "invalid typed Signal allocated an external operation"

  let invalidCancellation : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := fun _ => do
      let _ ← External.requestCancellationFor {
        execution := { workflow_id := " " }
      }
      Workflow.quiesce
  }
  match Engine.run "payments" invalidCancellation.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure _)))) => pure ()
  | .error error =>
      fail s!"invalid typed cancellation error changed: {repr error}"
  | .ok _ => fail "invalid typed cancellation allocated an external operation"

private def typedChildOptionsWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Child.startTyped typedChildDefinition "configured-input" {
    workflowId := "configured-child"
    staticSummary := "configured child"
    staticDetails := "child details"
    taskQueue := some "child-queue"
    workflowExecutionTimeout := some (duration 13 1)
    workflowRunTimeout := some (duration 12 2)
    workflowTaskTimeout := some (duration 11 3)
    parentClosePolicy := .PARENT_CLOSE_POLICY_REQUEST_CANCEL
    workflowIdReusePolicy := .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
    retryPolicy := some typedActivityRetryPolicy
    cronSchedule := "0 12 * * *"
    header := some typedActivityHeader
    memo := some typedChildMemo
    searchAttributes := some typedChildSearchAttributes
    priority := some typedActivityPriority
    versioningOverride := some typedChildVersioningOverride
    cancellationType := .ABANDON
    cancellationScope := .detached
  }
  let _ ← Timer.start timerAttributes
  let _ ← Child.startTyped typedUnitChildDefinition () {
    workflowId := "default-child"
  }
  Workflow.quiesce

private def typedChildOptionsRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := typedChildOptionsWorkflow
}

private def startedChildAt
    (intents : Array Command.Intent) (index : Nat)
    (detail : String) : IO Command.StartChildWorkflowAttributes := do
  let some intent := intents[index]?
    | fail s!"{detail}: command was omitted"
  match intent with
  | .withUserMetadata _ (.startChildWorkflow attributes) => pure attributes
  | .startChildWorkflow attributes => pure attributes
  | _ => fail s!"{detail}: command family changed"

private def decodedChildInput
    (attributes : Command.StartChildWorkflowAttributes)
    (detail : String) : IO String := do
  let some input := attributes.input
    | fail s!"{detail}: input was omitted"
  match stringCodec.decode input with
  | .ok value => pure value
  | .error error => fail s!"{detail}: input was invalid: {repr error}"

private def testTypedChildOptions : IO Unit := do
  let parentQueueTask := {
    firstTask with
    workflow_execution_task_queue := some {
      name := "workflow-queue"
      kind := Temporal.Proto.taskQueueKindNormal
    }
  }
  let result ← getOk "typed Child option projection failed" <|
    Engine.run "payments" typedChildOptionsRegistration.frontend
      parentQueueTask
  expect (result.completion.intents.map commandKind == #[
      .child, .timer, .child
    ]) "typed Child scheduling did not preserve interleaved operation order"

  let configured ← startedChildAt result.completion.intents 0
    "configured typed Child"
  match result.completion.intents[0]? with
  | some (Command.Intent.withUserMetadata metadata
      (.startChildWorkflow _)) =>
      expect (metadata.summary.map (fun payload => payload.data) ==
          some (Payloads.stringPayload "configured child").data &&
          metadata.details.map (fun payload => payload.data) ==
            some (Payloads.stringPayload "child details").data)
        "typed Child changed its static summary or details"
  | _ => fail "typed Child omitted its static UI metadata"
  expect (configured.workflow_id == "configured-child" &&
      configured.workflow_type.map (fun value => value.name) ==
        some "ChildWorkflow" &&
      configured.task_queue.map (fun value => value.name) ==
        some "child-queue" &&
      configured.task_queue.map (fun value => value.kind) ==
        some Temporal.Proto.taskQueueKindNormal &&
      configured.control == "temporal-lean-child-1")
    "typed Child changed its canonical identities or routing"

  let preservingRegistration : Registered Unit Unit := {
    inputCodec := unitCodec
    resultCodec := unitCodec
    workflow := fun _ => do
      let _ ← Child.startPreservingControl {
        workflow_id := "cross-sdk-child"
        workflow_type := some { name := "CrossSdkChild" }
      }
      Workflow.quiesce
  }
  let preserving ← getOk "control-preserving Child start failed" <|
    Engine.run "payments" preservingRegistration.frontend firstTask
  let exact ← startedChildAt preserving.completion.intents 0
    "control-preserving Child"
  expect (exact.workflow_id == "cross-sdk-child" && exact.control.isEmpty)
    "control-preserving Child synthesized a deprecated command identity"
  expect ((← decodedChildInput configured "configured typed Child") ==
      "configured-input")
    "typed Child input codec changed its command payload"
  expect (durationValue configured.workflow_execution_timeout ==
      some (13, 1) &&
      durationValue configured.workflow_run_timeout == some (12, 2) &&
      durationValue configured.workflow_task_timeout == some (11, 3))
    "typed Child changed one of its timeout fields"
  expect (configured.parent_close_policy ==
      .PARENT_CLOSE_POLICY_REQUEST_CANCEL &&
      configured.workflow_id_reuse_policy ==
        .WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE &&
      configured.cron_schedule == "0 12 * * *")
    "typed Child changed its lifecycle policy fields"

  let some header := configured.header
    | fail "typed Child omitted its Header"
  let some trace := header.fields.get? "trace"
    | fail "typed Child Header omitted its field"
  expect (header.fields.size == 1 &&
      trace.data == (Payloads.stringPayload "trace-value").data)
    "typed Child changed its Header"
  let some retryPolicy := configured.retry_policy
    | fail "typed Child omitted its RetryPolicy"
  expect (durationValue retryPolicy.initial_interval == some (1, 2) &&
      retryPolicy.backoff_coefficient == 2.5 &&
      durationValue retryPolicy.maximum_interval == some (3, 4) &&
      retryPolicy.maximum_attempts == 5 &&
      retryPolicy.non_retryable_error_types == #["Fatal"])
    "typed Child changed its RetryPolicy"
  let some memo := configured.memo
    | fail "typed Child omitted its Memo"
  let some note := memo.fields.get? "note"
    | fail "typed Child Memo omitted its field"
  expect (memo.fields.size == 1 &&
      note.data == (Payloads.stringPayload "memo-value").data)
    "typed Child changed its Memo"
  let some search := configured.search_attributes
    | fail "typed Child omitted its SearchAttributes"
  let some tenant := search.indexed_fields.get? "Tenant"
    | fail "typed Child SearchAttributes omitted its field"
  expect (search.indexed_fields.size == 1 &&
      tenant.data == (Payloads.stringPayload "tenant-value").data)
    "typed Child changed its SearchAttributes"
  let some priority := configured.priority
    | fail "typed Child omitted its Priority"
  expect (priority.priority_key == 7 && priority.fairness_key == "tenant" &&
      priority.fairness_weight == 1.5)
    "typed Child changed its Priority"
  let some versioning := configured.versioning_override
    | fail "typed Child omitted its VersioningOverride"
  match versioning.override with
  | some (.auto_upgrade enabled) =>
      expect enabled "typed Child disabled its auto-upgrade override"
  | _ => fail "typed Child changed its VersioningOverride family"

  let defaults ← startedChildAt result.completion.intents 2
    "default typed Child"
  expect (defaults.workflow_id == "default-child" &&
      defaults.workflow_type.map (fun value => value.name) ==
        some "ChildWorkflow" &&
      defaults.task_queue.map (fun value => value.name) ==
        some "workflow-queue" &&
      defaults.task_queue.map (fun value => value.kind) ==
        some Temporal.Proto.taskQueueKindNormal &&
      defaults.input.isNone &&
      defaults.control == "temporal-lean-child-3")
    "typed Child defaults lost queue inheritance or zero-input normalization"
  expect (defaults.workflow_execution_timeout.isNone &&
      defaults.workflow_run_timeout.isNone &&
      defaults.workflow_task_timeout.isNone &&
      defaults.parent_close_policy == .PARENT_CLOSE_POLICY_UNSPECIFIED &&
      defaults.workflow_id_reuse_policy ==
        .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE &&
      defaults.retry_policy.isNone && defaults.cron_schedule.isEmpty &&
      defaults.header.isNone && defaults.memo.isNone &&
      defaults.search_attributes.isNone && defaults.priority.isNone &&
      defaults.versioning_override.isNone)
    "typed Child canonical defaults changed"
  match result.finalStore.children[0]?, result.finalStore.children[1]? with
  | some configuredEntry, some defaultEntry =>
      expect (configuredEntry.machine.cancellationType == .ABANDON &&
          configuredEntry.cancellationScope == .detached &&
          defaultEntry.machine.cancellationType ==
            .WAIT_CANCELLATION_COMPLETED &&
          defaultEntry.cancellationScope == .inherit)
        "typed Child lost its cancellation type or cancellation scope"
  | _, _ => fail "typed Child scheduling omitted its retained machines"

private def typedChildResultTask (terminal : Event) : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1",
    childStarted 6 5,
    terminal,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100 8
  ] 9
  { current with previous_started_event_id := 3 }

private def typedChildStartFailureTask : Engine.WorkflowTask :=
  let current := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7,
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1",
    childStartFailed 6 5 4 "temporal-lean-child-1",
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100 8
  ] 8
  { current with previous_started_event_id := 3 }

private def typedChildResultText
    (result : Child.Result String) : Workflow String :=
  match result with
  | .completed value => pure s!"completed:{value}"
  | .failed failure =>
      pure s!"failed:{failure.«message»}:{failure.cause.map (fun cause =>
        cause.«message») |>.getD ""}"
  | .cancelled failure =>
      pure s!"cancelled:{failure.«message»}"

private def stagedTypedChildWorkflow (_ : Unit) : Workflow String := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  match ← Child.awaitStartOrResultTyped handle with
  | .error _ => Workflow.failMessage "typed Child did not start"
  | .ok (.resolved _) =>
      Workflow.failMessage "typed Child resolved before its recorded start"
  | .ok (.started started) =>
      typedChildResultText (← Child.awaitResultTyped started)

private def stagedTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := stagedTypedChildWorkflow
}

private def awaitedTypedChildWorkflow (_ : Unit) : Workflow String := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  match ← Child.awaitTyped handle with
  | .error (.failed failure) =>
      pure s!"start-failed:{failure.cause.toInt32}:{failure.workflow_id}:{failure.workflow_type}"
  | .error (.cancelled failure) =>
      pure s!"start-cancelled:{failure.«message»}"
  | .ok result => typedChildResultText result

private def awaitedTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := awaitedTypedChildWorkflow
}

private def executedTypedChildWorkflow (_ : Unit) : Workflow String := do
  match ← Child.executeTyped typedChildDefinition "request"
      defaultTypedChildOptions with
  | .error _ => Workflow.failMessage "typed Child failed to start"
  | .ok result => typedChildResultText result

private def executedTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := executedTypedChildWorkflow
}

private def executedUnitTypedChildWorkflow (_ : Unit) : Workflow String := do
  match ← Child.executeTyped typedUnitChildDefinition ()
      defaultTypedChildOptions with
  | .error _ => Workflow.failMessage "unit typed Child failed to start"
  | .ok (.completed ()) => pure "completed:empty"
  | .ok _ => Workflow.failMessage "unit typed Child did not complete"

private def executedUnitTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := executedUnitTypedChildWorkflow
}

private def locallyCanceledTypedChildWorkflow (_ : Unit) : Workflow String := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  Child.cancelTyped handle "local typed cancellation"
  match ← Child.awaitStartOrResultTyped handle with
  | .error (.cancelled failure) =>
      match failure.cause with
      | some cause =>
          match cause.failure_info with
          | some (.canceled_failure_info info) =>
              if info.details.isNone then
                pure s!"start-cancelled:{failure.«message»}:empty"
              else
                Workflow.failMessage
                  "typed Child start cancellation invented details"
          | _ => Workflow.failMessage "typed Child start cancellation omitted CanceledFailureInfo"
      | none => Workflow.failMessage "typed Child start cancellation omitted its cause"
  | _ => Workflow.failMessage "typed Child start cancellation changed family"

private def locallyCanceledTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := locallyCanceledTypedChildWorkflow
}

private def expectTypedChildResult
    (label expected : String) (registration : Registered Unit String)
    (terminal : Event) : IO Unit := do
  let result ← getOk s!"{label} typed Child replay failed" <|
    Engine.run "payments" registration.frontend
      (typedChildResultTask terminal)
  expect (result.matchedCommands.size == 1)
    s!"{label}: replay did not match the generated Child start"
  expect (result.completion.intents.size == 1)
    s!"{label}: typed Child result emitted extra commands"
  expect ((← terminalString result.completion.intents label) == expected)
    s!"{label}: typed Child decoded the wrong result"

private def earlyTypedChildOutcome
    (label : String)
    (outcome : Except Child.StartError (Child.TypedStartOrResult String)) :
    Workflow String :=
  match outcome with
  | .ok (.resolved (.cancelled failure)) =>
      pure s!"{label}:{failure.«message»}"
  | _ => Workflow.failMessage s!"{label} Child did not resolve before start"

private def earlyTypedChildStartOutcome
    (outcome : Except Child.StartError (Child.TypedStarted String)) :
    Workflow String :=
  match outcome with
  | .error (.cancelled failure) =>
      pure s!"await-start:{failure.«message»}"
  | _ => Workflow.failMessage
      "awaitStartedTyped did not preserve early Child cancellation"

private def earlyTypedChildWorkflow (_ : Unit) : Workflow String := do
  let tryCancel ← Child.startTyped typedChildDefinition "try" {
    workflowId := "typed-child-try"
    cancellationType := .TRY_CANCEL
  }
  let abandon ← Child.startTyped typedChildDefinition "abandon" {
    workflowId := "typed-child-abandon"
    cancellationType := .ABANDON
  }
  let awaitStart ← Child.startTyped typedChildDefinition "await-start" {
    workflowId := "typed-child-await-start"
    cancellationType := .TRY_CANCEL
  }
  Workflow.quiesce
  Child.cancelTyped tryCancel "try now"
  Child.cancelTyped abandon "abandon now"
  Child.cancelTyped awaitStart "await start now"
  let tryResult ← earlyTypedChildOutcome "try"
    (← Child.awaitStartOrResultTyped tryCancel)
  let abandonResult ← earlyTypedChildOutcome "abandon"
    (← Child.awaitStartOrResultTyped abandon)
  let awaitStartResult ← earlyTypedChildStartOutcome
    (← Child.awaitStartedTyped awaitStart)
  pure s!"{tryResult}|{abandonResult}|{awaitStartResult}"

private def earlyTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := earlyTypedChildWorkflow
}

private def earlyTypedChildDeltaTask : Engine.WorkflowTask :=
  let current := task #[
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1" "typed-child-try",
    childInitiated 6 4 "temporal-lean-child-2" "typed-child-abandon",
    childInitiated 7 4 "temporal-lean-child-3" "typed-child-await-start",
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_000_100 8
  ] 9
  { current with previous_started_event_id := 3 }

private def testTypedChildResults : IO Unit := do
  expectTypedChildResult "staged completion" "completed:response"
    stagedTypedChildRegistration <|
      childCompleted 7 5 6 (result := some (stringCodec.encode "response"))
  expectTypedChildResult "execution failure"
    "failed:Child Workflow execution failed:child application failure"
    executedTypedChildRegistration <|
      childFailed 7 5 6 "child application failure"
  expectTypedChildResult "awaited cancellation"
    "cancelled:Child Workflow execution cancelled"
    awaitedTypedChildRegistration <|
      childCanceled 7 5 6 (details := some
        (stringCodec.encode "server cancellation"))

  let absent ← getOk "zero-payload typed Child result failed" <|
    Engine.run "payments" executedUnitTypedChildRegistration.frontend
      (typedChildResultTask (childCompleted 7 5 6))
  expect (absent.matchedCommands.size == 1 &&
      (← terminalString absent.completion.intents
        "zero-payload typed Child") == "completed:empty")
    "zero-payload typed Child result did not decode as empty Payloads"

  let startFailed ← getOk "typed Child start failure replay failed" <|
    Engine.run "payments" awaitedTypedChildRegistration.frontend
      typedChildStartFailureTask
  expect ((← terminalString startFailed.completion.intents
      "typed Child start failure") ==
        "start-failed:1:child-1:ChildWorkflow")
    "typed Child start failure lost its exact canonical fields"

  let startCanceled ← getOk "typed Child start cancellation failed" <|
    Engine.run "payments" locallyCanceledTypedChildRegistration.frontend
      firstTask
  expect (startCanceled.completion.intents.map commandKind == #[.terminal] &&
      (← terminalString startCanceled.completion.intents
        "typed Child start cancellation") ==
          "start-cancelled:Child Workflow Execution cancelled before scheduled: local typed cancellation:empty")
    "typed Child start cancellation changed Core's canonical failure"

  let earlyStart ← getOk "early typed Child session start failed" <|
    Registered.startSession earlyTypedChildRegistration "payments" firstTask
  expect (earlyStart.completion.intents.map commandKind == #[
      .child, .child, .child
    ]) "early typed Child workflow did not schedule every start"
  let early ← getOk "early typed Child cancellation failed" <|
    Registered.advanceSession "payments" earlyStart.session
      earlyTypedChildDeltaTask
  expect (early.completion.intents.map commandKind == #[
      .cancellation, .cancellation, .terminal
    ]) "TRY_CANCEL/ABANDON early Child results emitted the wrong commands"
  let earlyText ← terminalString (early.completion.intents.extract 2 3)
    "early typed Child result"
  expect (earlyText ==
      "try:Child Workflow execution cancelled|abandon:Child Workflow execution cancelled|await-start:Child Workflow execution cancelled")
    "typed Child result-before-start race lost its terminal values"

private def malformedTypedChildWorkflow (_ : Unit) : Workflow String := do
  match ← Child.executeTyped rejectingChildDefinition "request"
      defaultTypedChildOptions with
  | .error _ => Workflow.failMessage "rejecting typed Child failed to start"
  | .ok (.completed value) => pure value
  | .ok _ => Workflow.failMessage "rejecting typed Child did not complete"

private def malformedTypedChildRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := malformedTypedChildWorkflow
}

private def testMalformedTypedChildResult : IO Unit := do
  match Engine.run "payments" malformedTypedChildRegistration.frontend
      (typedChildResultTask (childCompleted 7 5 6
        (result := some (stringCodec.encode "response")))) with
  | .error (.frontendFailure 9
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "ChildWorkflow" && detail.contains "child-1" &&
          detail.contains "typed Child result")
        "malformed typed Child diagnostic lost its definition or Workflow ID"
  | .error error =>
      fail s!"malformed typed Child error changed: {repr error}"
  | .ok _ =>
      fail "malformed typed Child result became an application result"

private def invalidTypedChildRegistration
    (definition : _root_.Temporal.Workflow.Definition String String)
    (options : Child.Options) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Child.startTyped definition "request" options
    Workflow.quiesce
}

private def expectInvalidTypedChild
    (label expectedDetail : String)
    (definition : _root_.Temporal.Workflow.Definition String String)
    (options : Child.Options) : IO Unit := do
  match Engine.run "payments"
      (invalidTypedChildRegistration definition options).frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure detail)))) =>
      expect (detail.contains expectedDetail)
        s!"{label}: invalid typed Child diagnostic changed: {detail}"
  | .error error => fail s!"{label}: error changed: {repr error}"
  | .ok _ => fail s!"{label}: invalid typed Child emitted a command"

private def testInvalidTypedChildOptions : IO Unit := do
  expectInvalidTypedChild "blank Workflow type" "safe nonblank identity"
    { typedChildDefinition with name := " " } defaultTypedChildOptions
  expectInvalidTypedChild "blank Workflow ID" "safe nonblank identity"
    typedChildDefinition { workflowId := " " }
  expectInvalidTypedChild "blank Child task queue" "safe nonblank identity"
    typedChildDefinition {
      workflowId := "child-1"
      taskQueue := some " "
    }
  let invalidDurations : Array Child.Options := #[
    { workflowId := "child-1", workflowExecutionTimeout := some (duration 0) },
    { workflowId := "child-1", workflowRunTimeout := some (duration (-1)) },
    { workflowId := "child-1", workflowTaskTimeout :=
        some (duration 1 1_000_000_000) },
    { workflowId := "child-1", workflowExecutionTimeout :=
        some (duration 315_576_000_001) }
  ]
  for options in invalidDurations do
    expectInvalidTypedChild "invalid Child timeout"
      "positive canonical protobuf durations" typedChildDefinition options
  expectInvalidTypedChild "oversized Child Workflow Task timeout"
    "must not exceed 120 seconds" typedChildDefinition {
      workflowId := "child-1"
      workflowTaskTimeout := some (duration 120 1)
    }
  expectInvalidTypedChild "Child run timeout beyond execution timeout"
    "run timeout exceeds" typedChildDefinition {
      workflowId := "child-1"
      workflowExecutionTimeout := some (duration 10)
      workflowRunTimeout := some (duration 11)
    }
  expectInvalidTypedChild "Child Workflow Task timeout beyond run timeout"
    "Workflow Task timeout exceeds" typedChildDefinition {
      workflowId := "child-1"
      workflowRunTimeout := some (duration 10)
      workflowTaskTimeout := some (duration 11)
    }
  expectInvalidTypedChild "small RetryPolicy coefficient"
    "finite backoff coefficient" typedChildDefinition {
      workflowId := "child-1"
      retryPolicy := some { backoff_coefficient := 0.5 }
    }
  expectInvalidTypedChild "negative RetryPolicy maximum attempts"
    "nonnegative maximum attempts" typedChildDefinition {
      workflowId := "child-1"
      retryPolicy := some { maximum_attempts := -1 }
    }
  expectInvalidTypedChild "RetryPolicy maximum before initial"
    "maximum interval precedes" typedChildDefinition {
      workflowId := "child-1"
      retryPolicy := some {
        initial_interval := some (duration 2)
        maximum_interval := some (duration 1)
      }
    }
  expectInvalidTypedChild "unknown RetryPolicy timeout failure type"
    "unknown Temporal timeout" typedChildDefinition {
      workflowId := "child-1"
      retryPolicy := some {
        non_retryable_error_types := #["TemporalTimeout:bogus"]
      }
    }
  expectInvalidTypedChild "negative Child Priority key"
    "Priority key" typedChildDefinition {
      workflowId := "child-1"
      priority := some { priority_key := -1 }
    }
  expectInvalidTypedChild "oversized Child Priority fairness key"
    "fairness key" typedChildDefinition {
      workflowId := "child-1"
      priority := some {
        fairness_key := String.ofList (List.replicate 65 'x')
      }
    }
  expectInvalidTypedChild "negative Child Priority fairness weight"
    "fairness weight" typedChildDefinition {
      workflowId := "child-1"
      priority := some { fairness_weight := -1.0 }
    }
  expectInvalidTypedChild "deprecated Child VersioningOverride"
    "deprecated fields" typedChildDefinition {
      workflowId := "child-1"
      versioningOverride := some {
        behavior := .VERSIONING_BEHAVIOR_PINNED
      }
    }
  expectInvalidTypedChild "empty pinned Child VersioningOverride"
    "requires safe deployment" typedChildDefinition {
      workflowId := "child-1"
      versioningOverride := some { override := some (.pinned {}) }
    }
  expectInvalidTypedChild "disabled auto-upgrade Child VersioningOverride"
    "must be enabled" typedChildDefinition {
      workflowId := "child-1"
      versioningOverride := some {
        override := some (.auto_upgrade false)
      }
    }
  expectInvalidTypedChild "empty one-time Child VersioningOverride"
    "requires safe deployment" typedChildDefinition {
      workflowId := "child-1"
      versioningOverride := some { override := some (.one_time {}) }
    }
  expectInvalidTypedChild "unknown parent-close policy"
    "unknown parent-close policy" typedChildDefinition {
      workflowId := "child-1"
      parentClosePolicy := .«Unknown.Value» 99
    }
  expectInvalidTypedChild "unknown Workflow-ID reuse policy"
    "unknown Workflow-ID reuse policy" typedChildDefinition {
      workflowId := "child-1"
      workflowIdReusePolicy := .«Unknown.Value» 99
    }
  expectInvalidTypedChild "unknown Child cancellation policy"
    "unknown cancellation policy" typedChildDefinition {
      workflowId := "child-1"
      cancellationType := .«Unknown.Value» 99
    }

  let oneTimeOptions : Child.Options := {
    workflowId := "child-one-time"
    versioningOverride := some {
      override := some (.one_time {
        target_deployment_version := some {
          deployment_name := "payments"
          build_id := "2026-08-11"
        }
      })
    }
  }
  let oneTime ← getOk "one-time Child VersioningOverride failed" <|
    Engine.run "payments"
      (invalidTypedChildRegistration typedChildDefinition oneTimeOptions).frontend
      firstTask
  let started ← startedChildAt oneTime.completion.intents 0
    "one-time Child VersioningOverride"
  match started.versioning_override.bind (·.override) with
  | some (.one_time override) =>
      let some target := override.target_deployment_version
        | fail "one-time Child VersioningOverride omitted its target"
      expect (target.deployment_name == "payments" &&
        target.build_id == "2026-08-11")
        "one-time Child VersioningOverride changed its target"
  | _ => fail "one-time Child VersioningOverride changed its family"

private def executeTypedChildOrFailWorkflow (_ : Unit) : Workflow String :=
  Child.executeTypedOrFail typedChildDefinition "request"
    defaultTypedChildOptions

private def executeTypedChildOrFailRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := executeTypedChildOrFailWorkflow
}

private def awaitTypedChildOrFailWorkflow (_ : Unit) : Workflow String := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  Child.awaitTypedOrFail handle

private def awaitTypedChildOrFailRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := awaitTypedChildOrFailWorkflow
}

private def awaitTypedChildResultOrFailWorkflow (_ : Unit) : Workflow String := do
  let handle ← Child.startTyped typedChildDefinition "request"
    defaultTypedChildOptions
  match ← Child.awaitStartOrResultTyped handle with
  | .ok (.started started) => Child.awaitResultTypedOrFail started
  | _ => Workflow.failMessage "Child did not start before OrFail result wait"

private def awaitTypedChildResultOrFailRegistration :
    Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := awaitTypedChildResultOrFailWorkflow
}

private def workflowFailureAt
    (intents : Array Command.Intent) (detail : String) : IO Activation.Failure := do
  let some intent := intents[0]?
    | fail s!"{detail}: terminal command was omitted"
  match intent with
  | .failWorkflow attributes =>
      let some failureValue := attributes.failure
        | fail s!"{detail}: Workflow failure was omitted"
      pure failureValue
  | _ => fail s!"{detail}: Workflow did not fail"

private def testTypedChildOrFail : IO Unit := do
  let executed ← getOk "executeTypedOrFail Child replay failed" <|
    Engine.run "payments" executeTypedChildOrFailRegistration.frontend
      (typedChildResultTask
        (childFailed 7 5 6 "execute OrFail cause"))
  let executedFailure ← workflowFailureAt executed.completion.intents
    "executeTypedOrFail Child"
  expect (executedFailure.«message» ==
      "Child Workflow execution failed" &&
      executedFailure.cause.map (fun cause => cause.«message») ==
        some "execute OrFail cause")
    "executeTypedOrFail changed the canonical Child failure"

  let startFailed ← getOk "awaitTypedOrFail Child replay failed" <|
    Engine.run "payments" awaitTypedChildOrFailRegistration.frontend
      typedChildStartFailureTask
  let startFailure ← workflowFailureAt startFailed.completion.intents
    "awaitTypedOrFail Child start failure"
  expect (startFailure.«message».contains "ChildWorkflow" &&
      startFailure.«message».contains "child-1" &&
      startFailure.«message».contains "cause 1")
    "awaitTypedOrFail lost the canonical start-failure identity or cause"

  let canceled ← getOk "awaitResultTypedOrFail Child replay failed" <|
    Engine.run "payments" awaitTypedChildResultOrFailRegistration.frontend
      (typedChildResultTask (childCanceled 7 5 6
        (details := some (stringCodec.encode "OrFail cancellation"))))
  let canceledFailure ← workflowFailureAt canceled.completion.intents
    "awaitResultTypedOrFail Child cancellation"
  let canonicalCancellationCause :=
    match canceledFailure.cause with
    | some cause =>
        match cause.failure_info with
        | some (.canceled_failure_info info) => info.details.isNone
        | _ => false
    | none => false
  expect (canceledFailure.«message» ==
      "Child Workflow execution cancelled" && canonicalCancellationCause)
    "awaitResultTypedOrFail changed the canonical Child cancellation"

private def childPolicyWorkflow (_ : Unit) : Workflow String := do
  let waitCompleted ← Child.start {
    childAttributes with workflow_id := "child-wait-completed"
  }
  let tryCancel ← Child.start {
    childAttributes with workflow_id := "child-try"
  } (cancellationType := .TRY_CANCEL)
  let abandon ← Child.start {
    childAttributes with workflow_id := "child-abandon"
  } (cancellationType := .ABANDON)
  let waitRequested ← Child.start {
    childAttributes with workflow_id := "child-wait-requested"
  } (cancellationType := .WAIT_CANCELLATION_REQUESTED)
  Workflow.quiesce
  let waitCompletedStarted ←
    requireChildStarted (← Child.awaitStarted waitCompleted)
  let waitRequestedStarted ←
    requireChildStarted (← Child.awaitStarted waitRequested)
  Child.cancel waitCompleted "wait for completion"
  Child.cancel tryCancel "try cancellation"
  Child.cancel abandon "abandon child"
  Child.cancel waitRequested "wait for acknowledgment"
  requireChildCanceledOutcome (← Child.awaitOutcome tryCancel)
  requireChildCanceledOutcome (← Child.awaitOutcome abandon)
  Workflow.recordMarker markerAttributes
  Workflow.quiesce
  requireChildCanceled (← Child.awaitResult waitRequestedStarted)
  requireChildCompleted (← Child.awaitResult waitCompletedStarted)
  pure "child policies complete"

private def childPolicyRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := childPolicyWorkflow
}

private def childPolicyInitialHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_000_000 7
]

private def childPolicyStartDelta : Array Event := #[
    workflowTaskCompleted 4 2 3,
    childInitiated 5 4 "temporal-lean-child-1" "child-wait-completed",
    childInitiated 6 4 "temporal-lean-child-2" "child-try",
    childInitiated 7 4 "temporal-lean-child-3" "child-abandon",
    childInitiated 8 4 "temporal-lean-child-4" "child-wait-requested",
    childStarted 9 5 "child-wait-completed" "wait-run",
    childStarted 10 8 "child-wait-requested" "requested-run",
    workflowTaskScheduled 11,
    workflowTaskStarted 12 11 1_700_000_100 8
]

private def childPolicyResolutionDelta : Array Event := #[
  workflowTaskCompleted 13 11 12,
  childCancelInitiated 14 13 "temporal-lean-cancel-1"
    "child-wait-completed" "wait-run",
  childCancelInitiated 15 13 "temporal-lean-cancel-2"
    "child-try" "try-run",
  childCancelInitiated 16 13 "temporal-lean-cancel-4"
    "child-wait-requested" "requested-run",
  markerRecorded 17 13 "checkpoint",
  childCancelRequested 18 16 "child-wait-requested" "requested-run",
  childCompleted 19 5 9 "child-wait-completed" "wait-run",
  workflowTaskScheduled 20,
  workflowTaskStarted 21 20 1_700_000_200 9
]

private def childPolicyInitialTask : Engine.WorkflowTask :=
  task childPolicyInitialHistory 3

private def childPolicyStartDeltaTask : Engine.WorkflowTask :=
  let current := task childPolicyStartDelta 12
  { current with previous_started_event_id := 3 }

private def childPolicyResolutionDeltaTask : Engine.WorkflowTask :=
  let current := task childPolicyResolutionDelta 21
  { current with previous_started_event_id := 12 }

private def childPolicyStartFullTask : Engine.WorkflowTask :=
  let current := task
    (childPolicyInitialHistory ++ childPolicyStartDelta) 12
  { current with previous_started_event_id := 3 }

private def childPolicyResolutionFullTask : Engine.WorkflowTask :=
  let current := task
    (childPolicyInitialHistory ++ childPolicyStartDelta ++
      childPolicyResolutionDelta) 21
  { current with previous_started_event_id := 12 }

private def encodedCommands
    (detail : String) (commands : Array Engine.WireCommand) :
    IO (Array ByteArray) :=
  commands.mapM (encodeWireCommand detail)

private def childPolicies
    (store : Machine.Store.Store) : Array Child.CancellationType :=
  store.children.map (·.machine.cancellationType)

private def testChildCancellationPolicies : IO Unit := do
  let started ← getOk "Child policy session start failed" <|
    Registered.startSession childPolicyRegistration "payments"
      childPolicyInitialTask
  expect (started.completion.intents.map commandKind == #[
      .child, .child, .child, .child
    ]) "Child policy session did not schedule all children in API order"
  let expectedPolicies : Array Child.CancellationType := #[
    .WAIT_CANCELLATION_COMPLETED,
    .TRY_CANCEL,
    .ABANDON,
    .WAIT_CANCELLATION_REQUESTED
  ]
  expect (childPolicies started.finalStore == expectedPolicies)
    "Child.start did not retain its generated policies or language default"

  let stickyCancellation ← getOk "Child policy cancellation advance failed" <|
    Registered.advanceSession "payments" started.session
      childPolicyStartDeltaTask
  let replayedCancellation ← getOk "Child policy cancellation replay failed" <|
    Engine.run "payments" childPolicyRegistration.frontend
      childPolicyStartFullTask
  let expectedCancellationKinds := #[
    .cancellation, .cancellation, .cancellation, .marker
  ]
  expect (stickyCancellation.completion.intents.map commandKind ==
      expectedCancellationKinds &&
      replayedCancellation.completion.intents.map commandKind ==
        expectedCancellationKinds)
    "Child policy cancellation commands changed across replay"
  let cancellationAttributes :=
    stickyCancellation.completion.intents.filterMap fun
      | .requestCancelExternalWorkflow attributes => some attributes
      | _ => none
  expect (cancellationAttributes.map (·.workflow_id) == #[
      "child-wait-completed", "child-try", "child-wait-requested"
    ] && cancellationAttributes.map (·.control) == #[
      "temporal-lean-cancel-1", "temporal-lean-cancel-2",
      "temporal-lean-cancel-4"
    ] && cancellationAttributes.all (·.child_workflow_only))
    "Child policy cancellation targeted the wrong children or included ABANDON"
  expect (stickyCancellation.finalStore.children.map
      (·.machine.resultResolutionSettled) == #[false, true, true, false])
    "Child policies settled at the wrong cancellation boundary"
  expect (childPolicies stickyCancellation.finalStore == expectedPolicies &&
      childPolicies replayedCancellation.finalStore == expectedPolicies)
    "sticky and full replay retained different Child policies"
  let stickyCancellationBytes ← encodedCommands
    "sticky Child cancellation command did not encode"
    stickyCancellation.completion.commands
  let replayedCancellationBytes ← encodedCommands
    "replayed Child cancellation command did not encode"
    replayedCancellation.completion.commands
  expect (stickyCancellationBytes == replayedCancellationBytes &&
      stickyCancellation.completion.forceCreateNewWorkflowTask ==
        replayedCancellation.completion.forceCreateNewWorkflowTask)
    "sticky Child cancellation was not byte-identical to full replay"

  let stickyResolution ← getOk "Child policy resolution advance failed" <|
    Registered.advanceSession "payments" stickyCancellation.session
      childPolicyResolutionDeltaTask
  let replayedResolution ← getOk "Child policy resolution replay failed" <|
    Engine.run "payments" childPolicyRegistration.frontend
      childPolicyResolutionFullTask
  expect (stickyResolution.completion.intents.map commandKind == #[.terminal] &&
      replayedResolution.completion.intents.map commandKind == #[.terminal])
    "Child acknowledgment/terminal winners did not complete the Workflow"
  expect ((← terminalString stickyResolution.completion.intents
      "sticky Child policy result") == "child policies complete" &&
    (← terminalString replayedResolution.completion.intents
      "replayed Child policy result") == "child policies complete")
    "Child policy result changed across replay"
  let stickyResolutionBytes ← encodedCommands
    "sticky Child terminal command did not encode"
    stickyResolution.completion.commands
  let replayedResolutionBytes ← encodedCommands
    "replayed Child terminal command did not encode"
    replayedResolution.completion.commands
  expect (stickyResolutionBytes == replayedResolutionBytes)
    "Child policy terminal was not byte-identical to full replay"
  match stickyResolution.finalStore.children[0]?,
      stickyResolution.finalStore.children[3]? with
  | some waitCompleted, some waitRequested =>
      expect (waitCompleted.machine.state == .closed .completed &&
          waitCompleted.machine.resultResolutionSettled &&
          waitRequested.machine.state == .started &&
          waitRequested.machine.resultResolutionSettled)
        "Child terminal and acknowledgment resolved the wrong policy machines"
  | _, _ => fail "Child policy machines were not retained"

private def failingWorkflow (_ : Unit) : Workflow String :=
  Workflow.failMessage "explicit workflow failure"

private def failingRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := failingWorkflow
}

private def startAwareRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => pure "legacy-entry-point"
  workflowWithStart? := some fun start _ => do
    let some header := start.headers
      | Workflow.failMessage "start Header was absent"
    let some payload := header.fields["trace-id"]?
      | Workflow.failMessage "trace-id was absent"
    match Temporal.Payloads.stringAt #[payload] 0 "trace-id" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"trace-id was invalid: {repr error}"
}

private def testStartAwareRegistration : IO Unit := do
  let header : Activation.Header := {
    fields := (Std.HashMap.emptyWithCapacity 1).insert
      "trace-id" (Temporal.Payloads.stringPayload "trace-from-history")
  }
  let startAwareTask := task #[
    workflowStarted none (some header),
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000 7
  ] 3
  let result ← getOk "start-aware registration was rejected" <|
    Engine.run "payments" startAwareRegistration.frontend startAwareTask
  expect ((← terminalString result.completion.intents
      "start-aware registration") == "trace-from-history")
    "registered Workflow did not receive the persisted start Header"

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

private def continueAsNewInputCodec : Payloads.Codec String := {
  encode := fun value => stringCodec.encode s!"next:{value}"
  decode := fun payloads => do
    let value ← stringCodec.decode payloads
    unless value.startsWith "next:" do
      throw (.invalidResult "typed Continue-As-New input")
    pure (value.drop 5 |>.toString)
}

private def continueAsNewDefinition :
    _root_.Temporal.Workflow.Definition String Unit := {
  name := "NextTypedWorkflow"
  inputCodec := continueAsNewInputCodec
  resultCodec := unitCodec
}

private def continueAsNewStartMemo : ContinueAsNew.Memo := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "start-note" (Payloads.stringPayload "start-memo")
}

private def continueAsNewStartRetryPolicy : ContinueAsNew.RetryPolicy := {
  initial_interval := some (duration 4 5)
  backoff_coefficient := 2.25
  maximum_interval := some (duration 40 50)
  maximum_attempts := 8
  non_retryable_error_types := #["StartFatal"]
}

private def continueAsNewStartSearchAttributes :
    ContinueAsNew.SearchAttributes := {
  indexed_fields := (Std.HashMap.emptyWithCapacity 2)
    |>.insert "Tenant" (Payloads.stringPayload "start-tenant")
    |>.insert "Region" (Payloads.stringPayload "start-region")
}

private def continueAsNewWorkflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "PublicWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    retry_policy := some continueAsNewStartRetryPolicy
    memo := some continueAsNewStartMemo
    search_attributes := some continueAsNewStartSearchAttributes
    attempt := 1
  })
}

private def continueAsNewFirstTask : Engine.WorkflowTask :=
  task #[
    continueAsNewWorkflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_001_000 7
  ] 3

private def onContinueAsNewTaskQueue
    (value : Engine.WorkflowTask)
    (name : String := "current-queue") : Engine.WorkflowTask := {
  value with
  workflow_execution_task_queue := some {
    name
    kind := Temporal.Proto.taskQueueKindNormal
  }
}

private def continueAsNewQueuedFirstTask : Engine.WorkflowTask :=
  onContinueAsNewTaskQueue continueAsNewFirstTask

private def typedContinuingWorkflow
    (options : ContinueAsNew.Options) (_ : Unit) : Workflow String := do
  Workflow.continueAsNewTyped continueAsNewDefinition "typed-input" options
  -- Invalid if reached, making the root-terminal continuation observable.
  Workflow.recordMarker {}
  pure "unreachable"

private def typedContinuingRegistration
    (options : ContinueAsNew.Options := {}) : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := typedContinuingWorkflow options
}

private def expectTypedContinueInput
    (attributes : Command.ContinueAsNewAttributes)
    (expected : String) (detail : String) : IO Unit := do
  let some input := attributes.input
    | fail s!"{detail}: target input was omitted"
  let decoded ← match continueAsNewInputCodec.decode input with
    | .ok value => pure value
    | .error error => fail s!"{detail}: target input was invalid: {repr error}"
  let wireValue ← match stringCodec.decode input with
    | .ok value => pure value
    | .error error => fail s!"{detail}: target wire input was invalid: {repr error}"
  expect (decoded == expected && wireValue == s!"next:{expected}")
    s!"{detail}: target Definition input codec was not used"

private def memoContinuingWorkflow (_ : Unit) : Workflow Unit := do
  let currentKey ← match Temporal.Memo.key "current-note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"Memo key failed: {repr error}"
  let oldKey ← match Temporal.Memo.key "start-note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"Memo key failed: {repr error}"
  let current ← match currentKey.value "current-memo" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"Memo value failed: {repr error}"
  Workflow.upsertMemo #[current.update, oldKey.unset]
  Workflow.continueAsNewTyped continueAsNewDefinition "memo-input" {}

private def memoContinuingRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := memoContinuingWorkflow
}

private def continuedAttributes
    (intents : Array Command.Intent) (detail : String) :
    IO Command.ContinueAsNewAttributes := do
  let some intent := intents[0]?
    | fail s!"{detail}: terminal intent was omitted"
  match intent with
  | .continueAsNew attributes => pure attributes
  | _ => fail s!"{detail}: terminal intent changed family"

private def testTypedMemoUpsertAndContinueInheritance : IO Unit := do
  let result ← getOk "typed Memo Continue-As-New failed" <|
    Engine.run "payments" memoContinuingRegistration.frontend
      continueAsNewFirstTask
  expect (result.completion.intents.size == 2)
    "typed Memo upsert changed the command count"
  let some first := result.completion.intents[0]?
    | fail "typed Memo upsert command was omitted"
  match first with
  | .modifyWorkflowProperties attributes =>
      let some memo := attributes.upserted_memo
        | fail "typed Memo upsert omitted its generated Memo"
      let some current := memo.fields.get? "current-note"
        | fail "typed Memo upsert omitted its set"
      let some old := memo.fields.get? "start-note"
        | fail "typed Memo upsert omitted its deletion"
      expect (current.data == (Payloads.stringPayload "current-memo").data &&
          Temporal.Memo.isUnsetPayload old)
        "typed Memo upsert changed its set or deletion Payload"
  | _ => fail "typed Memo upsert emitted the wrong command"
  let some second := result.completion.intents[1]?
    | fail "typed Memo Continue-As-New command was omitted"
  let attributes ← match second with
    | .continueAsNew attributes => pure attributes
    | _ => fail "typed Memo Continue-As-New changed command family"
  let some memo := attributes.memo
    | fail "typed Memo Continue-As-New omitted current Memo"
  let some current := memo.fields.get? "current-note"
    | fail "typed Memo Continue-As-New lost its current field"
  expect (memo.fields.size == 1 &&
      current.data == (Payloads.stringPayload "current-memo").data &&
      !memo.fields.contains "start-note")
    "typed Memo Continue-As-New did not inherit post-upsert state"

private def continueAsNewCurrentMemoUpdate :
    Command.ModifyWorkflowPropertiesAttributes := {
  upserted_memo := some {
    fields := (Std.HashMap.emptyWithCapacity 2)
      |>.insert "current-note" (Payloads.stringPayload "current-memo")
      |>.insert "start-note" {}
  }
}

private def continueAsNewMemoModifiedRecorded : Event := {
  event 5 Temporal.Proto.eventWorkflowPropertiesModified with
  attributes := some (.workflow_properties_modified_event_attributes {
    workflow_task_completed_event_id := 4
    upserted_memo := continueAsNewCurrentMemoUpdate.upserted_memo
  })
}

private def continueAsNewMemoWorkflowTaskCompleted : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
  })
}

private def delayedMemoContinuingWorkflow (_ : Unit) : Workflow Unit := do
  let currentKey ← match Temporal.Memo.key "current-note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"Memo key failed: {repr error}"
  let oldKey ← match Temporal.Memo.key "start-note" stringCodec with
    | .ok key => pure key
    | .error error => Workflow.failMessage s!"Memo key failed: {repr error}"
  let current ← match currentKey.value "current-memo" with
    | .ok value => pure value
    | .error error => Workflow.failMessage s!"Memo value failed: {repr error}"
  Workflow.upsertMemo #[current.update, oldKey.unset]
  let resolution ← Timer.sleep timerAttributes
  unless resolution == .fired do
    Workflow.failMessage "Memo Continue-As-New Timer did not fire"
  Workflow.continueAsNewTyped continueAsNewDefinition "memo-after-timer" {}

private def delayedMemoContinuingRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := delayedMemoContinuingWorkflow
}

private def continueAsNewMemoInitialTask : Engine.WorkflowTask :=
  onContinueAsNewTaskQueue (task #[
    continueAsNewWorkflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_001_400 7
  ] 3)

private def continueAsNewMemoDeltaTask : Engine.WorkflowTask :=
  let current := task #[
    continueAsNewMemoWorkflowTaskCompleted,
    continueAsNewMemoModifiedRecorded,
    timerStarted 6 4,
    timerFired 7 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_001_500 8
  ] 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def continueAsNewMemoFullTask : Engine.WorkflowTask :=
  let current := task #[
    continueAsNewWorkflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_001_400 7,
    continueAsNewMemoWorkflowTaskCompleted,
    continueAsNewMemoModifiedRecorded,
    timerStarted 6 4,
    timerFired 7 6,
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8 1_700_001_500 8
  ] 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def expectCurrentMemo
    (attributes : Command.ContinueAsNewAttributes)
    (detail : String) : IO Unit := do
  let some memo := attributes.memo
    | fail s!"{detail}: current Memo was omitted"
  let some current := memo.fields.get? "current-note"
    | fail s!"{detail}: current Memo lost its replacement field"
  expect (memo.fields.size == 1 &&
      current.data == (Payloads.stringPayload "current-memo").data &&
      !memo.fields.contains "start-note")
    s!"{detail}: current Memo was not reconstructed exactly"

private def testTypedMemoLedgerAcrossWorkflowTasks : IO Unit := do
  let started ← getOk "typed Memo session start failed" <|
    Registered.startSession delayedMemoContinuingRegistration "payments"
      continueAsNewMemoInitialTask
  expect (started.completion.intents.map commandKind == #[.properties, .timer])
    "typed Memo setup did not emit its update before its Timer"
  let sticky ← getOk "typed Memo sticky advance failed" <|
    Registered.advanceSession "payments" started.session
      continueAsNewMemoDeltaTask
  let replayed ← getOk "typed Memo full replay failed" <|
    Engine.run "payments" delayedMemoContinuingRegistration.frontend
      continueAsNewMemoFullTask
  expect (sticky.completion.intents.map commandKind == #[.terminal] &&
      replayed.completion.intents.map commandKind == #[.terminal] &&
      sticky.matchedCommands.map (·.eventId) == #[5, 6] &&
      replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "typed Memo replay diverged across sticky and full history"
  let stickyAttributes ← continuedAttributes sticky.completion.intents
    "sticky typed Memo Continue-As-New"
  let replayedAttributes ← continuedAttributes replayed.completion.intents
    "full-replay typed Memo Continue-As-New"
  expectTypedContinueInput stickyAttributes "memo-after-timer"
    "sticky typed Memo Continue-As-New"
  expectTypedContinueInput replayedAttributes "memo-after-timer"
    "full-replay typed Memo Continue-As-New"
  expectCurrentMemo stickyAttributes "sticky typed Memo Continue-As-New"
  expectCurrentMemo replayedAttributes "full-replay typed Memo Continue-As-New"
  let stickyBytes ← encodedCommands
    "sticky typed Memo Continue-As-New did not encode"
    sticky.completion.commands
  let replayedBytes ← encodedCommands
    "full-replay typed Memo Continue-As-New did not encode"
    replayed.completion.commands
  expect (stickyBytes == replayedBytes)
    "typed Memo Continue-As-New diverged across replay modes"

private def testRawContinueAsNewIgnoresTypedDefaults : IO Unit := do
  let result ← getOk "raw Continue-As-New on rich start failed" <|
    Engine.run "payments" continuingRegistration.frontend
      continueAsNewFirstTask
  expect (result.completion.intents.size == 1 &&
      result.completion.commands.size == 1)
    "raw Continue-As-New on rich start changed its command count"
  let attributes ← continuedAttributes result.completion.intents
    "raw Continue-As-New on rich start"
  expect (attributes.workflow_type.map (·.name) == some "NextWorkflow" &&
      attributes.task_queue.isNone &&
      attributes.workflow_run_timeout.isNone &&
      attributes.workflow_task_timeout.isNone &&
      attributes.backoff_start_interval.isNone &&
      attributes.retry_policy.isNone && attributes.header.isNone &&
      attributes.memo.isNone && attributes.search_attributes.isNone &&
      attributes.initiator == .CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED &&
      attributes.failure.isNone && attributes.last_completion_result.isNone &&
      attributes.cron_schedule.isEmpty && !attributes.inherit_build_id &&
      attributes.initial_versioning_behavior ==
        .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED)
    "raw Continue-As-New received typed defaults from the start ledger"
  let some input := attributes.input
    | fail "raw Continue-As-New on rich start omitted its input"
  let decoded ← match stringCodec.decode input with
    | .ok value => pure value
    | .error error =>
        fail s!"raw Continue-As-New on rich start input failed: {repr error}"
  expect (decoded == "next input")
    "raw Continue-As-New on rich start changed its input"
  let expectedWire ← match Command.toProto (.continueAsNew continueAttributes) with
    | .ok command => pure command
    | .error error =>
        fail s!"raw Continue-As-New expected command failed: {repr error}"
  let actualBytes ← encodeWireCommand
    "raw Continue-As-New on rich start command did not encode"
    result.completion.commands[0]!
  let expectedBytes ← encodeWireCommand
    "raw Continue-As-New expected command did not encode" expectedWire
  expect (actualBytes == expectedBytes)
    "raw Continue-As-New on rich start was not byte-exact"

private def expectStartRetryPolicy
    (policy : Option ContinueAsNew.RetryPolicy) (detail : String) : IO Unit := do
  let some policy := policy
    | fail s!"{detail}: inherited Retry Policy was omitted"
  expect (durationValue policy.initial_interval == some (4, 5) &&
      policy.backoff_coefficient == 2.25 &&
      durationValue policy.maximum_interval == some (40, 50) &&
      policy.maximum_attempts == 8 &&
      policy.non_retryable_error_types == #["StartFatal"])
    s!"{detail}: inherited Retry Policy changed"

private def expectStartMemo
    (memo : Option ContinueAsNew.Memo) (detail : String) : IO Unit := do
  let some memo := memo
    | fail s!"{detail}: inherited Memo was omitted"
  let some note := memo.fields.get? "start-note"
    | fail s!"{detail}: inherited Memo lost its field"
  expect (memo.fields.size == 1 &&
      note.data == (Payloads.stringPayload "start-memo").data)
    s!"{detail}: inherited Memo changed"

private def expectStartSearchAttributes
    (search : Option ContinueAsNew.SearchAttributes)
    (detail : String) : IO Unit := do
  let some search := search
    | fail s!"{detail}: inherited Search Attributes were omitted"
  let some tenant := search.indexed_fields.get? "Tenant"
    | fail s!"{detail}: inherited Search Attributes lost Tenant"
  let some region := search.indexed_fields.get? "Region"
    | fail s!"{detail}: inherited Search Attributes lost Region"
  expect (search.indexed_fields.size == 2 &&
      tenant.data == (Payloads.stringPayload "start-tenant").data &&
      region.data == (Payloads.stringPayload "start-region").data)
    s!"{detail}: inherited Search Attributes changed"

private def testTypedContinueAsNewStartDefaults : IO Unit := do
  let result ← getOk "typed Continue-As-New defaults failed" <|
    Engine.run "payments" (typedContinuingRegistration).frontend
      continueAsNewQueuedFirstTask
  expect (result.completion.intents.size == 1)
    "typed Continue-As-New resumed after its root-terminal operation"
  let attributes ← continuedAttributes result.completion.intents
    "typed Continue-As-New defaults"
  expect (attributes.workflow_type.map (·.name) ==
      some "NextTypedWorkflow" &&
      attributes.task_queue.map (·.name) == some "" &&
      attributes.task_queue.map (·.kind) ==
        some Temporal.Proto.taskQueueKindNormal &&
      attributes.inherit_build_id)
    "typed Continue-As-New changed its target definition or queue default"
  expectTypedContinueInput attributes "typed-input"
    "typed Continue-As-New defaults"
  expectStartRetryPolicy attributes.retry_policy
    "typed Continue-As-New defaults"
  expectStartMemo attributes.memo "typed Continue-As-New defaults"
  expectStartSearchAttributes attributes.search_attributes
    "typed Continue-As-New defaults"
  expect (attributes.workflow_run_timeout.isNone &&
      attributes.workflow_task_timeout.isNone &&
      attributes.backoff_start_interval.isNone && attributes.header.isNone &&
      attributes.initial_versioning_behavior ==
        .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED)
    "typed Continue-As-New changed an omitted non-inherited option"
  expectTerminalReplay result.completion.intents
    (recordedContinueAsNew 5 4) "typed Continue-As-New replay failed"

private def continueAsNewOverrideHeader : ContinueAsNew.Header := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "trace" (Payloads.stringPayload "override-trace")
}

private def continueAsNewOverrideMemo : ContinueAsNew.Memo := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "override-note" (Payloads.stringPayload "override-memo")
}

private def continueAsNewOverrideSearchAttributes :
    ContinueAsNew.SearchAttributes := {
  indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
    "Override" (Payloads.stringPayload "override-search")
}

private def continueAsNewOverrideRetryPolicy : ContinueAsNew.RetryPolicy := {
  initial_interval := some (duration 6 7)
  backoff_coefficient := 3.5
  maximum_interval := some (duration 60 70)
  maximum_attempts := 9
  non_retryable_error_types := #["OverrideFatal"]
}

private def continueAsNewOverrideOptions : ContinueAsNew.Options := {
  taskQueue := some "next-queue"
  workflowRunTimeout := some (duration 103 1)
  workflowTaskTimeout := some (duration 102 2)
  backoffStartInterval := some (duration 3 4)
  retryPolicy := some continueAsNewOverrideRetryPolicy
  header := some continueAsNewOverrideHeader
  memo := some continueAsNewOverrideMemo
  searchAttributes := some continueAsNewOverrideSearchAttributes
  initialVersioningBehavior :=
    .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE
}

private def testTypedContinueAsNewOverrides : IO Unit := do
  let result ← getOk "typed Continue-As-New overrides failed" <|
    Engine.run "payments"
      (typedContinuingRegistration continueAsNewOverrideOptions).frontend
      continueAsNewQueuedFirstTask
  let attributes ← continuedAttributes result.completion.intents
    "typed Continue-As-New overrides"
  expect (attributes.workflow_type.map (·.name) ==
      some "NextTypedWorkflow" &&
      attributes.task_queue.map (·.name) == some "next-queue" &&
      attributes.task_queue.map (·.kind) ==
        some Temporal.Proto.taskQueueKindNormal &&
      durationValue attributes.workflow_run_timeout == some (103, 1) &&
      durationValue attributes.workflow_task_timeout == some (102, 2) &&
      durationValue attributes.backoff_start_interval == some (3, 4) &&
      !attributes.inherit_build_id &&
      attributes.initial_versioning_behavior ==
        .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_AUTO_UPGRADE)
    "typed Continue-As-New changed an explicit scalar override"
  let some retryPolicy := attributes.retry_policy
    | fail "typed Continue-As-New omitted its Retry Policy override"
  expect (durationValue retryPolicy.initial_interval == some (6, 7) &&
      retryPolicy.backoff_coefficient == 3.5 &&
      durationValue retryPolicy.maximum_interval == some (60, 70) &&
      retryPolicy.maximum_attempts == 9 &&
      retryPolicy.non_retryable_error_types == #["OverrideFatal"])
    "typed Continue-As-New changed its Retry Policy override"
  let some header := attributes.header
    | fail "typed Continue-As-New omitted its Header override"
  let some trace := header.fields.get? "trace"
    | fail "typed Continue-As-New Header omitted its field"
  expect (header.fields.size == 1 &&
      trace.data == (Payloads.stringPayload "override-trace").data)
    "typed Continue-As-New changed its Header override"
  let some memo := attributes.memo
    | fail "typed Continue-As-New omitted its Memo override"
  let some note := memo.fields.get? "override-note"
    | fail "typed Continue-As-New Memo omitted its field"
  expect (memo.fields.size == 1 &&
      note.data == (Payloads.stringPayload "override-memo").data)
    "typed Continue-As-New changed its Memo override"
  let some search := attributes.search_attributes
    | fail "typed Continue-As-New omitted its Search Attributes override"
  let some override := search.indexed_fields.get? "Override"
    | fail "typed Continue-As-New Search Attributes omitted their field"
  expect (search.indexed_fields.size == 1 &&
      override.data == (Payloads.stringPayload "override-search").data)
    "typed Continue-As-New changed its Search Attributes override"

  let emptyCollections ← getOk
      "typed Continue-As-New empty collection semantics failed" <|
    Engine.run "payments" (typedContinuingRegistration {
      memo := some {}
      searchAttributes := some {}
    }).frontend continueAsNewFirstTask
  let emptyAttributes ← continuedAttributes emptyCollections.completion.intents
    "typed Continue-As-New empty collections"
  expectStartMemo emptyAttributes.memo
    "typed Continue-As-New explicit empty Memo"
  let some emptySearch := emptyAttributes.search_attributes
    | fail "typed Continue-As-New explicit empty Search Attributes were absent"
  expect emptySearch.indexed_fields.isEmpty
    "typed Continue-As-New explicit empty Search Attributes inherited values"

private def invalidTypedContinueRegistration
    (definition : _root_.Temporal.Workflow.Definition String Unit)
    (options : ContinueAsNew.Options) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ =>
    Workflow.continueAsNewTyped definition "invalid-input" options
}

private def expectInvalidTypedContinue
    (label expectedDetail : String)
    (definition : _root_.Temporal.Workflow.Definition String Unit :=
      continueAsNewDefinition)
    (options : ContinueAsNew.Options := {}) : IO Unit := do
  match Engine.run "payments"
      (invalidTypedContinueRegistration definition options).frontend
      continueAsNewFirstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.handlerFailure detail)))) =>
      expect (detail.contains expectedDetail)
        s!"{label}: validation diagnostic changed: {detail}"
  | .error error => fail s!"{label}: validation error changed: {repr error}"
  | .ok _ => fail s!"{label}: malformed typed Continue-As-New emitted a command"

private def testInvalidTypedContinueAsNewOptions : IO Unit := do
  expectInvalidTypedContinue "blank Continue-As-New Workflow type"
    "safe nonblank identity" { continueAsNewDefinition with name := " " }
  expectInvalidTypedContinue "blank Continue-As-New task queue"
    "safe nonblank identity" (options := { taskQueue := some " " })
  let invalidDurations : Array ContinueAsNew.Options := #[
    { workflowRunTimeout := some (duration 0) },
    { workflowTaskTimeout := some (duration (-1)) },
    { workflowTaskTimeout := some (duration 1 1_000_000_000) },
    { workflowRunTimeout := some (duration 315_576_000_001) }
  ]
  for options in invalidDurations do
    expectInvalidTypedContinue "invalid Continue-As-New timeout"
      "positive canonical protobuf durations" (options := options)
  expectInvalidTypedContinue "oversized Continue-As-New Workflow Task timeout"
    "must not exceed 120 seconds"
    (options := { workflowTaskTimeout := some (duration 120 1) })
  expectInvalidTypedContinue
    "Continue-As-New Workflow Task timeout beyond run timeout"
    "Workflow Task timeout exceeds"
    (options := {
      workflowRunTimeout := some (duration 10)
      workflowTaskTimeout := some (duration 11)
    })
  expectInvalidTypedContinue "negative Continue-As-New backoff"
    "nonnegative canonical protobuf duration"
    (options := { backoffStartInterval := some (duration (-1)) })
  expectInvalidTypedContinue "invalid Continue-As-New Retry Policy duration"
    "RetryPolicy durations"
    (options := { retryPolicy := some {
      initial_interval := some (duration 0)
    } })
  expectInvalidTypedContinue "small Continue-As-New Retry Policy coefficient"
    "finite backoff coefficient"
    (options := { retryPolicy := some { backoff_coefficient := 0.5 } })
  expectInvalidTypedContinue "negative Continue-As-New Retry Policy attempts"
    "nonnegative maximum attempts"
    (options := { retryPolicy := some { maximum_attempts := -1 } })
  expectInvalidTypedContinue "Continue-As-New Retry Policy maximum before initial"
    "maximum interval precedes"
    (options := { retryPolicy := some {
      initial_interval := some (duration 2)
      maximum_interval := some (duration 1)
    } })
  expectInvalidTypedContinue
    "Continue-As-New unknown Retry Policy timeout failure type"
    "unknown Temporal timeout"
    (options := { retryPolicy := some {
      non_retryable_error_types := #["TemporalTimeout:bogus"]
    } })
  expectInvalidTypedContinue "unknown Continue-As-New versioning behavior"
    "initial versioning behavior is unknown"
    (options := { initialVersioningBehavior := .«Unknown.Value» 99 })

private def expectContinueAsNewVersioningFlag
    (label : String) (options : ContinueAsNew.Options)
    (expected : Bool) : IO Unit := do
  let result ← getOk s!"{label} failed" <|
    Engine.run "payments" (typedContinuingRegistration options).frontend
      continueAsNewQueuedFirstTask
  let attributes ← continuedAttributes result.completion.intents label
  expect (attributes.inherit_build_id == expected)
    s!"{label}: compatible-build routing changed"

private def testTypedContinueAsNewVersioningIntent : IO Unit := do
  expectContinueAsNewVersioningFlag
    "unspecified intent with inherited queue" {} true
  expectContinueAsNewVersioningFlag
    "unspecified intent with same queue" {
      taskQueue := some "current-queue"
    } true
  expectContinueAsNewVersioningFlag
    "unspecified intent with different queue" {
      taskQueue := some "different-queue"
    } false
  expectContinueAsNewVersioningFlag
    "compatible intent with different queue" {
      taskQueue := some "different-queue"
      versioningIntent := .COMPATIBLE
    } true
  expectContinueAsNewVersioningFlag
    "default intent with inherited queue" {
      versioningIntent := .DEFAULT
    } false
  expectContinueAsNewVersioningFlag
    "default intent with same queue" {
      taskQueue := some "current-queue"
      versioningIntent := .DEFAULT
    } false
  expectInvalidTypedContinue "unknown Continue-As-New versioning intent"
    "versioning intent is unknown"
    (options := { versioningIntent := .«Unknown.Value» 99 })

private def continueAsNewReservedSearchUpsert :
    Command.UpsertSearchAttributes := {
  search_attributes := some {
    indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
      Patch.versionSearchAttributeKey
      (Payloads.stringPayload "direct-reserved-value")
  }
}

private def continueAsNewReservedUpsertRecorded : Event := {
  event 5 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := 4
    search_attributes := some { indexed_fields := {} }
  })
}

private def continueAsNewReservedWorkflowTaskCompleted : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    sdk_metadata := some { core_used_flags := #[2] }
  })
}

private def reservedSearchTypedContinuingWorkflow
    (_ : Unit) : Workflow String := do
  Workflow.upsertSearchAttributes continueAsNewReservedSearchUpsert
  let resolution ← Timer.sleep timerAttributes
  unless resolution == .fired do
    Workflow.failMessage "reserved Search Attribute Timer did not fire"
  Workflow.continueAsNewTyped continueAsNewDefinition "reserved-after-timer"

private def reservedSearchTypedContinuingRegistration :
    Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := reservedSearchTypedContinuingWorkflow
}

private def continueAsNewReservedInitialHistory : Array Event := #[
  continueAsNewWorkflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_001_200 7
]

private def continueAsNewReservedDeltaHistory : Array Event := #[
  continueAsNewReservedWorkflowTaskCompleted,
  continueAsNewReservedUpsertRecorded,
  timerStarted 6 4,
  timerFired 7 6,
  workflowTaskScheduled 8,
  workflowTaskStarted 9 8 1_700_001_300 8
]

private def continueAsNewReservedInitialTask : Engine.WorkflowTask :=
  onContinueAsNewTaskQueue (task continueAsNewReservedInitialHistory 3)

private def continueAsNewReservedDeltaTask : Engine.WorkflowTask :=
  let current := task continueAsNewReservedDeltaHistory 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def continueAsNewReservedFullTask : Engine.WorkflowTask :=
  let current := task
    (continueAsNewReservedInitialHistory ++
      continueAsNewReservedDeltaHistory) 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def expectReservedSearchAttributeInherited
    (attributes : Command.ContinueAsNewAttributes)
    (detail : String) : IO Unit := do
  let some search := attributes.search_attributes
    | fail s!"{detail}: inherited Search Attributes were omitted"
  let some reserved :=
      search.indexed_fields.get? Patch.versionSearchAttributeKey
    | fail s!"{detail}: reserved Search Attribute was lost"
  let some tenant := search.indexed_fields.get? "Tenant"
    | fail s!"{detail}: start Search Attributes lost Tenant"
  let some region := search.indexed_fields.get? "Region"
    | fail s!"{detail}: start Search Attributes lost Region"
  expect (search.indexed_fields.size == 3 &&
      reserved.data ==
        (Payloads.stringPayload "direct-reserved-value").data &&
      tenant.data == (Payloads.stringPayload "start-tenant").data &&
      region.data == (Payloads.stringPayload "start-region").data)
    s!"{detail}: inherited reserved Search Attribute changed"

private def testTypedContinueAsNewReservedSearchAttributeLedger : IO Unit := do
  let started ← getOk "reserved Search Attribute session start failed" <|
    Registered.startSession reservedSearchTypedContinuingRegistration
      "payments" continueAsNewReservedInitialTask
  expect (started.completion.coreUsedFlags == #[2] &&
      started.completion.intents.map commandKind ==
        #[.searchAttributes, .timer])
    "reserved Search Attribute did not activate patch compatibility"
  let some upsert := started.completion.intents[0]?
    | fail "reserved Search Attribute outbound upsert was omitted"
  match upsert with
  | .upsertSearchAttributes attributes =>
      expect (attributes.search_attributes.any
          (fun value => value.indexed_fields.isEmpty))
        "reserved Search Attribute outbound upsert was not sanitized"
  | _ => fail "reserved Search Attribute outbound command changed family"

  let sticky ← getOk "reserved Search Attribute sticky advance failed" <|
    Registered.advanceSession "payments" started.session
      continueAsNewReservedDeltaTask
  let replayed ← getOk "reserved Search Attribute full replay failed" <|
    Engine.run "payments" reservedSearchTypedContinuingRegistration.frontend
      continueAsNewReservedFullTask
  expect (sticky.completion.intents.map commandKind == #[.terminal] &&
      replayed.completion.intents.map commandKind == #[.terminal] &&
      sticky.matchedCommands.map (·.eventId) == #[5, 6] &&
      replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "reserved Search Attribute replay did not match sanitized history"
  let stickyAttributes ← continuedAttributes sticky.completion.intents
    "sticky reserved Search Attribute Continue-As-New"
  let replayedAttributes ← continuedAttributes replayed.completion.intents
    "full-replay reserved Search Attribute Continue-As-New"
  expectTypedContinueInput stickyAttributes "reserved-after-timer"
    "sticky reserved Search Attribute Continue-As-New"
  expectTypedContinueInput replayedAttributes "reserved-after-timer"
    "full-replay reserved Search Attribute Continue-As-New"
  expectReservedSearchAttributeInherited stickyAttributes
    "sticky reserved Search Attribute Continue-As-New"
  expectReservedSearchAttributeInherited replayedAttributes
    "full-replay reserved Search Attribute Continue-As-New"
  let stickyBytes ← encodedCommands
    "sticky reserved Search Attribute Continue-As-New did not encode"
    sticky.completion.commands
  let replayedBytes ← encodedCommands
    "replayed reserved Search Attribute Continue-As-New did not encode"
    replayed.completion.commands
  expect (stickyBytes == replayedBytes)
    "reserved Search Attribute Continue-As-New diverged across replay modes"

private def continueAsNewCurrentSearchUpsert :
    Command.UpsertSearchAttributes := {
  search_attributes := some {
    indexed_fields := (Std.HashMap.emptyWithCapacity 2)
      |>.insert "Tenant" (Payloads.stringPayload "current-tenant")
      |>.insert "Added" (Payloads.stringPayload "current-added")
  }
}

private def continueAsNewUpsertRecorded
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    search_attributes := continueAsNewCurrentSearchUpsert.search_attributes
  })
}

private def continueAsNewWorkflowTaskCompleted : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    sdk_metadata := some { core_used_flags := #[2] }
  })
}

private def delayedTypedContinuingWorkflow (_ : Unit) : Workflow String := do
  Workflow.upsertSearchAttributes continueAsNewCurrentSearchUpsert
  let resolution ← Timer.sleep timerAttributes
  unless resolution == .fired do
    Workflow.failMessage "Continue-As-New Timer did not fire"
  Workflow.continueAsNewTyped continueAsNewDefinition "after-timer"

private def delayedTypedContinuingRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := delayedTypedContinuingWorkflow
}

private def continueAsNewInitialHistory : Array Event := #[
  continueAsNewWorkflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_001_000 7
]

private def continueAsNewDeltaHistory : Array Event := #[
  continueAsNewWorkflowTaskCompleted,
  continueAsNewUpsertRecorded 5 4,
  timerStarted 6 4,
  timerFired 7 6,
  workflowTaskScheduled 8,
  workflowTaskStarted 9 8 1_700_001_100 8
]

private def continueAsNewInitialTask : Engine.WorkflowTask :=
  onContinueAsNewTaskQueue (task continueAsNewInitialHistory 3)

private def continueAsNewDeltaTask : Engine.WorkflowTask :=
  let current := task continueAsNewDeltaHistory 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def continueAsNewFullTask : Engine.WorkflowTask :=
  let current := task
    (continueAsNewInitialHistory ++ continueAsNewDeltaHistory) 9
  onContinueAsNewTaskQueue { current with previous_started_event_id := 3 }

private def expectCurrentSearchAttributes
    (attributes : Command.ContinueAsNewAttributes)
    (detail : String) : IO Unit := do
  let some search := attributes.search_attributes
    | fail s!"{detail}: current Search Attributes were omitted"
  let some tenant := search.indexed_fields.get? "Tenant"
    | fail s!"{detail}: merged Search Attributes omitted Tenant"
  let some region := search.indexed_fields.get? "Region"
    | fail s!"{detail}: merged Search Attributes omitted Region"
  let some added := search.indexed_fields.get? "Added"
    | fail s!"{detail}: merged Search Attributes omitted Added"
  expect (search.indexed_fields.size == 3 &&
      tenant.data == (Payloads.stringPayload "current-tenant").data &&
      region.data == (Payloads.stringPayload "start-region").data &&
      added.data == (Payloads.stringPayload "current-added").data)
    s!"{detail}: current Search Attributes were not merged exactly"

private def expectDelayedContinueAttributes
    (attributes : Command.ContinueAsNewAttributes)
    (detail : String) : IO Unit := do
  expect (attributes.workflow_type.map (·.name) ==
      some "NextTypedWorkflow" &&
      attributes.task_queue.map (·.name) == some "" &&
      attributes.task_queue.map (·.kind) ==
        some Temporal.Proto.taskQueueKindNormal &&
      attributes.workflow_run_timeout.isNone &&
      attributes.workflow_task_timeout.isNone &&
      attributes.backoff_start_interval.isNone && attributes.header.isNone &&
      attributes.initiator == .CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED &&
      attributes.failure.isNone && attributes.last_completion_result.isNone &&
      attributes.cron_schedule.isEmpty && attributes.inherit_build_id &&
      attributes.initial_versioning_behavior ==
        .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED)
    s!"{detail}: non-inherited Continue-As-New attributes changed"
  expectTypedContinueInput attributes "after-timer" detail
  expectStartRetryPolicy attributes.retry_policy detail
  expectStartMemo attributes.memo detail
  expectCurrentSearchAttributes attributes detail

private def testTypedContinueAsNewCurrentSearchAttributes : IO Unit := do
  let started ← getOk "typed Continue-As-New session start failed" <|
    Registered.startSession delayedTypedContinuingRegistration "payments"
      continueAsNewInitialTask
  expect (started.completion.intents.map commandKind ==
      #[.searchAttributes, .timer])
    "typed Continue-As-New setup did not emit its upsert before its Timer"
  let sticky ← getOk "typed Continue-As-New sticky advance failed" <|
    Registered.advanceSession "payments" started.session continueAsNewDeltaTask
  let replayed ← getOk "typed Continue-As-New full replay failed" <|
    Engine.run "payments" delayedTypedContinuingRegistration.frontend
      continueAsNewFullTask
  expect (sticky.completion.intents.map commandKind == #[.terminal] &&
      replayed.completion.intents.map commandKind == #[.terminal] &&
      sticky.matchedCommands.map (·.eventId) == #[5, 6] &&
      replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "typed Continue-As-New diverged across sticky and full replay"
  let stickyAttributes ← continuedAttributes sticky.completion.intents
    "sticky typed Continue-As-New"
  let replayedAttributes ← continuedAttributes replayed.completion.intents
    "full-replay typed Continue-As-New"
  expectDelayedContinueAttributes stickyAttributes
    "sticky typed Continue-As-New"
  expectDelayedContinueAttributes replayedAttributes
    "full-replay typed Continue-As-New"
  let stickyBytes ← encodedCommands
    "sticky typed Continue-As-New command did not encode"
    sticky.completion.commands
  let replayedBytes ← encodedCommands
    "full-replay typed Continue-As-New command did not encode"
    replayed.completion.commands
  expect (stickyBytes == replayedBytes)
    "sticky and full replay produced different complete Continue-As-New attributes"

private def immediateUpsertTypedContinuingWorkflow
    (_ : Unit) : Workflow String := do
  Workflow.upsertSearchAttributes continueAsNewCurrentSearchUpsert
  Workflow.continueAsNewTyped continueAsNewDefinition
    "same-activation-upsert"

private def immediateUpsertTypedContinuingRegistration :
    Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := immediateUpsertTypedContinuingWorkflow
}

private def testTypedContinueAsNewImmediateSearchAttributeUpsert : IO Unit := do
  let result ← getOk
      "same-activation upsert and typed Continue-As-New failed" <|
    Engine.run "payments"
      immediateUpsertTypedContinuingRegistration.frontend
      continueAsNewQueuedFirstTask
  expect (result.completion.intents.map commandKind ==
      #[.searchAttributes, .terminal] &&
      result.completion.commands.size == 2)
    "same-activation upsert did not remain before typed Continue-As-New"
  let some first := result.completion.intents[0]?
    | fail "same-activation Search Attribute upsert was omitted"
  match first with
  | .upsertSearchAttributes attributes =>
      let some search := attributes.search_attributes
        | fail "same-activation Search Attribute upsert lost its fields"
      expect (search.indexed_fields.contains "Tenant" &&
          search.indexed_fields.contains "Added")
        "same-activation Search Attribute upsert changed its fields"
  | _ => fail "same-activation Search Attribute upsert changed family"
  let some second := result.completion.intents[1]?
    | fail "same-activation typed Continue-As-New was omitted"
  let attributes ← match second with
    | .continueAsNew attributes => pure attributes
    | _ => fail "same-activation typed Continue-As-New changed family"
  expectTypedContinueInput attributes "same-activation-upsert"
    "same-activation typed Continue-As-New"
  expectStartRetryPolicy attributes.retry_policy
    "same-activation typed Continue-As-New"
  expectStartMemo attributes.memo
    "same-activation typed Continue-As-New"
  expectCurrentSearchAttributes attributes
    "same-activation typed Continue-As-New"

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

private def fiberReadinessWorkflow : StatefulWorkflowStart Bool String := {
  state := false
  workflow := do
    let child ← Fiber.spawn stringCodec do
      WorkflowState.await id
      pure "ready"
    let pending ← Fiber.isFinished child
    WorkflowState.set true
    Workflow.yieldNow
    let completed ← Fiber.isFinished child
    let _ ← Fiber.joinOrFail child
    let joined ← Fiber.isFinished child
    let failed ← Fiber.spawn unitCodec (Workflow.failMessage "expected failure")
    Workflow.yieldNow
    let failureReady ← Fiber.isFinished failed
    let _ ← Fiber.join failed
    let failureJoined ← Fiber.isFinished failed
    pure s!"{pending}:{completed}:{joined}:{failureReady}:{failureJoined}"
}

private def fiberReadinessRegistration :
    StatefulRegistered Unit Bool String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => fiberReadinessWorkflow
}

private def firstCompletedFiberWorkflow : StatefulWorkflow Bool String := do
  let left ← Fiber.spawn stringCodec do
    WorkflowState.await id
    pure "left"
  let right ← Fiber.spawn stringCodec (pure "right")
  let winner ← Fiber.joinFirst left right
  let selected ← match winner with
    | .right (.completed value) => pure value
    | _ => Workflow.failMessage "Fiber.joinFirst selected the wrong fiber"
  WorkflowState.set true
  let loser ← Fiber.joinOrFail left
  pure s!"{selected}:{loser}"

private def reusablePromiseWorkflow (_ : Unit) : Workflow String := do
  let (future, resolver) ← Promise.create stringCodec
  let pending ← Promise.isReady future
  let first ← Fiber.spawn stringCodec (Promise.awaitOrFail future)
  let second ← Fiber.spawn stringCodec (Promise.awaitOrFail future)
  Workflow.yieldNow
  Promise.resolve resolver "settled"
  let ready ← Promise.isReady future
  let firstValue ← Fiber.joinOrFail first
  let secondValue ← Fiber.joinOrFail second
  let later ← Promise.awaitOrFail future
  pure s!"{pending}:{ready}:{firstValue}:{secondValue}:{later}"

private def failedPromiseWorkflow (_ : Unit) : Workflow String := do
  let (future, resolver) ← Promise.create stringCodec
  let waiter ← Fiber.spawn stringCodec do
    match ← Promise.await future with
    | .failed failure => pure failure.«message»
    | .completed _ => Workflow.failMessage "failed promise completed"
  Promise.fail resolver { «message» := "promised failure" }
  let waited ← Fiber.joinOrFail waiter
  let later ← match ← Promise.await future with
    | .failed failure => pure failure.«message»
    | .completed _ => Workflow.failMessage "failed promise later completed"
  pure s!"{waited}:{later}"

private def selectedPromiseWorkflow (_ : Unit) : Workflow String := do
  let (left, leftResolver) ← Promise.create stringCodec
  let (right, rightResolver) ← Promise.create stringCodec
  let selector ← Fiber.spawn stringCodec do
    match ← Promise.awaitFirst left right with
    | .right (.completed value) => pure value
    | _ => Workflow.failMessage "Promise.awaitFirst selected the wrong future"
  Workflow.yieldNow
  Promise.resolve rightResolver "right"
  let selected ← Fiber.joinOrFail selector
  Promise.resolve leftResolver "left"
  let loser ← Promise.awaitOrFail left
  pure s!"{selected}:{loser}"

private def readyPromiseTieWorkflow (_ : Unit) : Workflow String := do
  let (left, leftResolver) ← Promise.create stringCodec
  let (right, rightResolver) ← Promise.create stringCodec
  Promise.resolve rightResolver "right"
  Promise.resolve leftResolver "left"
  let selected ← match ← Promise.awaitFirst left right with
    | .left (.completed value) => pure value
    | _ => Workflow.failMessage "Promise ready tie ignored left order"
  let loser ← Promise.awaitOrFail right
  pure s!"{selected}:{loser}"

private def selectedAnyPromiseWorkflow (_ : Unit) : Workflow String := do
  let (first, firstResolver) ← Promise.create stringCodec
  let (second, secondResolver) ← Promise.create stringCodec
  let (third, thirdResolver) ← Promise.create stringCodec
  let selector ← Fiber.spawn stringCodec do
    let selected ← Promise.awaitAny [first, second, third]
    match selected.index, selected.exit with
    | 1, .completed value => pure value
    | _, _ => Workflow.failMessage "Promise.awaitAny selected the wrong future"
  Workflow.yieldNow
  Promise.resolve secondResolver "second"
  let selected ← Fiber.joinOrFail selector
  Promise.resolve firstResolver "first"
  Promise.resolve thirdResolver "third"
  let firstValue ← Promise.awaitOrFail first
  let thirdValue ← Promise.awaitOrFail third
  pure s!"{selected}:{firstValue}:{thirdValue}"

private def readyAnyPromiseTieWorkflow (_ : Unit) : Workflow String := do
  let (first, firstResolver) ← Promise.create stringCodec
  let (second, secondResolver) ← Promise.create stringCodec
  let (third, thirdResolver) ← Promise.create stringCodec
  Promise.resolve thirdResolver "third"
  Promise.resolve secondResolver "second"
  Promise.resolve firstResolver "first"
  let selected ← Promise.awaitAny [first, second, third]
  match selected.index, selected.exit with
  | 0, .completed value => pure value
  | _, _ => Workflow.failMessage "Promise.awaitAny ready tie ignored list order"

private def mixedSelectorPromiseWorkflow (_ : Unit) : Workflow String := do
  let receiveChannel ← Channel.create stringCodec
  let sendChannel ← Channel.create stringCodec 1
  Channel.send sendChannel "buffered"
  let (future, resolver) ← Promise.create stringCodec
  let selectedFiber ← Fiber.spawn stringCodec do
    Selector.select [
      .receive receiveChannel fun value => pure s!"receive:{value}",
      .send sendChannel "stale" (pure "send"),
      .promise future fun exit =>
        match exit with
        | .completed value => pure s!"promise:{value}"
        | .failed failure => Workflow.fail failure
    ]
  Workflow.yieldNow
  Promise.resolve resolver "settled"
  let selected ← Fiber.joinOrFail selectedFiber
  let staleReceiver ← Channel.trySend receiveChannel "unexpected"
  let buffered ← Channel.receive sendChannel
  let staleSender ← Channel.tryReceive sendChannel
  pure s!"{selected}:{staleReceiver}:{buffered}:{staleSender.isNone}"

private def mixedSelectorReadyOrderWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec 1
  let (future, resolver) ← Promise.create stringCodec
  Promise.resolve resolver "promise"
  Channel.send channel "channel"
  let selected ← Selector.select [
    .receive channel fun value => pure s!"receive:{value}",
    .promise future fun exit =>
      match exit with
      | .completed value => pure s!"promise:{value}"
      | .failed failure => Workflow.fail failure
  ]
  let futureValue ← Promise.awaitOrFail future
  pure s!"{selected}:{futureValue}"

private def mixedSelectorSendWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec
  let (future, resolver) ← Promise.create stringCodec
  Promise.resolve resolver "promise"
  let receiver ← Fiber.spawn stringCodec (Channel.receive channel)
  let selected ← Selector.select [
    .send channel "sent" (pure "send"),
    .promise future fun exit =>
      match exit with
      | .completed value => pure s!"promise:{value}"
      | .failed failure => Workflow.fail failure
  ]
  let received ← Fiber.joinOrFail receiver
  let futureValue ← Promise.awaitOrFail future
  pure s!"{selected}:{received}:{futureValue}"

private def mixedSelectorParkedSendWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec
  let (future, resolver) ← Promise.create stringCodec
  let selectedFiber ← Fiber.spawn stringCodec do
    Selector.select [
      .promise future fun exit =>
        match exit with
        | .completed value => pure s!"promise:{value}"
        | .failed failure => Workflow.fail failure,
      .send channel "sent" (pure "send")
    ]
  Workflow.yieldNow
  let received ← Channel.receive channel
  Promise.resolve resolver "settled"
  let selected ← Fiber.joinOrFail selectedFiber
  let futureValue ← Promise.awaitOrFail future
  pure s!"{selected}:{received}:{futureValue}"

private def mixedSelectorDefaultWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec
  let (future, _) ← Promise.create stringCodec
  let selected ← Selector.select [
    .receive channel fun value => pure s!"receive:{value}",
    .promise future fun _ => pure "promise",
    .otherwise (pure "default")
  ]
  let staleReceiver ← Channel.trySend channel "unexpected"
  pure s!"{selected}:{staleReceiver}"

private def reusablePromiseRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := reusablePromiseWorkflow
}

private def failedPromiseRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := failedPromiseWorkflow
}

private def selectedPromiseRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := selectedPromiseWorkflow
}

private def readyPromiseTieRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := readyPromiseTieWorkflow
}

private def selectedAnyPromiseRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := selectedAnyPromiseWorkflow
}

private def readyAnyPromiseTieRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := readyAnyPromiseTieWorkflow
}

private def mixedSelectorPromiseRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mixedSelectorPromiseWorkflow
}

private def mixedSelectorReadyOrderRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mixedSelectorReadyOrderWorkflow
}

private def mixedSelectorSendRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mixedSelectorSendWorkflow
}

private def mixedSelectorParkedSendRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mixedSelectorParkedSendWorkflow
}

private def mixedSelectorDefaultRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := mixedSelectorDefaultWorkflow
}

private def completedFiberTieWorkflow (_ : Unit) : Workflow String := do
  let right ← Fiber.spawn stringCodec (pure "right")
  let left ← Fiber.spawn stringCodec (pure "left")
  Workflow.yieldNow
  let winner ← Fiber.joinFirst left right
  let selected ← match winner with
    | .left (.completed value) => pure value
    | _ => Workflow.failMessage "Fiber.joinFirst did not use argument order"
  let loser ← Fiber.joinOrFail right
  pure s!"{selected}:{loser}"

private def failedFirstFiberWorkflow (_ : Unit) : Workflow String := do
  let left ← Fiber.spawn stringCodec
    (Workflow.failMessage "selected child failure")
  let right ← Fiber.spawn stringCodec (pure "right")
  let winner ← Fiber.joinFirst left right
  let selected ← match winner with
    | .left (.failed failure) => pure failure.«message»
    | _ => Workflow.failMessage "Fiber.joinFirst lost the winning failure"
  let loser ← Fiber.joinOrFail right
  pure s!"{selected}:{loser}"

private def joinedAnyFiberWorkflow : StatefulWorkflow Bool String := do
  let first ← Fiber.spawn stringCodec do
    WorkflowState.await id
    pure "first"
  let second ← Fiber.spawn stringCodec do
    WorkflowState.await id
    pure "second"
  let third ← Fiber.spawn stringCodec (pure "third")
  let selected ← Fiber.joinAny [first, second, third]
  let winner ← match selected.index, selected.exit with
    | 2, .completed value => pure value
    | _, _ => Workflow.failMessage "Fiber.joinAny selected the wrong child"
  WorkflowState.set true
  let firstValue ← Fiber.joinOrFail first
  let secondValue ← Fiber.joinOrFail second
  pure s!"{winner}:{firstValue}:{secondValue}"

private def joinedAnyFiberRegistration : StatefulRegistered Unit Bool String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => { state := false, workflow := joinedAnyFiberWorkflow }
}

private def firstCompletedFiberRegistration : StatefulRegistered Unit Bool String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => { state := false, workflow := firstCompletedFiberWorkflow }
}

private def completedFiberTieRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := completedFiberTieWorkflow
}

private def failedFirstFiberRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := failedFirstFiberWorkflow
}

private def expectCompletedString
    (label expected : String) (registration : Registered Unit String) : IO Unit := do
  let result ← getOk label <|
    Engine.run "payments" registration.frontend firstTask
  let some terminal := result.completion.intents.back?
    | fail s!"{label} omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail s!"{label} omitted its result"
      match stringCodec.decode payloads with
      | .ok value => expect (value == expected) s!"{label} returned {value}"
      | .error error => fail s!"{label} result was invalid: {repr error}"
  | _ => fail s!"{label} selected the wrong root terminal"

private def testDeterministicPromises : IO Unit := do
  expectCompletedString "reusable deterministic Promise"
    "false:true:settled:settled:settled" reusablePromiseRegistration
  expectCompletedString "failed deterministic Promise"
    "promised failure:promised failure" failedPromiseRegistration
  expectCompletedString "parked Promise selection"
    "right:left" selectedPromiseRegistration
  expectCompletedString "ready Promise selection tie"
    "left:right" readyPromiseTieRegistration
  expectCompletedString "parked Promise list selection"
    "second:first:third" selectedAnyPromiseRegistration
  expectCompletedString "ready Promise list selection tie"
    "first" readyAnyPromiseTieRegistration

private def testMixedSelector : IO Unit := do
  expectCompletedString "parked mixed selector Promise winner"
    "promise:settled:false:buffered:true" mixedSelectorPromiseRegistration
  expectCompletedString "mixed selector ready order"
    "receive:channel:promise" mixedSelectorReadyOrderRegistration
  expectCompletedString "mixed selector send winner"
    "send:sent:promise" mixedSelectorSendRegistration
  expectCompletedString "parked mixed selector send winner"
    "send:sent:settled" mixedSelectorParkedSendRegistration
  expectCompletedString "mixed selector default"
    "default:false" mixedSelectorDefaultRegistration

private def testFiberJoinFirst : IO Unit := do
  let first ← getOk "Fiber.joinFirst completion race" <|
    Engine.run "payments" firstCompletedFiberRegistration.frontend firstTask
  let some firstTerminal := first.completion.intents.back?
    | fail "Fiber.joinFirst completion race omitted root completion"
  match firstTerminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "Fiber.joinFirst completion race omitted its result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "right:left")
            s!"Fiber.joinFirst completion race returned {value}"
      | .error error =>
          fail s!"Fiber.joinFirst completion race result was invalid: {repr error}"
  | _ => fail "Fiber.joinFirst completion race selected the wrong root terminal"
  expectCompletedString "Fiber.joinFirst completed tie" "left:right"
    completedFiberTieRegistration
  expectCompletedString "Fiber.joinFirst failure race"
    "selected child failure:right" failedFirstFiberRegistration
  let selected ← getOk "Fiber.joinAny completion race" <|
    Engine.run "payments" joinedAnyFiberRegistration.frontend firstTask
  let some terminal := selected.completion.intents.back?
    | fail "Fiber.joinAny completion race omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "Fiber.joinAny completion race omitted its result"
      match stringCodec.decode payloads with
      | .ok value =>
          expect (value == "third:first:second")
            s!"Fiber.joinAny completion race returned {value}"
      | .error error => fail s!"Fiber.joinAny result was invalid: {repr error}"
  | _ => fail "Fiber.joinAny selected the wrong root terminal"

private def mutexOrderWorkflow : StatefulWorkflowStart (List String) String := {
  state := []
  workflow := do
    let mutex ← Mutex.create
    let initiallyLocked ← Mutex.isLocked mutex
    Mutex.lock mutex
    let owned ← Mutex.isLocked mutex
    let first ← Fiber.spawn unitCodec do
      Mutex.lock mutex
      WorkflowState.modify (· ++ ["first"])
      Mutex.unlock mutex
    let second ← Fiber.spawn unitCodec do
      Mutex.lock mutex
      WorkflowState.modify (· ++ ["second"])
      Mutex.unlock mutex
    let busy ← Mutex.tryLock mutex
    Mutex.unlock mutex
    let _ ← Fiber.joinOrFail first
    let _ ← Fiber.joinOrFail second
    let free ← Mutex.tryLock mutex
    Mutex.unlock mutex
    let released ← Mutex.isLocked mutex
    let order ← WorkflowState.get
    pure s!"{initiallyLocked}:{owned}:{released}:{busy}:{free}:{String.intercalate ":" order}"
}

private def mutexOwnerFailureWorkflow : StatefulWorkflowStart Bool String := {
  state := false
  workflow := do
    let mutex ← Mutex.create
    let owner ← Fiber.spawn stringCodec do
      Mutex.lock mutex
      WorkflowState.await id
      Workflow.failMessage "owner failed"
    let waiter ← Fiber.spawn stringCodec do
      Mutex.lock mutex
      Mutex.unlock mutex
      pure "waiter acquired"
    WorkflowState.set true
    let failure ← match ← Fiber.join owner with
      | .failed failure => pure failure.«message»
      | .completed _ => Workflow.failMessage "mutex owner unexpectedly completed"
    let acquired ← Fiber.joinOrFail waiter
    pure s!"{failure}:{acquired}"
}

private def mutexOrderRegistration :
    StatefulRegistered Unit (List String) String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => mutexOrderWorkflow
}

private def mutexOwnerFailureRegistration :
    StatefulRegistered Unit Bool String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => mutexOwnerFailureWorkflow
}

private def expectStatefulCompletedString {State : Type}
    (label expected : String)
    (frontend : Engine.Frontend State
      (Deterministic.Error RegistrationError)) : IO Unit := do
  let result ← getOk label <| Engine.run "payments" frontend firstTask
  let some terminal := result.completion.intents.back?
    | fail s!"{label} omitted root completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail s!"{label} omitted its result"
      match stringCodec.decode payloads with
      | .ok value => expect (value == expected) s!"{label} returned {value}"
      | .error error => fail s!"{label} result was invalid: {repr error}"
  | _ => fail s!"{label} selected the wrong root terminal"

private def testDeterministicMutex : IO Unit := do
  expectStatefulCompletedString "deterministic mutex FIFO"
    "false:true:false:false:true:first:second" mutexOrderRegistration.frontend
  expectStatefulCompletedString "mutex owner failure handoff"
    "owner failed:waiter acquired" mutexOwnerFailureRegistration.frontend

private def semaphoreOrderWorkflow :
    StatefulWorkflowStart (List String) String := {
  state := []
  workflow := do
    let semaphore ← Semaphore.create 3
    Semaphore.acquire semaphore 2
    let heavy ← Fiber.spawn unitCodec do
      Semaphore.acquire semaphore 2
      WorkflowState.modify (· ++ ["heavy"])
      Semaphore.release semaphore 2
    let light ← Fiber.spawn unitCodec do
      Semaphore.acquire semaphore 1
      WorkflowState.modify (· ++ ["light"])
      Semaphore.release semaphore 1
    let busy ← Semaphore.tryAcquire semaphore 1
    WorkflowState.modify (· ++ ["release"])
    Semaphore.release semaphore 2
    let _ ← Fiber.joinOrFail heavy
    let _ ← Fiber.joinOrFail light
    let free ← Semaphore.tryAcquire semaphore 3
    Semaphore.release semaphore 3
    let order ← WorkflowState.get
    pure s!"{busy}:{free}:{String.intercalate ":" order}"
}

private def semaphoreOwnerFailureWorkflow :
    StatefulWorkflowStart Bool String := {
  state := false
  workflow := do
    let semaphore ← Semaphore.create 2
    let owner ← Fiber.spawn stringCodec do
      Semaphore.acquire semaphore 2
      WorkflowState.await id
      Workflow.failMessage "permit owner failed"
    let waiter ← Fiber.spawn stringCodec do
      Semaphore.acquire semaphore 2
      Semaphore.release semaphore 2
      pure "waiter admitted"
    WorkflowState.set true
    let failure ← match ← Fiber.join owner with
      | .failed failure => pure failure.«message»
      | .completed _ => Workflow.failMessage "permit owner unexpectedly completed"
    let admitted ← Fiber.joinOrFail waiter
    pure s!"{failure}:{admitted}"
}

private def semaphoreOrderRegistration :
    StatefulRegistered Unit (List String) String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => semaphoreOrderWorkflow
}

private def semaphoreOwnerFailureRegistration :
    StatefulRegistered Unit Bool String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => semaphoreOwnerFailureWorkflow
}

private def testDeterministicSemaphore : IO Unit := do
  expectStatefulCompletedString "weighted semaphore FIFO"
    "false:true:release:heavy:light" semaphoreOrderRegistration.frontend
  expectStatefulCompletedString "semaphore owner failure reclamation"
    "permit owner failed:waiter admitted"
    semaphoreOwnerFailureRegistration.frontend

private def waitGroupWorkflow (_ : Unit) : Workflow String := do
  let waitGroup ← WaitGroup.create 2
  let first ← Fiber.spawn stringCodec do
    Workflow.yieldNow
    WaitGroup.done waitGroup
    pure "first"
  let second ← Fiber.spawn stringCodec do
    WaitGroup.done waitGroup
    pure "second"
  WaitGroup.wait waitGroup
  let firstValue ← Fiber.joinOrFail first
  let secondValue ← Fiber.joinOrFail second
  pure s!"{firstValue}:{secondValue}"

private def reusableWaitGroupWorkflow (_ : Unit) : Workflow String := do
  let waitGroup ← WaitGroup.create 1
  let left ← Fiber.spawn stringCodec do
    WaitGroup.wait waitGroup
    pure "left"
  let right ← Fiber.spawn stringCodec do
    WaitGroup.wait waitGroup
    pure "right"
  Workflow.yieldNow
  WaitGroup.done waitGroup
  let leftValue ← Fiber.joinOrFail left
  let rightValue ← Fiber.joinOrFail right
  WaitGroup.add waitGroup
  let final ← Fiber.spawn stringCodec do
    WaitGroup.done waitGroup
    pure "reused"
  WaitGroup.wait waitGroup
  let finalValue ← Fiber.joinOrFail final
  pure s!"{leftValue}:{rightValue}:{finalValue}"

private def managedWaitGroupWorkflow (_ : Unit) : Workflow String := do
  let waitGroup ← WaitGroup.create
  let failed ← WaitGroup.spawn waitGroup stringCodec do
    Workflow.failMessage "managed failure"
  let completed ← WaitGroup.spawn waitGroup stringCodec do
    Workflow.yieldNow
    pure "completed"
  WaitGroup.wait waitGroup
  let failedMessage ← match ← Fiber.join failed with
    | .failed failure => pure failure.«message»
    | .completed _ => Workflow.failMessage "managed failing child completed"
  let completedValue ← Fiber.joinOrFail completed
  pure s!"{failedMessage}:{completedValue}"

private def waitGroupRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := waitGroupWorkflow
}

private def reusableWaitGroupRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := reusableWaitGroupWorkflow
}

private def managedWaitGroupRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := managedWaitGroupWorkflow
}

private def testDeterministicWaitGroup : IO Unit := do
  expectCompletedString "wait group fan-in" "first:second"
    waitGroupRegistration
  expectCompletedString "wait group waiter fan-out and reuse"
    "left:right:reused" reusableWaitGroupRegistration
  expectCompletedString "managed wait group child settlement"
    "managed failure:completed" managedWaitGroupRegistration

private def rendezvousChannelWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec
  let empty ← Channel.tryReceive channel
  let early ← Channel.trySend channel "early"
  let receiver ← Fiber.spawn stringCodec (Channel.receive channel)
  let delivered ← Channel.trySend channel "ready"
  let value ← Fiber.joinOrFail receiver
  pure s!"{empty.isNone}:{early}:{delivered}:{value}"

private def bufferedChannelWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec 2
  Channel.send channel "first"
  Channel.send channel "second"
  let buffered ← Channel.length channel
  let full ← Channel.trySend channel "barged"
  let sender ← Fiber.spawn unitCodec (Channel.send channel "third")
  let withBlockedSender ← Channel.length channel
  let first ← Channel.receive channel
  let afterReceive ← Channel.length channel
  let _ ← Fiber.joinOrFail sender
  let second ← Channel.receive channel
  let third ← Channel.receive channel
  let drained ← Channel.length channel
  let empty ← Channel.tryReceive channel
  pure s!"{buffered}:{withBlockedSender}:{afterReceive}:{drained}:{full}:{first}:{second}:{third}:{empty.isNone}"

private def rendezvousChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := rendezvousChannelWorkflow
}

private def bufferedChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := bufferedChannelWorkflow
}

private def testDeterministicChannels : IO Unit := do
  expectCompletedString "rendezvous channel" "true:false:true:ready"
    rendezvousChannelRegistration
  expectCompletedString "buffered channel"
    "2:3:2:0:false:first:second:third:true"
    bufferedChannelRegistration

private def selectedRendezvousChannelWorkflow (_ : Unit) : Workflow String := do
  let left ← Channel.create stringCodec
  let right ← Channel.create stringCodec
  let rightSender ← Fiber.spawn unitCodec do
    Workflow.yieldNow
    Channel.send right "right"
  let winner ← Channel.receiveFirst left right
  let _ ← Fiber.joinOrFail rightSender
  let leftSender ← Fiber.spawn unitCodec (Channel.send left "left")
  let loser ← Channel.receive left
  let _ ← Fiber.joinOrFail leftSender
  match winner with
  | .right value => pure s!"{value}:{loser}"
  | .left _ => Workflow.failMessage "left channel won before it was readable"

private def selectedBufferedChannelWorkflow (_ : Unit) : Workflow String := do
  let left ← Channel.create stringCodec 1
  let right ← Channel.create stringCodec 1
  Channel.send right "right"
  Channel.send left "left"
  let winner ← Channel.receiveFirst left right
  let loser ← Channel.receive right
  match winner with
  | .left value => pure s!"{value}:{loser}"
  | .right _ => Workflow.failMessage "channel tie ignored left argument order"

private def selectedAnyChannelWorkflow (_ : Unit) : Workflow String := do
  let first ← Channel.create stringCodec
  let second ← Channel.create stringCodec
  let third ← Channel.create stringCodec
  let sender ← Fiber.spawn unitCodec do
    Workflow.yieldNow
    Channel.send second "second"
  let selected ← Channel.receiveAny [first, second, third]
  let _ ← Fiber.joinOrFail sender
  let firstSender ← Fiber.spawn unitCodec (Channel.send first "first")
  let thirdSender ← Fiber.spawn unitCodec (Channel.send third "third")
  let firstValue ← Channel.receive first
  let thirdValue ← Channel.receive third
  let _ ← Fiber.joinOrFail firstSender
  let _ ← Fiber.joinOrFail thirdSender
  if selected.index == 1 then
    pure s!"{selected.value}:{firstValue}:{thirdValue}"
  else Workflow.failMessage "Channel.receiveAny selected the wrong channel"

private def readyAnyChannelTieWorkflow (_ : Unit) : Workflow String := do
  let first ← Channel.create stringCodec 1
  let second ← Channel.create stringCodec 1
  let third ← Channel.create stringCodec 1
  Channel.send third "third"
  Channel.send second "second"
  Channel.send first "first"
  let selected ← Channel.receiveAny [first, second, third]
  if selected.index == 0 then pure selected.value
  else Workflow.failMessage "Channel.receiveAny ready tie ignored list order"

private def selectedRendezvousChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := selectedRendezvousChannelWorkflow
}

private def selectedBufferedChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := selectedBufferedChannelWorkflow
}

private def selectedAnyChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := selectedAnyChannelWorkflow
}

private def readyAnyChannelTieRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := readyAnyChannelTieWorkflow
}

private def testChannelReceiveFirst : IO Unit := do
  expectCompletedString "parked channel selection" "right:left"
    selectedRendezvousChannelRegistration
  expectCompletedString "ready channel selection tie" "left:right"
    selectedBufferedChannelRegistration
  expectCompletedString "parked channel list selection" "second:first:third"
    selectedAnyChannelRegistration
  expectCompletedString "ready channel list selection tie" "first"
    readyAnyChannelTieRegistration

private def closedBufferedChannelWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec 2
  Channel.send channel "first"
  Channel.send channel "second"
  Channel.close channel
  let sendStatus ← Channel.trySendStatus channel "late"
  let first ← Channel.receiveOrClosed channel
  let second ← Channel.receiveOrClosed channel
  let terminal ← Channel.receiveOrClosed channel
  let poll ← Channel.poll channel
  let sendClosed := sendStatus == .closed
  let pollClosed := match poll with | .closed => true | _ => false
  pure s!"{sendClosed}:{first.getD "missing"}:{second.getD "missing"}:{terminal.isNone}:{pollClosed}"

private def closedBlockedChannelWorkflow (_ : Unit) : Workflow String := do
  let receiveChannel ← Channel.create stringCodec
  let sendChannel ← Channel.create stringCodec
  let receiver ← Fiber.spawn stringCodec do
    match ← Channel.receiveOrClosed receiveChannel with
    | some value => pure value
    | none => pure "receiver closed"
  let sender ← Fiber.spawn unitCodec (Channel.send sendChannel "blocked")
  Channel.close receiveChannel
  Channel.close sendChannel
  let received ← Fiber.joinOrFail receiver
  let sendFailure ← match ← Fiber.join sender with
    | .failed failure => pure failure.«message»
    | .completed _ => Workflow.failMessage "closed blocked sender completed"
  pure s!"{received}:{sendFailure}"

private def closedBufferedChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := closedBufferedChannelWorkflow
}

private def closedBlockedChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := closedBlockedChannelWorkflow
}

private def testChannelClose : IO Unit := do
  expectCompletedString "closed buffered channel"
    "true:first:second:true:true" closedBufferedChannelRegistration
  expectCompletedString "closed blocked channel"
    "receiver closed:cannot send on closed channel 2"
    closedBlockedChannelRegistration

private def timedChannelWorkflow (mode : String) (_ : Unit) : Workflow String := do
  let channel ← Channel.create stringCodec (if mode == "immediate" then 1 else 0)
  if mode == "immediate" then Channel.send channel "buffered"
  if mode == "closed" then Channel.close channel
  let sender ← if mode == "channel" then
      Fiber.spawn unitCodec do
        Workflow.yieldNow
        Channel.send channel "delivered"
    else Fiber.spawn unitCodec (pure ())
  let outcome ← Channel.receiveFor channel { seconds := 10 }
  let _ ← Fiber.joinOrFail sender
  let lateSend ← if mode == "timeout" then
      Channel.trySend channel "late"
    else pure false
  let rendered := match outcome with
    | .value value => s!"value:{value}"
    | .closed => "closed"
    | .timedOut => "timedOut"
    | .canceled => "canceled"
  pure s!"{rendered}:{lateSend}"

private def timedChannelRegistration (mode : String) : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := timedChannelWorkflow mode
}

private def testTimedChannelReceive : IO Unit := do
  let immediate ← getOk "immediate timed Channel receive failed" <|
    Engine.run "payments" (timedChannelRegistration "immediate").frontend
      firstTask
  expect (immediate.completion.intents.map commandKind == #[.terminal] &&
      immediate.finalStore.timers.isEmpty)
    "ready timed Channel receive allocated a Timer"
  expectCompletedString "immediate timed Channel receive"
    "value:buffered:false" (timedChannelRegistration "immediate")
  expectCompletedString "closed timed Channel receive"
    "closed:false" (timedChannelRegistration "closed")

  let channelWin ← getOk "Channel-winning timed receive failed" <|
    Engine.run "payments" (timedChannelRegistration "channel").frontend
      firstTask
  let some channelScheduler := channelWin.finalState.scheduler
    | fail "Channel-winning timed receive lost its scheduler"
  expect (channelWin.completion.intents.map commandKind == #[.terminal] &&
      channelScheduler.operationWaitCount == 0)
    "Channel-winning timed receive leaked its timeout waiter"
  expectCompletedString "Channel-winning timed receive"
    "value:delivered:false" (timedChannelRegistration "channel")

  let timeoutInitial ← getOk "timed Channel receive start failed" <|
    Engine.run "payments" (timedChannelRegistration "timeout").frontend
      firstTask
  match timeoutInitial.completion.intents[0]? with
  | some (Command.Intent.startTimer attributes) =>
      expect (attributes.timer_id == "temporal-lean-timer-1")
        "timed Channel receive changed its durable Timer identity"
  | _ => fail "timed Channel receive omitted its timeout Timer"
  let timeoutTask := {
    task #[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000 7,
      workflowTaskCompleted 4 2 3,
      timerStarted 5 4 "temporal-lean-timer-1",
      timerFired 6 5 "temporal-lean-timer-1",
      workflowTaskScheduled 7,
      workflowTaskStarted 8 7 1_700_000_100 8
    ] 8 with previous_started_event_id := 3
  }
  let timeout ← getOk "timed Channel receive replay failed" <|
    Engine.run "payments" (timedChannelRegistration "timeout").frontend
      timeoutTask
  let some timeoutScheduler := timeout.finalState.scheduler
    | fail "timed Channel receive replay lost its scheduler"
  expect (timeoutScheduler.operationWaitCount == 0)
    "Timer-winning Channel receive retained its Timer waiter"
  let some terminal := timeout.completion.intents.back?
    | fail "Timer-winning Channel receive omitted completion"
  match terminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "Timer-winning Channel receive omitted result"
      match stringCodec.decode payloads with
      | .ok "timedOut:false" => pure ()
      | .ok value => fail s!"Timer-winning Channel receive returned {value}"
      | .error error => fail s!"timed Channel result was invalid: {repr error}"
  | _ => fail "Timer-winning Channel receive selected the wrong terminal"

  let canceledTask := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    cancellationRequestedAt 3 "timed channel cancellation",
    workflowTaskStarted 4 2 1_700_000_000 7
  ] 4
  let canceled ← getOk "canceled timed Channel receive failed" <|
    Engine.run "payments" (timedChannelRegistration "canceled").frontend
      canceledTask
  let some canceledScheduler := canceled.finalState.scheduler
    | fail "canceled timed Channel receive lost its scheduler"
  expect (canceledScheduler.operationWaitCount == 0)
    "canceled timed Channel receive leaked its race"
  let some canceledTerminal := canceled.completion.intents.back?
    | fail "canceled timed Channel receive omitted completion"
  match canceledTerminal with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "canceled timed Channel receive omitted result"
      match stringCodec.decode payloads with
      | .ok "canceled:false" => pure ()
      | .ok value => fail s!"canceled timed Channel receive returned {value}"
      | .error error =>
          fail s!"canceled timed Channel result was invalid: {repr error}"
  | _ => fail "canceled timed Channel receive selected the wrong terminal"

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
  expectStatefulCompletedString "non-consuming Fiber readiness"
    "false:true:true:true:true" fiberReadinessRegistration.frontend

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

private def malformedChannelWorkflow (_ : Unit) : Workflow String := do
  let channel ← Channel.create rejectingStringCodec 1
  Channel.send channel "invalid"
  Channel.receive channel

private def malformedChannelRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := malformedChannelWorkflow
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

private def reentrantMutexWorkflow (_ : Unit) : Workflow Unit := do
  let mutex ← Mutex.create
  Mutex.lock mutex
  Mutex.lock mutex

private def nonOwnerMutexWorkflow (_ : Unit) : Workflow Unit := do
  let mutex ← Mutex.create
  Mutex.lock mutex
  let child ← Fiber.spawn unitCodec (Mutex.unlock mutex)
  Fiber.joinOrFail child

private def reentrantMutexRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := reentrantMutexWorkflow
}

private def nonOwnerMutexRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := nonOwnerMutexWorkflow
}

private def unheldSemaphoreReleaseWorkflow (_ : Unit) : Workflow Unit := do
  let semaphore ← Semaphore.create 2
  Semaphore.release semaphore

private def unheldSemaphoreReleaseRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := unheldSemaphoreReleaseWorkflow
}

private def invalidSemaphoreCapacityWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Semaphore.create 0

private def invalidSemaphoreWeightWorkflow (_ : Unit) : Workflow Unit := do
  let semaphore ← Semaphore.create 2
  Semaphore.acquire semaphore 3

private def invalidSemaphoreCapacityRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := invalidSemaphoreCapacityWorkflow
}

private def invalidSemaphoreWeightRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := invalidSemaphoreWeightWorkflow
}

private def zeroWaitGroupDeltaWorkflow (_ : Unit) : Workflow Unit := do
  let waitGroup ← WaitGroup.create
  WaitGroup.add waitGroup 0

private def waitGroupUnderflowWorkflow (_ : Unit) : Workflow Unit := do
  let waitGroup ← WaitGroup.create 1
  WaitGroup.done waitGroup 2

private def managedWaitGroupDoubleDoneWorkflow (_ : Unit) : Workflow Unit := do
  let waitGroup ← WaitGroup.create
  let child ← WaitGroup.spawn waitGroup unitCodec do
    WaitGroup.done waitGroup
  WaitGroup.wait waitGroup
  let _ ← Fiber.join child

private def zeroWaitGroupDeltaRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := zeroWaitGroupDeltaWorkflow
}

private def waitGroupUnderflowRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := waitGroupUnderflowWorkflow
}

private def managedWaitGroupDoubleDoneRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := managedWaitGroupDoubleDoneWorkflow
}

private def duplicatePromiseResolutionWorkflow (_ : Unit) : Workflow Unit := do
  let (_, resolver) ← Promise.create unitCodec
  Promise.resolve resolver ()
  Promise.resolve resolver ()

private def duplicatePromiseResolutionRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicatePromiseResolutionWorkflow
}

private def duplicatePromiseSelectWorkflow (_ : Unit) : Workflow Unit := do
  let (future, _) ← Promise.create unitCodec
  let _ ← Promise.awaitFirst future future

private def duplicatePromiseSelectRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicatePromiseSelectWorkflow
}

private def emptyPromiseSelectWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Promise.awaitAny ([] : List (Promise.Future Unit))

private def emptyPromiseSelectRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := emptyPromiseSelectWorkflow
}

private def emptyFiberSelectWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Fiber.joinAny ([] : List (Fiber.Handle Unit))

private def emptyFiberSelectRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := emptyFiberSelectWorkflow
}

private def duplicateChannelSelectWorkflow (_ : Unit) : Workflow Unit := do
  let channel ← Channel.create unitCodec
  let _ ← Channel.receiveFirst channel channel

private def duplicateChannelSelectRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicateChannelSelectWorkflow
}

private def emptyChannelSelectWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Channel.receiveAny ([] : List (Channel.Handle Unit))

private def emptyChannelSelectRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := emptyChannelSelectWorkflow
}

private def emptyMixedSelectorWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Selector.select ([] : List (Selector.Case Unit Unit))

private def emptyMixedSelectorRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := emptyMixedSelectorWorkflow
}

private def duplicateMixedChannelWorkflow (_ : Unit) : Workflow Unit := do
  let channel ← Channel.create unitCodec
  let _ ← Selector.select [
    .receive channel fun _ => pure (),
    .send channel () (pure ())
  ]

private def duplicateMixedChannelRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicateMixedChannelWorkflow
}

private def duplicateMixedPromiseWorkflow (_ : Unit) : Workflow Unit := do
  let (future, _) ← Promise.create unitCodec
  let _ ← Selector.select [
    .promise future fun _ => pure (),
    .promise future fun _ => pure ()
  ]

private def duplicateMixedPromiseRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicateMixedPromiseWorkflow
}

private def duplicateMixedDefaultWorkflow (_ : Unit) : Workflow Unit := do
  let _ ← Selector.select [
    .otherwise (pure ()),
    .otherwise (pure ())
  ]

private def duplicateMixedDefaultRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicateMixedDefaultWorkflow
}

private def duplicateChannelCloseWorkflow (_ : Unit) : Workflow Unit := do
  let channel ← Channel.create unitCodec
  Channel.close channel
  Channel.close channel

private def duplicateChannelCloseRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := duplicateChannelCloseWorkflow
}

private def testFiberTaskProcessingErrors : IO Unit := do
  match Engine.run "payments" malformedFiberRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "fiber 1")
        "malformed child result diagnostic omitted its fiber"
  | .error error =>
      fail s!"malformed child result error changed: {repr error}"
  | .ok _ => fail "malformed child result became a Workflow application result"
  match Engine.run "payments" malformedChannelRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.driverAbort (.malformedData detail)))) =>
      expect (detail.contains "channel 1")
        "malformed channel value diagnostic omitted its channel"
  | .error error => fail s!"malformed channel value error changed: {repr error}"
  | .ok _ => fail "malformed channel value reached Workflow code"
  expectRootOnlyChildAbort false "Workflow.cancel in child"
  expectRootOnlyChildAbort true "Workflow.continueAsNew in child"
  match Engine.run "payments" reentrantMutexRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.reentrantMutexLock _ _))) => pure ()
  | .error error => fail s!"reentrant mutex error changed: {repr error}"
  | .ok _ => fail "reentrant mutex acquisition did not fail task processing"
  match Engine.run "payments" nonOwnerMutexRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.mutexUnlockByNonOwner _ _))) => pure ()
  | .error error => fail s!"non-owner mutex error changed: {repr error}"
  | .ok _ => fail "non-owner mutex release did not fail task processing"
  match Engine.run "payments" unheldSemaphoreReleaseRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.semaphoreReleaseByNonOwner _ _ 1 0))) => pure ()
  | .error error => fail s!"unheld semaphore release error changed: {repr error}"
  | .ok _ => fail "unheld semaphore release did not fail task processing"
  for (label, registration) in [
      ("zero semaphore capacity", invalidSemaphoreCapacityRegistration),
      ("oversized semaphore weight", invalidSemaphoreWeightRegistration)] do
    match Engine.run "payments" registration.frontend firstTask with
    | .error (.frontendFailure 3
        (.scheduler (.driverAbort (.handlerFailure detail)))) =>
        expect (detail.contains "Semaphore") s!"{label} diagnostic changed"
    | .error error => fail s!"{label} error changed: {repr error}"
    | .ok _ => fail s!"{label} did not fail task processing"
  match Engine.run "payments" duplicateChannelSelectRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicateChannelSelectTarget _))) => pure ()
  | .error error => fail s!"duplicate channel selector error changed: {repr error}"
  | .ok _ => fail "duplicate channel selector did not fail task processing"
  match Engine.run "payments" emptyChannelSelectRegistration.frontend firstTask with
  | .error (.frontendFailure 3 (.scheduler .emptyChannelSelect)) => pure ()
  | .error error => fail s!"empty channel selector error changed: {repr error}"
  | .ok _ => fail "empty channel selector did not fail task processing"
  match Engine.run "payments" duplicateChannelCloseRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicateChannelClose _))) => pure ()
  | .error error => fail s!"duplicate channel close error changed: {repr error}"
  | .ok _ => fail "duplicate channel close did not fail task processing"
  match Engine.run "payments" zeroWaitGroupDeltaRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.invalidWaitGroupDelta _ 0))) => pure ()
  | .error error => fail s!"zero wait-group delta error changed: {repr error}"
  | .ok _ => fail "zero wait-group delta did not fail task processing"
  match Engine.run "payments" waitGroupUnderflowRegistration.frontend firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.waitGroupUnderflow _ 2 1))) => pure ()
  | .error error => fail s!"wait-group underflow error changed: {repr error}"
  | .ok _ => fail "wait-group underflow did not fail task processing"
  match Engine.run "payments" managedWaitGroupDoubleDoneRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.waitGroupUnderflow _ 1 0))) => pure ()
  | .error error =>
      fail s!"managed wait-group double completion error changed: {repr error}"
  | .ok _ => fail "managed wait-group double completion did not fail task processing"
  match Engine.run "payments" duplicatePromiseResolutionRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicatePromiseResolution _))) => pure ()
  | .error error =>
      fail s!"duplicate Promise resolution error changed: {repr error}"
  | .ok _ => fail "duplicate Promise resolution did not fail task processing"
  match Engine.run "payments" duplicatePromiseSelectRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicatePromiseSelectTarget _))) => pure ()
  | .error error => fail s!"duplicate Promise selector error changed: {repr error}"
  | .ok _ => fail "duplicate Promise selector did not fail task processing"
  match Engine.run "payments" emptyPromiseSelectRegistration.frontend firstTask with
  | .error (.frontendFailure 3 (.scheduler .emptyPromiseSelect)) => pure ()
  | .error error => fail s!"empty Promise selector error changed: {repr error}"
  | .ok _ => fail "empty Promise selector did not fail task processing"
  match Engine.run "payments" emptyFiberSelectRegistration.frontend firstTask with
  | .error (.frontendFailure 3 (.scheduler .emptyJoinRace)) => pure ()
  | .error error => fail s!"empty fiber selector error changed: {repr error}"
  | .ok _ => fail "empty fiber selector did not fail task processing"
  match Engine.run "payments" emptyMixedSelectorRegistration.frontend firstTask with
  | .error (.frontendFailure 3 (.scheduler .emptySelector)) => pure ()
  | .error error => fail s!"empty mixed selector error changed: {repr error}"
  | .ok _ => fail "empty mixed selector did not fail task processing"
  match Engine.run "payments" duplicateMixedChannelRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicateSelectorChannel _))) => pure ()
  | .error error => fail s!"duplicate mixed channel error changed: {repr error}"
  | .ok _ => fail "duplicate mixed channel did not fail task processing"
  match Engine.run "payments" duplicateMixedPromiseRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3
      (.scheduler (.duplicateSelectorPromise _))) => pure ()
  | .error error => fail s!"duplicate mixed Promise error changed: {repr error}"
  | .ok _ => fail "duplicate mixed Promise did not fail task processing"
  match Engine.run "payments" duplicateMixedDefaultRegistration.frontend
      firstTask with
  | .error (.frontendFailure 3 (.scheduler .multipleSelectorDefaults)) => pure ()
  | .error error => fail s!"duplicate mixed default error changed: {repr error}"
  | .ok _ => fail "duplicate mixed default did not fail task processing"

def runTests : IO Unit := do
  testOperationOrdering
  testDurationTimerAPI
  testTimerMetadataOptions
  testLocalCancellationScopeAPI
  testTypedSearchAttributeWorkflowAPI
  testCurrentSearchAttributesReplay
  testCurrentMemoWorkflowAPI
  testMalformedCurrentMemo
  testImmediateCommandValidation
  testDeterministicMapKeys
  testDeterministicRandomLanguageAPI
  testSynchronousWorkflowUpdate
  testTypedUpdateConversionFailures
  testCurrentUpdateInfo
  testAsynchronousWorkflowUpdateCompletion
  testAsynchronousWorkflowUpdateFailureAndReplay
  testWorkflowHandlerDrain
  testAsyncSignalHandlers
  testTypedAsyncUpdateReplayValidation
  testAsyncUpdateResultConverter
  testUpdateAdmissionBeforeHandlerCompletions
  testAsyncUpdateDoesNotDeferRootTerminal
  testAsynchronousUpdateEngineReplay
  testUpdateSignalEventOrdering
  testWorkflowStateAwait
  testWorkflowStateAwaitFor
  testWorkflowMetadataQuery
  testPreviousRunAccessors
  testUnhandledSignalNames
  testStatefulSignalUpdateAndQuery
  testStatefulNonStickyReplay
  testStatefulAsyncUpdateAcrossSuspension
  testTypedSignalWait
  testDeterministicInterceptors
  testCodecsTimeAndEventWaits
  testTypedQueryConversionFailures
  testWorkflowContextProjectionAndRefresh
  testWorkflowCurrentBuildId
  testWorkflowContextReplayDiagnostic
  testWorkflowContextDoesNotAllocate
  testTypedActivityOptions
  testTypedActivityResults
  testTypedActivityPayloadCodecs
  testMalformedTypedActivityResult
  testInvalidTypedActivityCloseTimeouts
  testInvalidTypedActivityOptions
  testRootCancellationScopes
  testRetainedRootCancellationMatchesReplay
  testLocalActivityBackoffCancellationScope
  testTypedOperationWaits
  testRawNexusAPI
  testTypedNexusAPI
  testInvalidTypedNexusOptions
  testTypedChildOptions
  testTypedOutboundSignals
  testTypedChildResults
  testMalformedTypedChildResult
  testInvalidTypedChildOptions
  testTypedChildOrFail
  testChildCancellationPolicies
  testStartAwareRegistration
  testExplicitFailureAndDecodeFailure
  testRootTerminalOperations
  testRawContinueAsNewIgnoresTypedDefaults
  testTypedMemoUpsertAndContinueInheritance
  testTypedMemoLedgerAcrossWorkflowTasks
  testTypedContinueAsNewStartDefaults
  testTypedContinueAsNewOverrides
  testInvalidTypedContinueAsNewOptions
  testTypedContinueAsNewVersioningIntent
  testTypedContinueAsNewReservedSearchAttributeLedger
  testTypedContinueAsNewCurrentSearchAttributes
  testTypedContinueAsNewImmediateSearchAttributeUpsert
  testTypedFibers
  testDeterministicPromises
  testMixedSelector
  testFiberJoinFirst
  testDeterministicMutex
  testDeterministicSemaphore
  testDeterministicWaitGroup
  testDeterministicChannels
  testChannelReceiveFirst
  testChannelClose
  testTimedChannelReceive
  testFiberFailureValues
  testFiberTaskProcessingErrors
  IO.println "Temporal public deterministic Workflow API tests passed"

end Temporal.Test.WorkflowAPI

def main : IO Unit :=
  Temporal.Test.WorkflowAPI.runTests
