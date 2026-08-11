import Temporal.Worker.WorkflowEngine

namespace Temporal.Test.WorkflowEngineAdapter

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private abbrev WorkerService := Temporal.WorkerClient.Service
private abbrev WorkflowCompletionRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest

private def pollCancelled : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def event (eventId : Int64) (eventType : EventType) :
    History.Event := {
  event_id := eventId
  event_type := eventType
}

private def currentTask : History.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "AdapterWorkflow" }
  started_event_id := 3
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        attempt := 1
        workflow_task_timeout := some { seconds := 10 }
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def legacyTask : History.WorkflowTask := {
  currentTask with
  task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
  started_event_id := 0
  previous_started_event_id := 3
  query := some { query_type := "status" }
  poller_group_id := "poller-group-1"
  history := some { events :=
    (currentTask.history.map (·.events) |>.getD #[]).push {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
      })
    }
  }
}

private def payloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := ByteArray.mk #[value] }]
}

private def unitCodec : Temporal.Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then pure ()
    else throw (.payloadCount "workflow input" 0 payloads.payloads.size)
}

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "workflow input" 1 payloads.payloads.size)
    Temporal.Payloads.stringAt payloads.payloads 0 "workflow input"
}

private def localActivityRequest
    (includeTimeout : Bool := true)
    (activityId : String := "adapter-local-activity")
    (argument : String := "hello") : Temporal.Workflow.LocalActivity.Request := {
  activity_id := activityId
  activity_type := "adapter.echo"
  arguments := (stringCodec.encode argument).payloads
  start_to_close_timeout :=
    if includeTimeout then some { seconds := 30 } else none
}

private def localActivityRegistration
    (request : Temporal.Workflow.LocalActivity.Request :=
      localActivityRequest) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← LocalActivity.executeOnce request
    Workflow.quiesce
}

private def queuedCancellationRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← LocalActivity.start localActivityRequest
      .WAIT_CANCELLATION_COMPLETED
    LocalActivity.cancel handle
    let _ ← LocalActivity.await handle
    Workflow.quiesce
}

private def heartbeatLocalActivityRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← Timer.start {
      timer_id := "before-local-activity"
      start_to_fire_timeout := some { seconds := 30 }
    }
    let _ ← LocalActivity.executeOnce (localActivityRequest
      (activityId := "heartbeat-local-activity"))
    Workflow.quiesce
}

private def postHandoffCancellationRegistration
    (policy : Workflow.LocalActivity.CancellationType) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← LocalActivity.start
      (localActivityRequest (activityId := "post-handoff-local-activity")) policy
    let _ ← Timer.sleep {
      timer_id := "cancel-post-handoff-local-activity"
      start_to_fire_timeout := some { seconds := 1 }
    }
    LocalActivity.cancel handle
    let _ ← LocalActivity.await handle
    let _ ← Timer.sleep {
      timer_id := "keep-tracking-workflow-open"
      start_to_fire_timeout := some { seconds := 30 }
    }
    Workflow.quiesce
}

private def postHandoffTerminalCancellationRegistration :
    Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let handle ← LocalActivity.start
      (localActivityRequest (activityId := "post-handoff-local-activity"))
      .TRY_CANCEL
    let _ ← Timer.sleep {
      timer_id := "cancel-post-handoff-local-activity"
      start_to_fire_timeout := some { seconds := 1 }
    }
    LocalActivity.cancel handle
    pure ()
}

private def postHandoffTerminalRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← LocalActivity.start
      (localActivityRequest (activityId := "terminal-local-activity"))
    let _ ← Timer.sleep {
      timer_id := "cancel-post-handoff-local-activity"
      start_to_fire_timeout := some { seconds := 1 }
    }
    pure ()
}

private def heartbeatInitialTask : History.WorkflowTask := {
  currentTask with
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        attempt := 1
        workflow_task_timeout := some { nanos := 50_000_000 }
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def heartbeatIncrementalTask : History.WorkflowTask := {
  heartbeatInitialTask with
  task_token := ByteArray.mk #[0x02]
  previous_started_event_id := 3
  started_event_id := 7
  history := some { events := #[
    {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
        sdk_metadata := some { core_used_flags := #[1] }
      })
    },
    {
      event 5 Temporal.Proto.eventTimerStarted with
      attributes := some (.timer_started_event_attributes {
        timer_id := "before-local-activity"
        start_to_fire_timeout := some { seconds := 30 }
        workflow_task_completed_event_id := 4
      })
    },
    {
      event 6 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 7 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_001 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 6
      })
    }
  ] }
}

private def retainedLocalActivityRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => do
    let _ ← LocalActivity.executeOnce (localActivityRequest
      (activityId := "adapter-local-activity-1") (argument := "first"))
    Workflow.quiesce
    let _ ← LocalActivity.executeOnce (localActivityRequest
      (activityId := "adapter-local-activity-2") (argument := "second"))
    Workflow.quiesce
}

private def localActivityMarkerAttributes
    (reply : Temporal.Worker.Runtime.WorkflowReply) :
    IO Temporal.Workflow.LocalActivity.RecordMarkerAttributes := do
  let some command := reply.commands[0]?
    | fail "Local Activity reply omitted its marker command"
  match command.attributes with
  | some (.record_marker_command_attributes attributes) => pure attributes
  | _ => fail "Local Activity reply did not begin with a marker command"

private def localActivityMarker
    (reply : Temporal.Worker.Runtime.WorkflowReply) :
    IO Temporal.Workflow.LocalActivity.Completion := do
  let attributes ← localActivityMarkerAttributes reply
  let markerEvent : History.Event := {
    event_id := 5
    event_type := Temporal.Proto.eventMarkerRecorded
    attributes := some (.marker_recorded_event_attributes {
      marker_name := attributes.marker_name
      details := attributes.details
      workflow_task_completed_event_id := 4
      header := attributes.header
      failure := attributes.failure
    })
  }
  let indexed ← match Temporal.Workflow.LocalActivity.index 4 #[markerEvent] with
    | .ok indexed => pure indexed
    | .error error => fail s!"Worker marker was not canonical: {repr error}"
  let some recorded := indexed[0]?
    | fail "Worker marker index was empty"
  pure recorded.completion

private def queuedCancellationReplayTask
    (marker : Temporal.Workflow.LocalActivity.RecordMarkerAttributes) :
    History.WorkflowTask := {
  currentTask with
  previous_started_event_id := 3
  started_event_id := 7
  history := some { events :=
    (currentTask.history.map (·.events) |>.getD #[]) ++ #[
      {
        event 4 Temporal.Proto.eventWorkflowTaskCompleted with
        attributes := some (.workflow_task_completed_event_attributes {
          scheduled_event_id := 2
          started_event_id := 3
          sdk_metadata := some { core_used_flags := #[1] }
        })
      },
      {
        event 5 Temporal.Proto.eventMarkerRecorded with
        attributes := some (.marker_recorded_event_attributes {
          marker_name := marker.marker_name
          details := marker.details
          workflow_task_completed_event_id := 4
          header := marker.header
          failure := marker.failure
        })
      },
      {
        event 6 Temporal.Proto.eventWorkflowTaskScheduled with
        attributes := some (.workflow_task_scheduled_event_attributes {
          attempt := 1
        })
      },
      {
        event 7 Temporal.Proto.eventWorkflowTaskStarted with
        event_time := some { seconds := 1_700_000_007 }
        attributes := some (.workflow_task_started_event_attributes {
          scheduled_event_id := 6
        })
      }
    ]
  }
}

private def postHandoffCancellationTask : History.WorkflowTask := {
  heartbeatInitialTask with
  task_token := ByteArray.mk #[0x03]
  previous_started_event_id := 3
  started_event_id := 8
  history := some { events := #[
    {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
        sdk_metadata := some { core_used_flags := #[1] }
      })
    },
    {
      event 5 Temporal.Proto.eventTimerStarted with
      attributes := some (.timer_started_event_attributes {
        timer_id := "cancel-post-handoff-local-activity"
        start_to_fire_timeout := some { seconds := 1 }
        workflow_task_completed_event_id := 4
      })
    },
    {
      event 6 Temporal.Proto.eventTimerFired with
      attributes := some (.timer_fired_event_attributes {
        timer_id := "cancel-post-handoff-local-activity"
        started_event_id := 5
      })
    },
    {
      event 7 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 8 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_008 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 7
      })
    }
  ] }
}

private def postHandoffTrackingTask
    (marker : Temporal.Workflow.LocalActivity.RecordMarkerAttributes) :
    History.WorkflowTask := {
  heartbeatInitialTask with
  task_token := ByteArray.mk #[0x04]
  previous_started_event_id := 8
  started_event_id := 13
  history := some { events := #[
    {
      event 9 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 7
        started_event_id := 8
      })
    },
    {
      event 10 Temporal.Proto.eventMarkerRecorded with
      attributes := some (.marker_recorded_event_attributes {
        marker_name := marker.marker_name
        details := marker.details
        workflow_task_completed_event_id := 9
        header := marker.header
        failure := marker.failure
      })
    },
    {
      event 11 Temporal.Proto.eventTimerStarted with
      attributes := some (.timer_started_event_attributes {
        timer_id := "keep-tracking-workflow-open"
        start_to_fire_timeout := some { seconds := 30 }
        workflow_task_completed_event_id := 9
      })
    },
    {
      event 12 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 13 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_013 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 12
      })
    }
  ] }
}

private def postHandoffRepeatedTrackingTask : History.WorkflowTask := {
  heartbeatInitialTask with
  task_token := ByteArray.mk #[0x05]
  previous_started_event_id := 13
  started_event_id := 16
  history := some { events := #[
    {
      event 14 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 12
        started_event_id := 13
      })
    },
    {
      event 15 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 16 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_016 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 15
      })
    }
  ] }
}

private def postHandoffWaitCompletionTask : History.WorkflowTask := {
  heartbeatInitialTask with
  task_token := ByteArray.mk #[0x06]
  previous_started_event_id := 8
  started_event_id := 11
  history := some { events := #[
    {
      event 9 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 7
        started_event_id := 8
      })
    },
    {
      event 10 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 11 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_011 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 10
      })
    }
  ] }
}

private def registeredTask
    (workflowType : String)
    (input : Option Activation.Payloads := none) : History.WorkflowTask := {
  currentTask with
  workflow_type := some { name := workflowType }
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        input
        attempt := 1
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def alphaRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => Workflow.pure "alpha-output"
}

private def betaRegistration : Registered String Unit := {
  inputCodec := stringCodec
  resultCodec := unitCodec
  workflow := fun input =>
    if input == "beta-input" then Workflow.pure ()
    else Workflow.failMessage "BetaWorkflow received the wrong input"
}

private def statefulRegistration : StatefulRegistered String Nat String := {
  inputCodec := stringCodec
  resultCodec := stringCodec
  workflow := fun input => {
    state := input.length
    workflow := do
      let state ← WorkflowState.get
      pure s!"{input}:{state}"
  }
}

private def rejectingUnitCodec : Temporal.Payloads.Codec Unit := {
  encode := fun _ => stringCodec.encode "stale-unit"
  decode := fun _ => throw (.invalidResult "stale Unit codec was used")
}

private def staleStringCodec : Temporal.Payloads.Codec String := {
  encode := fun _ => stringCodec.encode "stale-result"
  decode := fun _ => throw (.invalidResult "stale String codec was used")
}

private def sharedWorkflowEnvelopeStage : Temporal.PayloadCodec.Stage := {
  name := "shared-workflow-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "D".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "D".toUTF8 do
      throw "shared Workflow envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def sharedWorkflowEnvelopeChain : Temporal.PayloadCodec.Chain :=
  match Temporal.PayloadCodec.Chain.create #[sharedWorkflowEnvelopeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def sharedDefinition : Definition Unit String := {
  name := "SharedDefinitionWorkflow"
  inputCodec := unitCodec
  resultCodec := stringCodec
  payloadCodecs := sharedWorkflowEnvelopeChain
}

private def staleRegistration : Registered Unit String := {
  inputCodec := rejectingUnitCodec
  resultCodec := staleStringCodec
  workflow := fun _ => Workflow.pure "definition-output"
}

private def sharedStatefulDefinition : Definition String String := {
  name := "SharedStatefulDefinitionWorkflow"
  inputCodec := stringCodec
  resultCodec := stringCodec
  payloadCodecs := sharedWorkflowEnvelopeChain
}

private def staleStatefulRegistration : StatefulRegistered String Nat String := {
  inputCodec := staleStringCodec
  resultCodec := staleStringCodec
  workflow := fun input => {
    state := input.length
    workflow := do
      let state ← WorkflowState.get
      pure s!"{input}:{state}"
  }
}

private def resultCardinalityPayload : Temporal.Payloads.Payload := {
  metadata := ({} : Std.HashMap String ByteArray)
    |>.insert "encoding" "binary/plain".toUTF8
    |>.insert "cardinality-test" "retained".toUTF8
  data := ByteArray.mk #[0x00, 0x7f, 0x80, 0xff]
}

private def resultCodecReturning
    (encoded : Activation.Payloads) : Temporal.Payloads.Codec Unit := {
  encode := fun _ => encoded
  decode := fun _ => pure ()
}

private def resultCardinalityRegistration
    (encoded : Activation.Payloads) : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := resultCodecReturning encoded
  workflow := fun _ => Workflow.pure ()
}

private def statefulResultCardinalityRegistration
    (encoded : Activation.Payloads) : StatefulRegistered Unit Unit Unit := {
  inputCodec := unitCodec
  resultCodec := resultCodecReturning encoded
  workflow := fun _ => {
    state := ()
    workflow := Workflow.pure ()
  }
}

private def updateRequest (updateId : String) :
    _root_.temporal.api.update.v1.Request := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name := "set-status"
    args := some (payloads 0x31)
  }
  request_id := s!"{updateId}-request"
}

private def updateFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let mut update? : Option Activation.WorkflowUpdate := none
    for job in activation.jobs do
      match job.variant with
      | .updateWorkflow update => update? := some update
      | _ => pure ()
    let some update := update?
      | throw "Update activation omitted its protocol request"
    pure {
      state := ()
      store
      updateResults := #[
        { update, response := .accept },
        { update, response := .completeSuccess (payloads 0x42) }
      ]
    }
}

private def legacyFrontend
    (outcome : Activation.QueryOutcome) : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let queryOnly := activation.jobs.any fun job =>
      match job.variant with
      | .queryWorkflow _ => true
      | _ => false
    if queryOnly then
      unless activation.metadata.replaying do
        throw "legacy Query activation was not marked replaying"
      pure {
        state := ()
        store
        queryResults := #[{ id := .legacy, outcome }]
      }
    else
      pure { state := (), store }
}

private def legacyErrorFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let queryOnly := activation.jobs.any fun job =>
      match job.variant with
      | .queryWorkflow _ => true
      | _ => false
    if queryOnly then
      unless activation.metadata.replaying do
        throw "legacy Query activation was not marked replaying"
      throw "legacy query handler failed"
    else
      pure { state := (), store }
}

private def frontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => pure { state := (), store }
}

private def patchFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ =>
    match Machine.Store.emitImmediate store (.setPatchMarker {
        id := "adapter-patch"
        deprecated := false
      }) with
    | .error error => throw s!"patch command failed: {repr error}"
    | .ok store =>
      match Machine.Store.emitImmediate store (.setPatchMarker {
          id := "adapter-patch"
          deprecated := true
        }) with
      | .ok store => pure { state := (), store }
      | .error error => throw s!"duplicate patch command failed: {repr error}"
}

private def testSuccessfulAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
    warnings := fun _ => #["deterministic warning"]
  }
  if installed.requiresRetainedWorkflowTasks then
    fail "Workflow handler without Local Activities required retained execution"
  match ← installed.handle currentTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty &&
          reply.warnings == #["deterministic warning"] do
        fail "empty Engine completion changed at the Worker seam"
  | .error _ => fail "valid Engine task failed"

private def testDrivenLocalActivityAdaptation : IO Unit := do
  let calls ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ _ => do
          calls.modify (· + 1)
          pure (.ok (input ++ "-result"))) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (effects := {
      nowMilliseconds := pure 0
      wallTime := pure { seconds := 1_800_000_000 }
      sleepMilliseconds := fun _ => IO.sleep 0
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := localActivityRegistration.frontend
    localActivities := some executor
  }
  unless installed.requiresRetainedWorkflowTasks do
    fail "Local Activity handler omitted its retained-execution requirement"
  let admission ← match ←
      Temporal.Worker.LocalActivityAdmission.Admission.create 1 with
    | .ok admission => pure admission
    | .error error => fail s!"Local Activity admission failed: {repr error}"
  let shutdown ← Temporal.Cancellation.create
  let some handle := installed.handleWithContext?
    | fail "Workflow Engine omitted its Runtime context callback"
  let reply ← match ← handle {
      task := currentTask
      shutdown
      localActivityAdmission := some admission
    } with
    | .ok reply => pure reply
    | .error _ => fail "driven Local Activity failed"
  match ← admission.close with
  | .ok () => pure ()
  | .error error => fail s!"Local Activity admission close failed: {repr error}"
  match ← admission.awaitDrained with
  | .ok () => pure ()
  | .error error => fail s!"Local Activity admission drain failed: {repr error}"
  unless (← calls.get) == 1 && reply.commands.size == 1 &&
      reply.coreUsedFlags == #[1] && reply.forceCreateNewWorkflowTask do
    fail "Worker adapter changed Local Activity execution or completion metadata"
  let completion ← localActivityMarker reply
  unless completion.data.seq == 1 && completion.data.attempt == 1 &&
      completion.data.activity_id == "adapter-local-activity" &&
      completion.data.activity_type == "adapter.echo" do
    fail "Worker adapter changed Local Activity marker identity"
  let some completeTime := completion.data.complete_time
    | fail "Worker adapter omitted Local Activity completion time"
  unless completeTime.seconds == 1_700_000_000 &&
      completeTime.nanos == 0 do
    fail s!"Worker adapter completion time was {completeTime.seconds}:{completeTime.nanos}"
  match completion.result.status with
  | some (.completed success) =>
      let some payload := success.result
        | fail "Local Activity success omitted its payload"
      match stringCodec.decode { payloads := #[payload] } with
      | .ok "hello-result" => pure ()
      | .ok other => fail s!"Local Activity result changed to '{other}'"
      | .error error => fail s!"Local Activity result codec failed: {repr error}"
  | _ => fail "Local Activity success became a non-success marker"

private def testQueuedCancellationLiveDriveAndReplay : IO Unit := do
  let bodyCalls ← Std.Mutex.new (0 : Nat)
  let beforeStartCalls ← Std.Mutex.new (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ _ => do
          bodyCalls.atomically do modify (· + 1)
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (effects := {
      nowMilliseconds := pure 0
      wallTime := pure { seconds := 1_800_000_000 }
      beforeStart := fun _ => beforeStartCalls.atomically do modify (· + 1)
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := queuedCancellationRegistration.frontend
    localActivities := some executor
  }
  let liveReply ← match ← installed.handle currentTask with
    | .ok reply => pure reply
    | .error _ => fail "queued Local Activity cancellation failed live drive"
  unless liveReply.commands.size == 1 &&
      liveReply.commands[0]!.command_type == Temporal.Proto.commandRecordMarker &&
      liveReply.coreUsedFlags == #[1] && liveReply.forceCreateNewWorkflowTask do
    fail "queued cancellation changed live marker or capability metadata"
  let completion ← localActivityMarker liveReply
  unless completion.data.seq == 1 && completion.data.attempt == 1 &&
      completion.data.activity_id == "adapter-local-activity" &&
      completion.data.activity_type == "adapter.echo" do
    fail "queued cancellation changed its Local Activity marker identity"
  let some origin := completion.data.original_schedule_time
    | fail "queued cancellation omitted its assigned original schedule time"
  unless origin.seconds == 1_800_000_000 && origin.nanos == 0 do
    fail "queued cancellation changed its Worker-assigned schedule origin"
  let some completeTime := completion.data.complete_time
    | fail "WAIT_CANCELLATION_COMPLETED omitted its completion time"
  unless completeTime.seconds == 1_700_000_000 && completeTime.nanos == 0 do
    fail "WAIT_CANCELLATION_COMPLETED did not use exact Workflow Task time"
  match completion.result.status with
  | some (.cancelled cancelled) =>
      let some failure := cancelled.failure
        | fail "queued cancellation omitted its raw Failure"
      unless failure.«message» == "Activity cancelled" && failure.cause.isNone do
        fail "queued cancellation changed or wrapped its raw Failure"
      match failure.failure_info with
      | some (.canceled_failure_info _) => pure ()
      | _ => fail "queued cancellation omitted canceled_failure_info"
  | _ => fail "queued cancellation marker was not cancelled"
  unless (← bodyCalls.atomically get) == 0 &&
      (← beforeStartCalls.atomically get) == 0 do
    fail "queued cancellation crossed into Local Activity execution"

  let marker ← localActivityMarkerAttributes liveReply
  let replayReply ← match ← installed.handle
      (queuedCancellationReplayTask marker) with
    | .ok reply => pure reply
    | .error _ => fail "queued Local Activity cancellation marker failed replay"
  unless replayReply.commands.size == 1 &&
      replayReply.commands[0]!.command_type ==
        Temporal.Proto.commandCompleteWorkflowExecution &&
      replayReply.coreUsedFlags.isEmpty &&
      !replayReply.forceCreateNewWorkflowTask do
    fail "queued cancellation replay leaked a marker or failed to resume Workflow"
  unless (← bodyCalls.atomically get) == 0 &&
      (← beforeStartCalls.atomically get) == 0 do
    fail "queued cancellation replay dispatched Local Activity execution"

private def testExpiredHeartbeatConsumesQueuedCancellation : IO Unit := do
  let bodyCalls ← IO.mkRef (0 : Nat)
  let beforeStartCalls ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ _ => do
          bodyCalls.modify (· + 1)
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (effects := {
      nowMilliseconds := pure 100
      wallTime := pure { seconds := 1_800_000_000 }
      beforeStart := fun _ => beforeStartCalls.modify (· + 1)
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := queuedCancellationRegistration.frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "queued cancellation fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ =>
        fail "expired heartbeat rejected a ready queued cancellation"
  unless started.reply.commands.size == 1 &&
      started.reply.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker do
    fail "expired heartbeat lost the queued cancellation marker"
  unless (← bodyCalls.get) == 0 && (← beforeStartCalls.get) == 0 do
    fail "expired heartbeat dispatched a pre-cancelled Local Activity"
  started.retained.dispose

private def testLocalActivityFailureBoundary : IO Unit := do
  let applicationExecutor :=
    Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
      Temporal.Worker.LocalActivity.Registry.empty
      (effects := {
        nowMilliseconds := pure 0
        wallTime := pure { seconds := 1_800_000_000 }
      })
  let application := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := localActivityRegistration.frontend
    localActivities := some applicationExecutor
  }
  let applicationReply ← match ← application.handle currentTask with
    | .ok reply => pure reply
    | .error _ =>
        fail "ordinary Local Activity failure failed its Workflow Task"
  let completion ← localActivityMarker applicationReply
  match completion.result.status with
  | some (.failed failed) =>
      let some failure := failed.failure
        | fail "unregistered Local Activity omitted its Failure"
      match failure.failure_info with
      | some (.application_failure_info info) =>
          unless info.«type» == "LocalActivityNotRegistered" &&
              info.non_retryable do
            fail "unregistered Local Activity changed its application failure"
      | _ => fail "unregistered Local Activity lost application failure info"
  | _ => fail "unregistered Local Activity did not produce a failure marker"

  let infrastructure := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := (localActivityRegistration
      (localActivityRequest (includeTimeout := false))).frontend
    localActivities := some applicationExecutor
  }
  match ← infrastructure.handle currentTask with
  | .error (.taskFailure failure) =>
      unless failure.kind == .handler &&
          failure.detail.contains "invalidRequest" do
        fail "Local Activity infrastructure failure lost handler classification"
  | .error _ => fail "Local Activity infrastructure failure changed its channel"
  | .ok _ => fail "invalid Local Activity request fabricated a marker reply"

private def testLocalActivityObservesWorkerShutdown : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let joined ← IO.mkRef false
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ cancellation => do
          entered.resolve (some ())
          while !(← cancellation.isCancelled) do
            IO.sleep 0
          joined.set true
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (effects := {
      nowMilliseconds := pure 0
      wallTime := pure { seconds := 1_800_000_000 }
      sleepMilliseconds := fun _ => IO.sleep 0
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := localActivityRegistration.frontend
    localActivities := some executor
  }
  let some handle := installed.handleWithContext?
    | fail "Workflow Engine handler omitted its shutdown-aware callback"
  let shutdown ← Temporal.Cancellation.create
  let task ← IO.asTask (handle { task := currentTask, shutdown })
    Task.Priority.dedicated
  awaitSignal entered
  shutdown.cancel
  match ← IO.wait task with
  | .error _ => fail "shutdown-aware Workflow handler task threw"
  | .ok (.error (.taskFailure failure)) =>
      unless failure.kind == .handler && failure.detail.contains "shutdown" do
        fail "Worker shutdown lost its Local Activity task classification"
  | .ok (.error _) => fail "Worker shutdown changed its handler error channel"
  | .ok (.ok _) => fail "Worker shutdown fabricated a Local Activity marker"
  unless ← joined.get do
    fail "Worker shutdown returned before joining its Local Activity body"

private def incrementalTask
    (completedId previousScheduledId previousStartedId
      scheduledId startedId : Int64) : History.WorkflowTask := {
  currentTask with
  previous_started_event_id := previousStartedId
  started_event_id := startedId
  history := some { events := #[
    {
      event completedId Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := previousScheduledId
        started_event_id := previousStartedId
      })
    },
    {
      event scheduledId Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event startedId Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some {
        seconds := 1_700_000_000 + startedId
        nanos := 123
      }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := scheduledId
      })
    }
  ] }
}

private def localActivityIncrementalTask
    (marker : Temporal.Workflow.LocalActivity.RecordMarkerAttributes) :
    History.WorkflowTask := {
  currentTask with
  previous_started_event_id := 3
  started_event_id := 7
  history := some { events := #[
    {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
        sdk_metadata := some { core_used_flags := #[1] }
      })
    },
    {
      event 5 Temporal.Proto.eventMarkerRecorded with
      attributes := some (.marker_recorded_event_attributes {
        marker_name := marker.marker_name
        details := marker.details
        workflow_task_completed_event_id := 4
        header := marker.header
        failure := marker.failure
      })
    },
    {
      event 6 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 7 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_007 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 6
      })
    }
  ] }
}

private def testRetainedAdaptationPublication : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let some start := installed.startRetained?
    | fail "typed Workflow Engine handler omitted its retained-session seam"
  let started ← match ← start currentTask with
    | .ok started => pure started
    | .error _ => fail "valid retained Workflow start failed"
  let firstDelta := incrementalTask 4 2 3 5 6
  let first ← match ← started.retained.advance firstDelta with
    | .ok first => pure first
    | .error _ => fail "valid retained Workflow advance failed"
  let secondDelta := incrementalTask 7 5 6 8 9
  match ← started.retained.advance secondDelta with
  | .error (.taskFailure _) => pure ()
  | .error _ => fail "unpublished retained candidate changed failure channel"
  | .ok _ => fail "unpublished retained candidate became cache-visible"
  first.publish
  match ← started.retained.advance secondDelta with
  | .ok _ => pure ()
  | .error _ => fail "published retained candidate was not cache-visible"

private def testRetainedLocalActivityHeartbeat : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let calls ← IO.mkRef 0
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ _ => do
          calls.modify (· + 1)
          entered.resolve (some ())
          awaitSignal release
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := heartbeatLocalActivityRegistration.frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "heartbeat handler omitted contextual retained start"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start { task := heartbeatInitialTask, shutdown } with
    | .ok started => pure started
    | .error _ => fail "Local Activity heartbeat start failed"
  awaitSignal entered
  unless started.reply.forceCreateNewWorkflowTask &&
      started.reply.commands.size == 1 &&
      started.reply.coreUsedFlags == #[1] do
    fail "heartbeat checkpoint omitted its command, force flag, or Core flag"
  let some checkpointCommand := started.reply.commands[0]?
    | fail "heartbeat checkpoint command was missing"
  match checkpointCommand.attributes with
  | some (.start_timer_command_attributes attributes) =>
      unless attributes.timer_id == "before-local-activity" do
        fail "heartbeat checkpoint changed the preceding Timer command"
  | _ => fail "heartbeat checkpoint did not carry the preceding Timer command"
  unless (← calls.get) == 1 do
    fail "heartbeat checkpoint duplicated Local Activity execution"

  started.publish
  release.resolve (some ())
  let some advance := started.retained.advanceWithContext?
    | fail "heartbeat session omitted contextual retained advance"
  let finished ← match ← advance {
      task := heartbeatIncrementalTask, shutdown } with
    | .ok attempt => pure attempt
    | .error _ => fail "replacement Workflow Task failed"
  let completion ← localActivityMarker finished.reply
  unless completion.data.seq == 2 &&
      completion.data.activity_id == "heartbeat-local-activity" do
    fail "replacement Workflow Task changed the retained Local Activity marker"
  unless (← calls.get) == 1 do
    fail "replacement Workflow Task redispatched an owned Local Activity"
  finished.publish
  started.retained.dispose

private def testTryCancelPhysicalTrackingHeartbeats : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let cancellationSeen : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let calls ← IO.mkRef (0 : Nat)
  let clock ← IO.mkRef (100 : Nat)
  let clockReads ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ cancellation => do
          calls.modify (· + 1)
          entered.resolve (some ())
          while !(← release.isResolved) do
            if ← cancellation.isCancelled then
              unless ← cancellationSeen.isResolved do
                cancellationSeen.resolve (some ())
            IO.sleep 0
          bodyReturned.resolve (some ())
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 }) (effects := {
      nowMilliseconds := do
        clockReads.modify (· + 1)
        clock.get
      wallTime := pure { seconds := 1_800_000_000 }
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend :=
      (postHandoffCancellationRegistration .TRY_CANCEL).frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "TRY_CANCEL fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ => fail "TRY_CANCEL initial heartbeat failed"
  awaitSignal entered
  unless started.reply.forceCreateNewWorkflowTask &&
      started.reply.commands.size == 1 &&
      started.reply.commands[0]!.command_type ==
        Temporal.Proto.commandStartTimer do
    fail "TRY_CANCEL initial heartbeat changed its Timer checkpoint"
  started.publish

  let some advance := started.retained.advanceWithContext?
    | fail "TRY_CANCEL session omitted contextual advance"
  clock.set 300
  clockReads.set 0
  let canceled ← match ← advance {
      task := postHandoffCancellationTask
      shutdown
      ingestionTimeMilliseconds := 200
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "TRY_CANCEL cancellation Workflow Task failed"
  unless canceled.reply.forceCreateNewWorkflowTask &&
      canceled.reply.commands.size == 2 &&
      canceled.reply.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker &&
      canceled.reply.commands[1]!.command_type ==
        Temporal.Proto.commandStartTimer do
    fail "TRY_CANCEL tracking deadline was not a publishable forced reply"
  unless (← clockReads.get) == 1 do
    fail "TRY_CANCEL cancellation deadline was not derived from ingestion time"
  awaitSignal cancellationSeen
  let marker ← localActivityMarkerAttributes canceled.reply
  canceled.publish

  clock.set 500
  clockReads.set 0
  let repeated ← match ← advance {
      task := postHandoffTrackingTask marker
      shutdown
      ingestionTimeMilliseconds := 400
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "TRY_CANCEL replacement tracking heartbeat failed"
  unless repeated.reply.forceCreateNewWorkflowTask &&
      repeated.reply.commands.isEmpty do
    fail "TRY_CANCEL physical custody did not repeat across replacement tasks"
  unless (← clockReads.get) == 1 do
    fail "TRY_CANCEL replacement deadline ignored its ingestion timestamp"
  repeated.publish

  release.resolve (some ())
  awaitSignal bodyReturned
  clock.set 500
  let settled ← match ← advance {
      task := postHandoffRepeatedTrackingTask
      shutdown
      ingestionTimeMilliseconds := 600
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "TRY_CANCEL settled replacement Workflow Task failed"
  unless !settled.reply.forceCreateNewWorkflowTask &&
      settled.reply.commands.isEmpty do
    fail "TRY_CANCEL settlement did not stop forced replacement tasks"
  settled.publish
  unless (← calls.get) == 1 do
    fail "TRY_CANCEL replacement tasks redispatched physical execution"
  started.retained.dispose

private def testTerminalReplyDoesNotWaitForTryTracking : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let cancellationSeen : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ cancellation => do
          try
            entered.resolve (some ())
            while !(← release.isResolved) do
              if ← cancellation.isCancelled then
                unless ← cancellationSeen.isResolved do
                  cancellationSeen.resolve (some ())
              IO.sleep 0
            pure (.ok input)
          finally
            bodyReturned.resolve (some ())) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 }) (effects := {
      nowMilliseconds := pure 300
      wallTime := pure { seconds := 1_800_000_000 }
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := postHandoffTerminalCancellationRegistration.frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "terminal TRY fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ => fail "terminal TRY initial heartbeat failed"
  awaitSignal entered
  started.publish
  let some advance := started.retained.advanceWithContext?
    | fail "terminal TRY session omitted contextual advance"
  let terminal ← match ← advance {
      task := postHandoffCancellationTask
      shutdown
      ingestionTimeMilliseconds := 200
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "terminal TRY cancellation task failed"
  unless !terminal.reply.forceCreateNewWorkflowTask &&
      terminal.reply.commands.size == 2 &&
      terminal.reply.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker &&
      terminal.reply.commands[1]!.command_type ==
        Temporal.Proto.commandCompleteWorkflowExecution do
    fail "terminal reply waited for TRY physical tracking or changed command order"
  awaitSignal cancellationSeen
  if ← bodyReturned.isResolved then
    fail "terminal TRY fixture settled physically before its terminal reply"
  terminal.publish
  release.resolve (some ())
  awaitSignal bodyReturned
  started.retained.dispose

private def testTerminalPromptlyCancelsAcceptedExecution : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let cancellationSeen : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun _ _ cancellation => do
          entered.resolve (some ())
          while !(← cancellation.isCancelled) do IO.sleep 0
          cancellationSeen.resolve (some ())
          awaitSignal release
          bodyReturned.resolve (some ())
          pure (.error (.canceled none))) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 }) (effects := {
      nowMilliseconds := pure 300
      wallTime := pure { seconds := 1_800_000_000 }
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := postHandoffTerminalRegistration.frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "terminal accepted-execution fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ => fail "terminal accepted-execution initial task failed"
  awaitSignal entered
  started.publish
  let some advance := started.retained.advanceWithContext?
    | fail "terminal accepted-execution session omitted contextual advance"
  let terminal ← match ← advance {
      task := postHandoffCancellationTask
      shutdown
      ingestionTimeMilliseconds := 200
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "terminal accepted-execution task failed"
  unless !terminal.reply.forceCreateNewWorkflowTask &&
      terminal.reply.commands.size == 1 &&
      terminal.reply.commands[0]!.command_type ==
        Temporal.Proto.commandCompleteWorkflowExecution do
    fail "terminal accepted-execution reply waited for Local Activity custody"
  awaitSignal cancellationSeen
  if ← bodyReturned.isResolved then
    fail "terminal reply waited for accepted Local Activity settlement"
  terminal.publish
  release.resolve (some ())
  awaitSignal bodyReturned
  started.retained.dispose

private def testAbandonDoesNotTrackPhysically : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let cancellationSeen ← IO.mkRef false
  let clock ← IO.mkRef (100 : Nat)
  let clockReads ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ cancellation => do
          entered.resolve (some ())
          while !(← release.isResolved) do
            if ← cancellation.isCancelled then cancellationSeen.set true
            IO.sleep 0
          bodyReturned.resolve (some ())
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 }) (effects := {
      nowMilliseconds := do
        clockReads.modify (· + 1)
        clock.get
      wallTime := pure { seconds := 1_800_000_000 }
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := (postHandoffCancellationRegistration .ABANDON).frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "ABANDON fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ => fail "ABANDON initial heartbeat failed"
  awaitSignal entered
  started.publish
  let some advance := started.retained.advanceWithContext?
    | fail "ABANDON session omitted contextual advance"
  clock.set 300
  clockReads.set 0
  let canceled ← match ← advance {
      task := postHandoffCancellationTask
      shutdown
      ingestionTimeMilliseconds := 200
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "ABANDON cancellation Workflow Task failed"
  unless !canceled.reply.forceCreateNewWorkflowTask &&
      canceled.reply.commands.size == 2 &&
      canceled.reply.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker &&
      canceled.reply.commands[1]!.command_type ==
        Temporal.Proto.commandStartTimer do
    fail "ABANDON waited for physical custody or changed its reply"
  unless (← clockReads.get) == 0 do
    fail "ABANDON consulted a physical tracking deadline"
  IO.sleep 0
  if ← cancellationSeen.get then
    fail "ABANDON signaled the accepted Local Activity body"
  canceled.publish
  release.resolve (some ())
  awaitSignal bodyReturned
  started.retained.dispose

private def testWaitCancellationRemainsEngineSuspended : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let cancellationSeen : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let clock ← IO.mkRef (100 : Nat)
  let clockReads ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun _ _ cancellation => do
          entered.resolve (some ())
          while !(← release.isResolved) do
            if ← cancellation.isCancelled then
              unless ← cancellationSeen.isResolved do
                cancellationSeen.resolve (some ())
            IO.sleep 0
          bodyReturned.resolve (some ())
          pure (.error (.canceled none))) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 }) (effects := {
      nowMilliseconds := do
        clockReads.modify (· + 1)
        clock.get
      wallTime := pure { seconds := 1_800_000_000 }
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := (postHandoffCancellationRegistration
      .WAIT_CANCELLATION_COMPLETED).frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "WAIT fixture omitted retained execution"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start {
      task := heartbeatInitialTask
      shutdown
      ingestionTimeMilliseconds := 1
    } with
    | .ok started => pure started
    | .error _ => fail "WAIT initial heartbeat failed"
  awaitSignal entered
  started.publish
  let some advance := started.retained.advanceWithContext?
    | fail "WAIT session omitted contextual advance"
  clock.set 300
  clockReads.set 0
  let waiting ← match ← advance {
      task := postHandoffCancellationTask
      shutdown
      ingestionTimeMilliseconds := 200
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "WAIT cancellation heartbeat failed"
  unless waiting.reply.forceCreateNewWorkflowTask &&
      waiting.reply.commands.isEmpty do
    fail "WAIT cancellation escaped Engine suspension semantics"
  unless (← clockReads.get) == 1 do
    fail "WAIT suspension ignored its ingestion-based heartbeat deadline"
  awaitSignal cancellationSeen
  waiting.publish

  release.resolve (some ())
  awaitSignal bodyReturned
  clock.set 300
  let completed ← match ← advance {
      task := postHandoffWaitCompletionTask
      shutdown
      ingestionTimeMilliseconds := 400
    } with
    | .ok attempt => pure attempt
    | .error _ => fail "WAIT physical completion Workflow Task failed"
  unless !completed.reply.forceCreateNewWorkflowTask &&
      completed.reply.commands.size == 2 &&
      completed.reply.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker &&
      completed.reply.commands[1]!.command_type ==
        Temporal.Proto.commandStartTimer do
    fail "WAIT actual terminal result changed its deferred marker reply"
  let completion ← localActivityMarker completed.reply
  unless completion.data.complete_time.isSome do
    fail "WAIT physical completion omitted its completion time"
  match completion.result.status with
  | some (.cancelled _) => pure ()
  | _ => fail "WAIT physical cancellation did not produce a terminal marker"
  completed.publish
  started.retained.dispose

private def testRuntimeRetainsHeartbeatOwnerAcrossStickyPoll : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let deliverReplacement : IO.Promise (Option Unit) ← IO.Promise.new
  let firstSettled : IO.Promise (Option Bool) ← IO.Promise.new
  let secondCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let normalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let stickyRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyCalls ← IO.mkRef (0 : Nat)
  let normalCalls ← IO.mkRef (0 : Nat)
  let stickyCalls ← IO.mkRef (0 : Nat)
  let resets ← IO.mkRef (0 : Nat)
  let completions ← IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input _ cancellation => do
          bodyCalls.modify (· + 1)
          entered.resolve (some ())
          while !(← release.isResolved) &&
              !(← cancellation.isCancelled) do
            IO.sleep 0
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (config := { pollIntervalMilliseconds := 1 })
  let workflowHandler := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := heartbeatLocalActivityRegistration.frontend
    localActivities := some executor
  }
  let handlers := Temporal.Worker.Runtime.Handlers.ofWorkflowHandler
    workflowHandler (some #["AdapterWorkflow"])
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      let call ← normalCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        pure (.ok (some heartbeatInitialTask))
      else
        normalRepoll.resolve (some ())
        Temporal.Cancellation.wait cancellation
        pure (.error pollCancelled)
    else
      let call ← stickyCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal deliverReplacement
        pure (.ok (some heartbeatIncrementalTask))
      else
        stickyRepoll.resolve (some ())
        Temporal.Cancellation.wait cancellation
        pure (.error pollCancelled)
  let service : WorkerService := {
    pollWorkflowTask := pollWorkflow
    pollActivityTask := fun cancellation _ => do
      Temporal.Cancellation.wait cancellation
      pure (.error pollCancelled)
    completeWorkflowTask := fun request => do
      let index ← completions.modifyGet fun requests =>
        (requests.size, requests.push request)
      if index == 0 then firstSettled.resolve (some true)
      else if index == 1 then secondCompleted.resolve (some ())
      else fail "heartbeat runtime completed an unexpected Workflow Task"
      pure (.ok {})
    resetStickyTaskQueue := fun _ => do
      resets.modify (· + 1)
      pure (.ok ())
    respondQueryTaskCompleted := fun _ => pure (.ok ())
    shutdownWorker := fun _ => pure (.ok ())
    failWorkflowTask := fun _ => do
      firstSettled.resolve (some false)
      pure (.ok ())
    completeActivityTask := fun _ => pure (.ok ())
    failActivityTask := fun _ => pure (.ok ())
    cancelActivityTask := fun _ => pure (.ok ())
    heartbeatActivityTask := fun _ => pure (.ok {})
    getHistoryPage := fun _ _ =>
      fail "heartbeat runtime unexpectedly fetched full History"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "normal-queue" "heartbeat-worker" handlers
    (maxConcurrentWorkflowTasks := 2)
    (sticky := some {
      taskQueue := "sticky-heartbeat-worker"
      maxCachedWorkflows := 2
      scheduleToStartTimeoutSeconds := 5
      pollerCount := 1
    })
    (maxConcurrentLocalActivities := 1)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"heartbeat Runtime failed to start: {repr error}"
  awaitSignal entered
  let some (some accepted) ← IO.wait firstSettled.result?
    | fail "heartbeat Runtime dropped its first settlement signal"
  unless accepted do
    fail "heartbeat Runtime failed its forced checkpoint locally"
  awaitSignal normalRepoll
  release.resolve (some ())
  deliverReplacement.resolve (some ())
  awaitSignal secondCompleted
  awaitSignal stickyRepoll
  let requests ← completions.get
  unless requests.size == 2 &&
      requests[0]!.task_token == heartbeatInitialTask.task_token &&
      requests[1]!.task_token == heartbeatIncrementalTask.task_token do
    fail "heartbeat Runtime changed or duplicated Workflow Task ownership"
  unless requests[0]!.force_create_new_workflow_task &&
      requests[0]!.sticky_attributes.isSome &&
      requests[0]!.commands.size == 1 &&
      requests[0]!.commands[0]!.command_type ==
        Temporal.Proto.commandStartTimer do
    fail "heartbeat Runtime changed its forced sticky checkpoint"
  unless requests[1]!.commands.size == 1 &&
      requests[1]!.commands[0]!.command_type ==
        Temporal.Proto.commandRecordMarker do
    fail "heartbeat replacement omitted its Local Activity marker"
  unless (← bodyCalls.get) == 1 do
    fail "heartbeat replacement redispatched its retained Local Activity"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"heartbeat Runtime failed to close: {repr error}"
  unless (← resets.get) == 1 do
    fail "heartbeat Runtime did not reset its one retained run on close"

private def testDrivenRetainedLocalActivityTransactionality : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let failExecutionClock ← IO.mkRef false
  let clockReads ← IO.mkRef (0 : Nat)
  let localRegistry ← match
      Temporal.Worker.LocalActivity.Registry.empty.register
        "adapter.echo" stringCodec stringCodec
        (fun input context _ => do
          calls.modify (·.push context.request.activity_id)
          pure (.ok input)) with
    | .ok registry => pure registry
    | .error error => fail s!"Local Activity registration failed: {repr error}"
  let executor := Temporal.Worker.LocalActivity.BatchExecutor.ofRegistry
    localRegistry (effects := {
      nowMilliseconds := do
        if ← failExecutionClock.get then
          let read ← clockReads.modifyGet fun count =>
            let next := count + 1
            (next, next)
          if read >= 4 then
            throw (IO.userError "execution clock unavailable")
        pure 0
      wallTime := pure { seconds := 1_800_000_000 }
      sleepMilliseconds := fun _ => IO.sleep 0
    })
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := retainedLocalActivityRegistration.frontend
    localActivities := some executor
  }
  let some start := installed.startRetainedWithContext?
    | fail "driven handler omitted contextual retained start"
  let shutdown ← Temporal.Cancellation.create
  let started ← match ← start { task := currentTask, shutdown } with
    | .ok started => pure started
    | .error _ => fail "driven retained Local Activity start failed"
  let firstCompletion ← localActivityMarker started.reply
  unless firstCompletion.data.seq == 1 &&
      firstCompletion.data.activity_id == "adapter-local-activity-1" do
    fail "retained start changed its first Local Activity marker"
  let marker ← localActivityMarkerAttributes started.reply
  let delta := localActivityIncrementalTask marker
  let some advance := started.retained.advanceWithContext?
    | fail "driven retained session omitted contextual advance"
  clockReads.set 0
  failExecutionClock.set true
  match ← advance { task := delta, shutdown } with
  | .error (.taskFailure failure) =>
      unless failure.kind == .handler && failure.detail.contains "clockFailure" do
        fail "retained Local Activity executor failure lost classification"
  | .error _ => fail "retained Local Activity executor failure changed channel"
  | .ok _ => fail "retained Local Activity executor failure produced a candidate"
  failExecutionClock.set false
  match ← advance { task := delta, shutdown } with
  | .error (.taskFailure _) => pure ()
  | .error _ => fail "disposed Local Activity owner changed failure channel"
  | .ok _ => fail "disposed Local Activity owner was reused after failure"

  calls.set #[]
  let restarted ← match ← start { task := currentTask, shutdown } with
    | .ok started => pure started
    | .error _ => fail "fresh retained Local Activity replay failed"
  let restartedMarker ← localActivityMarkerAttributes restarted.reply
  let restartedDelta := localActivityIncrementalTask restartedMarker
  let some restartedAdvance := restarted.retained.advanceWithContext?
    | fail "fresh retained session omitted contextual advance"
  let candidate ← match ← restartedAdvance {
      task := restartedDelta, shutdown } with
    | .ok candidate => pure candidate
    | .error _ => fail "fresh retained Local Activity advance failed"
  let secondCompletion ← localActivityMarker candidate.reply
  unless secondCompletion.data.seq == 2 &&
      secondCompletion.data.activity_id == "adapter-local-activity-2" do
    fail "retained advance changed its second Local Activity marker"
  candidate.publish
  match ← restartedAdvance { task := restartedDelta, shutdown } with
  | .error (.taskFailure _) => pure ()
  | .error _ => fail "published driven session changed failure channel"
  | .ok _ => fail "published driven session accepted its old History delta"
  unless (← calls.get) == #[
      "adapter-local-activity-1",
      "adapter-local-activity-2"
    ] do
    fail "fresh retained Local Activity owner duplicated physical execution"
  restarted.retained.dispose

private def testProtocolMessageAdaptation : IO Unit := do
  let request := updateRequest "update-1"
  let body ← match _root_.temporal.api.update.v1.Request.encode request with
    | .ok body => pure body
    | .error _ => fail "Update request did not encode"
  let task := {
    currentTask with
    messages := #[{
      id := "request-1"
      protocol_instance_id := "update-1"
      sequencing_id := some (.event_id 1)
      body := some {
        type_url := "type.googleapis.com/temporal.api.update.v1.Request"
        value := body
      }
    }]
  }
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := updateFrontend
  }
  match ← installed.handle task with
  | .error _ =>
      fail "valid Update task failed at the Worker adapter"
  | .ok reply =>
      let expectedIds := #["request-1/accept", "request-1/complete"]
      unless reply.messages.map (·.id) == expectedIds do
        fail "Engine protocol messages changed at the Worker seam"
      let commandMessageIds := reply.commands.map fun command =>
        match command.attributes with
        | some (.protocol_message_command_attributes attributes) =>
            attributes.message_id
        | _ => ""
      unless commandMessageIds == expectedIds do
        fail "Engine protocol commands changed at the Worker seam"
      unless reply.queryResults.isEmpty && reply.legacyQueryResult.isNone do
        fail "Update output leaked into query reply fields"

private def testPatchCapabilityAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := patchFrontend
  }
  match ← installed.handle currentTask with
  | .error _ => fail "valid patch task failed at the Worker adapter"
  | .ok reply =>
      unless reply.coreUsedFlags == #[2] && reply.commands.size == 2 do
        fail "patch deduplication, visibility, or Core flag changed at the Worker seam"

private def testTypedFailureAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let malformed := { currentTask with history := some { events := #[] } }
  match ← installed.handle malformed with
  | .error (.taskFailure failure) =>
      unless failure.kind == .malformedHistory &&
          failure.cause ==
            Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure do
        fail "Engine validation lost its typed Workflow Task classification"
  | .error _ => fail "Engine failure changed its Worker seam"
  | .ok _ => fail "malformed Engine task produced a completion"

private def testLegacyQueryAdaptation : IO Unit := do
  let answered := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.answered (payloads 0x41))
  }
  match ← answered.handle legacyTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty &&
          !reply.forceCreateNewWorkflowTask do
        fail "legacy query leaked into Workflow Task completion output"
      let some result := reply.legacyQueryResult
        | fail "answered legacy query omitted its direct-query result"
      unless result.result_type == Temporal.Proto.queryResultTypeAnswered &&
          (result.answer.bind (·.payloads[0]?) |>.map (·.data)) ==
            some (ByteArray.mk #[0x41]) do
        fail "answered legacy query changed at the Worker seam"
  | .error _ => fail "answered legacy query became a task failure"

  let failed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.failed {
      «message» := "query failed"
      failure_info := some (.application_failure_info {
        «type» := "QueryError"
        non_retryable := true
      })
    })
  }
  match ← failed.handle legacyTask with
  | .ok reply =>
      let some result := reply.legacyQueryResult
        | fail "failed legacy query omitted its direct-query result"
      let some failure := result.failure
        | fail "failed legacy query omitted its structured Failure"
      unless result.result_type == Temporal.Proto.queryResultTypeFailed &&
          result.error_message == "query failed" &&
          failure.«message» == "query failed" do
        fail "failed legacy query changed at the Worker seam"
  | .error _ => fail "failed query outcome became a Workflow Task failure"

  let errored := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyErrorFrontend
  }
  match ← errored.handle legacyTask with
  | .error (.taskFailure failure) =>
      unless failure.kind == .handler &&
          (failure.detail.splitOn "legacy query handler failed").length > 1 do
        fail "legacy Engine error lost its typed failure classification"
  | .error _ => fail "legacy Engine error changed its Worker failure seam"
  | .ok _ => fail "legacy Engine error produced a direct-query success"

private def completionResult?
    (reply : Temporal.Worker.Runtime.WorkflowReply) :
    Option Activation.Payloads := do
  let command ← reply.commands[0]?
  match command.attributes with
  | some (.complete_workflow_execution_command_attributes attributes) =>
      attributes.result
  | _ => none

private def completionResultField?
    (commands : Array Engine.WireCommand) :
    Option (Option Activation.Payloads) := do
  if commands.size != 1 then none else
    let command := commands[0]!
    if command.command_type !=
        Temporal.Proto.commandCompleteWorkflowExecution then
      none
    else
      match command.attributes with
      | some (.complete_workflow_execution_command_attributes attributes) =>
          some attributes.result
      | _ => none

private def expectAbsentWorkflowResult
    (label : String) (commands : Array Engine.WireCommand) : IO Unit := do
  let some result := completionResultField? commands
    | fail s!"{label} omitted its sole CompleteWorkflow command"
  unless result.isNone do
    fail s!"{label} encoded zero payloads as a present result"

private def expectRetainedWorkflowResult
    (label : String) (commands : Array Engine.WireCommand) : IO Unit := do
  let some (some result) := completionResultField? commands
    | fail s!"{label} omitted its one-payload CompleteWorkflow result"
  unless result.payloads.size == 1 do
    fail s!"{label} changed the result payload count"
  let actual := result.payloads[0]!
  let expected := resultCardinalityPayload
  unless actual.data == expected.data &&
      actual.metadata.size == expected.metadata.size &&
      actual.metadata.get? "encoding" == expected.metadata.get? "encoding" &&
      actual.metadata.get? "cardinality-test" ==
        expected.metadata.get? "cardinality-test" do
    fail s!"{label} altered the exact result payload envelope"

private def testWorkflowResultCardinality : IO Unit := do
  let zero : Activation.Payloads := { payloads := #[] }
  let one : Activation.Payloads := { payloads := #[resultCardinalityPayload] }
  let multiple : Activation.Payloads := {
    payloads := #[resultCardinalityPayload, Temporal.Payloads.nullPayload]
  }

  let statelessZero ← match
      Registered.startSession (resultCardinalityRegistration zero)
        "default" currentTask with
    | .ok result => pure result
    | .error error =>
        fail s!"zero-payload Registered Workflow failed: {repr error}"
  expectAbsentWorkflowResult "zero-payload Registered Workflow"
    statelessZero.completion.commands

  let statelessOne ← match
      Registered.startSession (resultCardinalityRegistration one)
        "default" currentTask with
    | .ok result => pure result
    | .error error =>
        fail s!"one-payload Registered Workflow failed: {repr error}"
  expectRetainedWorkflowResult "one-payload Registered Workflow"
    statelessOne.completion.commands

  match Registered.startSession (resultCardinalityRegistration multiple)
      "default" currentTask with
  | .error (.frontendFailure 3 (.definition (.resultEncode 2))) => pure ()
  | .error error =>
      fail s!"multi-payload Registered Workflow changed error: {repr error}"
  | .ok result =>
      fail s!"multi-payload Registered Workflow emitted {result.completion.commands.size} commands"

  let statefulZero ← match StatefulRegistered.startSession
      (statefulResultCardinalityRegistration zero) "default" currentTask with
    | .ok result => pure result
    | .error error =>
        fail s!"zero-payload StatefulRegistered Workflow failed: {repr error}"
  expectAbsentWorkflowResult "zero-payload StatefulRegistered Workflow"
    statefulZero.completion.commands

  let statefulOne ← match StatefulRegistered.startSession
      (statefulResultCardinalityRegistration one) "default" currentTask with
    | .ok result => pure result
    | .error error =>
        fail s!"one-payload StatefulRegistered Workflow failed: {repr error}"
  expectRetainedWorkflowResult "one-payload StatefulRegistered Workflow"
    statefulOne.completion.commands

  match StatefulRegistered.startSession
      (statefulResultCardinalityRegistration multiple) "default" currentTask with
  | .error (.frontendFailure 3 (.definition (.resultEncode 2))) => pure ()
  | .error error =>
      fail s!"multi-payload StatefulRegistered Workflow changed error: {repr error}"
  | .ok result =>
      fail s!"multi-payload StatefulRegistered Workflow emitted {result.completion.commands.size} commands"

  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := (resultCardinalityRegistration one).frontend
  }
  match ← installed.handle currentTask with
  | .error _ =>
      fail "Worker adapter rejected a one-payload Workflow"
  | .ok reply =>
      expectRetainedWorkflowResult "Worker adapter" reply.commands

private def testTypedWorkflowRegistry : IO Unit := do
  unless (Temporal.Worker.WorkflowEngine.Registry.create? "").isNone &&
      (Temporal.Worker.WorkflowEngine.Registry.create? "   ").isNone &&
      (Temporal.Worker.WorkflowEngine.Registry.create? "bad\nnamespace").isNone do
    fail "the Workflow registry admitted an unsafe namespace"
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe Workflow registry namespace was rejected"
  unless (empty.register? "" alphaRegistration).isNone &&
      (empty.register? "   " alphaRegistration).isNone &&
      (empty.register? "bad\nworkflow" alphaRegistration).isNone do
    fail "the Workflow registry admitted an unsafe type name"
  let some alpha := empty.register? "AlphaWorkflow" alphaRegistration
    | fail "the first typed Workflow registration was rejected"
  unless (alpha.register? "AlphaWorkflow" betaRegistration).isNone do
    fail "the Workflow registry admitted a duplicate type name"
  let some registry := alpha.register? "BetaWorkflow" betaRegistration
    | fail "the heterogeneous Workflow registration was rejected"
  unless registry.names == #["AlphaWorkflow", "BetaWorkflow"] do
    fail "the Workflow registry changed deterministic registration order"
  unless (empty.workflowOnlyHandlersForNamespace? "default").isNone do
    fail "an empty Workflow registry assembled a Workflow poller"
  unless (registry.workflowOnlyHandlersForNamespace? "other").isNone &&
      (registry.handlersForNamespace? "other"
        Temporal.Worker.Runtime.Registry.empty).isNone do
    fail "Workflow registry assembly admitted a different runtime namespace"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "the Workflow registry rejected its authoritative namespace"
  unless assembled.pollerMode == .workflowOnly &&
      assembled.supportedWorkflowTypes ==
        some #["AlphaWorkflow", "BetaWorkflow"] do
    fail "Workflow runtime admission was not derived from registry names"
  unless assembled.startRetained?.isSome do
    fail "typed Workflow registry omitted retained execution support"
  let some combined := registry.handlersForNamespace? "default"
      Temporal.Worker.Runtime.Registry.empty
    | fail "combined Workflow registry assembly was rejected"
  unless combined.pollerMode == .workflowAndActivity &&
      combined.supportedWorkflowTypes.isNone do
    fail "combined registration coupled Activity routing to Workflow types"

  match ← assembled.workflow
      (registeredTask "AlphaWorkflow") with
  | .error _ =>
      fail "AlphaWorkflow registry dispatch failed"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "AlphaWorkflow omitted its typed completion result"
      match stringCodec.decode result with
      | .ok "alpha-output" => pure ()
      | .ok other => fail s!"AlphaWorkflow produced '{other}'"
      | .error error =>
          fail s!"AlphaWorkflow result did not use its String codec: {repr error}"

  match ← assembled.workflow
      (registeredTask "BetaWorkflow" (some (stringCodec.encode "beta-input"))) with
  | .error _ =>
      fail "BetaWorkflow registry dispatch failed"
  | .ok reply =>
      let some command := reply.commands[0]?
        | fail "BetaWorkflow omitted its completion command"
      match command.attributes with
      | some (.complete_workflow_execution_command_attributes attributes) =>
          unless attributes.result.isNone do
            fail "zero-value Workflow result was encoded as present-empty"
      | _ => fail "BetaWorkflow did not complete successfully"

private def testSharedWorkflowDefinitionRegistry : IO Unit := do
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe shared-definition registry namespace was rejected"
  unless (empty.registerDefinition?
      { sharedDefinition with name := "" } staleRegistration).isNone do
    fail "shared Workflow registration admitted an unsafe definition name"
  let some stateless := empty.registerDefinition?
      sharedDefinition staleRegistration
    | fail "shared Workflow definition registration was rejected"
  unless (stateless.registerDefinition?
      sharedDefinition staleRegistration).isNone do
    fail "shared Workflow definition bypassed duplicate-name detection"
  let some registry := stateless.registerStatefulDefinition?
      sharedStatefulDefinition staleStatefulRegistration
    | fail "shared stateful Workflow definition registration was rejected"
  unless registry.names == #[sharedDefinition.name,
      sharedStatefulDefinition.name] do
    fail "shared definitions did not authoritatively supply registry names"
  let some assembled := registry.workflowOnlyHandlersForNamespace? "default"
    | fail "shared Workflow definition registry did not assemble"

  match ← assembled.workflow (registeredTask sharedDefinition.name) with
  | .error _ =>
      fail "shared Workflow definition did not override its stale input codec"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "shared Workflow definition omitted its result"
      unless result.payloads.all (fun payload =>
          payload.data.extract 0 1 == "D".toUTF8) do
        fail "shared Workflow result bypassed its payload-codec chain"
      match sharedDefinition.resultConverter.decode result with
      | .ok "definition-output" => pure ()
      | .ok other =>
          fail s!"shared Workflow definition produced '{other}'"
      | .error error =>
          fail s!"shared Workflow definition result was invalid: {repr error}"

  let encodedStatefulInput ← match
      sharedStatefulDefinition.inputConverter.encode "stateful" with
    | .ok payloads => pure payloads
    | .error error => fail s!"shared stateful input conversion failed: {repr error}"
  match ← assembled.workflow
      (registeredTask sharedStatefulDefinition.name
        (some encodedStatefulInput)) with
  | .error _ =>
      fail "shared stateful definition did not override its stale input codec"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "shared stateful Workflow definition omitted its result"
      match sharedStatefulDefinition.resultConverter.decode result with
      | .ok "stateful:8" => pure ()
      | .ok other =>
          fail s!"shared stateful Workflow definition produced '{other}'"
      | .error error =>
          fail s!"shared stateful definition result was invalid: {repr error}"

private def testStatefulWorkflowRegistry : IO Unit := do
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe stateful Workflow registry namespace was rejected"
  let some stateless := empty.register? "AlphaWorkflow" alphaRegistration
    | fail "stateless registration failed beside a stateful definition"
  unless (stateless.registerStateful? "AlphaWorkflow"
      statefulRegistration).isNone do
    fail "stateful registration bypassed cross-kind duplicate detection"
  let some registry := stateless.registerStateful?
      "StatefulWorkflow" statefulRegistration
    | fail "typed-state Workflow registration was rejected"
  unless registry.names == #["AlphaWorkflow", "StatefulWorkflow"] do
    fail "stateful registration changed deterministic registry order"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "mixed stateless/stateful Workflow registry did not assemble"
  unless assembled.supportedWorkflowTypes ==
      some #["AlphaWorkflow", "StatefulWorkflow"] do
    fail "stateful Workflow type was omitted from Worker admission"
  match ← assembled.workflow
      (registeredTask "StatefulWorkflow"
        (some (stringCodec.encode "typed"))) with
  | .error _ => fail "stateful Workflow registry dispatch failed"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "stateful Workflow omitted its typed completion result"
      match stringCodec.decode result with
      | .ok "typed:5" => pure ()
      | .ok other => fail s!"stateful Workflow produced '{other}'"
      | .error error =>
          fail s!"stateful Workflow result did not use its codec: {repr error}"

private def testWorkflowRegistryVersioningBehavior : IO Unit := do
  let pinned : Registered Unit String := {
    alphaRegistration with
    versioningBehavior := .VERSIONING_BEHAVIOR_PINNED
  }
  let autoUpgrade : StatefulRegistered String Nat String := {
    statefulRegistration with
    versioningBehavior := .VERSIONING_BEHAVIOR_AUTO_UPGRADE
  }
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe versioning-behavior registry namespace was rejected"
  unless (empty.registerFrontend? "UnknownBehaviorWorkflow" frontend
      (.«Unknown.Value» 99)).isNone do
    fail "custom Workflow frontend accepted an unknown versioning behavior"
  let some withPinned := empty.register? "PinnedWorkflow" pinned
    | fail "pinned Workflow registration was rejected"
  let some withAutoUpgrade := withPinned.registerStateful?
      "AutoUpgradeWorkflow" autoUpgrade
    | fail "auto-upgrade stateful Workflow registration was rejected"
  let some registry := withAutoUpgrade.registerFrontend?
      "CustomPinnedWorkflow" frontend .VERSIONING_BEHAVIOR_PINNED
    | fail "custom pinned Workflow frontend registration was rejected"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "versioning-behavior registry did not assemble"

  match ← assembled.workflow (registeredTask "PinnedWorkflow") with
  | .ok reply =>
      unless reply.versioningBehavior == .VERSIONING_BEHAVIOR_PINNED do
        fail "Registered Workflow lost its pinned versioning behavior"
  | .error _ => fail "pinned Registered Workflow dispatch failed"

  match ← assembled.workflow
      (registeredTask "AutoUpgradeWorkflow"
        (some (stringCodec.encode "typed"))) with
  | .ok reply =>
      unless reply.versioningBehavior ==
          .VERSIONING_BEHAVIOR_AUTO_UPGRADE do
        fail "StatefulRegistered Workflow lost its auto-upgrade behavior"
  | .error _ => fail "auto-upgrade StatefulRegistered Workflow dispatch failed"

  match ← assembled.workflow (registeredTask "CustomPinnedWorkflow") with
  | .ok reply =>
      unless reply.versioningBehavior == .VERSIONING_BEHAVIOR_PINNED do
        fail "custom Workflow frontend lost its pinned versioning behavior"
  | .error _ => fail "custom pinned Workflow frontend dispatch failed"

private def countingHandler
    (calls : IO.Ref Nat) : Temporal.Worker.Runtime.WorkflowTaskHandler := {
  handle := fun _ => do
    calls.modify (· + 1)
    pure (.ok { commands := #[] })
}

private def testWorkflowRegistryExactInvocation : IO Unit := do
  let alphaCalls ← IO.mkRef 0
  let betaCalls ← IO.mkRef 0
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe probe registry namespace was rejected"
  let some alpha := empty.registerOpaqueHandler? "AlphaWorkflow"
      (countingHandler alphaCalls)
    | fail "the first probe handler registration was rejected"
  let some registry := alpha.registerOpaqueHandler? "BetaWorkflow"
      { countingHandler betaCalls with requiresRetainedWorkflowTasks := true }
    | fail "the second probe handler registration was rejected"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "the probe registry rejected its authoritative namespace"
  unless assembled.startRetained?.isNone do
    fail "opaque Workflow handlers were advertised as retained sessions"
  unless assembled.requiresRetainedWorkflowTasks do
    fail "Workflow registry dropped an opaque handler's retention requirement"

  for malformed in #[
      { currentTask with workflow_type := none },
      { currentTask with workflow_type := some { name := "" } },
      { currentTask with workflow_type := some { name := "   " } }
    ] do
    match ← assembled.workflow malformed with
    | .error (.message _) => pure ()
    | .error _ => fail "malformed Workflow type changed its failure channel"
    | .ok _ => fail "malformed Workflow type fabricated a completion"
  unless (← alphaCalls.get) == 0 && (← betaCalls.get) == 0 do
    fail "malformed Workflow dispatch invoked a registered handler"

  match ← assembled.workflow
      (registeredTask "UnknownWorkflow") with
  | .error (.message detail) =>
      unless detail.contains "UnknownWorkflow" do
        fail "unknown Workflow dispatch lost its safe type diagnostic"
  | .error _ => fail "unknown Workflow dispatch changed its failure channel"
  | .ok _ => fail "unknown Workflow dispatch fabricated a completion"
  unless (← alphaCalls.get) == 0 && (← betaCalls.get) == 0 do
    fail "unknown Workflow dispatch invoked a registered handler"

  match ← assembled.workflow
      (registeredTask "AlphaWorkflow") with
  | .ok _ => pure ()
  | .error _ => fail "exact AlphaWorkflow dispatch failed"
  unless (← alphaCalls.get) == 1 && (← betaCalls.get) == 0 do
    fail "AlphaWorkflow dispatch invoked the wrong handler"

  match ← assembled.workflow
      (registeredTask "BetaWorkflow") with
  | .ok _ => pure ()
  | .error _ => fail "exact BetaWorkflow dispatch failed"
  unless (← alphaCalls.get) == 1 && (← betaCalls.get) == 1 do
    fail "BetaWorkflow dispatch invoked the wrong handler"

def run : IO Unit := do
  testSuccessfulAdaptation
  testDrivenLocalActivityAdaptation
  testQueuedCancellationLiveDriveAndReplay
  testExpiredHeartbeatConsumesQueuedCancellation
  testLocalActivityFailureBoundary
  testLocalActivityObservesWorkerShutdown
  testRetainedAdaptationPublication
  testRetainedLocalActivityHeartbeat
  testTryCancelPhysicalTrackingHeartbeats
  testTerminalReplyDoesNotWaitForTryTracking
  testTerminalPromptlyCancelsAcceptedExecution
  testAbandonDoesNotTrackPhysically
  testWaitCancellationRemainsEngineSuspended
  testRuntimeRetainsHeartbeatOwnerAcrossStickyPoll
  testDrivenRetainedLocalActivityTransactionality
  testProtocolMessageAdaptation
  testPatchCapabilityAdaptation
  testTypedFailureAdaptation
  testLegacyQueryAdaptation
  testWorkflowResultCardinality
  testTypedWorkflowRegistry
  testSharedWorkflowDefinitionRegistry
  testStatefulWorkflowRegistry
  testWorkflowRegistryVersioningBehavior
  testWorkflowRegistryExactInvocation
  IO.println "Temporal live Workflow Engine adapter tests passed"

end Temporal.Test.WorkflowEngineAdapter

def main : IO Unit :=
  Temporal.Test.WorkflowEngineAdapter.run
