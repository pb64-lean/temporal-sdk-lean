import Temporal.Workflow.Replay

namespace Temporal.Test.Replay

open Temporal.Workflow.Command
open Temporal.Workflow.Replay

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectError
    (result : Except Temporal.Workflow.Replay.Error
      (Array Temporal.Workflow.Replay.Match))
    (predicate : Temporal.Workflow.Replay.Error → Bool)
    (detail : String) : IO Unit :=
  match result with
  | .error error => expect (predicate error) detail
  | .ok _ => fail detail

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (id : Int64) (eventType : EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def scheduleActivity
    (activityId activityType : String) (input : String := "command") : Intent :=
  .scheduleActivity {
    activity_id := activityId
    activity_type := some { name := activityType }
    input := some { payloads := #[{ data := input.toUTF8 }] }
    start_to_close_timeout := some { seconds := 10 }
  }

private def activityScheduled
    (id workflowTaskCompletedEventId : Int64)
    (activityId activityType : String) (input : String := "history") : Event := {
  event id Temporal.Proto.eventActivityTaskScheduled with
  attributes := some (.activity_task_scheduled_event_attributes {
    activity_id := activityId
    activity_type := some { name := activityType }
    input := some { payloads := #[{ data := input.toUTF8 }] }
    start_to_close_timeout := some { seconds := 99 }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def startTimer (timerId : String) (seconds : Int64 := 10) : Intent :=
  .startTimer {
    timer_id := timerId
    start_to_fire_timeout := some { seconds }
  }

private def timerStarted
    (id workflowTaskCompletedEventId : Int64)
    (timerId : String) (seconds : Int64 := 99) : Event := {
  event id Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    start_to_fire_timeout := some { seconds }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def startChild
    (temporalNamespace workflowId workflowType control : String) : Intent :=
  .startChildWorkflow {
    «namespace» := temporalNamespace
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    control := control
  }

private def childInitiated
    (id workflowTaskCompletedEventId : Int64)
    (temporalNamespace workflowId workflowType control : String) : Event := {
  event id Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := temporalNamespace
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    control := control
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def testOrderedMatchingAndCompatibleDrift : IO Unit := do
  let matched ← match matchRecordedCommands #[
      scheduleActivity "charge" "ChargeCard" "new-input",
      startTimer "backoff" 10
    ] 4 #[
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      activityScheduled 5 4 "charge" "ChargeCard" "old-input",
      event 6 Temporal.Proto.eventActivityTaskStarted,
      timerStarted 7 4 "backoff" 600,
      event 8 Temporal.Proto.eventTimerFired
    ] with
    | .ok matched => pure matched
    | .error error => fail s!"compatible replay was rejected: {repr error}"
  expect (matched == #[
      { commandIndex := 0, eventId := 5, kind := .scheduleActivity },
      { commandIndex := 1, eventId := 7, kind := .startTimer }
    ]) "recorded command order or match IDs changed"

private def testKindAndOrderMismatch : IO Unit := do
  expectError (matchRecordedCommands #[startTimer "t"] 4 #[
      activityScheduled 5 4 "a" "A"
    ])
    (fun | .commandKindMismatch 5 0 .startTimer .scheduleActivity => true
         | _ => false)
    "Timer intent matched an Activity event"
  expectError (matchRecordedCommands #[
      scheduleActivity "a" "A", startTimer "t"
    ] 4 #[timerStarted 5 4 "t", activityScheduled 6 4 "a" "A"])
    (fun | .commandKindMismatch 5 0 .scheduleActivity .startTimer => true
         | _ => false)
    "reordered command events were accepted"

private def testMissingUnexpectedAndIdentityMismatch : IO Unit := do
  expectError (matchRecordedCommands #[startTimer "t"] 4 #[])
    (fun | .missingRecordedCommand 0 .startTimer => true | _ => false)
    "missing recorded Timer was accepted"
  expectError (matchRecordedCommands #[] 4 #[timerStarted 5 4 "t"])
    (fun | .unexpectedRecordedCommand 5 .startTimer 0 => true | _ => false)
    "unexpected recorded Timer was accepted"
  expectError (matchRecordedCommands #[startTimer "expected"] 4 #[
      timerStarted 5 4 "actual"
    ])
    (fun | .operationIdentityMismatch 5 0 .startTimer "timer_id" => true
         | _ => false)
    "Timer identity drift was accepted"
  expectError (matchRecordedCommands #[
      scheduleActivity "a" "ExpectedType"
    ] 4 #[activityScheduled 5 4 "a" "ActualType"])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleActivity "activity_type" =>
          true
      | _ => false)
    "Activity type drift was accepted"

private def testWorkflowTaskCorrelationAndTerminalFamily : IO Unit := do
  expectError (matchRecordedCommands #[startTimer "t"] 4 #[
      timerStarted 5 99 "t"
    ])
    (fun | .workflowTaskCompletionMismatch 5 0 4 99 => true | _ => false)
    "foreign Workflow Task completion reference was accepted"
  let completed : Intent := .completeWorkflow {}
  let failedEvent := {
    event 5 Temporal.Proto.eventWorkflowExecutionFailed with
    attributes := some (.workflow_execution_failed_event_attributes {
      workflow_task_completed_event_id := 4
    })
  }
  expectError (matchRecordedCommands #[completed] 4 #[failedEvent])
    (fun | .commandKindMismatch 5 0 .completeWorkflow .failWorkflow => true
         | _ => false)
    "terminal command family drift was accepted"

private def testExternalControlIdentity : IO Unit := do
  let signalIntent : Intent := .signalExternalWorkflow {
    execution := some { workflow_id := "target" }
    signal_name := "ready"
    control := "signal-command-1"
  }
  let signalEvent := {
    event 5 Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated with
    attributes := some
      (.signal_external_workflow_execution_initiated_event_attributes {
      workflow_task_completed_event_id := 4
      workflow_execution := some { workflow_id := "target" }
      signal_name := "ready"
      control := "signal-command-2"
    })
  }
  expectError (matchRecordedCommands #[signalIntent] 4 #[signalEvent])
    (fun
      | .operationIdentityMismatch 5 0 .signalExternalWorkflow "control" =>
          true
      | _ => false)
    "external Signal control-ID drift was accepted"
  let cancelIntent : Intent := .requestCancelExternalWorkflow {
    workflow_id := "target"
    control := "cancel-command-1"
  }
  let cancelEvent := {
    event 5
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated with
    attributes := some
      (.request_cancel_external_workflow_execution_initiated_event_attributes {
        workflow_task_completed_event_id := 4
        workflow_execution := some { workflow_id := "target" }
        control := "cancel-command-2"
      })
  }
  expectError (matchRecordedCommands #[cancelIntent] 4 #[cancelEvent])
    (fun
      | .operationIdentityMismatch 5 0 .requestCancelExternalWorkflow
          "control" => true
      | _ => false)
    "external cancellation control-ID drift was accepted"

private def testChildCommandIdentity : IO Unit := do
  let intent := startChild "payments" "child-1" "Child" "child-command-1"
  expectError (matchRecordedCommands #[intent] 4 #[
      childInitiated 5 4 "orders" "child-1" "Child" "child-command-1"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .startChildWorkflow "namespace" => true
      | _ => false)
    "Child Workflow namespace drift was accepted"
  expectError (matchRecordedCommands #[intent] 4 #[
      childInitiated 5 4 "payments" "child-1" "Child" "child-command-2"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .startChildWorkflow "control" => true
      | _ => false)
    "Child Workflow control-ID drift was accepted"

private def testImmediateCommandFamilies : IO Unit := do
  let marker := {
    event 5 Temporal.Proto.eventMarkerRecorded with
    attributes := some (.marker_recorded_event_attributes {
      marker_name := "side-effect"
      workflow_task_completed_event_id := 4
    })
  }
  let upsert := {
    event 6 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
    attributes := some (.upsert_workflow_search_attributes_event_attributes {
      workflow_task_completed_event_id := 4
    })
  }
  let memo := {
    event 7 Temporal.Proto.eventWorkflowPropertiesModified with
    attributes := some (.workflow_properties_modified_event_attributes {
      workflow_task_completed_event_id := 4
    })
  }
  let matched ← match matchRecordedCommands #[
      .recordMarker { marker_name := "side-effect" },
      .upsertSearchAttributes {},
      .modifyWorkflowProperties {}
    ] 4 #[marker, upsert, memo] with
    | .ok matched => pure matched
    | .error error => fail s!"immediate commands failed replay: {repr error}"
  expect (matched.map (·.kind) == #[
      .recordMarker, .upsertSearchAttributes, .modifyWorkflowProperties
    ]) "immediate command order changed during replay"
  expectError (matchRecordedCommands #[
      .recordMarker { marker_name := "different" }
    ] 4 #[marker])
    (fun
      | .operationIdentityMismatch 5 0 .recordMarker "marker_name" => true
      | _ => false)
    "marker-name drift was accepted"

private def protocolIntent
    (messageId : String) (expectedEvent : ProtocolEvent) : Intent :=
  .protocolMessage {
    attributes := { message_id := messageId }
    expectedEvent
  }

private def updateAccepted
    (eventId sequencingEventId : Int64)
    (requestMessageId updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED with
  attributes := some (.workflow_execution_update_accepted_event_attributes {
    protocol_instance_id := updateId
    accepted_request_message_id := requestMessageId
    accepted_request_sequencing_event_id := sequencingEventId
  })
}

private def updateCompleted
    (eventId acceptedEventId : Int64) (updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED with
  attributes := some (.workflow_execution_update_completed_event_attributes {
    «meta» := some { update_id := updateId }
    accepted_event_id := acceptedEventId
    outcome := some { value := some (.success {}) }
  })
}

private def testUpdateProtocolCorrelation : IO Unit := do
  let intents := #[
    protocolIntent "request-1/accept"
      (.updateAccepted "update-1" "request-1" 3),
    protocolIntent "request-1/complete" (.updateCompleted "update-1")
  ]
  let matched ← match matchRecordedCommands intents 4 #[
      updateAccepted 5 3 "request-1" "update-1",
      updateCompleted 6 5 "update-1"
    ] with
    | .ok matched => pure matched
    | .error error => fail s!"Update protocol replay failed: {repr error}"
  expect (matched.map (·.kind) == #[.protocolMessage, .protocolMessage])
    "Update protocol events did not retain their command family"
  expectError (matchRecordedCommands intents 4 #[
      updateAccepted 5 2 "request-1" "update-1",
      updateCompleted 6 5 "update-1"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .protocolMessage
          "accepted_request_sequencing_event_id" => true
      | _ => false)
    "Update acceptance sequencing drift was accepted"
  expectError (matchRecordedCommands intents 4 #[
      updateAccepted 5 3 "request-1" "update-1",
      updateCompleted 6 5 "different-update"
    ])
    (fun
      | .operationIdentityMismatch 6 1 .protocolMessage "update_id" => true
      | _ => false)
    "Update completion correlation drift was accepted"
  expectError (matchRecordedCommands intents 4 #[
      updateAccepted 5 3 "request-1" "update-1",
      updateCompleted 6 4 "update-1"
    ])
    (fun
      | .operationIdentityMismatch 6 1 .protocolMessage
          "accepted_event_id" => true
      | _ => false)
    "Update completion accepted-event drift was accepted"
  let missingOutcome := {
    event 6 .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED with
    attributes := some
      (.workflow_execution_update_completed_event_attributes {
        «meta» := some { update_id := "update-1" }
        accepted_event_id := 5
      })
  }
  expectError (matchRecordedCommands intents 4 #[
      updateAccepted 5 3 "request-1" "update-1",
      missingOutcome
    ])
    (fun
      | .operationIdentityMismatch 6 1 .protocolMessage "outcome" => true
      | _ => false)
    "Update completion without an Outcome was accepted"

def run : IO Unit := do
  testOrderedMatchingAndCompatibleDrift
  testKindAndOrderMismatch
  testMissingUnexpectedAndIdentityMismatch
  testWorkflowTaskCorrelationAndTerminalFamily
  testExternalControlIdentity
  testChildCommandIdentity
  testImmediateCommandFamilies
  testUpdateProtocolCorrelation
  IO.println "Temporal Workflow replay command-matching tests passed"

end Temporal.Test.Replay

def main : IO Unit :=
  Temporal.Test.Replay.run
