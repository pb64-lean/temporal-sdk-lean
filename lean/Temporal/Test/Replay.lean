import Temporal.Workflow.Replay

namespace Temporal.Test.Replay

open Temporal.Workflow.Command
open Temporal.Workflow.Replay

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectError {α : Type}
    (result : Except Temporal.Workflow.Replay.Error α)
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

private def workflowTaskCompleted
    (id : Int64) (coreUsedFlags : Array UInt32 := #[]) : Event := {
  event id Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    sdk_metadata := some { core_used_flags := coreUsedFlags }
  })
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

private def localActivityMarker (id workflowTaskCompletedEventId : Int64) : Event := {
  event id Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := Temporal.Workflow.LocalActivity.markerName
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

private def scheduleNexus
    (endpoint service operation : String) (input : String := "command") : Intent :=
  .scheduleNexusOperation {
    endpoint
    service
    operation
    input := some { data := input.toUTF8 }
    schedule_to_close_timeout := some { seconds := 10 }
  }

private def nexusScheduled
    (id workflowTaskCompletedEventId : Int64)
    (endpoint service operation : String) (input : String := "history") : Event := {
  event id .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
  attributes := some (.nexus_operation_scheduled_event_attributes {
    endpoint
    service
    operation
    input := some { data := input.toUTF8 }
    schedule_to_close_timeout := some { seconds := 99 }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    request_id := "request-1"
  })
}

private def nexusCancelRequested
    (id workflowTaskCompletedEventId scheduledEventId : Int64) : Event := {
  event id .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED with
  attributes := some (.nexus_operation_cancel_requested_event_attributes {
    scheduled_event_id := scheduledEventId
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

private def testUserMetadataMatching : IO Unit := do
  let metadata : UserMetadata := {
    summary := some { data := "charge card".toUTF8 }
  }
  let intent := Intent.withUserMetadata metadata
    (scheduleActivity "charge" "ChargeCard")
  let recorded := {
    activityScheduled 5 4 "charge" "ChargeCard" with
    user_metadata := some metadata
  }
  match matchRecordedCommands #[intent] 4 #[recorded] with
  | .ok #[matched] =>
      expect (matched.kind == .scheduleActivity)
        "metadata changed replay command identity"
  | .ok _ => fail "metadata changed replay match cardinality"
  | .error error => fail s!"matching metadata was rejected: {repr error}"
  expectError (matchRecordedCommands #[intent] 4 #[
      activityScheduled 5 4 "charge" "ChargeCard"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleActivity "user_metadata" => true
      | _ => false)
    "missing recorded command metadata was accepted"
  expectError (matchRecordedCommands #[scheduleActivity "charge" "ChargeCard"]
      4 #[recorded])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleActivity "user_metadata" => true
      | _ => false)
    "removing command metadata during replay was accepted"
  expectError (matchRecordedCommands #[.withUserMetadata metadata intent] 4 #[recorded])
    (· == .invalidCommand 0 .nestedUserMetadata)
    "a second metadata wrapper matched the recorded Activity"

  let patch := Intent.withUserMetadata metadata
    (.setPatchMarker { id := "optional", deprecated := true })
  match matchRecordedCommands #[patch] 4 #[] with
  | .ok #[] => pure ()
  | _ => fail "a valid annotated patch was no longer optional"
  let nested := Intent.withUserMetadata metadata patch
  expectError (matchRecordedCommands #[nested] 4 #[])
    (· == .invalidCommand 0 .nestedUserMetadata)
    "a double-wrapped patch was skipped against empty history"
  expectError (matchRecordedCommands #[nested, startTimer "t"] 4 #[timerStarted 5 4 "t"])
    (· == .invalidCommand 0 .nestedUserMetadata)
    "a double-wrapped patch was skipped before a recorded Timer"

private def testDuplicateActivityIdsMatchPositionally : IO Unit := do
  let intents := #[
    scheduleActivity "duplicate" "A",
    scheduleActivity "duplicate" "B"
  ]
  let matched ← match matchRecordedCommands intents 4 #[
      activityScheduled 5 4 "duplicate" "A",
      activityScheduled 6 4 "duplicate" "B"
    ] with
    | .ok matched => pure matched
    | .error error =>
        fail s!"duplicate Activity IDs failed positional replay: {repr error}"
  expect (matched == #[
      { commandIndex := 0, eventId := 5, kind := .scheduleActivity },
      { commandIndex := 1, eventId := 6, kind := .scheduleActivity }
    ]) "duplicate Activity IDs were not matched in command order"

  expectError (matchRecordedCommands intents 4 #[
      activityScheduled 5 4 "duplicate" "B",
      activityScheduled 6 4 "duplicate" "A"
    ] (idAndTypeChecksAlreadyEnabled := true))
    (fun
      | .operationIdentityMismatch 5 0 .scheduleActivity "activity_type" =>
          true
      | _ => false)
    "duplicate Activity IDs allowed Activity types to be reordered"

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
    ] 4 #[activityScheduled 5 4 "a" "ActualType"]
      (idAndTypeChecksAlreadyEnabled := true))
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

private def testExactWorkflowTaskCoreFlagLookup : IO Unit := do
  let lookahead := #[
    workflowTaskCompleted 4 #[2],
    timerStarted 5 4 "first",
    workflowTaskCompleted 8 #[1],
    timerStarted 9 8 "second"
  ]
  expect (observesCoreFlagAt 2 4 lookahead)
    "exact Core flag lookup missed its Workflow Task completion"
  expect (!(observesCoreFlagAt 1 4 lookahead))
    "a Core flag on a different lookahead completion leaked backward"
  expect (observesCoreFlagAt 1 8 lookahead)
    "exact Core flag lookup missed the later Workflow Task completion"
  expect (!(observesCoreFlagAt 2 8 lookahead))
    "a Core flag on an earlier completion leaked forward"
  expect (!(observesCoreFlagAt 1 99 lookahead))
    "exact Core flag lookup matched a missing completion Event ID"
  expect (observesCoreFlag 1 lookahead && observesCoreFlag 2 lookahead)
    "cumulative Core flag lookup no longer observes the full event window"

private def testLocalActivityLedgerOwnsMarkers : IO Unit := do
  let liveMatched ← match matchRecordedCommands #[
      .recordMarker {
        marker_name := Temporal.Workflow.LocalActivity.markerName
      },
      startTimer "after-local"
    ] 4 #[
      workflowTaskCompleted 4 #[1],
      localActivityMarker 5 4,
      timerStarted 6 4 "after-local"
    ] with
    | .ok matched => pure matched
    | .error error =>
        fail s!"live-issued Local Activity marker failed matching: {repr error}"
  expect (liveMatched == #[
      { commandIndex := 0, eventId := 5, kind := .recordMarker },
      { commandIndex := 1, eventId := 6, kind := .startTimer }
    ]) "live-issued Local Activity marker changed command provenance"

  let replayMatched ← match matchRecordedCommands #[
      startTimer "after-local"
    ] 4 #[
      localActivityMarker 5 4,
      timerStarted 6 4 "after-local"
    ] (ledgerOwnedLocalActivityMarkerEventIds := #[5]) with
    | .ok matched => pure matched
    | .error error =>
        fail s!"ledger-owned Local Activity marker was not skipped: {repr error}"
  expect (replayMatched == #[{
      commandIndex := 0
      eventId := 6
      kind := .startTimer
    }]) "ledger-owned marker shifted the next language command"

  expectError (matchRecordedCommands #[] 4 #[localActivityMarker 5 4])
    (fun
      | .unexpectedRecordedCommand 5 .recordMarker 0 => true
      | _ => false)
    "an unowned Local Activity marker was silently accepted"

  expectError (matchRecordedCommands #[
      .recordMarker {
        marker_name := Temporal.Workflow.LocalActivity.markerName
      },
      startTimer "after-local"
    ] 4 #[
      timerStarted 5 4 "after-local",
      localActivityMarker 6 4
    ])
    (fun
      | .commandKindMismatch 5 0 .recordMarker .startTimer => true
      | _ => false)
    "a live-issued Local Activity marker was reordered around a Timer"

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

private def testNexusCommandIdentity : IO Unit := do
  let intent := scheduleNexus "billing" "payments" "charge" "new-input"
  let lifecycle := {
    event 6 .EVENT_TYPE_NEXUS_OPERATION_STARTED with
    attributes := some (.nexus_operation_started_event_attributes {
      scheduled_event_id := 5
      request_id := "request-1"
      operation_token := "operation-token"
    })
  }
  let matched ← match matchRecordedCommands #[intent] 4 #[
      nexusScheduled 5 4 "billing" "payments" "charge" "old-input",
      lifecycle
    ] with
    | .ok matched => pure matched
    | .error error => fail s!"Nexus schedule replay failed: {repr error}"
  expect (matched == #[{
      commandIndex := 0
      eventId := 5
      kind := .scheduleNexusOperation
    }]) "Nexus lifecycle events changed command matching"
  expectError (matchRecordedCommands #[intent] 4 #[
      nexusScheduled 5 4 "other" "payments" "charge"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleNexusOperation "endpoint" => true
      | _ => false)
    "Nexus endpoint drift was accepted"
  expectError (matchRecordedCommands #[intent] 4 #[
      nexusScheduled 5 4 "billing" "other" "charge"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleNexusOperation "service" => true
      | _ => false)
    "Nexus service drift was accepted"
  expectError (matchRecordedCommands #[intent] 4 #[
      nexusScheduled 5 4 "billing" "payments" "other"
    ])
    (fun
      | .operationIdentityMismatch 5 0 .scheduleNexusOperation "operation" => true
      | _ => false)
    "Nexus operation drift was accepted"

  let cancelIntent : Intent :=
    .requestCancelNexusOperation { scheduled_event_id := 5 }
  let cancelMatched ← match matchRecordedCommands #[cancelIntent] 9 #[
      nexusCancelRequested 10 9 5
    ] with
    | .ok matched => pure matched
    | .error error => fail s!"Nexus cancellation replay failed: {repr error}"
  expect (cancelMatched.map (·.kind) == #[.requestCancelNexusOperation])
    "Nexus cancellation changed command family"
  expectError (matchRecordedCommands #[cancelIntent] 9 #[
      nexusCancelRequested 10 9 6
    ])
    (fun
      | .operationIdentityMismatch 10 0 .requestCancelNexusOperation
          "scheduled_event_id" => true
      | _ => false)
    "Nexus cancellation matched another scheduled operation"
  expectError (matchRecordedCommands #[cancelIntent] 9 #[
      nexusCancelRequested 10 8 5
    ])
    (fun
      | .workflowTaskCompletionMismatch 10 0 9 8 => true
      | _ => false)
    "Nexus cancellation matched another Workflow Task"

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

private def testUpdateProtocolCorrelationAcrossTasks : IO Unit := do
  let acceptanceIntent := protocolIntent "request-1/accept"
    (.updateAccepted "update-1" "request-1" 3)
  let completionIntent := protocolIntent "request-1/complete"
    (.updateCompleted "update-1")
  let accepted ← match matchRecordedCommandsWithLedger {} #[acceptanceIntent]
      4 #[updateAccepted 5 3 "request-1" "update-1"] with
    | .ok result => pure result
    | .error error =>
        fail s!"cross-task Update acceptance replay failed: {repr error}"
  expect (accepted.matched == #[{
      commandIndex := 0
      eventId := 5
      kind := .protocolMessage
    }]) "cross-task Update acceptance did not match its History event"
  expect (accepted.updateLedger == {
      accepted := #[{
        protocolInstanceId := "update-1"
        requestMessageId := "request-1"
        acceptedEventId := 5
      }]
    }) "cross-task Update acceptance was not retained"

  let completed ← match matchRecordedCommandsWithLedger
      accepted.updateLedger #[completionIntent] 9
      #[updateCompleted 10 5 "update-1"] with
    | .ok result => pure result
    | .error error =>
        fail s!"cross-task Update completion replay failed: {repr error}"
  expect (completed.matched.map (·.kind) == #[.protocolMessage])
    "cross-task Update completion did not match its History event"
  expect completed.updateLedger.accepted.isEmpty
    "completed cross-task Update remained in the replay ledger"
  expect (completed.updateLedger.completedProtocolInstanceIds == #["update-1"])
    "completed cross-task Update did not leave a replay tombstone"
  expect (completed.updateLedger.completedRequestMessageIds == #["request-1"])
    "completed cross-task Update did not retain its request-message tombstone"

  let immediate ← match matchRecordedCommandsWithLedger {} #[
      acceptanceIntent, completionIntent
    ] 4 #[
      updateAccepted 5 3 "request-1" "update-1",
      updateCompleted 6 5 "update-1"
    ] with
    | .ok result => pure result
    | .error error =>
        fail s!"same-task Update replay failed: {repr error}"
  expect immediate.updateLedger.accepted.isEmpty
    "same-task Update replay leaked a completed acceptance"
  expect (immediate.updateLedger.completedProtocolInstanceIds == #["update-1"])
    "same-task Update replay did not retain its terminal tombstone"
  expect (immediate.updateLedger.completedRequestMessageIds == #["request-1"])
    "same-task Update replay did not retain its request-message tombstone"

  let metadata : UserMetadata := { summary := some { data := "Update".toUTF8 } }
  let annotated ← match matchRecordedCommandsWithLedger {} #[
      .withUserMetadata metadata acceptanceIntent,
      .withUserMetadata metadata completionIntent
    ] 4 #[
      { updateAccepted 5 3 "request-1" "update-1" with user_metadata := some metadata },
      { updateCompleted 6 5 "update-1" with user_metadata := some metadata }
    ] with
    | .ok result => pure result
    | .error error => fail s!"annotated Update replay failed: {repr error}"
  expect (annotated == immediate)
    "metadata changed Update matching or protocol ledger correlation"

  expectError (matchRecordedCommandsWithLedger accepted.updateLedger #[
      protocolIntent "request-2/accept"
        (.updateAccepted "update-1" "request-2" 8)
    ] 9 #[updateAccepted 10 8 "request-2" "update-1"])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "protocol_instance_id" => true
      | _ => false)
    "duplicate cross-task Update acceptance was accepted"
  expectError (matchRecordedCommandsWithLedger accepted.updateLedger #[
      protocolIntent "request-1/reaccept"
        (.updateAccepted "update-2" "request-1" 8)
    ] 9 #[updateAccepted 10 8 "request-1" "update-2"])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "accepted_request_message_id" => true
      | _ => false)
    "active cross-task Update request-message ID was reused"
  expectError (matchRecordedCommandsWithLedger completed.updateLedger #[
      protocolIntent "request-2/accept"
        (.updateAccepted "update-1" "request-2" 8)
    ] 9 #[updateAccepted 10 8 "request-2" "update-1"])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "protocol_instance_id" => true
      | _ => false)
    "terminal cross-task Update ID was reused after completion"
  expectError (matchRecordedCommandsWithLedger completed.updateLedger #[
      protocolIntent "request-1/reaccept"
        (.updateAccepted "update-2" "request-1" 8)
    ] 9 #[updateAccepted 10 8 "request-1" "update-2"])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "accepted_request_message_id" => true
      | _ => false)
    "terminal cross-task Update request-message ID was reused"
  let secondAccepted ← match matchRecordedCommandsWithLedger
      completed.updateLedger #[
        protocolIntent "request-2/accept"
          (.updateAccepted "update-2" "request-2" 8)
      ] 9 #[updateAccepted 10 8 "request-2" "update-2"] with
    | .ok result => pure result
    | .error error =>
        fail s!"a distinct Update erased replay state: {repr error}"
  expect (secondAccepted.updateLedger.completedProtocolInstanceIds ==
      #["update-1"])
    "a later acceptance erased an earlier Update tombstone"
  expect (secondAccepted.updateLedger.completedRequestMessageIds ==
      #["request-1"])
    "a later acceptance erased an earlier request-message tombstone"
  expectError (matchRecordedCommandsWithLedger secondAccepted.updateLedger #[
      protocolIntent "request-3/accept"
        (.updateAccepted "update-1" "request-3" 11)
    ] 12 #[updateAccepted 13 11 "request-3" "update-1"])
    (fun
      | .operationIdentityMismatch 13 0 .protocolMessage
          "protocol_instance_id" => true
      | _ => false)
    "an intervening Update allowed a terminal Update ID to be reused"
  expectError (matchRecordedCommandsWithLedger {} #[completionIntent] 9 #[
      updateCompleted 10 5 "update-1"
    ])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "accepted_event_id" => true
      | _ => false)
    "Update completion without a retained acceptance was accepted"
  expectError (matchRecordedCommandsWithLedger accepted.updateLedger
      #[completionIntent] 9 #[updateCompleted 10 4 "update-1"])
    (fun
      | .operationIdentityMismatch 10 0 .protocolMessage
          "accepted_event_id" => true
      | _ => false)
    "cross-task Update completion matched the wrong acceptance event"

def run : IO Unit := do
  testOrderedMatchingAndCompatibleDrift
  testUserMetadataMatching
  testDuplicateActivityIdsMatchPositionally
  testKindAndOrderMismatch
  testMissingUnexpectedAndIdentityMismatch
  testWorkflowTaskCorrelationAndTerminalFamily
  testExactWorkflowTaskCoreFlagLookup
  testLocalActivityLedgerOwnsMarkers
  testExternalControlIdentity
  testChildCommandIdentity
  testNexusCommandIdentity
  testImmediateCommandFamilies
  testUpdateProtocolCorrelation
  testUpdateProtocolCorrelationAcrossTasks
  IO.println "Temporal Workflow replay command-matching tests passed"

end Temporal.Test.Replay

def main : IO Unit :=
  Temporal.Test.Replay.run
