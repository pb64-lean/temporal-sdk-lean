import Temporal.Workflow.SemanticHistory

namespace Temporal.Test.SemanticHistory

open Temporal.Workflow.SemanticHistory

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectOk (result : Except Error Unit) (detail : String) : IO Unit :=
  match result with
  | .ok () => pure ()
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (result : Except Error Unit) (expected : Error) (detail : String) : IO Unit :=
  match result with
  | .error actual =>
      unless actual == expected do
        fail s!"{detail}: expected {repr expected}, got {repr actual}"
  | .ok () => fail s!"{detail}: invalid history was accepted"

private def baseEvent (id : Int64) (eventType : EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def workflowStarted (id : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "SemanticWorkflow" }
  })
}

private def workflowTaskScheduled (id : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {})
}

private def workflowTaskStarted
    (id scheduledEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskStarted with
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskFailed
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskTimedOut
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskTimedOut with
  attributes := some (.workflow_task_timed_out_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def signal (id : Int64) (name : String := "wake") : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := name
  })
}

private def workflowCompleted
    (id workflowTaskCompletedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionCompleted with
  attributes := some (.workflow_execution_completed_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def initialContinuation : IO Temporal.Workflow.History.Continuation := do
  let task : Temporal.Workflow.History.WorkflowTask := {
    task_token := ByteArray.mk #[1]
    previous_started_event_id := 0
    started_event_id := 3
    history := some { events := #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2
    ] }
  }
  let timeline ← match Temporal.Workflow.History.normalize task with
  | .ok timeline => pure timeline
  | .error error => fail s!"initial timeline was rejected: {repr error}"
  let some continuation := timeline.continuation?
    | fail "validated initial timeline did not expose a continuation"
  pure continuation

private def attributedKnownEvents : Array Event := #[
  workflowStarted 41,
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCompleted with
    attributes := some (.workflow_execution_completed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionFailed with
    attributes := some (.workflow_execution_failed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionTimedOut with
    attributes := some (.workflow_execution_timed_out_event_attributes {}) },
  workflowTaskScheduled 41,
  workflowTaskStarted 41 40,
  workflowTaskCompleted 41 39 40,
  workflowTaskTimedOut 41 39 40,
  workflowTaskFailed 41 39 40,
  { baseEvent 41 Temporal.Proto.eventActivityTaskScheduled with
    attributes := some (.activity_task_scheduled_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskStarted with
    attributes := some (.activity_task_started_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCompleted with
    attributes := some (.activity_task_completed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskFailed with
    attributes := some (.activity_task_failed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskTimedOut with
    attributes := some (.activity_task_timed_out_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCancelRequested with
    attributes := some (.activity_task_cancel_requested_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCanceled with
    attributes := some (.activity_task_canceled_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventTimerStarted with
    attributes := some (.timer_started_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventTimerFired with
    attributes := some (.timer_fired_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventTimerCanceled with
    attributes := some (.timer_canceled_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCancelRequested with
    attributes := some (.workflow_execution_cancel_requested_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCanceled with
    attributes := some (.workflow_execution_canceled_event_attributes {}) },
  { baseEvent 41
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated with
    attributes := some
      (.request_cancel_external_workflow_execution_initiated_event_attributes {}) },
  { baseEvent 41
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed with
    attributes := some
      (.request_cancel_external_workflow_execution_failed_event_attributes {}) },
  { baseEvent 41
      Temporal.Proto.eventExternalWorkflowExecutionCancelRequested with
    attributes := some
      (.external_workflow_execution_cancel_requested_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventMarkerRecorded with
    attributes := some (.marker_recorded_event_attributes {}) },
  signal 41,
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionTerminated with
    attributes := some (.workflow_execution_terminated_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
    attributes := some
      (.workflow_execution_continued_as_new_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
    attributes := some
      (.start_child_workflow_execution_initiated_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventStartChildWorkflowExecutionFailed with
    attributes := some
      (.start_child_workflow_execution_failed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionStarted with
    attributes := some (.child_workflow_execution_started_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionCompleted with
    attributes := some
      (.child_workflow_execution_completed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionFailed with
    attributes := some (.child_workflow_execution_failed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionCanceled with
    attributes := some
      (.child_workflow_execution_canceled_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionTimedOut with
    attributes := some
      (.child_workflow_execution_timed_out_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionTerminated with
    attributes := some
      (.child_workflow_execution_terminated_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated with
    attributes := some
      (.signal_external_workflow_execution_initiated_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventSignalExternalWorkflowExecutionFailed with
    attributes := some
      (.signal_external_workflow_execution_failed_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventExternalWorkflowExecutionSignaled with
    attributes := some
      (.external_workflow_execution_signaled_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
    attributes := some
      (.upsert_workflow_search_attributes_event_attributes {}) },
  { baseEvent 41 Temporal.Proto.eventWorkflowPropertiesModified with
    attributes := some (.workflow_properties_modified_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
    attributes := some (.nexus_operation_scheduled_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_STARTED with
    attributes := some (.nexus_operation_started_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_COMPLETED with
    attributes := some (.nexus_operation_completed_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_FAILED with
    attributes := some (.nexus_operation_failed_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_CANCELED with
    attributes := some (.nexus_operation_canceled_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT with
    attributes := some (.nexus_operation_timed_out_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED with
    attributes := some (.nexus_operation_cancel_requested_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED with
    attributes := some
      (.nexus_operation_cancel_request_completed_event_attributes {}) },
  { baseEvent 41 .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED with
    attributes := some
      (.nexus_operation_cancel_request_failed_event_attributes {}) }
]

private def testEveryKnownEventAcceptsItsExactAttribute : IO Unit := do
  for event in attributedKnownEvents do
    expectEq (knownAttributeCount event) 1
      s!"known event {event.event_type.toInt32} did not carry exactly one attribute"
    expectOk (validateEventShape event)
      s!"known event {event.event_type.toInt32} rejected its matching attribute"

private def testAttributedHappyPaths : IO Unit := do
  expectOk (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskFailed 4 2 3,
      workflowTaskScheduled 5,
      signal 6 "buffered-between-schedule-and-start",
      workflowTaskStarted 7 5,
      workflowTaskTimedOut 8 5 7,
      workflowTaskScheduled 9,
      workflowTaskStarted 10 9
    ]) "failed/timed-out attributed WFT history was rejected"
  expectOk (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskCompleted 4 2 3,
      workflowCompleted 5 4
    ]) "terminal attributed history was rejected"
  expectOk (validate { events := #[workflowStarted 1] })
    "History wrapper rejected a valid start-only history"

private def testStartEnvelope : IO Unit := do
  expectError (validateEvents #[]) .missingWorkflowStart
    "empty history did not require Workflow start"
  expectError (validateEvents #[workflowStarted 2])
    (.historyDoesNotBeginAtOne 2)
    "history starting after event one was accepted"
  expectError (validateEvents #[workflowTaskScheduled 1])
    (.firstEventIsNotWorkflowStart
      Temporal.Proto.eventWorkflowTaskScheduled.toInt32)
    "event one was not required to be Workflow start"
  expectError (validateEvents #[workflowStarted 1, workflowStarted 2])
    (.duplicateWorkflowStart 2)
    "a second Workflow start was accepted"

private def testAttributeEnvelope : IO Unit := do
  let unspecified := baseEvent 2 .EVENT_TYPE_UNSPECIFIED
  expectError (validateEvents #[workflowStarted 1, unspecified])
    (.unspecifiedEventType 2)
    "event type zero was accepted"

  let missing := baseEvent 2 Temporal.Proto.eventWorkflowExecutionSignaled
  expectError (validateEvents #[workflowStarted 1, missing])
    (.missingExpectedAttributes 2
      Temporal.Proto.eventWorkflowExecutionSignaled.toInt32)
    "known event without attributes was accepted"

  let wrong := {
    baseEvent 2 Temporal.Proto.eventWorkflowExecutionSignaled with
    attributes := some (.timer_fired_event_attributes {})
  }
  expectError (validateEvents #[workflowStarted 1, wrong])
    (.missingExpectedAttributes 2
      Temporal.Proto.eventWorkflowExecutionSignaled.toInt32)
    "known event carrying only another event's attributes was accepted"

private def testUnknownEventPolicy : IO Unit := do
  let ignored := {
    baseEvent 2 (.«Unknown.Value» 9001) with worker_may_ignore := true
  }
  expectOk (validateEvents #[workflowStarted 1, ignored])
    "ignorable unknown event was rejected"
  expectError (validateEvents #[workflowStarted 1,
      baseEvent 2 (.«Unknown.Value» 9001)])
    (.unknownEventIsNotIgnorable 2 9001)
    "required unknown event was ignored"
  let contradictory := {
    ignored with
    attributes := some (.workflow_execution_signaled_event_attributes {})
  }
  expectError (validateEvents #[workflowStarted 1, contradictory])
    (.unexpectedKnownAttributes 2 9001 1)
    "unknown event carrying a known attribute was accepted"

  let impossibleUpdateRejection := {
    baseEvent 2 .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED with
    attributes := some
      (.workflow_execution_update_rejected_event_attributes {})
    worker_may_ignore := true
  }
  expectError (validateEvents #[workflowStarted 1, impossibleUpdateRejection])
    (.unexpectedKnownAttributes 2
      impossibleUpdateRejection.event_type.toInt32 1)
    "the never-persisted Workflow Update rejection event was accepted"

private def testWorkflowTaskReferences : IO Unit := do
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskStarted 2 99
    ]) (.workflowTaskStartedWithoutSchedule 2 99)
    "Workflow Task start without a schedule was accepted"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskScheduled 3
    ]) (.workflowTaskScheduledWhilePending 3 2)
    "a second pending Workflow Task schedule was accepted"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskScheduled 4
    ]) (.workflowTaskScheduledWhileStarted 4 3)
    "a Workflow Task was scheduled while another was open"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 99
    ]) (.workflowTaskStartedReferenceMismatch 3 2 99)
    "Workflow Task start accepted a foreign schedule reference"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskStarted 4 2
    ]) (.workflowTaskAlreadyStarted 4 3)
    "a second start was accepted for an open Workflow Task"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskCompleted 2 90 91
    ]) (.workflowTaskOutcomeWithoutStart 2
      Temporal.Proto.eventWorkflowTaskCompleted.toInt32)
    "Workflow Task outcome without a start was accepted"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskFailed 4 99 3
    ]) (.workflowTaskOutcomeScheduleMismatch 4 2 99)
    "Workflow Task outcome accepted a foreign schedule reference"
  expectError (validateEvents #[
      workflowStarted 1,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2,
      workflowTaskTimedOut 4 2 99
    ]) (.workflowTaskOutcomeStartMismatch 4 3 99)
    "Workflow Task outcome accepted a foreign start reference"

private def testTerminalMustBeLast : IO Unit := do
  let terminals : Array Event := #[
    workflowCompleted 2 1,
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionFailed with
      attributes := some (.workflow_execution_failed_event_attributes {}) },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionTimedOut with
      attributes := some (.workflow_execution_timed_out_event_attributes {}) },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionTerminated with
      attributes := some
        (.workflow_execution_terminated_event_attributes {}) },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionCanceled with
      attributes := some (.workflow_execution_canceled_event_attributes {}) },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
      attributes := some
        (.workflow_execution_continued_as_new_event_attributes {}) }
  ]
  for terminal in terminals do
    expectError (validateEvents #[workflowStarted 1, terminal, signal 3])
      (.terminalEventIsNotLast 2 terminal.event_type.toInt32)
      s!"history continued after terminal event {terminal.event_type.toInt32}"

private def testIncrementalValidation : IO Unit := do
  let continuation ← initialContinuation
  expectOk (validateIncremental continuation #[
      workflowTaskCompleted 4 2 3,
      signal 5,
      workflowTaskScheduled 6,
      workflowTaskStarted 7 6
    ]) "valid incremental semantic history was rejected"
  expectError (validateIncremental continuation #[])
    .emptyIncrementalHistory
    "empty incremental semantic history was accepted"
  expectError (validateIncremental continuation #[
      workflowTaskFailed 4 2 3,
      workflowTaskScheduled 5,
      workflowTaskStarted 6 5
    ]) (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion 4
      Temporal.Proto.eventWorkflowTaskFailed.toInt32)
    "a failed cached task was accepted as an incremental continuation"
  expectError (validateIncremental continuation #[
      workflowTaskCompleted 4 99 3,
      workflowTaskScheduled 5,
      workflowTaskStarted 6 5
    ]) (.workflowTaskOutcomeScheduleMismatch 4 2 99)
    "cached Workflow Task completion accepted a foreign schedule reference"
  expectError (validateIncremental continuation #[
      workflowTaskCompleted 4 2 99,
      workflowTaskScheduled 5,
      workflowTaskStarted 6 5
    ]) (.workflowTaskOutcomeStartMismatch 4 3 99)
    "cached Workflow Task completion accepted a foreign start reference"
  expectError (validateIncremental continuation #[
      workflowTaskCompleted 4 2 3,
      workflowTaskScheduled 5
    ]) .incrementalHistoryDoesNotEndAtWorkflowTaskStart
    "incremental semantic history without a final open task was accepted"
  expectError (validateIncremental continuation #[
      workflowTaskCompleted 4 2 3,
      workflowTaskScheduled 5,
      workflowTaskStarted 6 5,
      signal 7
    ]) .incrementalHistoryDoesNotEndAtWorkflowTaskStart
    "incremental semantic history continued after its open task"

def run : IO Unit := do
  testEveryKnownEventAcceptsItsExactAttribute
  testAttributedHappyPaths
  testStartEnvelope
  testAttributeEnvelope
  testUnknownEventPolicy
  testWorkflowTaskReferences
  testTerminalMustBeLast
  testIncrementalValidation
  IO.println "Temporal semantic-history validation tests passed"

end Temporal.Test.SemanticHistory

def main : IO Unit :=
  Temporal.Test.SemanticHistory.run
