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

private def baseEvent (id : Int64) (eventType : Int32) : Event := {
  event_id := id
  event_type := eventType
}

private def workflowStarted (id : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionStarted with
  workflow_execution_started_event_attributes := some {
    workflow_type := some { name := "SemanticWorkflow" }
  }
}

private def workflowTaskScheduled (id : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskScheduled with
  workflow_task_scheduled_event_attributes := some {}
}

private def workflowTaskStarted
    (id scheduledEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskStarted with
  workflow_task_started_event_attributes := some {
    scheduled_event_id := scheduledEventId
  }
}

private def workflowTaskCompleted
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskCompleted with
  workflow_task_completed_event_attributes := some {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  }
}

private def workflowTaskFailed
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskFailed with
  workflow_task_failed_event_attributes := some {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  }
}

private def workflowTaskTimedOut
    (id scheduledEventId startedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowTaskTimedOut with
  workflow_task_timed_out_event_attributes := some {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  }
}

private def signal (id : Int64) (name : String := "wake") : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionSignaled with
  workflow_execution_signaled_event_attributes := some { signal_name := name }
}

private def workflowCompleted
    (id workflowTaskCompletedEventId : Int64) : Event := {
  baseEvent id Temporal.Proto.eventWorkflowExecutionCompleted with
  workflow_execution_completed_event_attributes := some {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  }
}

private def attributedKnownEvents : Array Event := #[
  workflowStarted 41,
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCompleted with
    workflow_execution_completed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionFailed with
    workflow_execution_failed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionTimedOut with
    workflow_execution_timed_out_event_attributes := some {} },
  workflowTaskScheduled 41,
  workflowTaskStarted 41 40,
  workflowTaskCompleted 41 39 40,
  workflowTaskTimedOut 41 39 40,
  workflowTaskFailed 41 39 40,
  { baseEvent 41 Temporal.Proto.eventActivityTaskScheduled with
    activity_task_scheduled_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskStarted with
    activity_task_started_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCompleted with
    activity_task_completed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskFailed with
    activity_task_failed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskTimedOut with
    activity_task_timed_out_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCancelRequested with
    activity_task_cancel_requested_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventActivityTaskCanceled with
    activity_task_canceled_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventTimerStarted with
    timer_started_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventTimerFired with
    timer_fired_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventTimerCanceled with
    timer_canceled_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCancelRequested with
    workflow_execution_cancel_requested_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionCanceled with
    workflow_execution_canceled_event_attributes := some {} },
  { baseEvent 41
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated with
    request_cancel_external_workflow_execution_initiated_event_attributes :=
      some {} },
  { baseEvent 41
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed with
    request_cancel_external_workflow_execution_failed_event_attributes :=
      some {} },
  { baseEvent 41
      Temporal.Proto.eventExternalWorkflowExecutionCancelRequested with
    external_workflow_execution_cancel_requested_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventMarkerRecorded with
    marker_recorded_event_attributes := some {} },
  signal 41,
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionTerminated with
    workflow_execution_terminated_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
    workflow_execution_continued_as_new_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
    start_child_workflow_execution_initiated_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventStartChildWorkflowExecutionFailed with
    start_child_workflow_execution_failed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionStarted with
    child_workflow_execution_started_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionCompleted with
    child_workflow_execution_completed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionFailed with
    child_workflow_execution_failed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionCanceled with
    child_workflow_execution_canceled_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionTimedOut with
    child_workflow_execution_timed_out_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventChildWorkflowExecutionTerminated with
    child_workflow_execution_terminated_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated with
    signal_external_workflow_execution_initiated_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventSignalExternalWorkflowExecutionFailed with
    signal_external_workflow_execution_failed_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventExternalWorkflowExecutionSignaled with
    external_workflow_execution_signaled_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
    upsert_workflow_search_attributes_event_attributes := some {} },
  { baseEvent 41 Temporal.Proto.eventWorkflowPropertiesModified with
    workflow_properties_modified_event_attributes := some {} }
]

private def testEveryKnownEventAcceptsItsExactAttribute : IO Unit := do
  for event in attributedKnownEvents do
    expectEq (knownAttributeCount event) 1
      s!"known event {event.event_type} did not carry exactly one attribute"
    expectOk (validateEventShape event)
      s!"known event {event.event_type} rejected its matching attribute"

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
    (.firstEventIsNotWorkflowStart Temporal.Proto.eventWorkflowTaskScheduled)
    "event one was not required to be Workflow start"
  expectError (validateEvents #[workflowStarted 1, workflowStarted 2])
    (.duplicateWorkflowStart 2)
    "a second Workflow start was accepted"

private def testAttributeEnvelope : IO Unit := do
  let unspecified := baseEvent 2 0
  expectError (validateEvents #[workflowStarted 1, unspecified])
    (.unspecifiedEventType 2)
    "event type zero was accepted"

  let missing := baseEvent 2 Temporal.Proto.eventWorkflowExecutionSignaled
  expectError (validateEvents #[workflowStarted 1, missing])
    (.missingExpectedAttributes 2
      Temporal.Proto.eventWorkflowExecutionSignaled)
    "known event without attributes was accepted"

  let wrong := {
    baseEvent 2 Temporal.Proto.eventWorkflowExecutionSignaled with
    timer_fired_event_attributes := some {}
  }
  expectError (validateEvents #[workflowStarted 1, wrong])
    (.missingExpectedAttributes 2
      Temporal.Proto.eventWorkflowExecutionSignaled)
    "known event carrying only another event's attributes was accepted"

  let conflicting := {
    signal 2 with
    timer_fired_event_attributes := some {}
  }
  expectError (validateEvents #[workflowStarted 1, conflicting])
    (.conflictingKnownAttributes 2
      Temporal.Proto.eventWorkflowExecutionSignaled 2)
    "conflicting decoded oneof attributes were accepted"

private def testUnknownEventPolicy : IO Unit := do
  let ignored := { baseEvent 2 9001 with worker_may_ignore := true }
  expectOk (validateEvents #[workflowStarted 1, ignored])
    "ignorable unknown event was rejected"
  expectError (validateEvents #[workflowStarted 1, baseEvent 2 9001])
    (.unknownEventIsNotIgnorable 2 9001)
    "required unknown event was ignored"
  let contradictory := {
    ignored with
    workflow_execution_signaled_event_attributes := some {}
  }
  expectError (validateEvents #[workflowStarted 1, contradictory])
    (.unexpectedKnownAttributes 2 9001 1)
    "unknown event carrying a known attribute was accepted"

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
      Temporal.Proto.eventWorkflowTaskCompleted)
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
      workflow_execution_failed_event_attributes := some {} },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionTimedOut with
      workflow_execution_timed_out_event_attributes := some {} },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionTerminated with
      workflow_execution_terminated_event_attributes := some {} },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionCanceled with
      workflow_execution_canceled_event_attributes := some {} },
    { baseEvent 2 Temporal.Proto.eventWorkflowExecutionContinuedAsNew with
      workflow_execution_continued_as_new_event_attributes := some {} }
  ]
  for terminal in terminals do
    expectError (validateEvents #[workflowStarted 1, terminal, signal 3])
      (.terminalEventIsNotLast 2 terminal.event_type)
      s!"history continued after terminal event {terminal.event_type}"

def run : IO Unit := do
  testEveryKnownEventAcceptsItsExactAttribute
  testAttributedHappyPaths
  testStartEnvelope
  testAttributeEnvelope
  testUnknownEventPolicy
  testWorkflowTaskReferences
  testTerminalMustBeLast
  IO.println "Temporal semantic-history validation tests passed"

end Temporal.Test.SemanticHistory

def main : IO Unit :=
  Temporal.Test.SemanticHistory.run
