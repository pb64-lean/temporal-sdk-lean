import Temporal.Proto.Wire

/-!
# Semantic validation for Temporal Event History

Physical Workflow Task chunking depends on event order, while command/event
state machines depend on the stronger invariants carried by event attributes.
This module validates that semantic envelope before replay mutates any
operation state.

The hand-pinned protobuf declarations represent Temporal's `oneof` event
attributes as independent optional fields.  Validation therefore requires
exactly the attribute matching each known event type and rejects a decoded
event containing conflicting known attributes.
-/

namespace Temporal.Workflow.SemanticHistory

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev History := _root_.temporal.api.history.v1.History

inductive Error where
  | missingWorkflowStart
  | historyDoesNotBeginAtOne (actualEventId : Int64)
  | firstEventIsNotWorkflowStart (actualEventType : Int32)
  | duplicateWorkflowStart (eventId : Int64)
  | unspecifiedEventType (eventId : Int64)
  | missingExpectedAttributes (eventId : Int64) (eventType : Int32)
  | conflictingKnownAttributes
      (eventId : Int64) (eventType : Int32) (attributeCount : Nat)
  | unexpectedKnownAttributes
      (eventId : Int64) (eventType : Int32) (attributeCount : Nat)
  | unknownEventIsNotIgnorable (eventId : Int64) (eventType : Int32)
  | workflowTaskScheduledWhilePending
      (eventId pendingScheduledEventId : Int64)
  | workflowTaskScheduledWhileStarted
      (eventId openStartedEventId : Int64)
  | workflowTaskStartedWithoutSchedule
      (eventId referencedScheduledEventId : Int64)
  | workflowTaskAlreadyStarted (eventId openStartedEventId : Int64)
  | workflowTaskStartedReferenceMismatch
      (eventId expectedScheduledEventId actualScheduledEventId : Int64)
  | workflowTaskOutcomeWithoutStart (eventId : Int64) (eventType : Int32)
  | workflowTaskOutcomeScheduleMismatch
      (eventId expectedScheduledEventId actualScheduledEventId : Int64)
  | workflowTaskOutcomeStartMismatch
      (eventId expectedStartedEventId actualStartedEventId : Int64)
  | terminalEventIsNotLast (eventId : Int64) (eventType : Int32)
deriving BEq, DecidableEq, Repr

private def present (value : Option α) : Nat :=
  if value.isSome then 1 else 0

/-- Number of known attribute alternatives populated on a decoded event. -/
def knownAttributeCount (event : Event) : Nat :=
  present event.workflow_execution_started_event_attributes +
  present event.workflow_execution_completed_event_attributes +
  present event.workflow_execution_failed_event_attributes +
  present event.workflow_execution_timed_out_event_attributes +
  present event.workflow_task_scheduled_event_attributes +
  present event.workflow_task_started_event_attributes +
  present event.workflow_task_completed_event_attributes +
  present event.workflow_task_timed_out_event_attributes +
  present event.workflow_task_failed_event_attributes +
  present event.activity_task_scheduled_event_attributes +
  present event.activity_task_started_event_attributes +
  present event.activity_task_completed_event_attributes +
  present event.activity_task_failed_event_attributes +
  present event.activity_task_timed_out_event_attributes +
  present event.timer_started_event_attributes +
  present event.timer_fired_event_attributes +
  present event.activity_task_cancel_requested_event_attributes +
  present event.activity_task_canceled_event_attributes +
  present event.timer_canceled_event_attributes +
  present event.marker_recorded_event_attributes +
  present event.workflow_execution_signaled_event_attributes +
  present event.workflow_execution_terminated_event_attributes +
  present event.workflow_execution_cancel_requested_event_attributes +
  present event.workflow_execution_canceled_event_attributes +
  present event.request_cancel_external_workflow_execution_initiated_event_attributes +
  present event.request_cancel_external_workflow_execution_failed_event_attributes +
  present event.external_workflow_execution_cancel_requested_event_attributes +
  present event.workflow_execution_continued_as_new_event_attributes +
  present event.start_child_workflow_execution_initiated_event_attributes +
  present event.start_child_workflow_execution_failed_event_attributes +
  present event.child_workflow_execution_started_event_attributes +
  present event.child_workflow_execution_completed_event_attributes +
  present event.child_workflow_execution_failed_event_attributes +
  present event.child_workflow_execution_canceled_event_attributes +
  present event.child_workflow_execution_timed_out_event_attributes +
  present event.child_workflow_execution_terminated_event_attributes +
  present event.signal_external_workflow_execution_initiated_event_attributes +
  present event.signal_external_workflow_execution_failed_event_attributes +
  present event.external_workflow_execution_signaled_event_attributes +
  present event.upsert_workflow_search_attributes_event_attributes +
  present event.workflow_properties_modified_event_attributes

private def isKnownEventType (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionStarted ||
  eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
  eventType == Temporal.Proto.eventWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
  eventType == Temporal.Proto.eventWorkflowTaskScheduled ||
  eventType == Temporal.Proto.eventWorkflowTaskStarted ||
  eventType == Temporal.Proto.eventWorkflowTaskCompleted ||
  eventType == Temporal.Proto.eventWorkflowTaskTimedOut ||
  eventType == Temporal.Proto.eventWorkflowTaskFailed ||
  eventType == Temporal.Proto.eventActivityTaskScheduled ||
  eventType == Temporal.Proto.eventActivityTaskStarted ||
  eventType == Temporal.Proto.eventActivityTaskCompleted ||
  eventType == Temporal.Proto.eventActivityTaskFailed ||
  eventType == Temporal.Proto.eventActivityTaskTimedOut ||
  eventType == Temporal.Proto.eventActivityTaskCancelRequested ||
  eventType == Temporal.Proto.eventActivityTaskCanceled ||
  eventType == Temporal.Proto.eventTimerStarted ||
  eventType == Temporal.Proto.eventTimerFired ||
  eventType == Temporal.Proto.eventTimerCanceled ||
  eventType == Temporal.Proto.eventWorkflowExecutionCancelRequested ||
  eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
  eventType == Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated ||
  eventType == Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventExternalWorkflowExecutionCancelRequested ||
  eventType == Temporal.Proto.eventMarkerRecorded ||
  eventType == Temporal.Proto.eventWorkflowExecutionSignaled ||
  eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
  eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew ||
  eventType == Temporal.Proto.eventStartChildWorkflowExecutionInitiated ||
  eventType == Temporal.Proto.eventStartChildWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionStarted ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionCompleted ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionCanceled ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionTimedOut ||
  eventType == Temporal.Proto.eventChildWorkflowExecutionTerminated ||
  eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated ||
  eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventExternalWorkflowExecutionSignaled ||
  eventType == Temporal.Proto.eventUpsertWorkflowSearchAttributes ||
  eventType == Temporal.Proto.eventWorkflowPropertiesModified

private def expectedAttributesPresent (event : Event) : Bool :=
  if event.event_type == Temporal.Proto.eventWorkflowExecutionStarted then
    event.workflow_execution_started_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionCompleted then
    event.workflow_execution_completed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionFailed then
    event.workflow_execution_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionTimedOut then
    event.workflow_execution_timed_out_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowTaskScheduled then
    event.workflow_task_scheduled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
    event.workflow_task_started_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
    event.workflow_task_completed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowTaskTimedOut then
    event.workflow_task_timed_out_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowTaskFailed then
    event.workflow_task_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskScheduled then
    event.activity_task_scheduled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskStarted then
    event.activity_task_started_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskCompleted then
    event.activity_task_completed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskFailed then
    event.activity_task_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskTimedOut then
    event.activity_task_timed_out_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskCancelRequested then
    event.activity_task_cancel_requested_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventActivityTaskCanceled then
    event.activity_task_canceled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventTimerStarted then
    event.timer_started_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventTimerFired then
    event.timer_fired_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventTimerCanceled then
    event.timer_canceled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionCancelRequested then
    event.workflow_execution_cancel_requested_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionCanceled then
    event.workflow_execution_canceled_event_attributes.isSome
  else if event.event_type ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated then
    event.request_cancel_external_workflow_execution_initiated_event_attributes.isSome
  else if event.event_type ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed then
    event.request_cancel_external_workflow_execution_failed_event_attributes.isSome
  else if event.event_type ==
      Temporal.Proto.eventExternalWorkflowExecutionCancelRequested then
    event.external_workflow_execution_cancel_requested_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventMarkerRecorded then
    event.marker_recorded_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionSignaled then
    event.workflow_execution_signaled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionTerminated then
    event.workflow_execution_terminated_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionContinuedAsNew then
    event.workflow_execution_continued_as_new_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventStartChildWorkflowExecutionInitiated then
    event.start_child_workflow_execution_initiated_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventStartChildWorkflowExecutionFailed then
    event.start_child_workflow_execution_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionStarted then
    event.child_workflow_execution_started_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionCompleted then
    event.child_workflow_execution_completed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionFailed then
    event.child_workflow_execution_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionCanceled then
    event.child_workflow_execution_canceled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionTimedOut then
    event.child_workflow_execution_timed_out_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventChildWorkflowExecutionTerminated then
    event.child_workflow_execution_terminated_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated then
    event.signal_external_workflow_execution_initiated_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventSignalExternalWorkflowExecutionFailed then
    event.signal_external_workflow_execution_failed_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventExternalWorkflowExecutionSignaled then
    event.external_workflow_execution_signaled_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventUpsertWorkflowSearchAttributes then
    event.upsert_workflow_search_attributes_event_attributes.isSome
  else if event.event_type == Temporal.Proto.eventWorkflowPropertiesModified then
    event.workflow_properties_modified_event_attributes.isSome
  else
    false

/-- Validate one event's type/attribute envelope and unknown-event policy. -/
def validateEventShape (event : Event) : Except Error Unit := do
  if event.event_type == 0 then
    throw (.unspecifiedEventType event.event_id)
  let count := knownAttributeCount event
  if isKnownEventType event.event_type then
    unless expectedAttributesPresent event do
      throw (.missingExpectedAttributes event.event_id event.event_type)
    unless count == 1 do
      throw (.conflictingKnownAttributes event.event_id event.event_type count)
  else
    unless event.worker_may_ignore do
      throw (.unknownEventIsNotIgnorable event.event_id event.event_type)
    unless count == 0 do
      throw (.unexpectedKnownAttributes event.event_id event.event_type count)

private def isWorkflowTaskOutcome (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowTaskCompleted ||
  eventType == Temporal.Proto.eventWorkflowTaskFailed ||
  eventType == Temporal.Proto.eventWorkflowTaskTimedOut

private def isTerminalEvent (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
  eventType == Temporal.Proto.eventWorkflowExecutionFailed ||
  eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
  eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
  eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
  eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew

private inductive WorkflowTaskBoundary where
  | idle
  | scheduled (scheduledEventId : Int64)
  | started (scheduledEventId startedEventId : Int64)

private def applyWorkflowTaskEvent
    (boundary : WorkflowTaskBoundary) (event : Event) :
    Except Error WorkflowTaskBoundary := do
  if event.event_type == Temporal.Proto.eventWorkflowTaskScheduled then
    match boundary with
    | .idle => pure (.scheduled event.event_id)
    | .scheduled pending =>
        throw (.workflowTaskScheduledWhilePending event.event_id pending)
    | .started _ started =>
        throw (.workflowTaskScheduledWhileStarted event.event_id started)
  else if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
    let some attributes := event.workflow_task_started_event_attributes
      | throw (.missingExpectedAttributes event.event_id event.event_type)
    match boundary with
    | .idle =>
        throw (.workflowTaskStartedWithoutSchedule event.event_id
          attributes.scheduled_event_id)
    | .started _ started =>
        throw (.workflowTaskAlreadyStarted event.event_id started)
    | .scheduled scheduled =>
        unless attributes.scheduled_event_id == scheduled do
          throw (.workflowTaskStartedReferenceMismatch event.event_id scheduled
            attributes.scheduled_event_id)
        pure (.started scheduled event.event_id)
  else if isWorkflowTaskOutcome event.event_type then
    let references ←
      if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
        let some attributes := event.workflow_task_completed_event_attributes
          | throw (.missingExpectedAttributes event.event_id event.event_type)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
      else if event.event_type == Temporal.Proto.eventWorkflowTaskFailed then
        let some attributes := event.workflow_task_failed_event_attributes
          | throw (.missingExpectedAttributes event.event_id event.event_type)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
      else
        let some attributes := event.workflow_task_timed_out_event_attributes
          | throw (.missingExpectedAttributes event.event_id event.event_type)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
    match boundary with
    | .idle | .scheduled _ =>
        throw (.workflowTaskOutcomeWithoutStart event.event_id event.event_type)
    | .started scheduled started =>
        unless references.1 == scheduled do
          throw (.workflowTaskOutcomeScheduleMismatch event.event_id scheduled
            references.1)
        unless references.2 == started do
          throw (.workflowTaskOutcomeStartMismatch event.event_id started
            references.2)
        pure .idle
  else
    pure boundary

private partial def validateTail
    (boundary : WorkflowTaskBoundary) : List Event → Except Error Unit
  | [] => pure ()
  | event :: rest => do
      if event.event_type == Temporal.Proto.eventWorkflowExecutionStarted then
        throw (.duplicateWorkflowStart event.event_id)
      validateEventShape event
      if isTerminalEvent event.event_type && !rest.isEmpty then
        throw (.terminalEventIsNotLast event.event_id event.event_type)
      let boundary ← applyWorkflowTaskEvent boundary event
      validateTail boundary rest

/--
Validate semantic invariants that are independent of a particular replay
frontier. Event-ID continuity and the final open WFT boundary remain the
responsibility of physical history normalization.
-/
def validateEvents (events : Array Event) : Except Error Unit := do
  let some first := events[0]?
    | throw .missingWorkflowStart
  unless first.event_id == 1 do
    throw (.historyDoesNotBeginAtOne first.event_id)
  unless first.event_type == Temporal.Proto.eventWorkflowExecutionStarted do
    throw (.firstEventIsNotWorkflowStart first.event_type)
  validateEventShape first
  validateTail .idle events.toList.tail

/-- Validate the semantic envelope of a decoded Temporal History. -/
def validate (history : History) : Except Error Unit :=
  validateEvents history.events

end Temporal.Workflow.SemanticHistory
