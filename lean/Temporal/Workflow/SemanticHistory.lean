module

public import Temporal.Workflow.History

public section

/-!
# Semantic validation for Temporal Event History

Physical Workflow Task chunking depends on event order, while command/event
state machines depend on the stronger invariants carried by event attributes.
This module validates that semantic envelope before replay mutates any
operation state. Sticky deltas are seeded with the exact open Workflow Task
boundary retained by the cache so the recorded completion must refer to that
schedule/start pair.

The canonical Temporal schema represents event attributes as a generated
`oneof`. Validation requires that the selected alternative agree with the
strong `EventType` value before replay mutates any state.
-/

namespace Temporal.Workflow.SemanticHistory

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev History := _root_.temporal.api.history.v1.History
abbrev EventType := _root_.temporal.api.enums.v1.EventType

inductive Error where
  | missingWorkflowStart
  | historyDoesNotBeginAtOne (actualEventId : Int64)
  | firstEventIsNotWorkflowStart (actualEventType : Int32)
  | duplicateWorkflowStart (eventId : Int64)
  | unspecifiedEventType (eventId : Int64)
  | missingExpectedAttributes (eventId : Int64) (eventType : Int32)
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
  | emptyIncrementalHistory
  | incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      (eventId : Int64) (eventType : Int32)
  | incrementalHistoryDoesNotEndAtWorkflowTaskStart
deriving BEq, DecidableEq, Repr

/-- A generated protobuf `oneof` contains at most one selected alternative. -/
def knownAttributeCount (event : Event) : Nat :=
  if event.attributes.isSome then 1 else 0

private def isSupportedEventType : EventType → Bool
  | .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
  | .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED
  | .EVENT_TYPE_WORKFLOW_TASK_STARTED
  | .EVENT_TYPE_WORKFLOW_TASK_COMPLETED
  | .EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT
  | .EVENT_TYPE_WORKFLOW_TASK_FAILED
  | .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
  | .EVENT_TYPE_ACTIVITY_TASK_STARTED
  | .EVENT_TYPE_ACTIVITY_TASK_COMPLETED
  | .EVENT_TYPE_ACTIVITY_TASK_FAILED
  | .EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
  | .EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED
  | .EVENT_TYPE_ACTIVITY_TASK_CANCELED
  | .EVENT_TYPE_TIMER_STARTED
  | .EVENT_TYPE_TIMER_FIRED
  | .EVENT_TYPE_TIMER_CANCELED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED
  | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED
  | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
  | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED
  | .EVENT_TYPE_MARKER_RECORDED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
  | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED
  | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED
  | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED
  | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
  | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED
  | .EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
  | .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED
  | .EVENT_TYPE_NEXUS_OPERATION_STARTED
  | .EVENT_TYPE_NEXUS_OPERATION_COMPLETED
  | .EVENT_TYPE_NEXUS_OPERATION_FAILED
  | .EVENT_TYPE_NEXUS_OPERATION_CANCELED
  | .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED
  | .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED => true
  | _ => false

private def attributesMatchEventType (event : Event) : Bool :=
  match event.event_type, event.attributes with
  | .EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      some (.workflow_execution_started_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
      some (.workflow_execution_completed_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
      some (.workflow_execution_failed_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
      some (.workflow_execution_timed_out_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
      some (.workflow_task_scheduled_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_TASK_STARTED,
      some (.workflow_task_started_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      some (.workflow_task_completed_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
      some (.workflow_task_timed_out_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_TASK_FAILED,
      some (.workflow_task_failed_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      some (.activity_task_scheduled_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_STARTED,
      some (.activity_task_started_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
      some (.activity_task_completed_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_FAILED,
      some (.activity_task_failed_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
      some (.activity_task_timed_out_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
      some (.activity_task_cancel_requested_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_TASK_CANCELED,
      some (.activity_task_canceled_event_attributes _) => true
  | .EVENT_TYPE_TIMER_STARTED, some (.timer_started_event_attributes _) => true
  | .EVENT_TYPE_TIMER_FIRED, some (.timer_fired_event_attributes _) => true
  | .EVENT_TYPE_TIMER_CANCELED, some (.timer_canceled_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
      some (.workflow_execution_cancel_requested_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
      some (.workflow_execution_canceled_event_attributes _) => true
  | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      some (.request_cancel_external_workflow_execution_initiated_event_attributes _) => true
  | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
      some (.request_cancel_external_workflow_execution_failed_event_attributes _) => true
  | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
      some (.external_workflow_execution_cancel_requested_event_attributes _) => true
  | .EVENT_TYPE_MARKER_RECORDED, some (.marker_recorded_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      some (.workflow_execution_signaled_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      some (.workflow_execution_terminated_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
      some (.workflow_execution_continued_as_new_event_attributes _) => true
  | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
      some (.start_child_workflow_execution_initiated_event_attributes _) => true
  | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
      some (.start_child_workflow_execution_failed_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
      some (.child_workflow_execution_started_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
      some (.child_workflow_execution_completed_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
      some (.child_workflow_execution_failed_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
      some (.child_workflow_execution_canceled_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
      some (.child_workflow_execution_timed_out_event_attributes _) => true
  | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
      some (.child_workflow_execution_terminated_event_attributes _) => true
  | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
      some (.signal_external_workflow_execution_initiated_event_attributes _) => true
  | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
      some (.signal_external_workflow_execution_failed_event_attributes _) => true
  | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
      some (.external_workflow_execution_signaled_event_attributes _) => true
  | .EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      some (.upsert_workflow_search_attributes_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      some (.workflow_execution_update_accepted_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
      some (.workflow_execution_update_completed_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY,
      some (.workflow_properties_modified_externally_event_attributes _) => true
  | .EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY,
      some (.activity_properties_modified_externally_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED,
      some (.workflow_properties_modified_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      some (.workflow_execution_update_admitted_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
      some (.nexus_operation_scheduled_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_STARTED,
      some (.nexus_operation_started_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
      some (.nexus_operation_completed_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_FAILED,
      some (.nexus_operation_failed_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_CANCELED,
      some (.nexus_operation_canceled_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
      some (.nexus_operation_timed_out_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
      some (.nexus_operation_cancel_requested_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
      some (.workflow_execution_options_updated_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
      some (.nexus_operation_cancel_request_completed_event_attributes _) => true
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
      some (.nexus_operation_cancel_request_failed_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
      some (.workflow_execution_paused_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
      some (.workflow_execution_unpaused_event_attributes _) => true
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
      some (.workflow_execution_time_skipping_transitioned_event_attributes _) => true
  | _, _ => false

/-- Validate one event's type/attribute envelope and unknown-event policy. -/
def validateEventShape (event : Event) : Except Error Unit := do
  if event.event_type == .EVENT_TYPE_UNSPECIFIED then
    throw (.unspecifiedEventType event.event_id)
  let count := knownAttributeCount event
  if isSupportedEventType event.event_type then
    unless attributesMatchEventType event do
      throw (.missingExpectedAttributes event.event_id event.event_type.toInt32)
  else
    unless event.worker_may_ignore do
      throw (.unknownEventIsNotIgnorable event.event_id event.event_type.toInt32)
    match event.event_type, event.attributes with
    | .«Unknown.Value» _, none => pure ()
    | _, _ =>
        unless attributesMatchEventType event do
          throw (.unexpectedKnownAttributes event.event_id
            event.event_type.toInt32 count)

private def isWorkflowTaskOutcome (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventWorkflowTaskCompleted ||
  eventType == Temporal.Proto.eventWorkflowTaskFailed ||
  eventType == Temporal.Proto.eventWorkflowTaskTimedOut

private def isTerminalEvent (eventType : EventType) : Bool :=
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
    let some (.workflow_task_started_event_attributes attributes) :=
        event.attributes
      | throw (.missingExpectedAttributes event.event_id event.event_type.toInt32)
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
        let some (.workflow_task_completed_event_attributes attributes) :=
            event.attributes
          | throw (.missingExpectedAttributes event.event_id
              event.event_type.toInt32)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
      else if event.event_type == Temporal.Proto.eventWorkflowTaskFailed then
        let some (.workflow_task_failed_event_attributes attributes) :=
            event.attributes
          | throw (.missingExpectedAttributes event.event_id
              event.event_type.toInt32)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
      else
        let some (.workflow_task_timed_out_event_attributes attributes) :=
            event.attributes
          | throw (.missingExpectedAttributes event.event_id
              event.event_type.toInt32)
        pure (attributes.scheduled_event_id, attributes.started_event_id)
    match boundary with
    | .scheduled scheduled =>
        unless History.isScheduleToStartTimeout event scheduled do
          throw (.workflowTaskOutcomeWithoutStart event.event_id
            event.event_type.toInt32)
        pure .idle
    | .idle =>
        throw (.workflowTaskOutcomeWithoutStart event.event_id
          event.event_type.toInt32)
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
    (boundary : WorkflowTaskBoundary) :
    List Event → Except Error WorkflowTaskBoundary
  | [] => pure boundary
  | event :: rest => do
      if event.event_type == Temporal.Proto.eventWorkflowExecutionStarted then
        throw (.duplicateWorkflowStart event.event_id)
      validateEventShape event
      if isTerminalEvent event.event_type && !rest.isEmpty then
        throw (.terminalEventIsNotLast event.event_id event.event_type.toInt32)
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
    throw (.firstEventIsNotWorkflowStart first.event_type.toInt32)
  validateEventShape first
  let _ ← validateTail .idle events.toList.tail

/--
Validate a sticky History delta against the exact open Workflow Task retained
in cache. In particular, the first recorded Workflow Task outcome must refer
to that cached schedule/start pair and the delta must end at a new open
Workflow Task boundary.
-/
def validateIncremental
    (continuation : Temporal.Workflow.History.Continuation)
    (events : Array Event) : Except Error Unit := do
  let some first := events[0]?
    | throw .emptyIncrementalHistory
  unless first.event_type == Temporal.Proto.eventWorkflowTaskCompleted do
    throw (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      first.event_id first.event_type.toInt32)
  let some last := events.back?
    | throw .emptyIncrementalHistory
  unless last.event_type == Temporal.Proto.eventWorkflowTaskStarted do
    throw .incrementalHistoryDoesNotEndAtWorkflowTaskStart
  let boundary ← validateTail
    (.started continuation.scheduledEventId continuation.startedEventId)
    events.toList
  match boundary with
  | .started _ _ => pure ()
  | .idle | .scheduled _ =>
      throw .incrementalHistoryDoesNotEndAtWorkflowTaskStart

/--
Validate a nonempty History suffix attached to a cached direct Query. The
suffix must first settle the exact retained Workflow Task; unlike a normal
sticky poll it ends at a stable snapshot and therefore opens no current task.
-/
def validateIncrementalQuery
    (continuation : Temporal.Workflow.History.Continuation)
    (events : Array Event) : Except Error Unit := do
  let some first := events[0]?
    | throw .emptyIncrementalHistory
  unless first.event_type == Temporal.Proto.eventWorkflowTaskCompleted do
    throw (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      first.event_id first.event_type.toInt32)
  let _ ← validateTail
    (.started continuation.scheduledEventId continuation.startedEventId)
    events.toList

/-- Validate the semantic envelope of a decoded Temporal History. -/
def validate (history : History) : Except Error Unit :=
  validateEvents history.events

end Temporal.Workflow.SemanticHistory
