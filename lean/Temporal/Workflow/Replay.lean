import Temporal.Workflow.Command

/-!
# Recorded command matching

During replay, commands returned by the deterministic frontend are not sent to
the service. They are matched, in order, against the command-origin events
recorded after that Workflow Task completed. Matching uses durable operation
identity rather than protobuf equality: payloads, durations, retry policies,
and server-normalized options do not accidentally become nondeterminism.
-/

namespace Temporal.Workflow.Replay

open Temporal.Workflow.Command

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent

inductive CommandKind where
  | scheduleActivity
  | requestCancelActivity
  | startTimer
  | cancelTimer
  | completeWorkflow
  | failWorkflow
  | cancelWorkflow
  | continueAsNew
  | startChildWorkflow
  | signalExternalWorkflow
  | requestCancelExternalWorkflow
  | recordMarker
  | upsertSearchAttributes
  | modifyWorkflowProperties
deriving BEq, DecidableEq, Repr

def kindOfIntent : Intent → CommandKind
  | .scheduleActivity _ => .scheduleActivity
  | .requestCancelActivity _ => .requestCancelActivity
  | .startTimer _ => .startTimer
  | .cancelTimer _ => .cancelTimer
  | .completeWorkflow _ => .completeWorkflow
  | .failWorkflow _ => .failWorkflow
  | .cancelWorkflow _ => .cancelWorkflow
  | .continueAsNew _ => .continueAsNew
  | .startChildWorkflow _ => .startChildWorkflow
  | .signalExternalWorkflow _ => .signalExternalWorkflow
  | .requestCancelExternalWorkflow _ => .requestCancelExternalWorkflow
  | .recordMarker _ => .recordMarker
  | .upsertSearchAttributes _ => .upsertSearchAttributes
  | .modifyWorkflowProperties _ => .modifyWorkflowProperties

def kindOfEvent? (eventType : Int32) : Option CommandKind :=
  if eventType == Temporal.Proto.eventActivityTaskScheduled.toInt32 then
    some .scheduleActivity
  else if eventType == Temporal.Proto.eventActivityTaskCancelRequested.toInt32 then
    some .requestCancelActivity
  else if eventType == Temporal.Proto.eventTimerStarted.toInt32 then
    some .startTimer
  else if eventType == Temporal.Proto.eventTimerCanceled.toInt32 then
    some .cancelTimer
  else if eventType == Temporal.Proto.eventWorkflowExecutionCompleted.toInt32 then
    some .completeWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionFailed.toInt32 then
    some .failWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionCanceled.toInt32 then
    some .cancelWorkflow
  else if eventType ==
      Temporal.Proto.eventWorkflowExecutionContinuedAsNew.toInt32 then
    some .continueAsNew
  else if eventType ==
      Temporal.Proto.eventStartChildWorkflowExecutionInitiated.toInt32 then
    some .startChildWorkflow
  else if eventType ==
      Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated.toInt32 then
    some .signalExternalWorkflow
  else if eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated.toInt32 then
    some .requestCancelExternalWorkflow
  else if eventType == Temporal.Proto.eventMarkerRecorded.toInt32 then
    some .recordMarker
  else if eventType ==
      Temporal.Proto.eventUpsertWorkflowSearchAttributes.toInt32 then
    some .upsertSearchAttributes
  else if eventType == Temporal.Proto.eventWorkflowPropertiesModified.toInt32 then
    some .modifyWorkflowProperties
  else
    none

inductive Error where
  | unexpectedRecordedCommand
      (eventId : Int64) (actual : CommandKind) (commandIndex : Nat)
  | missingRecordedCommand (commandIndex : Nat) (expected : CommandKind)
  | commandKindMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : CommandKind)
  | operationIdentityMismatch
      (eventId : Int64) (commandIndex : Nat)
      (kind : CommandKind) (field : String)
  | workflowTaskCompletionMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : Int64)
  | malformedRecordedCommand (eventId : Int64) (kind : CommandKind)
  | unsupportedRecordedCommand (eventId : Int64) (eventType : Int32)
deriving BEq, DecidableEq, Repr

structure Match where
  commandIndex : Nat
  eventId : Int64
  kind : CommandKind
deriving BEq, DecidableEq, Repr

private def activityTypeName
    (value : Option _root_.temporal.api.common.v1.ActivityType) : String :=
  value.map (·.name) |>.getD ""

private def workflowTypeName
    (value : Option _root_.temporal.api.common.v1.WorkflowType) : String :=
  value.map (·.name) |>.getD ""

private def executionMatches
    (expected actual : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Bool :=
  match expected, actual with
  | some expected, some actual =>
      expected.workflow_id == actual.workflow_id &&
        (expected.run_id.isEmpty || expected.run_id == actual.run_id)
  | _, _ => false

private def optionalTextMatches (expected actual : String) : Bool :=
  expected.isEmpty || expected == actual

private def identityFieldMismatch?
    (intent : Intent) (event : Event) : Option String :=
  match intent with
  | .scheduleActivity expected =>
      match event.attributes with
      | some (.activity_task_scheduled_event_attributes actual) =>
          if expected.activity_id != actual.activity_id then some "activity_id"
          else if activityTypeName expected.activity_type !=
              activityTypeName actual.activity_type then
            some "activity_type"
          else none
      | _ => some "attributes"
  | .requestCancelActivity expected =>
      match event.attributes with
      | some (.activity_task_cancel_requested_event_attributes actual) =>
          if expected.scheduled_event_id != actual.scheduled_event_id then
            some "scheduled_event_id"
          else none
      | _ => some "attributes"
  | .startTimer expected =>
      match event.attributes with
      | some (.timer_started_event_attributes actual) =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
      | _ => some "attributes"
  | .cancelTimer expected =>
      match event.attributes with
      | some (.timer_canceled_event_attributes actual) =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
      | _ => some "attributes"
  | .completeWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_completed_event_attributes _) => none
      | _ => some "attributes"
  | .failWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_failed_event_attributes _) => none
      | _ => some "attributes"
  | .cancelWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_canceled_event_attributes _) => none
      | _ => some "attributes"
  | .continueAsNew _ =>
      match event.attributes with
      | some (.workflow_execution_continued_as_new_event_attributes _) => none
      | _ => some "attributes"
  | .startChildWorkflow expected =>
      match event.attributes with
      | some (.start_child_workflow_execution_initiated_event_attributes actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else if expected.workflow_id != actual.workflow_id then
            some "workflow_id"
          else if workflowTypeName expected.workflow_type !=
              workflowTypeName actual.workflow_type then
            some "workflow_type"
          else if !optionalTextMatches expected.control actual.control then
            some "control"
          else none
      | _ => some "attributes"
  | .signalExternalWorkflow expected =>
      match event.attributes with
      | some (.signal_external_workflow_execution_initiated_event_attributes
          actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else if !executionMatches expected.execution actual.workflow_execution then
            some "workflow_execution"
          else if expected.signal_name != actual.signal_name then some "signal_name"
          else if !optionalTextMatches expected.control actual.control then
            some "control"
          else if expected.child_workflow_only != actual.child_workflow_only then
            some "child_workflow_only"
          else none
      | _ => some "attributes"
  | .requestCancelExternalWorkflow expected =>
      match event.attributes with
      | some (.request_cancel_external_workflow_execution_initiated_event_attributes
          actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else
            match actual.workflow_execution with
            | none => some "workflow_execution"
            | some execution =>
                if expected.workflow_id != execution.workflow_id then
                  some "workflow_id"
                else if !optionalTextMatches expected.run_id execution.run_id then
                  some "run_id"
                else if !optionalTextMatches expected.control actual.control then
                  some "control"
                else if expected.child_workflow_only !=
                    actual.child_workflow_only then
                  some "child_workflow_only"
                else none
      | _ => some "attributes"
  | .recordMarker expected =>
      match event.attributes with
      | some (.marker_recorded_event_attributes actual) =>
          if expected.marker_name != actual.marker_name then some "marker_name"
          else none
      | _ => some "attributes"
  | .upsertSearchAttributes _ =>
      match event.attributes with
      | some (.upsert_workflow_search_attributes_event_attributes _) => none
      | _ => some "attributes"
  | .modifyWorkflowProperties _ =>
      match event.attributes with
      | some (.workflow_properties_modified_event_attributes _) => none
      | _ => some "attributes"

private def originatingCompletionId?
    (kind : CommandKind) (event : Event) : Option Int64 :=
  match kind, event.attributes with
  | .scheduleActivity, some (.activity_task_scheduled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .requestCancelActivity,
      some (.activity_task_cancel_requested_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .startTimer, some (.timer_started_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .cancelTimer, some (.timer_canceled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .completeWorkflow,
      some (.workflow_execution_completed_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .failWorkflow, some (.workflow_execution_failed_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .cancelWorkflow,
      some (.workflow_execution_canceled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .continueAsNew,
      some (.workflow_execution_continued_as_new_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .startChildWorkflow,
      some (.start_child_workflow_execution_initiated_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .signalExternalWorkflow,
      some (.signal_external_workflow_execution_initiated_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .requestCancelExternalWorkflow,
      some
        (.request_cancel_external_workflow_execution_initiated_event_attributes
          value) =>
      some value.workflow_task_completed_event_id
  | .recordMarker, some (.marker_recorded_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .upsertSearchAttributes,
      some (.upsert_workflow_search_attributes_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .modifyWorkflowProperties,
      some (.workflow_properties_modified_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | _, _ => none

private structure Cursor where
  commandIndex : Nat := 0
  matched : Array Match := #[]

private def consumeEvent
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (cursor : Cursor) (event : Event) : Except Error Cursor := do
  let some actualKind := kindOfEvent? event.event_type.toInt32
    | pure cursor
  let some expected := commands[cursor.commandIndex]?
    | throw (.unexpectedRecordedCommand event.event_id actualKind
        cursor.commandIndex)
  let expectedKind := kindOfIntent expected
  unless expectedKind == actualKind do
    throw (.commandKindMismatch event.event_id cursor.commandIndex
      expectedKind actualKind)
  if let some field := identityFieldMismatch? expected event then
    if field == "attributes" then
      throw (.malformedRecordedCommand event.event_id actualKind)
    else
      throw (.operationIdentityMismatch event.event_id cursor.commandIndex
        actualKind field)
  let some actualCompletionId := originatingCompletionId? actualKind event
    | throw (.malformedRecordedCommand event.event_id actualKind)
  unless actualCompletionId == workflowTaskCompletedEventId do
    throw (.workflowTaskCompletionMismatch event.event_id cursor.commandIndex
      workflowTaskCompletedEventId actualCompletionId)
  pure {
    commandIndex := cursor.commandIndex + 1
    matched := cursor.matched.push {
      commandIndex := cursor.commandIndex
      eventId := event.event_id
      kind := actualKind
    }
  }

/--
Match a completed activation's effective commands against every recorded
command event in the following logical chunk. Non-command lifecycle and input
events are ignored here and routed by operation machines instead.
-/
def matchRecordedCommands
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error (Array Match) := do
  let cursor ← events.foldlM
    (consumeEvent commands workflowTaskCompletedEventId) {}
  if let some missing := commands[cursor.commandIndex]? then
    throw (.missingRecordedCommand cursor.commandIndex (kindOfIntent missing))
  pure cursor.matched

end Temporal.Workflow.Replay
