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
  if eventType == Temporal.Proto.eventActivityTaskScheduled then
    some .scheduleActivity
  else if eventType == Temporal.Proto.eventActivityTaskCancelRequested then
    some .requestCancelActivity
  else if eventType == Temporal.Proto.eventTimerStarted then
    some .startTimer
  else if eventType == Temporal.Proto.eventTimerCanceled then
    some .cancelTimer
  else if eventType == Temporal.Proto.eventWorkflowExecutionCompleted then
    some .completeWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionFailed then
    some .failWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionCanceled then
    some .cancelWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew then
    some .continueAsNew
  else if eventType == Temporal.Proto.eventStartChildWorkflowExecutionInitiated then
    some .startChildWorkflow
  else if eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated then
    some .signalExternalWorkflow
  else if eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated then
    some .requestCancelExternalWorkflow
  else if eventType == Temporal.Proto.eventMarkerRecorded then
    some .recordMarker
  else if eventType == Temporal.Proto.eventUpsertWorkflowSearchAttributes then
    some .upsertSearchAttributes
  else if eventType == Temporal.Proto.eventWorkflowPropertiesModified then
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
      match event.activity_task_scheduled_event_attributes with
      | none => some "attributes"
      | some actual =>
          if expected.activity_id != actual.activity_id then some "activity_id"
          else if activityTypeName expected.activity_type !=
              activityTypeName actual.activity_type then
            some "activity_type"
          else none
  | .requestCancelActivity expected =>
      match event.activity_task_cancel_requested_event_attributes with
      | none => some "attributes"
      | some actual =>
          if expected.scheduled_event_id != actual.scheduled_event_id then
            some "scheduled_event_id"
          else none
  | .startTimer expected =>
      match event.timer_started_event_attributes with
      | none => some "attributes"
      | some actual =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
  | .cancelTimer expected =>
      match event.timer_canceled_event_attributes with
      | none => some "attributes"
      | some actual =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
  | .completeWorkflow _ =>
      if event.workflow_execution_completed_event_attributes.isSome then none
      else some "attributes"
  | .failWorkflow _ =>
      if event.workflow_execution_failed_event_attributes.isSome then none
      else some "attributes"
  | .cancelWorkflow _ =>
      if event.workflow_execution_canceled_event_attributes.isSome then none
      else some "attributes"
  | .continueAsNew _ =>
      if event.workflow_execution_continued_as_new_event_attributes.isSome then
        none
      else some "attributes"
  | .startChildWorkflow expected =>
      match event.start_child_workflow_execution_initiated_event_attributes with
      | none => some "attributes"
      | some actual =>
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
  | .signalExternalWorkflow expected =>
      match event.signal_external_workflow_execution_initiated_event_attributes with
      | none => some "attributes"
      | some actual =>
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
  | .requestCancelExternalWorkflow expected =>
      match event.request_cancel_external_workflow_execution_initiated_event_attributes with
      | none => some "attributes"
      | some actual =>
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
  | .recordMarker expected =>
      match event.marker_recorded_event_attributes with
      | none => some "attributes"
      | some actual =>
          if expected.marker_name != actual.marker_name then some "marker_name"
          else none
  | .upsertSearchAttributes _ =>
      if event.upsert_workflow_search_attributes_event_attributes.isSome then
        none
      else
        some "attributes"
  | .modifyWorkflowProperties _ =>
      if event.workflow_properties_modified_event_attributes.isSome then
        none
      else
        some "attributes"

private def originatingCompletionId?
    (kind : CommandKind) (event : Event) : Option Int64 :=
  match kind with
  | .scheduleActivity =>
      event.activity_task_scheduled_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .requestCancelActivity =>
      event.activity_task_cancel_requested_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .startTimer =>
      event.timer_started_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .cancelTimer =>
      event.timer_canceled_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .completeWorkflow =>
      event.workflow_execution_completed_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .failWorkflow =>
      event.workflow_execution_failed_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .cancelWorkflow =>
      event.workflow_execution_canceled_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .continueAsNew =>
      event.workflow_execution_continued_as_new_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .startChildWorkflow =>
      event.start_child_workflow_execution_initiated_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .signalExternalWorkflow =>
      event.signal_external_workflow_execution_initiated_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .requestCancelExternalWorkflow =>
      event.request_cancel_external_workflow_execution_initiated_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .recordMarker =>
      event.marker_recorded_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .upsertSearchAttributes =>
      event.upsert_workflow_search_attributes_event_attributes.map
        (·.workflow_task_completed_event_id)
  | .modifyWorkflowProperties =>
      event.workflow_properties_modified_event_attributes.map
        (·.workflow_task_completed_event_id)

private structure Cursor where
  commandIndex : Nat := 0
  matched : Array Match := #[]

private def consumeEvent
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (cursor : Cursor) (event : Event) : Except Error Cursor := do
  let some actualKind := kindOfEvent? event.event_type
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
