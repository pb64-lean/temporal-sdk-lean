module

public import Grpc
public import Protobuf.Encoding
public import Protobuf.WellKnown
meta import Protobuf.Notation

/-!
# Temporal WorkflowService wire subset

The SDK implements and advertises an exact, hand-pinned subset of the Temporal
server API (`temporal.api.workflowservice.v1`) instead of blindly generating
the full surface.  These declarations are the exact protobuf fields needed by
a workflow lifecycle client:

* start a workflow on a caller-selected task queue;
* signal, query, cancel, terminate, and inspect the exact workflow execution chain;
  and
* long-poll the close event and decode its terminal result.

The wire field numbers are pinned to Temporal API 1.36.0.  Unknown fields are
deliberately left to the protobuf decoder, so a newer server can add fields
without changing this client subset.
-/

public section

open Protobuf Encoding
open scoped Protobuf.Notation

message temporal.api.common.v1.WorkflowExecution {
  string workflow_id = 1 ;
  string run_id = 2 ;
}

message temporal.api.common.v1.WorkflowType {
  string name = 1 ;
}

message temporal.api.common.v1.ActivityType {
  string name = 1 ;
}

message temporal.api.common.v1.Payload {
  map<string, bytes> metadata = 1 ;
  bytes data = 2 ;
}

message temporal.api.common.v1.Payloads {
  repeated temporal.api.common.v1.Payload payloads = 1 ;
}

message temporal.api.common.v1.Header {
  map<string, temporal.api.common.v1.Payload> fields = 1 ;
}

message temporal.api.query.v1.WorkflowQuery {
  string query_type = 1 ;
  temporal.api.common.v1.Payloads query_args = 2 ;
  temporal.api.common.v1.Header header = 3 ;
}

message temporal.api.query.v1.QueryRejected {
  int32 status = 1 ;
}

message temporal.api.common.v1.SearchAttributes {
  map<string, temporal.api.common.v1.Payload> indexed_fields = 1 ;
}

message temporal.api.common.v1.Memo {
  map<string, temporal.api.common.v1.Payload> fields = 1 ;
}

message temporal.api.common.v1.WorkerVersionStamp {
  string build_id = 1 ;
  bool use_versioning = 3 ;
}

message temporal.api.sdk.v1.WorkflowTaskCompletedMetadata {
  repeated uint32 core_used_flags = 1 ;
  repeated uint32 lang_used_flags = 2 ;
  string sdk_name = 3 ;
  string sdk_version = 4 ;
}

message temporal.api.taskqueue.v1.TaskQueue {
  string name = 1 ;
  int32 kind = 2 ;
  string normal_name = 3 ;
}

message temporal.api.common.v1.RetryPolicy {
  google.protobuf.Duration initial_interval = 1 ;
  double backoff_coefficient = 2 ;
  google.protobuf.Duration maximum_interval = 3 ;
  int32 maximum_attempts = 4 ;
  repeated string non_retryable_error_types = 5 ;
}

message temporal.api.failure.v1.ApplicationFailureInfo {
  string «type» = 1 ;
  bool non_retryable = 2 ;
  temporal.api.common.v1.Payloads details = 3 ;
  google.protobuf.Duration next_retry_delay = 4 ;
  int32 category = 5 ;
}

message temporal.api.failure.v1.TimeoutFailureInfo {
  int32 timeout_type = 1 ;
  temporal.api.common.v1.Payloads last_heartbeat_details = 2 ;
}

message temporal.api.failure.v1.CanceledFailureInfo {
  temporal.api.common.v1.Payloads details = 1 ;
}

message temporal.api.failure.v1.TerminatedFailureInfo {}

message temporal.api.failure.v1.ServerFailureInfo {
  bool non_retryable = 1 ;
}

message temporal.api.failure.v1.ResetWorkflowFailureInfo {
  temporal.api.common.v1.Payloads last_heartbeat_details = 1 ;
}

message temporal.api.failure.v1.ActivityFailureInfo {
  int64 scheduled_event_id = 1 ;
  int64 started_event_id = 2 ;
  string identity = 3 ;
  temporal.api.common.v1.ActivityType activity_type = 4 ;
  string activity_id = 5 ;
  int32 retry_state = 6 ;
}

message temporal.api.failure.v1.ChildWorkflowExecutionFailureInfo {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  int64 initiated_event_id = 4 ;
  int64 started_event_id = 5 ;
  int32 retry_state = 6 ;
}

message temporal.api.failure.v1.Failure {
  string «message» = 1 ;
  string source = 2 ;
  string stack_trace = 3 ;
  temporal.api.failure.v1.Failure cause = 4 ;
  temporal.api.common.v1.Payload encoded_attributes = 20 ;
  temporal.api.failure.v1.ApplicationFailureInfo application_failure_info = 5 ;
  temporal.api.failure.v1.TimeoutFailureInfo timeout_failure_info = 6 ;
  temporal.api.failure.v1.CanceledFailureInfo canceled_failure_info = 7 ;
  temporal.api.failure.v1.TerminatedFailureInfo terminated_failure_info = 8 ;
  temporal.api.failure.v1.ServerFailureInfo server_failure_info = 9 ;
  temporal.api.failure.v1.ResetWorkflowFailureInfo reset_workflow_failure_info = 10 ;
  temporal.api.failure.v1.ActivityFailureInfo activity_failure_info = 11 ;
  temporal.api.failure.v1.ChildWorkflowExecutionFailureInfo
    child_workflow_execution_failure_info = 12 ;
}

message temporal.api.history.v1.WorkflowExecutionStartedEventAttributes {
  temporal.api.common.v1.WorkflowType workflow_type = 1 ;
  string parent_workflow_namespace = 2 ;
  temporal.api.common.v1.WorkflowExecution parent_workflow_execution = 3 ;
  int64 parent_initiated_event_id = 4 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 5 ;
  temporal.api.common.v1.Payloads input = 6 ;
  google.protobuf.Duration workflow_execution_timeout = 7 ;
  google.protobuf.Duration workflow_run_timeout = 8 ;
  google.protobuf.Duration workflow_task_timeout = 9 ;
  string continued_execution_run_id = 10 ;
  int32 initiator = 11 ;
  temporal.api.failure.v1.Failure continued_failure = 12 ;
  temporal.api.common.v1.Payloads last_completion_result = 13 ;
  string original_execution_run_id = 14 ;
  string identity = 15 ;
  string first_execution_run_id = 16 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 17 ;
  int32 attempt = 18 ;
  google.protobuf.Timestamp workflow_execution_expiration_time = 19 ;
  string cron_schedule = 20 ;
  google.protobuf.Duration first_workflow_task_backoff = 21 ;
  temporal.api.common.v1.Memo memo = 22 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 23 ;
  temporal.api.common.v1.Header header = 25 ;
  int64 parent_initiated_event_version = 26 ;
  string parent_workflow_namespace_id = 27 ;
  string workflow_id = 28 ;
  temporal.api.common.v1.WorkerVersionStamp source_version_stamp = 29 ;
  temporal.api.common.v1.WorkflowExecution root_workflow_execution = 31 ;
  string inherited_build_id = 32 ;
}

message temporal.api.history.v1.WorkflowTaskScheduledEventAttributes {
  temporal.api.taskqueue.v1.TaskQueue task_queue = 1 ;
  google.protobuf.Duration start_to_close_timeout = 2 ;
  int32 attempt = 3 ;
}

message temporal.api.history.v1.WorkflowTaskStartedEventAttributes {
  int64 scheduled_event_id = 1 ;
  string identity = 2 ;
  string request_id = 3 ;
  bool suggest_continue_as_new = 4 ;
  int64 history_size_bytes = 5 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version = 6 ;
  int64 build_id_redirect_counter = 7 ;
}

message temporal.api.history.v1.WorkflowTaskCompletedEventAttributes {
  int64 scheduled_event_id = 1 ;
  int64 started_event_id = 2 ;
  string identity = 3 ;
  string binary_checksum = 4 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version = 5 ;
  temporal.api.sdk.v1.WorkflowTaskCompletedMetadata sdk_metadata = 6 ;
}

message temporal.api.history.v1.WorkflowTaskTimedOutEventAttributes {
  int64 scheduled_event_id = 1 ;
  int64 started_event_id = 2 ;
  int32 timeout_type = 3 ;
}

message temporal.api.history.v1.WorkflowTaskFailedEventAttributes {
  int64 scheduled_event_id = 1 ;
  int64 started_event_id = 2 ;
  int32 cause = 3 ;
  temporal.api.failure.v1.Failure failure = 4 ;
  string identity = 5 ;
  string base_run_id = 6 ;
  string new_run_id = 7 ;
  int64 fork_event_version = 8 ;
  string binary_checksum = 9 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version = 10 ;
}

message temporal.api.history.v1.WorkflowExecutionSignaledEventAttributes {
  string signal_name = 1 ;
  temporal.api.common.v1.Payloads input = 2 ;
  string identity = 3 ;
  temporal.api.common.v1.Header header = 4 ;
  bool skip_generate_workflow_task = 5 ;
  temporal.api.common.v1.WorkflowExecution external_workflow_execution = 6 ;
  string request_id = 7 ;
}

message temporal.api.history.v1.ActivityTaskScheduledEventAttributes {
  string activity_id = 1 ;
  temporal.api.common.v1.ActivityType activity_type = 2 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 4 ;
  temporal.api.common.v1.Header header = 5 ;
  temporal.api.common.v1.Payloads input = 6 ;
  google.protobuf.Duration schedule_to_close_timeout = 7 ;
  google.protobuf.Duration schedule_to_start_timeout = 8 ;
  google.protobuf.Duration start_to_close_timeout = 9 ;
  google.protobuf.Duration heartbeat_timeout = 10 ;
  int64 workflow_task_completed_event_id = 11 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 12 ;
  bool use_workflow_build_id = 13 ;
}

message temporal.api.history.v1.ActivityTaskStartedEventAttributes {
  int64 scheduled_event_id = 1 ;
  string identity = 2 ;
  string request_id = 3 ;
  int32 attempt = 4 ;
  temporal.api.failure.v1.Failure last_failure = 5 ;
}

message temporal.api.history.v1.ActivityTaskCompletedEventAttributes {
  temporal.api.common.v1.Payloads result = 1 ;
  int64 scheduled_event_id = 2 ;
  int64 started_event_id = 3 ;
  string identity = 4 ;
}

message temporal.api.history.v1.ActivityTaskFailedEventAttributes {
  temporal.api.failure.v1.Failure failure = 1 ;
  int64 scheduled_event_id = 2 ;
  int64 started_event_id = 3 ;
  string identity = 4 ;
  int32 retry_state = 5 ;
}

message temporal.api.history.v1.ActivityTaskTimedOutEventAttributes {
  temporal.api.failure.v1.Failure failure = 1 ;
  int64 scheduled_event_id = 2 ;
  int64 started_event_id = 3 ;
  int32 retry_state = 4 ;
}

message temporal.api.history.v1.ActivityTaskCancelRequestedEventAttributes {
  int64 scheduled_event_id = 1 ;
  int64 workflow_task_completed_event_id = 2 ;
}

message temporal.api.history.v1.ActivityTaskCanceledEventAttributes {
  temporal.api.common.v1.Payloads details = 1 ;
  int64 latest_cancel_requested_event_id = 2 ;
  int64 scheduled_event_id = 3 ;
  int64 started_event_id = 4 ;
  string identity = 5 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version = 6 ;
}

message temporal.api.history.v1.TimerStartedEventAttributes {
  string timer_id = 1 ;
  google.protobuf.Duration start_to_fire_timeout = 2 ;
  int64 workflow_task_completed_event_id = 3 ;
}

message temporal.api.history.v1.TimerFiredEventAttributes {
  string timer_id = 1 ;
  int64 started_event_id = 2 ;
}

message temporal.api.history.v1.TimerCanceledEventAttributes {
  string timer_id = 1 ;
  int64 started_event_id = 2 ;
  int64 workflow_task_completed_event_id = 3 ;
  string identity = 4 ;
}

message temporal.api.history.v1.WorkflowExecutionCancelRequestedEventAttributes {
  string cause = 1 ;
  int64 external_initiated_event_id = 2 ;
  temporal.api.common.v1.WorkflowExecution external_workflow_execution = 3 ;
  string identity = 4 ;
}

message temporal.api.history.v1.WorkflowExecutionCompletedEventAttributes {
  temporal.api.common.v1.Payloads result = 1 ;
  int64 workflow_task_completed_event_id = 2 ;
  string new_execution_run_id = 3 ;
}

message temporal.api.history.v1.WorkflowExecutionFailedEventAttributes {
  temporal.api.failure.v1.Failure failure = 1 ;
  int32 retry_state = 2 ;
  int64 workflow_task_completed_event_id = 3 ;
  string new_execution_run_id = 4 ;
}

message temporal.api.history.v1.WorkflowExecutionTimedOutEventAttributes {
  int32 retry_state = 1 ;
  string new_execution_run_id = 2 ;
}

message temporal.api.history.v1.WorkflowExecutionTerminatedEventAttributes {
  string reason = 1 ;
  temporal.api.common.v1.Payloads details = 2 ;
  string identity = 3 ;
}

message temporal.api.history.v1.WorkflowExecutionCanceledEventAttributes {
  int64 workflow_task_completed_event_id = 1 ;
  temporal.api.common.v1.Payloads details = 2 ;
}

message temporal.api.history.v1.MarkerRecordedEventAttributes {
  string marker_name = 1 ;
  map<string, temporal.api.common.v1.Payloads> details = 2 ;
  int64 workflow_task_completed_event_id = 3 ;
  temporal.api.common.v1.Header header = 4 ;
  temporal.api.failure.v1.Failure failure = 5 ;
}

message temporal.api.history.v1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
  int64 workflow_task_completed_event_id = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  string control = 4 ;
  bool child_workflow_only = 5 ;
  string reason = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.RequestCancelExternalWorkflowExecutionFailedEventAttributes {
  int32 cause = 1 ;
  int64 workflow_task_completed_event_id = 2 ;
  string «namespace» = 3 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 4 ;
  int64 initiated_event_id = 5 ;
  string control = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.ExternalWorkflowExecutionCancelRequestedEventAttributes {
  int64 initiated_event_id = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  string namespace_id = 4 ;
}

message temporal.api.history.v1.SignalExternalWorkflowExecutionInitiatedEventAttributes {
  int64 workflow_task_completed_event_id = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  string signal_name = 4 ;
  temporal.api.common.v1.Payloads input = 5 ;
  string control = 6 ;
  bool child_workflow_only = 7 ;
  temporal.api.common.v1.Header header = 8 ;
  string namespace_id = 9 ;
}

message temporal.api.history.v1.SignalExternalWorkflowExecutionFailedEventAttributes {
  int32 cause = 1 ;
  int64 workflow_task_completed_event_id = 2 ;
  string «namespace» = 3 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 4 ;
  int64 initiated_event_id = 5 ;
  string control = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.ExternalWorkflowExecutionSignaledEventAttributes {
  int64 initiated_event_id = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  string control = 4 ;
  string namespace_id = 5 ;
}

message temporal.api.history.v1.UpsertWorkflowSearchAttributesEventAttributes {
  int64 workflow_task_completed_event_id = 1 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 2 ;
}

message temporal.api.history.v1.WorkflowPropertiesModifiedEventAttributes {
  int64 workflow_task_completed_event_id = 1 ;
  temporal.api.common.v1.Memo upserted_memo = 2 ;
}

message temporal.api.history.v1.WorkflowExecutionContinuedAsNewEventAttributes {
  string new_execution_run_id = 1 ;
  temporal.api.common.v1.WorkflowType workflow_type = 2 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 3 ;
  temporal.api.common.v1.Payloads input = 4 ;
  google.protobuf.Duration workflow_run_timeout = 5 ;
  google.protobuf.Duration workflow_task_timeout = 6 ;
  int64 workflow_task_completed_event_id = 7 ;
  google.protobuf.Duration backoff_start_interval = 8 ;
  int32 initiator = 9 ;
  temporal.api.failure.v1.Failure failure = 10 ;
  temporal.api.common.v1.Payloads last_completion_result = 11 ;
  temporal.api.common.v1.Header header = 12 ;
  temporal.api.common.v1.Memo memo = 13 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 14 ;
  bool inherit_build_id = 15 ;
}

message temporal.api.history.v1.StartChildWorkflowExecutionInitiatedEventAttributes {
  string «namespace» = 1 ;
  string workflow_id = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 4 ;
  temporal.api.common.v1.Payloads input = 5 ;
  google.protobuf.Duration workflow_execution_timeout = 6 ;
  google.protobuf.Duration workflow_run_timeout = 7 ;
  google.protobuf.Duration workflow_task_timeout = 8 ;
  int32 parent_close_policy = 9 ;
  string control = 10 ;
  int64 workflow_task_completed_event_id = 11 ;
  int32 workflow_id_reuse_policy = 12 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 13 ;
  string cron_schedule = 14 ;
  temporal.api.common.v1.Header header = 15 ;
  temporal.api.common.v1.Memo memo = 16 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 17 ;
  string namespace_id = 18 ;
  bool inherit_build_id = 19 ;
}

message temporal.api.history.v1.StartChildWorkflowExecutionFailedEventAttributes {
  string «namespace» = 1 ;
  string workflow_id = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  int32 cause = 4 ;
  string control = 5 ;
  int64 initiated_event_id = 6 ;
  int64 workflow_task_completed_event_id = 7 ;
  string namespace_id = 8 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionStartedEventAttributes {
  string «namespace» = 1 ;
  int64 initiated_event_id = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  temporal.api.common.v1.WorkflowType workflow_type = 4 ;
  temporal.api.common.v1.Header header = 5 ;
  string namespace_id = 6 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionCompletedEventAttributes {
  temporal.api.common.v1.Payloads result = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  temporal.api.common.v1.WorkflowType workflow_type = 4 ;
  int64 initiated_event_id = 5 ;
  int64 started_event_id = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionFailedEventAttributes {
  temporal.api.failure.v1.Failure failure = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  temporal.api.common.v1.WorkflowType workflow_type = 4 ;
  int64 initiated_event_id = 5 ;
  int64 started_event_id = 6 ;
  int32 retry_state = 7 ;
  string namespace_id = 8 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionCanceledEventAttributes {
  temporal.api.common.v1.Payloads details = 1 ;
  string «namespace» = 2 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 3 ;
  temporal.api.common.v1.WorkflowType workflow_type = 4 ;
  int64 initiated_event_id = 5 ;
  int64 started_event_id = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionTimedOutEventAttributes {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  int64 initiated_event_id = 4 ;
  int64 started_event_id = 5 ;
  int32 retry_state = 6 ;
  string namespace_id = 7 ;
}

message temporal.api.history.v1.ChildWorkflowExecutionTerminatedEventAttributes {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  int64 initiated_event_id = 4 ;
  int64 started_event_id = 5 ;
  string namespace_id = 6 ;
}

message temporal.api.history.v1.HistoryEvent {
  int64 event_id = 1 ;
  google.protobuf.Timestamp event_time = 2 ;
  int32 event_type = 3 ;
  int64 version = 4 ;
  int64 task_id = 5 ;
  bool worker_may_ignore = 300 ;
  temporal.api.history.v1.WorkflowExecutionStartedEventAttributes
    workflow_execution_started_event_attributes = 6 ;
  temporal.api.history.v1.WorkflowExecutionCompletedEventAttributes
    workflow_execution_completed_event_attributes = 7 ;
  temporal.api.history.v1.WorkflowExecutionFailedEventAttributes
    workflow_execution_failed_event_attributes = 8 ;
  temporal.api.history.v1.WorkflowExecutionTimedOutEventAttributes
    workflow_execution_timed_out_event_attributes = 9 ;
  temporal.api.history.v1.WorkflowTaskScheduledEventAttributes
    workflow_task_scheduled_event_attributes = 10 ;
  temporal.api.history.v1.WorkflowTaskStartedEventAttributes
    workflow_task_started_event_attributes = 11 ;
  temporal.api.history.v1.WorkflowTaskCompletedEventAttributes
    workflow_task_completed_event_attributes = 12 ;
  temporal.api.history.v1.WorkflowTaskTimedOutEventAttributes
    workflow_task_timed_out_event_attributes = 13 ;
  temporal.api.history.v1.WorkflowTaskFailedEventAttributes
    workflow_task_failed_event_attributes = 14 ;
  temporal.api.history.v1.ActivityTaskScheduledEventAttributes
    activity_task_scheduled_event_attributes = 15 ;
  temporal.api.history.v1.ActivityTaskStartedEventAttributes
    activity_task_started_event_attributes = 16 ;
  temporal.api.history.v1.ActivityTaskCompletedEventAttributes
    activity_task_completed_event_attributes = 17 ;
  temporal.api.history.v1.ActivityTaskFailedEventAttributes
    activity_task_failed_event_attributes = 18 ;
  temporal.api.history.v1.ActivityTaskTimedOutEventAttributes
    activity_task_timed_out_event_attributes = 19 ;
  temporal.api.history.v1.TimerStartedEventAttributes
    timer_started_event_attributes = 20 ;
  temporal.api.history.v1.TimerFiredEventAttributes
    timer_fired_event_attributes = 21 ;
  temporal.api.history.v1.ActivityTaskCancelRequestedEventAttributes
    activity_task_cancel_requested_event_attributes = 22 ;
  temporal.api.history.v1.ActivityTaskCanceledEventAttributes
    activity_task_canceled_event_attributes = 23 ;
  temporal.api.history.v1.TimerCanceledEventAttributes
    timer_canceled_event_attributes = 24 ;
  temporal.api.history.v1.MarkerRecordedEventAttributes
    marker_recorded_event_attributes = 25 ;
  temporal.api.history.v1.WorkflowExecutionSignaledEventAttributes
    workflow_execution_signaled_event_attributes = 26 ;
  temporal.api.history.v1.WorkflowExecutionTerminatedEventAttributes
    workflow_execution_terminated_event_attributes = 27 ;
  temporal.api.history.v1.WorkflowExecutionCancelRequestedEventAttributes
    workflow_execution_cancel_requested_event_attributes = 28 ;
  temporal.api.history.v1.WorkflowExecutionCanceledEventAttributes
    workflow_execution_canceled_event_attributes = 29 ;
  temporal.api.history.v1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes
    request_cancel_external_workflow_execution_initiated_event_attributes = 30 ;
  temporal.api.history.v1.RequestCancelExternalWorkflowExecutionFailedEventAttributes
    request_cancel_external_workflow_execution_failed_event_attributes = 31 ;
  temporal.api.history.v1.ExternalWorkflowExecutionCancelRequestedEventAttributes
    external_workflow_execution_cancel_requested_event_attributes = 32 ;
  temporal.api.history.v1.WorkflowExecutionContinuedAsNewEventAttributes
    workflow_execution_continued_as_new_event_attributes = 33 ;
  temporal.api.history.v1.StartChildWorkflowExecutionInitiatedEventAttributes
    start_child_workflow_execution_initiated_event_attributes = 34 ;
  temporal.api.history.v1.StartChildWorkflowExecutionFailedEventAttributes
    start_child_workflow_execution_failed_event_attributes = 35 ;
  temporal.api.history.v1.ChildWorkflowExecutionStartedEventAttributes
    child_workflow_execution_started_event_attributes = 36 ;
  temporal.api.history.v1.ChildWorkflowExecutionCompletedEventAttributes
    child_workflow_execution_completed_event_attributes = 37 ;
  temporal.api.history.v1.ChildWorkflowExecutionFailedEventAttributes
    child_workflow_execution_failed_event_attributes = 38 ;
  temporal.api.history.v1.ChildWorkflowExecutionCanceledEventAttributes
    child_workflow_execution_canceled_event_attributes = 39 ;
  temporal.api.history.v1.ChildWorkflowExecutionTimedOutEventAttributes
    child_workflow_execution_timed_out_event_attributes = 40 ;
  temporal.api.history.v1.ChildWorkflowExecutionTerminatedEventAttributes
    child_workflow_execution_terminated_event_attributes = 41 ;
  temporal.api.history.v1.SignalExternalWorkflowExecutionInitiatedEventAttributes
    signal_external_workflow_execution_initiated_event_attributes = 42 ;
  temporal.api.history.v1.SignalExternalWorkflowExecutionFailedEventAttributes
    signal_external_workflow_execution_failed_event_attributes = 43 ;
  temporal.api.history.v1.ExternalWorkflowExecutionSignaledEventAttributes
    external_workflow_execution_signaled_event_attributes = 44 ;
  temporal.api.history.v1.UpsertWorkflowSearchAttributesEventAttributes
    upsert_workflow_search_attributes_event_attributes = 45 ;
  temporal.api.history.v1.WorkflowPropertiesModifiedEventAttributes
    workflow_properties_modified_event_attributes = 51 ;
}

message temporal.api.history.v1.History {
  repeated temporal.api.history.v1.HistoryEvent events = 1 ;
}

message temporal.api.workflowservice.v1.StartWorkflowExecutionRequest {
  string «namespace» = 1 ;
  string workflow_id = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 4 ;
  temporal.api.common.v1.Payloads input = 5 ;
  google.protobuf.Duration workflow_execution_timeout = 6 ;
  google.protobuf.Duration workflow_run_timeout = 7 ;
  google.protobuf.Duration workflow_task_timeout = 8 ;
  string identity = 9 ;
  string request_id = 10 ;
  int32 workflow_id_reuse_policy = 11 ;
  temporal.api.common.v1.Header header = 16 ;
  bool request_eager_execution = 17 ;
  int32 workflow_id_conflict_policy = 22 ;
}

message temporal.api.workflowservice.v1.StartWorkflowExecutionResponse {
  string run_id = 1 ;
  bool started = 3 ;
  int32 status = 5 ;
}

message temporal.api.workflow.v1.WorkflowExecutionInfo {
  temporal.api.common.v1.WorkflowExecution execution = 1 ;
  int32 status = 5 ;
  string first_run_id = 21 ;
}

message temporal.api.workflow.v1.RequestIdInfo {
  int32 event_type = 1 ;
  int64 event_id = 2 ;
  bool buffered = 3 ;
}

message temporal.api.workflow.v1.WorkflowExecutionExtendedInfo {
  map<string, temporal.api.workflow.v1.RequestIdInfo>
    request_id_infos = 7 ;
}

message temporal.api.namespace.v1.NamespaceInfo {
  string name = 1 ;
  string id = 6 ;
}

message temporal.api.workflowservice.v1.DescribeNamespaceRequest {
  string «namespace» = 1 ;
  string id = 2 ;
  bool weak_consistency = 3 ;
}

message temporal.api.workflowservice.v1.DescribeNamespaceResponse {
  temporal.api.namespace.v1.NamespaceInfo namespace_info = 1 ;
}

message temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution execution = 2 ;
}

message temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse {
  temporal.api.workflow.v1.WorkflowExecutionInfo workflow_execution_info = 2 ;
  temporal.api.workflow.v1.WorkflowExecutionExtendedInfo
    workflow_extended_info = 8 ;
}

message temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  string identity = 3 ;
  string request_id = 4 ;
  string first_execution_run_id = 5 ;
  string reason = 6 ;
}

message temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse {}

message temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  string reason = 3 ;
  temporal.api.common.v1.Payloads details = 4 ;
  string identity = 5 ;
  string first_execution_run_id = 6 ;
}

message temporal.api.workflowservice.v1.TerminateWorkflowExecutionResponse {}

message temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  string signal_name = 3 ;
  temporal.api.common.v1.Payloads input = 4 ;
  string identity = 5 ;
  string request_id = 6 ;
  string control = 7 ;
  temporal.api.common.v1.Header header = 8 ;
}

message temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse {}

message temporal.api.workflowservice.v1.QueryWorkflowRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution execution = 2 ;
  temporal.api.query.v1.WorkflowQuery query = 3 ;
  int32 query_reject_condition = 4 ;
}

message temporal.api.workflowservice.v1.QueryWorkflowResponse {
  temporal.api.common.v1.Payloads query_result = 1 ;
  temporal.api.query.v1.QueryRejected query_rejected = 2 ;
}

message temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution execution = 2 ;
  int32 maximum_page_size = 3 ;
  bytes next_page_token = 4 ;
  bool wait_new_event = 5 ;
  int32 history_event_filter_type = 6 ;
  bool skip_archival = 7 ;
}

message temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse {
  temporal.api.history.v1.History history = 1 ;
  bytes next_page_token = 3 ;
  bool archived = 4 ;
}

namespace Temporal.Proto

def workflowServiceName : String :=
  "temporal.api.workflowservice.v1.WorkflowService"

def startWorkflowExecutionMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "StartWorkflowExecution"
}

def describeNamespaceMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "DescribeNamespace"
}

def describeWorkflowExecutionMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "DescribeWorkflowExecution"
}

def requestCancelWorkflowExecutionMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "RequestCancelWorkflowExecution"
}

def terminateWorkflowExecutionMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "TerminateWorkflowExecution"
}

def signalWorkflowExecutionMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "SignalWorkflowExecution"
}

def queryWorkflowMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "QueryWorkflow"
}

def getWorkflowExecutionHistoryMethod : Grpc.MethodName := {
  service := workflowServiceName
  method := "GetWorkflowExecutionHistory"
}

def taskQueueKindNormal : Int32 := 1

def historyCloseEventFilter : Int32 := 2

def queryRejectConditionNone : Int32 := 1
def queryRejectConditionNotOpen : Int32 := 2
def queryRejectConditionNotCompletedCleanly : Int32 := 3

def workflowIdReuseAllowDuplicate : Int32 := 1

/--
Never permit recovery replay of an exact StartWorkflow request to create a
second run after the original run has already closed.
-/
def workflowIdReuseRejectDuplicate : Int32 := 3

def workflowIdConflictFail : Int32 := 1

def workflowExecutionStatusUnspecified : Int32 := 0
def workflowExecutionStatusRunning : Int32 := 1
def workflowExecutionStatusCompleted : Int32 := 2
def workflowExecutionStatusFailed : Int32 := 3
def workflowExecutionStatusCanceled : Int32 := 4
def workflowExecutionStatusTerminated : Int32 := 5
def workflowExecutionStatusContinuedAsNew : Int32 := 6
def workflowExecutionStatusTimedOut : Int32 := 7

def eventWorkflowExecutionStarted : Int32 := 1
def eventWorkflowExecutionCompleted : Int32 := 2
def eventWorkflowExecutionFailed : Int32 := 3
def eventWorkflowExecutionTimedOut : Int32 := 4
def eventWorkflowTaskScheduled : Int32 := 5
def eventWorkflowTaskStarted : Int32 := 6
def eventWorkflowTaskCompleted : Int32 := 7
def eventWorkflowTaskTimedOut : Int32 := 8
def eventWorkflowTaskFailed : Int32 := 9
def eventActivityTaskScheduled : Int32 := 10
def eventActivityTaskStarted : Int32 := 11
def eventActivityTaskCompleted : Int32 := 12
def eventActivityTaskFailed : Int32 := 13
def eventActivityTaskTimedOut : Int32 := 14
def eventActivityTaskCancelRequested : Int32 := 15
def eventActivityTaskCanceled : Int32 := 16
def eventTimerStarted : Int32 := 17
def eventTimerFired : Int32 := 18
def eventTimerCanceled : Int32 := 19
def eventWorkflowExecutionCancelRequested : Int32 := 20
def eventWorkflowExecutionCanceled : Int32 := 21
def eventRequestCancelExternalWorkflowExecutionInitiated : Int32 := 22
def eventRequestCancelExternalWorkflowExecutionFailed : Int32 := 23
def eventExternalWorkflowExecutionCancelRequested : Int32 := 24
def eventMarkerRecorded : Int32 := 25
def eventWorkflowExecutionSignaled : Int32 := 26
def eventWorkflowExecutionTerminated : Int32 := 27
def eventWorkflowExecutionContinuedAsNew : Int32 := 28
def eventStartChildWorkflowExecutionInitiated : Int32 := 29
def eventStartChildWorkflowExecutionFailed : Int32 := 30
def eventChildWorkflowExecutionStarted : Int32 := 31
def eventChildWorkflowExecutionCompleted : Int32 := 32
def eventChildWorkflowExecutionFailed : Int32 := 33
def eventChildWorkflowExecutionCanceled : Int32 := 34
def eventChildWorkflowExecutionTimedOut : Int32 := 35
def eventChildWorkflowExecutionTerminated : Int32 := 36
def eventSignalExternalWorkflowExecutionInitiated : Int32 := 37
def eventSignalExternalWorkflowExecutionFailed : Int32 := 38
def eventExternalWorkflowExecutionSignaled : Int32 := 39
def eventUpsertWorkflowSearchAttributes : Int32 := 40
def eventWorkflowPropertiesModified : Int32 := 46

end Temporal.Proto
