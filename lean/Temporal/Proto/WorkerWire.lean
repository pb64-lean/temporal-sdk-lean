module

public import Temporal.Proto.Wire
meta import Protobuf.Notation

/-!
# Temporal worker wire subset

This is the exact Temporal API 1.36.0 subset needed by a non-sticky
workflow/activity worker.  It deliberately retains query and protocol-message
fields so an interpreter can reject unsupported server work instead of
silently acknowledging it.
-/

public section

open Protobuf Encoding
open scoped Protobuf.Notation

message temporal.api.query.v1.WorkflowQuery {
  string query_type = 1 ;
  temporal.api.common.v1.Payloads query_args = 2 ;
  temporal.api.common.v1.Header header = 3 ;
}

message temporal.api.query.v1.WorkflowQueryResult {
  int32 result_type = 1 ;
  temporal.api.common.v1.Payloads answer = 2 ;
  string error_message = 3 ;
  temporal.api.failure.v1.Failure failure = 4 ;
}

message temporal.api.protocol.v1.Message {
  string id = 1 ;
  string protocol_instance_id = 2 ;
  int64 event_id = 3 ;
  int64 command_index = 4 ;
}

message temporal.api.command.v1.ScheduleActivityTaskCommandAttributes {
  string activity_id = 1 ;
  temporal.api.common.v1.ActivityType activity_type = 2 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 4 ;
  temporal.api.common.v1.Header header = 5 ;
  temporal.api.common.v1.Payloads input = 6 ;
  google.protobuf.Duration schedule_to_close_timeout = 7 ;
  google.protobuf.Duration schedule_to_start_timeout = 8 ;
  google.protobuf.Duration start_to_close_timeout = 9 ;
  google.protobuf.Duration heartbeat_timeout = 10 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 11 ;
  bool request_eager_execution = 12 ;
  bool use_workflow_build_id = 13 ;
}

message temporal.api.command.v1.CompleteWorkflowExecutionCommandAttributes {
  temporal.api.common.v1.Payloads result = 1 ;
}

message temporal.api.command.v1.FailWorkflowExecutionCommandAttributes {
  temporal.api.failure.v1.Failure failure = 1 ;
}

message temporal.api.command.v1.RequestCancelActivityTaskCommandAttributes {
  int64 scheduled_event_id = 1 ;
}

message temporal.api.command.v1.StartTimerCommandAttributes {
  string timer_id = 1 ;
  google.protobuf.Duration start_to_fire_timeout = 2 ;
}

message temporal.api.command.v1.CancelTimerCommandAttributes {
  string timer_id = 1 ;
}

message temporal.api.command.v1.CancelWorkflowExecutionCommandAttributes {
  temporal.api.common.v1.Payloads details = 1 ;
}

message temporal.api.command.v1.RequestCancelExternalWorkflowExecutionCommandAttributes {
  string «namespace» = 1 ;
  string workflow_id = 2 ;
  string run_id = 3 ;
  string control = 4 ;
  bool child_workflow_only = 5 ;
  string reason = 6 ;
}

message temporal.api.command.v1.SignalExternalWorkflowExecutionCommandAttributes {
  string «namespace» = 1 ;
  temporal.api.common.v1.WorkflowExecution execution = 2 ;
  string signal_name = 3 ;
  temporal.api.common.v1.Payloads input = 4 ;
  string control = 5 ;
  bool child_workflow_only = 6 ;
  temporal.api.common.v1.Header header = 7 ;
}

message temporal.api.command.v1.UpsertWorkflowSearchAttributesCommandAttributes {
  temporal.api.common.v1.SearchAttributes search_attributes = 1 ;
}

message temporal.api.command.v1.ModifyWorkflowPropertiesCommandAttributes {
  temporal.api.common.v1.Memo upserted_memo = 1 ;
}

message temporal.api.command.v1.RecordMarkerCommandAttributes {
  string marker_name = 1 ;
  map<string, temporal.api.common.v1.Payloads> details = 2 ;
  temporal.api.common.v1.Header header = 3 ;
  temporal.api.failure.v1.Failure failure = 4 ;
}

message temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes {
  temporal.api.common.v1.WorkflowType workflow_type = 1 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 2 ;
  temporal.api.common.v1.Payloads input = 3 ;
  google.protobuf.Duration workflow_run_timeout = 4 ;
  google.protobuf.Duration workflow_task_timeout = 5 ;
  google.protobuf.Duration backoff_start_interval = 6 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 7 ;
  int32 initiator = 8 ;
  temporal.api.failure.v1.Failure failure = 9 ;
  temporal.api.common.v1.Payloads last_completion_result = 10 ;
  string cron_schedule = 11 ;
  temporal.api.common.v1.Header header = 12 ;
  temporal.api.common.v1.Memo memo = 13 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 14 ;
  bool inherit_build_id = 15 ;
}

message temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes {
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
  int32 workflow_id_reuse_policy = 11 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 12 ;
  string cron_schedule = 13 ;
  temporal.api.common.v1.Header header = 14 ;
  temporal.api.common.v1.Memo memo = 15 ;
  temporal.api.common.v1.SearchAttributes search_attributes = 16 ;
  bool inherit_build_id = 17 ;
}

message temporal.api.command.v1.ProtocolMessageCommandAttributes {
  string message_id = 1 ;
}

message temporal.api.command.v1.Command {
  int32 command_type = 1 ;
  temporal.api.command.v1.ScheduleActivityTaskCommandAttributes
    schedule_activity_task_command_attributes = 2 ;
  temporal.api.command.v1.StartTimerCommandAttributes
    start_timer_command_attributes = 3 ;
  temporal.api.command.v1.CompleteWorkflowExecutionCommandAttributes
    complete_workflow_execution_command_attributes = 4 ;
  temporal.api.command.v1.FailWorkflowExecutionCommandAttributes
    fail_workflow_execution_command_attributes = 5 ;
  temporal.api.command.v1.RequestCancelActivityTaskCommandAttributes
    request_cancel_activity_task_command_attributes = 6 ;
  temporal.api.command.v1.CancelTimerCommandAttributes
    cancel_timer_command_attributes = 7 ;
  temporal.api.command.v1.CancelWorkflowExecutionCommandAttributes
    cancel_workflow_execution_command_attributes = 8 ;
  temporal.api.command.v1.RequestCancelExternalWorkflowExecutionCommandAttributes
    request_cancel_external_workflow_execution_command_attributes = 9 ;
  temporal.api.command.v1.RecordMarkerCommandAttributes
    record_marker_command_attributes = 10 ;
  temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes
    continue_as_new_workflow_execution_command_attributes = 11 ;
  temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes
    start_child_workflow_execution_command_attributes = 12 ;
  temporal.api.command.v1.SignalExternalWorkflowExecutionCommandAttributes
    signal_external_workflow_execution_command_attributes = 13 ;
  temporal.api.command.v1.UpsertWorkflowSearchAttributesCommandAttributes
    upsert_workflow_search_attributes_command_attributes = 14 ;
  temporal.api.command.v1.ProtocolMessageCommandAttributes
    protocol_message_command_attributes = 15 ;
  temporal.api.command.v1.ModifyWorkflowPropertiesCommandAttributes
    modify_workflow_properties_command_attributes = 17 ;
}

message temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest {
  string «namespace» = 1 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 2 ;
  string identity = 3 ;
  string binary_checksum = 4 ;
  string worker_instance_key = 8 ;
  string worker_control_task_queue = 9 ;
  string poller_group_id = 10 ;
}

message temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse {
  bytes task_token = 1 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  int64 previous_started_event_id = 4 ;
  int64 started_event_id = 5 ;
  int32 attempt = 6 ;
  int64 backlog_count_hint = 7 ;
  temporal.api.history.v1.History history = 8 ;
  bytes next_page_token = 9 ;
  temporal.api.query.v1.WorkflowQuery query = 10 ;
  temporal.api.taskqueue.v1.TaskQueue workflow_execution_task_queue = 11 ;
  google.protobuf.Timestamp scheduled_time = 12 ;
  google.protobuf.Timestamp started_time = 13 ;
  map<string, temporal.api.query.v1.WorkflowQuery> queries = 14 ;
  repeated temporal.api.protocol.v1.Message messages = 15 ;
  string poller_group_id = 17 ;
}

message temporal.api.workflowservice.v1.PollActivityTaskQueueRequest {
  string «namespace» = 1 ;
  temporal.api.taskqueue.v1.TaskQueue task_queue = 2 ;
  string identity = 3 ;
  string worker_instance_key = 8 ;
  string worker_control_task_queue = 9 ;
  string poller_group_id = 10 ;
}

message temporal.api.workflowservice.v1.PollActivityTaskQueueResponse {
  bytes task_token = 1 ;
  string workflow_namespace = 2 ;
  temporal.api.common.v1.WorkflowType workflow_type = 3 ;
  temporal.api.common.v1.WorkflowExecution workflow_execution = 4 ;
  temporal.api.common.v1.ActivityType activity_type = 5 ;
  string activity_id = 6 ;
  temporal.api.common.v1.Header header = 7 ;
  temporal.api.common.v1.Payloads input = 8 ;
  temporal.api.common.v1.Payloads heartbeat_details = 9 ;
  int32 attempt = 13 ;
  google.protobuf.Duration schedule_to_close_timeout = 14 ;
  google.protobuf.Duration start_to_close_timeout = 15 ;
  google.protobuf.Duration heartbeat_timeout = 16 ;
  temporal.api.common.v1.RetryPolicy retry_policy = 17 ;
  string activity_run_id = 20 ;
}

message temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest {
  bytes task_token = 1 ;
  repeated temporal.api.command.v1.Command commands = 2 ;
  string identity = 3 ;
  bool return_new_workflow_task = 5 ;
  bool force_create_new_workflow_task = 6 ;
  string binary_checksum = 7 ;
  map<string, temporal.api.query.v1.WorkflowQueryResult> query_results = 8 ;
  string «namespace» = 9 ;
  string resource_id = 18 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version_stamp = 10 ;
  repeated temporal.api.protocol.v1.Message messages = 11 ;
  temporal.api.sdk.v1.WorkflowTaskCompletedMetadata sdk_metadata = 12 ;
  string worker_instance_key = 19 ;
  string worker_control_task_queue = 20 ;
}

message temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse {
  temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse
    workflow_task = 1 ;
  repeated temporal.api.workflowservice.v1.PollActivityTaskQueueResponse
    activity_tasks = 2 ;
  int64 reset_history_event_id = 3 ;
}

message temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest {
  bytes task_token = 1 ;
  int32 cause = 2 ;
  temporal.api.failure.v1.Failure failure = 3 ;
  string identity = 4 ;
  string binary_checksum = 5 ;
  string «namespace» = 6 ;
  string resource_id = 11 ;
  repeated temporal.api.protocol.v1.Message messages = 7 ;
  temporal.api.common.v1.WorkerVersionStamp worker_version = 8 ;
}

message temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse {}

message temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest {
  bytes task_token = 1 ;
  temporal.api.common.v1.Payloads result = 2 ;
  string identity = 3 ;
  string «namespace» = 4 ;
  string resource_id = 8 ;
}

message temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse {}

message temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest {
  bytes task_token = 1 ;
  temporal.api.failure.v1.Failure failure = 2 ;
  string identity = 3 ;
  string «namespace» = 4 ;
  temporal.api.common.v1.Payloads last_heartbeat_details = 5 ;
  string resource_id = 9 ;
}

message temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse {
  repeated temporal.api.failure.v1.Failure failures = 1 ;
}

message temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest {
  bytes task_token = 1 ;
  temporal.api.common.v1.Payloads details = 2 ;
  string identity = 3 ;
  string «namespace» = 4 ;
  string resource_id = 8 ;
}

message temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse {}

message temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest {
  bytes task_token = 1 ;
  temporal.api.common.v1.Payloads details = 2 ;
  string identity = 3 ;
  string «namespace» = 4 ;
  string resource_id = 5 ;
}

message temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse {
  bool cancel_requested = 1 ;
  bool activity_paused = 2 ;
  bool activity_reset = 3 ;
}

namespace Temporal.Proto

private def workflowMethod (method : String) : Grpc.MethodName := {
  service := workflowServiceName
  method
}

def pollWorkflowTaskQueueMethod : Grpc.MethodName :=
  workflowMethod "PollWorkflowTaskQueue"

def respondWorkflowTaskCompletedMethod : Grpc.MethodName :=
  workflowMethod "RespondWorkflowTaskCompleted"

def respondWorkflowTaskFailedMethod : Grpc.MethodName :=
  workflowMethod "RespondWorkflowTaskFailed"

def pollActivityTaskQueueMethod : Grpc.MethodName :=
  workflowMethod "PollActivityTaskQueue"

def respondActivityTaskCompletedMethod : Grpc.MethodName :=
  workflowMethod "RespondActivityTaskCompleted"

def respondActivityTaskFailedMethod : Grpc.MethodName :=
  workflowMethod "RespondActivityTaskFailed"

def respondActivityTaskCanceledMethod : Grpc.MethodName :=
  workflowMethod "RespondActivityTaskCanceled"

def recordActivityTaskHeartbeatMethod : Grpc.MethodName :=
  workflowMethod "RecordActivityTaskHeartbeat"

def commandScheduleActivityTask : Int32 := 1
def commandRequestCancelActivityTask : Int32 := 2
def commandStartTimer : Int32 := 3
def commandCompleteWorkflowExecution : Int32 := 4
def commandFailWorkflowExecution : Int32 := 5
def commandCancelTimer : Int32 := 6
def commandCancelWorkflowExecution : Int32 := 7
def commandRequestCancelExternalWorkflowExecution : Int32 := 8
def commandRecordMarker : Int32 := 9
def commandContinueAsNewWorkflowExecution : Int32 := 10
def commandStartChildWorkflowExecution : Int32 := 11
def commandSignalExternalWorkflowExecution : Int32 := 12
def commandUpsertWorkflowSearchAttributes : Int32 := 13
def commandProtocolMessage : Int32 := 14
def commandModifyWorkflowProperties : Int32 := 16

def workflowTaskFailedCauseUnspecified : Int32 := 0
def workflowTaskFailedCauseUnhandledCommand : Int32 := 1
def workflowTaskFailedCauseWorkerUnhandledFailure : Int32 := 14
def workflowTaskFailedCauseNonDeterministic : Int32 := 24

end Temporal.Proto
