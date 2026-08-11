module

public import Temporal.Proto.Wire

public section

/-!
Worker-facing compatibility names for the canonical Temporal API bindings.

All protobuf and service declarations are provided by `Temporal.Proto.Wire`'s
public import. This module only preserves established SDK names as aliases of
generated WorkflowService methods and official enum constructors.
-/

namespace Temporal.Proto

abbrev pollWorkflowTaskQueueMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollWorkflowTaskQueueMethod

abbrev respondWorkflowTaskCompletedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondWorkflowTaskCompletedMethod

abbrev respondWorkflowTaskFailedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondWorkflowTaskFailedMethod

abbrev respondQueryTaskCompletedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondQueryTaskCompletedMethod

abbrev resetStickyTaskQueueMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ResetStickyTaskQueueMethod

abbrev shutdownWorkerMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ShutdownWorkerMethod

abbrev getSystemInfoMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.GetSystemInfoMethod

abbrev pollActivityTaskQueueMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollActivityTaskQueueMethod

abbrev respondActivityTaskCompletedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskCompletedMethod

abbrev respondActivityTaskFailedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskFailedMethod

abbrev respondActivityTaskCanceledMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskCanceledMethod

abbrev recordActivityTaskHeartbeatMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RecordActivityTaskHeartbeatMethod

abbrev pollNexusTaskQueueMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollNexusTaskQueueMethod

abbrev respondNexusTaskCompletedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondNexusTaskCompletedMethod

abbrev respondNexusTaskFailedMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondNexusTaskFailedMethod

abbrev taskQueueKindSticky :=
  _root_.temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_STICKY

abbrev taskQueueTypeWorkflow :=
  _root_.temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW

abbrev taskQueueTypeActivity :=
  _root_.temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY

abbrev taskQueueTypeNexus :=
  _root_.temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_NEXUS

abbrev commandScheduleActivityTask :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK

abbrev commandRequestCancelActivityTask :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK

abbrev commandStartTimer :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_START_TIMER

abbrev commandCompleteWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION

abbrev commandFailWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION

abbrev commandCancelTimer :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_CANCEL_TIMER

abbrev commandCancelWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION

abbrev commandRequestCancelExternalWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION

abbrev commandRecordMarker :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_RECORD_MARKER

abbrev commandContinueAsNewWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION

abbrev commandStartChildWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION

abbrev commandSignalExternalWorkflowExecution :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION

abbrev commandUpsertWorkflowSearchAttributes :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES

abbrev commandProtocolMessage :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE

abbrev commandModifyWorkflowProperties :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES

abbrev commandScheduleNexusOperation :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION

abbrev commandRequestCancelNexusOperation :=
  _root_.temporal.api.enums.v1.CommandType.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION

abbrev queryResultTypeUnspecified :=
  _root_.temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_UNSPECIFIED

abbrev queryResultTypeAnswered :=
  _root_.temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_ANSWERED

abbrev queryResultTypeFailed :=
  _root_.temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_FAILED

abbrev workflowTaskFailedCauseUnspecified :=
  _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNSPECIFIED

abbrev workflowTaskFailedCauseUnhandledCommand :=
  _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND

abbrev workflowTaskFailedCauseWorkerUnhandledFailure :=
  _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE

abbrev workflowTaskFailedCauseNonDeterministic :=
  _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR

abbrev workflowTaskFailedCauseResetStickyTaskQueue :=
  _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_STICKY_TASK_QUEUE

end Temporal.Proto
