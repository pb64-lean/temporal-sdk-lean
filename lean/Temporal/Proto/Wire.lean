module

public import Temporal.Api.Workflowservice.V1.service

public section

/-!
Compatibility names for the canonical Temporal API bindings.

The public import above is the source of all protobuf message, oneof, enum, and
service declarations. The definitions below preserve SDK-facing names while
delegating protocol identities and enum values to those generated bindings.
-/

namespace Temporal.Proto

abbrev workflowServiceName : String :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StartWorkflowExecutionMethod.service

abbrev startWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StartWorkflowExecutionMethod

abbrev describeNamespaceMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeNamespaceMethod

abbrev registerNamespaceMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RegisterNamespaceMethod

abbrev listNamespacesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListNamespacesMethod

abbrev updateNamespaceMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateNamespaceMethod

abbrev deprecateNamespaceMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeprecateNamespaceMethod

abbrev getClusterInfoMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.GetClusterInfoMethod

abbrev getSearchAttributesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.GetSearchAttributesMethod

abbrev pollWorkflowExecutionTimeSkippingMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollWorkflowExecutionTimeSkippingMethod

abbrev describeWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeWorkflowExecutionMethod

abbrev requestCancelWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RequestCancelWorkflowExecutionMethod

abbrev terminateWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.TerminateWorkflowExecutionMethod

abbrev signalWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.SignalWorkflowExecutionMethod

abbrev signalWithStartWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.SignalWithStartWorkflowExecutionMethod

abbrev resetWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ResetWorkflowExecutionMethod

abbrev deleteWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteWorkflowExecutionMethod

abbrev pauseWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PauseWorkflowExecutionMethod

abbrev unpauseWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UnpauseWorkflowExecutionMethod

abbrev updateWorkflowExecutionOptionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateWorkflowExecutionOptionsMethod

abbrev startActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StartActivityExecutionMethod

abbrev describeActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeActivityExecutionMethod

abbrev pollActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollActivityExecutionMethod

abbrev listActivityExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListActivityExecutionsMethod

abbrev countActivityExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CountActivityExecutionsMethod

abbrev requestCancelActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RequestCancelActivityExecutionMethod

abbrev terminateActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.TerminateActivityExecutionMethod

abbrev deleteActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteActivityExecutionMethod

abbrev pauseActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PauseActivityExecutionMethod

abbrev unpauseActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UnpauseActivityExecutionMethod

abbrev resetActivityExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ResetActivityExecutionMethod

abbrev updateActivityExecutionOptionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateActivityExecutionOptionsMethod

abbrev startNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StartNexusOperationExecutionMethod

abbrev describeNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeNexusOperationExecutionMethod

abbrev pollNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollNexusOperationExecutionMethod

abbrev listNexusOperationExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListNexusOperationExecutionsMethod

abbrev countNexusOperationExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CountNexusOperationExecutionsMethod

abbrev requestCancelNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RequestCancelNexusOperationExecutionMethod

abbrev terminateNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.TerminateNexusOperationExecutionMethod

abbrev deleteNexusOperationExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteNexusOperationExecutionMethod

abbrev startBatchOperationMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StartBatchOperationMethod

abbrev stopBatchOperationMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.StopBatchOperationMethod

abbrev describeBatchOperationMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeBatchOperationMethod

abbrev listBatchOperationsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListBatchOperationsMethod

abbrev createWorkflowRuleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CreateWorkflowRuleMethod

abbrev describeWorkflowRuleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeWorkflowRuleMethod

abbrev deleteWorkflowRuleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteWorkflowRuleMethod

abbrev listWorkflowRulesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListWorkflowRulesMethod

abbrev triggerWorkflowRuleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.TriggerWorkflowRuleMethod

abbrev recordWorkerHeartbeatMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RecordWorkerHeartbeatMethod

abbrev listWorkersMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListWorkersMethod

abbrev describeWorkerMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeWorkerMethod

abbrev countWorkersMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CountWorkersMethod

abbrev describeTaskQueueMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeTaskQueueMethod

abbrev listTaskQueuePartitionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListTaskQueuePartitionsMethod

abbrev updateTaskQueueConfigMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateTaskQueueConfigMethod

abbrev fetchWorkerConfigMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.FetchWorkerConfigMethod

abbrev updateWorkerConfigMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateWorkerConfigMethod

abbrev recordActivityTaskHeartbeatByIdMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RecordActivityTaskHeartbeatByIdMethod

abbrev respondActivityTaskCompletedByIdMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskCompletedByIdMethod

abbrev respondActivityTaskFailedByIdMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskFailedByIdMethod

abbrev respondActivityTaskCanceledByIdMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.RespondActivityTaskCanceledByIdMethod

abbrev queryWorkflowMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.QueryWorkflowMethod

abbrev updateWorkflowExecutionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateWorkflowExecutionMethod

abbrev pollWorkflowExecutionUpdateMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PollWorkflowExecutionUpdateMethod

abbrev executeMultiOperationMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ExecuteMultiOperationMethod

abbrev getWorkflowExecutionHistoryMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.GetWorkflowExecutionHistoryMethod

abbrev getWorkflowExecutionHistoryReverseMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.GetWorkflowExecutionHistoryReverseMethod

abbrev listWorkflowExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListWorkflowExecutionsMethod

abbrev listArchivedWorkflowExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListArchivedWorkflowExecutionsMethod

abbrev countWorkflowExecutionsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CountWorkflowExecutionsMethod

abbrev createScheduleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CreateScheduleMethod

abbrev describeScheduleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeScheduleMethod

abbrev updateScheduleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateScheduleMethod

abbrev patchScheduleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.PatchScheduleMethod

abbrev deleteScheduleMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteScheduleMethod

abbrev listSchedulesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListSchedulesMethod

abbrev listScheduleMatchingTimesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListScheduleMatchingTimesMethod

abbrev countSchedulesMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CountSchedulesMethod

abbrev createWorkerDeploymentMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CreateWorkerDeploymentMethod

abbrev describeWorkerDeploymentMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeWorkerDeploymentMethod

abbrev listWorkerDeploymentsMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ListWorkerDeploymentsMethod

abbrev setWorkerDeploymentCurrentVersionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.SetWorkerDeploymentCurrentVersionMethod

abbrev setWorkerDeploymentRampingVersionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.SetWorkerDeploymentRampingVersionMethod

abbrev describeWorkerDeploymentVersionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DescribeWorkerDeploymentVersionMethod

abbrev createWorkerDeploymentVersionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.CreateWorkerDeploymentVersionMethod

abbrev deleteWorkerDeploymentVersionMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteWorkerDeploymentVersionMethod

abbrev deleteWorkerDeploymentMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.DeleteWorkerDeploymentMethod

abbrev setWorkerDeploymentManagerMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.SetWorkerDeploymentManagerMethod

abbrev updateWorkerDeploymentVersionMetadataMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateWorkerDeploymentVersionMetadataMethod

abbrev updateWorkerDeploymentVersionComputeConfigMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.UpdateWorkerDeploymentVersionComputeConfigMethod

abbrev validateWorkerDeploymentVersionComputeConfigMethod : Grpc.MethodName :=
  _root_.temporal.api.workflowservice.v1.WorkflowService.ValidateWorkerDeploymentVersionComputeConfigMethod

abbrev taskQueueKindNormal :=
  _root_.temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_NORMAL

abbrev historyCloseEventFilter :=
  _root_.temporal.api.enums.v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT

abbrev historyAllEventFilter :=
  _root_.temporal.api.enums.v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT

abbrev encodingTypeUnspecified :=
  _root_.temporal.api.enums.v1.EncodingType.ENCODING_TYPE_UNSPECIFIED

abbrev encodingTypeProto3 :=
  _root_.temporal.api.enums.v1.EncodingType.ENCODING_TYPE_PROTO3

abbrev encodingTypeJson :=
  _root_.temporal.api.enums.v1.EncodingType.ENCODING_TYPE_JSON

abbrev queryRejectConditionNone :=
  _root_.temporal.api.enums.v1.QueryRejectCondition.QUERY_REJECT_CONDITION_NONE

abbrev queryRejectConditionNotOpen :=
  _root_.temporal.api.enums.v1.QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN

abbrev queryRejectConditionNotCompletedCleanly :=
  _root_.temporal.api.enums.v1.QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY

abbrev UpdateLifecycleStage :=
  _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage

abbrev updateLifecycleStageUnspecified : UpdateLifecycleStage :=
  .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED

abbrev updateLifecycleStageAdmitted : UpdateLifecycleStage :=
  .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED

abbrev updateLifecycleStageAccepted : UpdateLifecycleStage :=
  .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED

abbrev updateLifecycleStageCompleted : UpdateLifecycleStage :=
  .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED

abbrev workflowIdReuseAllowDuplicate :=
  _root_.temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE

abbrev workflowIdReuseAllowDuplicateFailedOnly :=
  _root_.temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY

/--
Never permit recovery replay of an exact StartWorkflow request to create a
second run after the original run has already closed.
-/
abbrev workflowIdReuseRejectDuplicate :=
  _root_.temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE

abbrev workflowIdConflictFail :=
  _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_FAIL

abbrev workflowIdConflictUseExisting :=
  _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING

abbrev workflowIdConflictTerminateExisting :=
  _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING

abbrev workflowExecutionStatusUnspecified :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED

abbrev workflowExecutionStatusRunning :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING

abbrev workflowExecutionStatusCompleted :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED

abbrev workflowExecutionStatusFailed :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED

abbrev workflowExecutionStatusCanceled :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED

abbrev workflowExecutionStatusTerminated :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED

abbrev workflowExecutionStatusContinuedAsNew :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW

abbrev workflowExecutionStatusTimedOut :=
  _root_.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT

abbrev eventWorkflowExecutionStarted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED

abbrev eventWorkflowExecutionCompleted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED

abbrev eventWorkflowExecutionFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED

abbrev eventWorkflowExecutionTimedOut :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT

abbrev eventWorkflowTaskScheduled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED

abbrev eventWorkflowTaskStarted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED

abbrev eventWorkflowTaskCompleted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED

abbrev eventWorkflowTaskTimedOut :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT

abbrev eventWorkflowTaskFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED

abbrev eventActivityTaskScheduled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED

abbrev eventActivityTaskStarted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED

abbrev eventActivityTaskCompleted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED

abbrev eventActivityTaskFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED

abbrev eventActivityTaskTimedOut :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT

abbrev eventActivityTaskCancelRequested :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED

abbrev eventActivityTaskCanceled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED

abbrev eventTimerStarted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_STARTED

abbrev eventTimerFired :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_FIRED

abbrev eventTimerCanceled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_CANCELED

abbrev eventWorkflowExecutionCancelRequested :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED

abbrev eventWorkflowExecutionCanceled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED

abbrev eventRequestCancelExternalWorkflowExecutionInitiated :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED

abbrev eventRequestCancelExternalWorkflowExecutionFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED

abbrev eventExternalWorkflowExecutionCancelRequested :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED

abbrev eventMarkerRecorded :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_MARKER_RECORDED

abbrev eventWorkflowExecutionSignaled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED

abbrev eventWorkflowExecutionTerminated :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED

abbrev eventWorkflowExecutionContinuedAsNew :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW

abbrev eventStartChildWorkflowExecutionInitiated :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED

abbrev eventStartChildWorkflowExecutionFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED

abbrev eventChildWorkflowExecutionStarted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED

abbrev eventChildWorkflowExecutionCompleted :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED

abbrev eventChildWorkflowExecutionFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED

abbrev eventChildWorkflowExecutionCanceled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED

abbrev eventChildWorkflowExecutionTimedOut :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT

abbrev eventChildWorkflowExecutionTerminated :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED

abbrev eventSignalExternalWorkflowExecutionInitiated :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED

abbrev eventSignalExternalWorkflowExecutionFailed :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED

abbrev eventExternalWorkflowExecutionSignaled :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED

abbrev eventUpsertWorkflowSearchAttributes :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES

abbrev eventWorkflowPropertiesModified :=
  _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED

end Temporal.Proto
