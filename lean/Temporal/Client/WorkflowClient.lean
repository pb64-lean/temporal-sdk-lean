module

public import Google.Rpc.status
public import Temporal.Api.Errordetails.V1.message
public import Temporal.Proto.Wire
public import Temporal.Proto.WorkerWire
public import Temporal.ExternalStorage
public import Temporal.ProtoPayloadVisitor
public import Grpc.ManagedChannel
-- The pinned channel has no public getter for its configured RPC deadline.
-- First-policy setup must use the same deadline as Generation.invoke.
import all Grpc.ManagedChannel
public import Std.Async

public section

/-!
# Typed Temporal WorkflowService client

This adapter sends genuine Temporal WorkflowService RPCs over grpc-lean.  It
owns every unary/long-poll call through the shared-channel lifecycle,
preserves exact peer statuses, and exposes Workflow lifecycle plus visibility
operations without replacing the canonical generated API messages.
-/

namespace Temporal.WorkflowClient

abbrev StartRequest :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest
abbrev StartResponse :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse
abbrev DescribeNamespaceRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest
abbrev DescribeNamespaceResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse
abbrev RegisterNamespaceRequest :=
  _root_.temporal.api.workflowservice.v1.RegisterNamespaceRequest
abbrev ListNamespacesRequest :=
  _root_.temporal.api.workflowservice.v1.ListNamespacesRequest
abbrev ListNamespacesResponse :=
  _root_.temporal.api.workflowservice.v1.ListNamespacesResponse
abbrev UpdateNamespaceRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateNamespaceRequest
abbrev UpdateNamespaceResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateNamespaceResponse
abbrev DeprecateNamespaceRequest :=
  _root_.temporal.api.workflowservice.v1.DeprecateNamespaceRequest
abbrev GetClusterInfoResponse :=
  _root_.temporal.api.workflowservice.v1.GetClusterInfoResponse
abbrev GetSystemInfoResponse :=
  _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse
abbrev GetSearchAttributesResponse :=
  _root_.temporal.api.workflowservice.v1.GetSearchAttributesResponse
abbrev PollWorkflowExecutionTimeSkippingRequest :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingRequest
abbrev PollWorkflowExecutionTimeSkippingResponse :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingResponse
abbrev DescribeRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest
abbrev DescribeResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse
abbrev CancelRequest :=
  _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest
abbrev CancelResponse :=
  _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse
abbrev TerminateRequest :=
  _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest
abbrev TerminateResponse :=
  _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionResponse
abbrev SignalRequest :=
  _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest
abbrev SignalResponse :=
  _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse
abbrev SignalWithStartRequest :=
  _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest
abbrev SignalWithStartResponse :=
  _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse
abbrev ResetRequest :=
  _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest
abbrev ResetResponse :=
  _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionResponse
abbrev DeleteRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest
abbrev DeleteResponse :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionResponse
abbrev PauseRequest :=
  _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionRequest
abbrev PauseResponse :=
  _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionResponse
abbrev UnpauseRequest :=
  _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionRequest
abbrev UnpauseResponse :=
  _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionResponse
abbrev UpdateOptionsRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsRequest
abbrev UpdateOptionsResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsResponse
abbrev StartActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.StartActivityExecutionRequest
abbrev StartActivityExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.StartActivityExecutionResponse
abbrev DescribeActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeActivityExecutionRequest
abbrev DescribeActivityExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeActivityExecutionResponse
abbrev PollActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.PollActivityExecutionRequest
abbrev PollActivityExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.PollActivityExecutionResponse
abbrev ListActivityExecutionsRequest :=
  _root_.temporal.api.workflowservice.v1.ListActivityExecutionsRequest
abbrev ListActivityExecutionsResponse :=
  _root_.temporal.api.workflowservice.v1.ListActivityExecutionsResponse
abbrev CountActivityExecutionsRequest :=
  _root_.temporal.api.workflowservice.v1.CountActivityExecutionsRequest
abbrev CountActivityExecutionsResponse :=
  _root_.temporal.api.workflowservice.v1.CountActivityExecutionsResponse
abbrev RequestCancelActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.RequestCancelActivityExecutionRequest
abbrev TerminateActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.TerminateActivityExecutionRequest
abbrev DeleteActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteActivityExecutionRequest
abbrev PauseActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.PauseActivityExecutionRequest
abbrev UnpauseActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionRequest
abbrev ResetActivityExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.ResetActivityExecutionRequest
abbrev UpdateActivityExecutionOptionsRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsRequest
abbrev UpdateActivityExecutionOptionsResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsResponse
abbrev StartNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest
abbrev StartNexusOperationExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionResponse
abbrev DescribeNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionRequest
abbrev DescribeNexusOperationExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse
abbrev PollNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionRequest
abbrev PollNexusOperationExecutionResponse :=
  _root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionResponse
abbrev ListNexusOperationExecutionsRequest :=
  _root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsRequest
abbrev ListNexusOperationExecutionsResponse :=
  _root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsResponse
abbrev CountNexusOperationExecutionsRequest :=
  _root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsRequest
abbrev CountNexusOperationExecutionsResponse :=
  _root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsResponse
abbrev RequestCancelNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.RequestCancelNexusOperationExecutionRequest
abbrev TerminateNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.TerminateNexusOperationExecutionRequest
abbrev DeleteNexusOperationExecutionRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteNexusOperationExecutionRequest
abbrev StartBatchOperationRequest :=
  _root_.temporal.api.workflowservice.v1.StartBatchOperationRequest
abbrev StopBatchOperationRequest :=
  _root_.temporal.api.workflowservice.v1.StopBatchOperationRequest
abbrev DescribeBatchOperationRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeBatchOperationRequest
abbrev DescribeBatchOperationResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeBatchOperationResponse
abbrev ListBatchOperationsRequest :=
  _root_.temporal.api.workflowservice.v1.ListBatchOperationsRequest
abbrev ListBatchOperationsResponse :=
  _root_.temporal.api.workflowservice.v1.ListBatchOperationsResponse
abbrev CreateWorkflowRuleRequest :=
  _root_.temporal.api.workflowservice.v1.CreateWorkflowRuleRequest
abbrev CreateWorkflowRuleResponse :=
  _root_.temporal.api.workflowservice.v1.CreateWorkflowRuleResponse
abbrev DescribeWorkflowRuleRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleRequest
abbrev DescribeWorkflowRuleResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleResponse
abbrev DeleteWorkflowRuleRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkflowRuleRequest
abbrev ListWorkflowRulesRequest :=
  _root_.temporal.api.workflowservice.v1.ListWorkflowRulesRequest
abbrev ListWorkflowRulesResponse :=
  _root_.temporal.api.workflowservice.v1.ListWorkflowRulesResponse
abbrev TriggerWorkflowRuleRequest :=
  _root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleRequest
abbrev TriggerWorkflowRuleResponse :=
  _root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleResponse
abbrev RecordWorkerHeartbeatRequest :=
  _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest
abbrev ListWorkersRequest :=
  _root_.temporal.api.workflowservice.v1.ListWorkersRequest
abbrev ListWorkersResponse :=
  _root_.temporal.api.workflowservice.v1.ListWorkersResponse
abbrev DescribeWorkerRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerRequest
abbrev DescribeWorkerResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerResponse
abbrev CountWorkersRequest :=
  _root_.temporal.api.workflowservice.v1.CountWorkersRequest
abbrev CountWorkersResponse :=
  _root_.temporal.api.workflowservice.v1.CountWorkersResponse
abbrev DescribeTaskQueueRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeTaskQueueRequest
abbrev DescribeTaskQueueResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeTaskQueueResponse
abbrev ListTaskQueuePartitionsRequest :=
  _root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsRequest
abbrev ListTaskQueuePartitionsResponse :=
  _root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsResponse
abbrev UpdateTaskQueueConfigRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigRequest
abbrev UpdateTaskQueueConfigResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigResponse
abbrev FetchWorkerConfigRequest :=
  _root_.temporal.api.workflowservice.v1.FetchWorkerConfigRequest
abbrev FetchWorkerConfigResponse :=
  _root_.temporal.api.workflowservice.v1.FetchWorkerConfigResponse
abbrev UpdateWorkerConfigRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkerConfigRequest
abbrev UpdateWorkerConfigResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkerConfigResponse
abbrev HeartbeatActivityByIdRequest :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdRequest
abbrev HeartbeatActivityByIdResponse :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdResponse
abbrev CompleteActivityByIdRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdRequest
abbrev CompleteActivityByIdResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdResponse
abbrev FailActivityByIdRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdRequest
abbrev FailActivityByIdResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdResponse
abbrev CancelActivityByIdRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdRequest
abbrev CancelActivityByIdResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdResponse
abbrev HeartbeatActivityRequest :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest
abbrev HeartbeatActivityResponse :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse
abbrev CompleteActivityRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest
abbrev CompleteActivityResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse
abbrev FailActivityRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest
abbrev FailActivityResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse
abbrev CancelActivityRequest :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest
abbrev CancelActivityResponse :=
  _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse
abbrev QueryRequest :=
  _root_.temporal.api.workflowservice.v1.QueryWorkflowRequest
abbrev QueryResponse :=
  _root_.temporal.api.workflowservice.v1.QueryWorkflowResponse
abbrev UpdateRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest
abbrev UpdateResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionResponse
abbrev PollUpdateRequest :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest
abbrev PollUpdateResponse :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateResponse
abbrev UpdateWithStartRequest :=
  _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest
abbrev UpdateWithStartResponse :=
  _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse
abbrev MultiOperationFailure :=
  _root_.temporal.api.errordetails.v1.MultiOperationExecutionFailure
abbrev MultiOperationStatus :=
  _root_.temporal.api.errordetails.v1.MultiOperationExecutionFailure.OperationStatus
abbrev HistoryRequest :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest
abbrev HistoryResponse :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse
abbrev ReverseHistoryRequest :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseRequest
abbrev ReverseHistoryResponse :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseResponse
abbrev ListRequest :=
  _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest
abbrev ListResponse :=
  _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse
abbrev ListArchivedRequest :=
  _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsRequest
abbrev ListArchivedResponse :=
  _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsResponse
abbrev CountRequest :=
  _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest
abbrev CountResponse :=
  _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsResponse
abbrev CreateScheduleRequest :=
  _root_.temporal.api.workflowservice.v1.CreateScheduleRequest
abbrev CreateScheduleResponse :=
  _root_.temporal.api.workflowservice.v1.CreateScheduleResponse
abbrev DescribeScheduleRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeScheduleRequest
abbrev DescribeScheduleResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeScheduleResponse
abbrev UpdateScheduleRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateScheduleRequest
abbrev UpdateScheduleResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateScheduleResponse
abbrev PatchScheduleRequest :=
  _root_.temporal.api.workflowservice.v1.PatchScheduleRequest
abbrev PatchScheduleResponse :=
  _root_.temporal.api.workflowservice.v1.PatchScheduleResponse
abbrev DeleteScheduleRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteScheduleRequest
abbrev DeleteScheduleResponse :=
  _root_.temporal.api.workflowservice.v1.DeleteScheduleResponse
abbrev ListSchedulesRequest :=
  _root_.temporal.api.workflowservice.v1.ListSchedulesRequest
abbrev ListSchedulesResponse :=
  _root_.temporal.api.workflowservice.v1.ListSchedulesResponse
abbrev ListScheduleMatchingTimesRequest :=
  _root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesRequest
abbrev ListScheduleMatchingTimesResponse :=
  _root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesResponse
abbrev CountSchedulesRequest :=
  _root_.temporal.api.workflowservice.v1.CountSchedulesRequest
abbrev CountSchedulesResponse :=
  _root_.temporal.api.workflowservice.v1.CountSchedulesResponse
abbrev CreateWorkerDeploymentRequest :=
  _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentRequest
abbrev CreateWorkerDeploymentResponse :=
  _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentResponse
abbrev DescribeWorkerDeploymentRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentRequest
abbrev DescribeWorkerDeploymentResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentResponse
abbrev ListWorkerDeploymentsRequest :=
  _root_.temporal.api.workflowservice.v1.ListWorkerDeploymentsRequest
abbrev ListWorkerDeploymentsResponse :=
  _root_.temporal.api.workflowservice.v1.ListWorkerDeploymentsResponse
abbrev SetWorkerDeploymentCurrentVersionRequest :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest
abbrev SetWorkerDeploymentCurrentVersionResponse :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionResponse
abbrev SetWorkerDeploymentRampingVersionRequest :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentRampingVersionRequest
abbrev SetWorkerDeploymentRampingVersionResponse :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentRampingVersionResponse
abbrev DescribeWorkerDeploymentVersionRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentVersionRequest
abbrev DescribeWorkerDeploymentVersionResponse :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentVersionResponse
abbrev CreateWorkerDeploymentVersionRequest :=
  _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentVersionRequest
abbrev CreateWorkerDeploymentVersionResponse :=
  _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentVersionResponse
abbrev DeleteWorkerDeploymentVersionRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentVersionRequest
abbrev DeleteWorkerDeploymentVersionResponse :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentVersionResponse
abbrev DeleteWorkerDeploymentRequest :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentRequest
abbrev DeleteWorkerDeploymentResponse :=
  _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentResponse
abbrev SetWorkerDeploymentManagerRequest :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerRequest
abbrev SetWorkerDeploymentManagerResponse :=
  _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerResponse
abbrev UpdateWorkerDeploymentVersionMetadataRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataRequest
abbrev UpdateWorkerDeploymentVersionMetadataResponse :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataResponse
abbrev UpdateWorkerDeploymentVersionComputeConfigRequest :=
  _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionComputeConfigRequest
abbrev ValidateWorkerDeploymentVersionComputeConfigRequest :=
  _root_.temporal.api.workflowservice.v1.ValidateWorkerDeploymentVersionComputeConfigRequest
abbrev WorkflowExecutionInfo :=
  _root_.temporal.api.workflow.v1.WorkflowExecutionInfo
abbrev HistoryEvent := _root_.temporal.api.history.v1.HistoryEvent
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev WireFailure := _root_.temporal.api.failure.v1.Failure

inductive Error where
  | transport (error : Grpc.CallError)
  | interceptor (detail : String)
  /-- An eager Workflow Task was returned but its handoff failed. -/
  | eagerTaskHandoff (detail : String)
  | invalidStartResponse
  | invalidSignalWithStartResponse
  | invalidResetResponse
  | invalidNamespaceRequest
  | invalidNamespaceResponse
  | invalidDescribeResponse
  | invalidQueryRequest
  | invalidQueryResponse
  | invalidListRequest
  | invalidCountRequest
  | invalidScheduleRequest
  | invalidWorkerDeploymentRequest
  | invalidActivityRequest
  | invalidActivityResponse
  | invalidNexusOperationRequest
  | invalidNexusOperationResponse
  | invalidBatchOperationRequest
  | invalidBatchOperationResponse
  | invalidWorkflowRuleRequest
  | invalidWorkflowRuleResponse
  | invalidWorkerVisibilityRequest
  | invalidWorkerVisibilityResponse
  | invalidTaskQueueRequest
  | invalidWorkerConfigRequest
  | invalidWorkerConfigResponse
  | invalidTimeSkippingPollRequest
  | invalidTimeSkippingPollResponse
  | invalidHistoryResponse
  | invalidRawHistory
  | unsupportedHistoryEncoding (encoding : Int32)
deriving Repr

namespace Error

def peerStatus? : Error → Option Grpc.Status
  | .transport (.rpc status _) => some status
  | _ => none

end Error

/-- Update-specific validation layered over the established transport client. -/
inductive UpdateError where
  | client (error : Error)
  | invalidRequest
  | invalidResponse
  | invalidStage (stage : Int32)
  | referenceMismatch
deriving Repr

namespace UpdateError

def peerStatus? : UpdateError → Option Grpc.Status
  | .client error => error.peerStatus?
  | _ => none

end UpdateError

/--
Failure boundary for the atomic Start-plus-Update service operation. A
canonical `operationFailure` proves that neither operation was partially
accepted. Other response or transport failures retain the ordinary Update
error so the high-level owner can decide whether the frozen request must stay
in reconciliation custody.
-/
inductive UpdateWithStartError where
  | update (error : UpdateError)
  | responseValidation
      (error : UpdateError) (response : UpdateWithStartResponse)
  | operationFailure
      (status : Grpc.Status) (failure : MultiOperationFailure)

instance : Repr UpdateWithStartError where
  reprPrec error _ :=
    match error with
    | .update update =>
        "UpdateWithStartError.update " ++ repr update
    | .responseValidation error response =>
        "UpdateWithStartError.responseValidation " ++ repr error ++
          " (" ++ repr response.responses.size ++ " response envelopes)"
    | .operationFailure status failure =>
        "UpdateWithStartError.operationFailure " ++ repr status ++
          " (" ++ repr failure.statuses.size ++ " operation statuses)"

namespace UpdateWithStartError

def peerStatus? : UpdateWithStartError → Option Grpc.Status
  | .update error => error.peerStatus?
  | .responseValidation _ _ => none
  | .operationFailure status _ => some status

/-- Whether this result can follow server admission of either operation. -/
def mayHaveCommitted : UpdateWithStartError → Bool
  | .operationFailure _ _ => false
  | .update .invalidRequest => false
  | .update (.client (.transport .requestEncoding))
  | .update (.client (.transport .channelDraining))
  | .update (.client (.transport .channelClosed))
  | .update (.client (.transport .scopeClosed)) => false
  | .responseValidation _ _ => true
  | _ => true

end UpdateWithStartError

structure Execution where
  workflowId : String
  runId : String
deriving BEq, Repr

/--
Whether a successful Workflow-starting request created a new execution.

For `StartWorkflowExecution`, the service may return the original run for an
idempotent request-ID replay. That is still an OK response, but is observably
different from creating a new execution and its status may already be
terminal. Signal-With-Start also uses the existing case when it signals an
already-running execution.
-/
inductive StartDisposition where
  | freshlyStarted
  | existingOrDeduplicated
deriving BEq, Repr

/--
The exact execution acknowledged by `StartWorkflowExecution`, together with
the server's fresh-versus-deduplicated distinction and current status.

Defaults preserve the compact deterministic service seams used throughout the
test suite. The real wire adapter fills disposition and status from the
response and preserves its optional first-run evidence.
-/
structure StartOutcome extends Execution where
  /--
  Immutable first run returned for a de-duplicated Start. Fresh Starts and
  older servers may omit it; `firstRunId` then falls back to `runId` so the
  handle remains safe, though a later fenced mutation can fail closed when an
  older server acknowledged an already-advanced chain.
  -/
  firstExecutionRunId : String := ""
  disposition : StartDisposition := .freshlyStarted
  status : Int32 := Temporal.Proto.workflowExecutionStatusRunning.toInt32
  /-- Exact Workflow Task lease transferred by an eager Start response. -/
  eagerWorkflowTask : Option
    _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse := none
  /-- The wire adapter already settled the transferred task after retrieval failed. -/
  eagerTaskContained : Bool := false
  /-- Canonical Start backlink, when supplied by the server. -/
  link : Option _root_.temporal.api.common.v1.Link := none

private def optionalEncodedEqual
    (encode : Value → Except EncodeError ByteArray)
    (left right : Option Value) : Bool :=
  match left, right with
  | none, none => true
  | some left, some right =>
      match encode left, encode right with
      | .ok left, .ok right => left == right
      | _, _ => false
  | _, _ => false

@[no_expose] instance : BEq StartOutcome where
  beq left right :=
    left.workflowId == right.workflowId && left.runId == right.runId &&
      left.firstExecutionRunId == right.firstExecutionRunId &&
      left.disposition == right.disposition && left.status == right.status &&
      left.eagerTaskContained == right.eagerTaskContained &&
      optionalEncodedEqual
        _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.encode
        left.eagerWorkflowTask right.eagerWorkflowTask &&
      optionalEncodedEqual _root_.temporal.api.common.v1.Link.encode
        left.link right.link

instance : Repr StartOutcome where
  reprPrec outcome _ :=
    s!"StartOutcome(workflowId := {repr outcome.workflowId}, runId := {repr outcome.runId}, firstExecutionRunId := {repr outcome.firstExecutionRunId}, disposition := {repr outcome.disposition}, status := {outcome.status}, eagerWorkflowTask := {outcome.eagerWorkflowTask.isSome}, eagerTaskContained := {outcome.eagerTaskContained}, link := {outcome.link.isSome})"

/--
Validated result of one atomic Signal-With-Start request. The optional first
execution ID and signal backlink are retained exactly as returned by the
server; neither is inferred for an already-running Workflow.
-/
structure SignalWithStartOutcome extends Execution where
  firstExecutionRunId : String := ""
  disposition : StartDisposition := .freshlyStarted
  signalLink : Option _root_.temporal.api.common.v1.Link := none

def SignalWithStartOutcome.execution
    (outcome : SignalWithStartOutcome) : Execution := {
  workflowId := outcome.workflowId
  runId := outcome.runId
}

instance : Coe Execution StartOutcome where
  coe execution := {
    workflowId := execution.workflowId
    runId := execution.runId
  }

def StartOutcome.execution (outcome : StartOutcome) : Execution := {
  workflowId := outcome.workflowId
  runId := outcome.runId
}

def StartOutcome.firstRunId (outcome : StartOutcome) : String :=
  if outcome.firstExecutionRunId.isEmpty then outcome.runId
  else outcome.firstExecutionRunId

private def Execution.matchesTask (expected : Execution)
    (task : _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse) : Bool :=
  Temporal.Identifiers.isSafeNonBlank expected.workflowId &&
    Temporal.Identifiers.isSafeNonBlank expected.runId &&
    task.workflow_execution.any fun execution =>
      execution.workflow_id == expected.workflowId && execution.run_id == expected.runId

def StartOutcome.matchesTask (outcome : StartOutcome)
    (task : _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse) : Bool :=
  outcome.execution.matchesTask task

structure RequestIdEvidence where
  eventType : Int32
  eventId : Int64
  buffered : Bool
deriving BEq, Repr

structure Description where
  execution : Execution
  firstRunId : String
  status : Int32
  requestIds : List (String × RequestIdEvidence) := []
deriving BEq, Repr

/-- A validated, exact-run reference to one Workflow Update. -/
structure UpdateReference where
  execution : Execution
  updateId : String
deriving BEq, Repr

/-- Server-observed Workflow Update lifecycle stage. -/
inductive UpdateStage where
  | unspecified
  | admitted
  | accepted
  | completed
deriving BEq, DecidableEq, Repr

namespace UpdateStage

def toWire : UpdateStage →
    _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
  | .unspecified => Temporal.Proto.updateLifecycleStageUnspecified
  | .admitted => Temporal.Proto.updateLifecycleStageAdmitted
  | .accepted => Temporal.Proto.updateLifecycleStageAccepted
  | .completed => Temporal.Proto.updateLifecycleStageCompleted

private def ofWire
    (stage :
      _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage) :
    Except UpdateError UpdateStage :=
  if stage == Temporal.Proto.updateLifecycleStageUnspecified then
    .ok .unspecified
  else if stage == Temporal.Proto.updateLifecycleStageAdmitted then
    .ok .admitted
  else if stage == Temporal.Proto.updateLifecycleStageAccepted then
    .ok .accepted
  else if stage == Temporal.Proto.updateLifecycleStageCompleted then
    .ok .completed
  else
    .error (.invalidStage stage.toInt32)

end UpdateStage

/-- The canonical terminal success-or-failure payload of a Workflow Update. -/
inductive UpdateOutcome where
  | succeeded (result : Payloads)
  | failed (failure : WireFailure)

/-- One validated observation returned by Update or Poll Update. -/
structure UpdateObservation where
  reference : UpdateReference
  stage : UpdateStage
  /-- Present exactly when `stage` is `completed`. -/
  outcome : Option UpdateOutcome

/-- Validated wire-level outcome of one exact Workflow Query RPC. -/
inductive QueryOutcome where
  | answered (result : Payloads)
  | rejected (status : Int32)

def Description.hasStartedRequest
    (description : Description) (requestId : String) : Bool :=
  description.requestIds.any fun (recordedId, evidence) =>
    recordedId == requestId &&
      evidence.eventType ==
        Temporal.Proto.eventWorkflowExecutionStarted.toInt32 &&
      evidence.eventId == 1 &&
      !evidence.buffered

/-- Canonical event-1 evidence retained for exact Start reconciliation. -/
abbrev StartEvidence := HistoryEvent

structure CompletedClose where
  result : Payloads
  workflowTaskCompletedEventId : Int64
  newExecutionRunId : String

structure FailedClose where
  /-- The complete recursive wire failure; language-facing validation lives
  in `Temporal.Failure`. -/
  failure : WireFailure
  retryState : Int32
  workflowTaskCompletedEventId : Int64
  newExecutionRunId : String

structure TimedOutClose where
  retryState : Int32
  newExecutionRunId : String

structure CanceledClose where
  workflowTaskCompletedEventId : Int64
  details : Option Payloads

structure TerminatedClose where
  reason : String
  details : Option Payloads
  identity : String

inductive CloseEvent where
  | completed (close : CompletedClose)
  | failed (close : FailedClose)
  | timedOut (close : TimedOutClose)
  | canceled (close : CanceledClose)
  | terminated (close : TerminatedClose)
  | continuedAsNew (runId : String)

structure ClosePage where
  event : Option CloseEvent
  nextPageToken : ByteArray

/--
Generic trusted seam. Production constructs it from an exact shared gRPC
channel; tests can record typed requests without opening a socket.
-/
structure TrustedUnaryInvoker where
  invoke :
    {Request Response EncodeError DecodeError : Type} →
      Grpc.MethodName →
      (Request → Except EncodeError ByteArray) →
      (ByteArray → Except DecodeError Response) →
      Option Grpc.RpcDeadline →
      Option Grpc.Cancellation →
      Request →
      IO (Except Grpc.CallError Response)

/--
Higher-rank owner for one exact transport generation. Production keeps both
the shared-channel lease and the exact inner connection lease until the
callback and every invocation it admitted have returned. The underlying
generation gate revokes a captured invoker after the callback returns.
-/
structure TrustedGenerationInvoker where
  withGeneration :
    {Result : Type} →
      (TrustedUnaryInvoker → IO Result) →
      IO (Except Grpc.CallError Result)

structure Client where
  private mk ::
  private invoker : TrustedUnaryInvoker
  private generationInvoker : Option Grpc.Cancellation → TrustedGenerationInvoker
  /-- A storage decorator can rewrite request bytes even inside a pinned generation. -/
  externalStorage : Option Temporal.ExternalStorage.Config

/-- Whether a WorkflowService operation may be replayed after an ambiguous
transport failure. The conservative default is deliberately explicit: an
unknown or unfenced mutation is never replayed. -/
inductive RpcRetryDisposition where
  | safeRead
  | deduplicatedMutation
  | ambiguous
deriving BEq, DecidableEq, Repr

private def safeReadMethods : List Grpc.MethodName := [
  Temporal.Proto.describeNamespaceMethod,
  Temporal.Proto.listNamespacesMethod,
  Temporal.Proto.getClusterInfoMethod,
  Temporal.Proto.getSystemInfoMethod,
  Temporal.Proto.getSearchAttributesMethod,
  Temporal.Proto.pollWorkflowExecutionTimeSkippingMethod,
  Temporal.Proto.describeWorkflowExecutionMethod,
  Temporal.Proto.describeActivityExecutionMethod,
  Temporal.Proto.pollActivityExecutionMethod,
  Temporal.Proto.listActivityExecutionsMethod,
  Temporal.Proto.countActivityExecutionsMethod,
  Temporal.Proto.describeNexusOperationExecutionMethod,
  Temporal.Proto.pollNexusOperationExecutionMethod,
  Temporal.Proto.listNexusOperationExecutionsMethod,
  Temporal.Proto.countNexusOperationExecutionsMethod,
  Temporal.Proto.describeBatchOperationMethod,
  Temporal.Proto.listBatchOperationsMethod,
  Temporal.Proto.describeWorkflowRuleMethod,
  Temporal.Proto.listWorkflowRulesMethod,
  Temporal.Proto.listWorkersMethod,
  Temporal.Proto.describeWorkerMethod,
  Temporal.Proto.countWorkersMethod,
  Temporal.Proto.describeTaskQueueMethod,
  Temporal.Proto.listTaskQueuePartitionsMethod,
  Temporal.Proto.fetchWorkerConfigMethod,
  Temporal.Proto.queryWorkflowMethod,
  Temporal.Proto.pollWorkflowExecutionUpdateMethod,
  Temporal.Proto.getWorkflowExecutionHistoryMethod,
  Temporal.Proto.getWorkflowExecutionHistoryReverseMethod,
  Temporal.Proto.listWorkflowExecutionsMethod,
  Temporal.Proto.listArchivedWorkflowExecutionsMethod,
  Temporal.Proto.countWorkflowExecutionsMethod,
  Temporal.Proto.describeScheduleMethod,
  Temporal.Proto.listSchedulesMethod,
  Temporal.Proto.listScheduleMatchingTimesMethod,
  Temporal.Proto.countSchedulesMethod,
  Temporal.Proto.describeWorkerDeploymentMethod,
  Temporal.Proto.listWorkerDeploymentsMethod,
  Temporal.Proto.describeWorkerDeploymentVersionMethod,
  Temporal.Proto.validateWorkerDeploymentVersionComputeConfigMethod
]

/--
Mutation candidates whose generated request has a server-defined idempotency
key. Start-like operations are deliberately absent even when they carry a
request ID: that ID is not a durable fence across closure and identifier reuse.
Schedule mutations also lack a fence against a replacement Schedule.
-/
private def deduplicatedMutationMethods : List Grpc.MethodName := [
  Temporal.Proto.requestCancelWorkflowExecutionMethod,
  Temporal.Proto.signalWorkflowExecutionMethod,
  Temporal.Proto.resetWorkflowExecutionMethod,
  Temporal.Proto.pauseWorkflowExecutionMethod,
  Temporal.Proto.unpauseWorkflowExecutionMethod,
  Temporal.Proto.pauseActivityExecutionMethod,
  Temporal.Proto.unpauseActivityExecutionMethod,
  Temporal.Proto.resetActivityExecutionMethod,
  Temporal.Proto.updateWorkflowExecutionMethod
]

/--
Classify the operations whose exact encoded request may be replayed safely.
Both allow-lists name canonical generated methods exactly, so a future method
whose English name begins with `Get`, `List`, or `Describe` remains ambiguous
until reviewed. A deduplicated-mutation classification is only a candidate:
the retry adapter also decodes the frozen request and verifies its ID and
any lifecycle fence required to keep replay on the same resource.
-/
def rpcRetryDisposition (method : Grpc.MethodName) : RpcRetryDisposition :=
  if safeReadMethods.contains method then
    .safeRead
  else if deduplicatedMutationMethods.contains method then
    .deduplicatedMutation
  else
    .ambiguous

/--
Bounded service retry configuration. Construction is validated because these
values control host timers rather than durable Workflow retry policy.
-/
structure RpcRetryPolicy where
  private mk ::
  maximumAttempts : Nat
  initialBackoffMilliseconds : Nat
  maximumBackoffMilliseconds : Nat
deriving BEq, DecidableEq, Repr

namespace RpcRetryPolicy

/-- Construct a bounded retry policy. One attempt disables replay. -/
def create?
    (maximumAttempts : Nat := 3)
    (initialBackoffMilliseconds : Nat := 200)
    (maximumBackoffMilliseconds : Nat := 2000) : Option RpcRetryPolicy :=
  if maximumAttempts == 0 || maximumAttempts > 100 ||
      initialBackoffMilliseconds == 0 ||
      maximumBackoffMilliseconds < initialBackoffMilliseconds ||
      maximumBackoffMilliseconds > 60000 then
    none
  else
    some (.mk maximumAttempts initialBackoffMilliseconds
      maximumBackoffMilliseconds)

/-- Production default: at most three attempts with 200 ms–2 s backoff. -/
def default : RpcRetryPolicy :=
  .mk 3 200 2000

/-- A policy which performs exactly one physical attempt. -/
def disabled : RpcRetryPolicy :=
  .mk 1 200 2000

end RpcRetryPolicy

/-- Replaceable host effects for deterministic retry tests. -/
structure RpcRetryEffects where
  nowMilliseconds : IO Nat := IO.monoMsNow
  sleepMilliseconds : Nat → Option Grpc.Cancellation → IO Bool :=
    fun milliseconds cancellation => do
      match cancellation with
      | none =>
          IO.sleep (UInt32.ofNat milliseconds)
          pure true
      | some cancellation =>
          let sleeper ← (Std.Async.Sleep.mk
            (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
          (Std.Async.Selectable.one #[
            Std.Async.Selectable.case sleeper.selector fun _ => pure true,
            Std.Async.Selectable.case cancellation.selector fun _ => pure false
          ]).block
  jitterMilliseconds : Nat → IO Nat := fun baseMilliseconds => do
    if baseMilliseconds < 5 then return baseMilliseconds
    let spread := max 1 (baseMilliseconds / 5)
    let ticket ← try
        let bytes ← IO.getRandomBytes 8
        pure <| bytes.foldl (fun value byte => value * 256 + byte.toNat) 0
      catch _ =>
        IO.monoMsNow
    pure (baseMilliseconds - spread + ticket % (2 * spread + 1))

namespace Client

private def decodedRequestSatisfies
    (decode : ByteArray → Except DecodeError Request)
    (predicate : Request → Bool) (bytes : ByteArray) : Bool :=
  match decode bytes with
  | .ok request => predicate request
  | .error _ => false

private def requestHasStableDeduplicationKey
    (method : Grpc.MethodName) (bytes : ByteArray) : Bool :=
  if method == Temporal.Proto.requestCancelWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty &&
          request.workflow_execution.any fun execution =>
            !execution.workflow_id.isEmpty &&
              (!execution.run_id.isEmpty ||
                !request.first_execution_run_id.isEmpty)) bytes
  else if method == Temporal.Proto.signalWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty &&
          request.workflow_execution.any fun execution =>
            !execution.workflow_id.isEmpty && !execution.run_id.isEmpty) bytes
  else if method == Temporal.Proto.resetWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty &&
          request.workflow_execution.any fun execution =>
            !execution.workflow_id.isEmpty && !execution.run_id.isEmpty) bytes
  else if method == Temporal.Proto.pauseWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty && !request.workflow_id.isEmpty &&
          !request.run_id.isEmpty) bytes
  else if method == Temporal.Proto.unpauseWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty && !request.workflow_id.isEmpty &&
          !request.run_id.isEmpty) bytes
  else if method == Temporal.Proto.pauseActivityExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.PauseActivityExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty && !request.activity_id.isEmpty &&
          !request.run_id.isEmpty) bytes
  else if method == Temporal.Proto.unpauseActivityExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty && !request.activity_id.isEmpty &&
          !request.run_id.isEmpty) bytes
  else if method == Temporal.Proto.resetActivityExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.ResetActivityExecutionRequest.decode
      (fun request =>
        !request.request_id.isEmpty && !request.activity_id.isEmpty &&
          !request.run_id.isEmpty) bytes
  else if method == Temporal.Proto.updateWorkflowExecutionMethod then
    decodedRequestSatisfies
      _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest.decode
      (fun request =>
        request.workflow_execution.any (fun execution =>
          !execution.workflow_id.isEmpty &&
            (!execution.run_id.isEmpty ||
              !request.first_execution_run_id.isEmpty)) &&
          request.request.any (fun update =>
            update.meta.any fun metadata => !metadata.update_id.isEmpty)) bytes
  else
    false

private def retryableRpcFailure : Grpc.CallError → Bool
  | .rpc status _ =>
      status.code == .aborted ||
        status.code == .resourceExhausted ||
        status.code == .unavailable ||
        status.code == .unknown ||
        status.code == .internal
  | _ => false

private def cancellationRequested
    (cancellation : Option Grpc.Cancellation) : IO Bool :=
  match cancellation with
  | none => pure false
  | some cancellation => cancellation.isCancelled

private def remainingRpcDeadline?
    (absoluteDeadlineMilliseconds nowMilliseconds : Nat) :
    Option Grpc.RpcDeadline :=
  if absoluteDeadlineMilliseconds <= nowMilliseconds then
    none
  else
    let remaining := absoluteDeadlineMilliseconds - nowMilliseconds
    -- `RpcDeadline` is whole-second granularity. Rounding down may leave a
    -- sub-second tail unused, but never lets an attempt's local timer extend
    -- past the logical call's absolute budget.
    Grpc.RpcDeadline.ofSeconds? (remaining / 1000)

private def retryingInvoker
    (inner : TrustedUnaryInvoker)
    (policy : RpcRetryPolicy)
    (defaultDeadline : Grpc.RpcDeadline)
    (effects : RpcRetryEffects) : TrustedUnaryInvoker := {
  invoke := fun method encode decode deadline cancellation request => do
    let disposition := rpcRetryDisposition method
    if disposition == .ambiguous then
      return ← inner.invoke method encode decode deadline cancellation request
    try
      -- Encode exactly once. Besides proving byte-stable replay, this ensures an
      -- outer external-storage decorator performs its store traversal once.
      let requestBytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let maximumAttempts := match disposition with
        | .safeRead => policy.maximumAttempts
        | .deduplicatedMutation =>
            if requestHasStableDeduplicationKey method requestBytes then
              policy.maximumAttempts
            else
              1
        | .ambiguous => 1
      let effectiveDeadline := deadline.getD defaultDeadline
      let startedAt ← effects.nowMilliseconds
      let absoluteDeadline :=
        startedAt + effectiveDeadline.seconds * 1000
      let rec run
          (remainingAttempts backoffMilliseconds attemptStartedAt : Nat) :
          IO (Except Grpc.CallError ByteArray) := do
        match remainingAttempts with
        | 0 => pure (.error .callActionFailed)
        | remainingAttempts + 1 =>
            if ← cancellationRequested cancellation then
              return .error .ownerCancelled
            let some remainingDeadline :=
                remainingRpcDeadline? absoluteDeadline attemptStartedAt
              | return .error .localDeadlineExceeded
            let result ← inner.invoke method
              (fun bytes => (Except.ok bytes : Except Unit ByteArray))
              (fun bytes => (Except.ok bytes : Except Unit ByteArray))
              (some remainingDeadline) cancellation requestBytes
            match result with
            | .ok response => pure (.ok response)
            | .error error =>
                if remainingAttempts == 0 ||
                    !retryableRpcFailure error then
                  pure (.error error)
                else
                  let now ← effects.nowMilliseconds
                  if absoluteDeadline <= now then
                    pure (.error .localDeadlineExceeded)
                  else
                    let jittered ← effects.jitterMilliseconds backoffMilliseconds
                    let remaining := absoluteDeadline - now
                    -- A retry needs its backoff plus at least one whole second,
                    -- the smallest deadline representable by `RpcDeadline`.
                    if jittered + 1000 > remaining then
                      pure (.error error)
                    else
                      let slept ← effects.sleepMilliseconds jittered cancellation
                      if !slept || (← cancellationRequested cancellation) then
                        pure (.error .ownerCancelled)
                      else
                        let nextAttemptStartedAt ← effects.nowMilliseconds
                        run remainingAttempts
                          (min policy.maximumBackoffMilliseconds
                            (backoffMilliseconds * 2))
                          nextAttemptStartedAt
      match ← run maximumAttempts policy.initialBackoffMilliseconds startedAt with
      | .error error => pure (.error error)
      | .ok bytes =>
          match decode bytes with
          | .ok response => pure (.ok response)
          | .error _ => pure (.error .responseDecoding)
    catch _ =>
      pure (.error .callActionFailed)
}

/--
Decorate reconnecting, non-generation-scoped calls with bounded selective
retry. Exact-generation callbacks stay single-attempt: retrying them could not
reconnect and could let a task-token capability cross its retained scope.

Place external payload storage outside this decorator so one logical request is
stored once and the resulting frozen reference bytes are replayed physically.
-/
def withRpcRetryPolicyUsing
    (client : Client)
    (policy : RpcRetryPolicy := .default)
    (defaultDeadline : Grpc.RpcDeadline := .default)
    (effects : RpcRetryEffects := {}) : Client :=
  { client with invoker := retryingInvoker client.invoker policy defaultDeadline effects }

/-- Production selective WorkflowService retry policy. -/
def withRpcRetryPolicy
    (client : Client)
    (policy : RpcRetryPolicy := .default)
    (defaultDeadline : Grpc.RpcDeadline := .default) : Client :=
  client.withRpcRetryPolicyUsing policy defaultDeadline {}

private def externalStorageSchema :
    Except Temporal.ProtoPayloadVisitor.Error
      Temporal.ProtoPayloadVisitor.Schema :=
  Temporal.ProtoPayloadVisitor.Schema.create
    _root_.Temporal.Api.Workflowservice.V1.FileDescriptors.service_files

private def visitExternalPayloadBytes
    (schema : Temporal.ProtoPayloadVisitor.Schema)
    (storage : Temporal.ExternalStorage.Config)
    (context : Temporal.ExternalStorage.StoreContext)
    (store : Bool) (rootMessage : String) (bytes : ByteArray) :
    IO (Except Grpc.CallError ByteArray) := do
  let visitor : Temporal.ProtoPayloadVisitor.Visitor := fun payloads => do
    if store then
      match ← Temporal.ExternalStorage.store storage context payloads with
      | .ok stored => pure (.ok stored)
      | .error error => pure (.error s!"external payload storage failed: {repr error}")
    else
      match ← Temporal.ExternalStorage.retrieve storage payloads with
      | .ok restored => pure (.ok restored)
      | .error error => pure (.error s!"external payload retrieval failed: {repr error}")
  if store then
    let result ← Temporal.ProtoPayloadVisitor.visitWithContextHook schema rootMessage
      bytes visitor (Temporal.ProtoPayloadVisitor.storageHook)
    return result.mapError fun _ => .requestEncoding
  -- DataBlob.data is opaque to the descriptor graph. Preserve the raw batches
  -- (and their close-event semantics) while visiting each embedded History.
  if rootMessage == "temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse" then
    let .ok response :=
        _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.decode bytes
      | return .error .responseDecoding
    if !response.raw_history.isEmpty then
      -- Leave invalid response shapes and unsupported encodings to historyEventsOf.
      if response.history.isSome || response.raw_history.any
          (fun blob => blob.encoding_type != Temporal.Proto.encodingTypeProto3) then
        return .ok bytes
      let mut batches := #[]
      for blob in response.raw_history do
        match ← Temporal.ProtoPayloadVisitor.visit schema
            "temporal.api.history.v1.History" blob.data visitor with
        | .ok data => batches := batches.push { blob with data }
        | .error _ =>
            -- Malformed History retains its typed invalidRawHistory error.
            -- A valid batch with a failed retrieval must never reach the caller.
            if !(_root_.temporal.api.history.v1.History.decode blob.data).isOk then
              return .ok bytes
            return .error .responseDecoding
      return _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.encode
        { response with raw_history := batches } |>.mapError fun _ => .responseDecoding
  let result ← Temporal.ProtoPayloadVisitor.visit schema rootMessage bytes visitor
  return result.mapError fun _ => .responseDecoding

private def workflowStoreContext
    (temporalNamespace workflowType workflowId runId : String) :
    Temporal.ExternalStorage.StoreContext := {
  target := some (.workflow {
    temporalNamespace, workflowType, workflowId, runId
  })
}

private def activityStoreContext
    (temporalNamespace activityType activityId runId : String) :
    Temporal.ExternalStorage.StoreContext := {
  target := some (.activity {
    temporalNamespace, activityType, activityId, runId
  })
}

private def workflowExecutionContext
    (temporalNamespace : String)
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Temporal.ExternalStorage.StoreContext :=
  workflowStoreContext temporalNamespace ""
    (execution.map (·.workflow_id) |>.getD "")
    (execution.map (·.run_id) |>.getD "")

private def activityByIdContext
    (temporalNamespace workflowId runId activityId : String) :
    Temporal.ExternalStorage.StoreContext :=
  if workflowId.isEmpty then
    activityStoreContext temporalNamespace "" activityId runId
  else
    workflowStoreContext temporalNamespace "" workflowId runId

private def routedActivityContext
    (temporalNamespace resourceId : String)
    (fallback : Temporal.ExternalStorage.StoreContext) :
    Temporal.ExternalStorage.StoreContext :=
  if resourceId.startsWith "workflow:" then
    workflowStoreContext temporalNamespace ""
      (resourceId.drop "workflow:".length).toString ""
  else if resourceId.startsWith "activity:" then
    activityStoreContext temporalNamespace ""
      (resourceId.drop "activity:".length).toString ""
  else fallback

private def scheduleStoreContext
    (temporalNamespace : String)
    (schedule : Option _root_.temporal.api.schedule.v1.Schedule)
    (fallback : Temporal.ExternalStorage.StoreContext) :
    Temporal.ExternalStorage.StoreContext :=
  match schedule.bind (·.action) with
  | some action =>
      match action.action with
      | some (.start_workflow start) => workflowStoreContext temporalNamespace
          (start.workflow_type.map (·.name) |>.getD "") start.workflow_id ""
      | none => fallback
  | none => fallback

private def requestStoreContext
    (method : Grpc.MethodName) (bytes : ByteArray)
    (fallback : Temporal.ExternalStorage.StoreContext) :
    Temporal.ExternalStorage.StoreContext :=
  match method.method with
  | "StartWorkflowExecution" =>
      match _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode bytes with
      | .ok request => workflowStoreContext request.«namespace»
          (request.workflow_type.map (·.name) |>.getD "") request.workflow_id ""
      | .error _ => fallback
  | "SignalWithStartWorkflowExecution" =>
      match _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest.decode bytes with
      | .ok request => workflowStoreContext request.«namespace»
          (request.workflow_type.map (·.name) |>.getD "") request.workflow_id ""
      | .error _ => fallback
  | "SignalWorkflowExecution" =>
      match _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.decode bytes with
      | .ok request => workflowExecutionContext request.«namespace»
          request.workflow_execution
      | .error _ => fallback
  | "QueryWorkflow" =>
      match _root_.temporal.api.workflowservice.v1.QueryWorkflowRequest.decode bytes with
      | .ok request => workflowExecutionContext request.«namespace» request.execution
      | .error _ => fallback
  | "UpdateWorkflowExecution" =>
      match _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest.decode bytes with
      | .ok request => workflowExecutionContext request.«namespace»
          request.workflow_execution
      | .error _ => fallback
  | "TerminateWorkflowExecution" =>
      match _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest.decode bytes with
      | .ok request => workflowExecutionContext request.«namespace»
          request.workflow_execution
      | .error _ => fallback
  | "ExecuteMultiOperation" =>
      match _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest.decode bytes with
      | .ok request =>
          match request.operations[0]? with
          | some operation =>
              match operation.operation with
              | some (.start_workflow start) =>
                  workflowStoreContext request.«namespace»
                    (start.workflow_type.map (·.name) |>.getD "")
                    start.workflow_id ""
              | _ => fallback
          | none => fallback
      | .error _ => fallback
  | "StartActivityExecution" =>
      match _root_.temporal.api.workflowservice.v1.StartActivityExecutionRequest.decode bytes with
      | .ok request => activityStoreContext request.«namespace»
          (request.activity_type.map (·.name) |>.getD "") request.activity_id ""
      | .error _ => fallback
  | "RecordActivityTaskHeartbeatById" =>
      match _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdRequest.decode bytes with
      | .ok request => activityByIdContext request.«namespace» request.workflow_id
          request.run_id request.activity_id
      | .error _ => fallback
  | "RespondActivityTaskCompletedById" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdRequest.decode bytes with
      | .ok request => activityByIdContext request.«namespace» request.workflow_id
          request.run_id request.activity_id
      | .error _ => fallback
  | "RecordActivityTaskHeartbeat" =>
      match _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.decode bytes with
      | .ok request => routedActivityContext request.«namespace» request.resource_id fallback
      | .error _ => fallback
  | "RespondActivityTaskCompleted" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.decode bytes with
      | .ok request => routedActivityContext request.«namespace» request.resource_id fallback
      | .error _ => fallback
  | "RespondActivityTaskFailed" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.decode bytes with
      | .ok request => routedActivityContext request.«namespace» request.resource_id fallback
      | .error _ => fallback
  | "RespondActivityTaskCanceled" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.decode bytes with
      | .ok request => routedActivityContext request.«namespace» request.resource_id fallback
      | .error _ => fallback
  | "RespondActivityTaskFailedById" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdRequest.decode bytes with
      | .ok request => activityByIdContext request.«namespace» request.workflow_id
          request.run_id request.activity_id
      | .error _ => fallback
  | "RespondActivityTaskCanceledById" =>
      match _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdRequest.decode bytes with
      | .ok request => activityByIdContext request.«namespace» request.workflow_id
          request.run_id request.activity_id
      | .error _ => fallback
  | "CreateSchedule" =>
      match _root_.temporal.api.workflowservice.v1.CreateScheduleRequest.decode bytes with
      | .ok request => scheduleStoreContext request.«namespace» request.schedule fallback
      | .error _ => fallback
  | "UpdateSchedule" =>
      match _root_.temporal.api.workflowservice.v1.UpdateScheduleRequest.decode bytes with
      | .ok request => scheduleStoreContext request.«namespace» request.schedule fallback
      | .error _ => fallback
  | _ => fallback

private def externalStorageInvoker
    (inner : TrustedUnaryInvoker)
    (schema : Temporal.ProtoPayloadVisitor.Schema)
    (storage : Temporal.ExternalStorage.Config)
    (context : Temporal.ExternalStorage.StoreContext) : TrustedUnaryInvoker := {
  invoke := fun method encode decode deadline cancellation request => do
    if let some cancellation := cancellation then
      if ← cancellation.isCancelled then
        return .error .ownerCancelled
    let some (inputType, outputType) :=
        schema.methodTypes? method.service method.method
      | inner.invoke method encode decode deadline cancellation request
    let requestBytes ← match encode request with
      | .ok bytes => pure bytes
      | .error _ => return .error .requestEncoding
    let requestContext := requestStoreContext method requestBytes context
    let requestBytes ← match ← visitExternalPayloadBytes schema storage requestContext
        true inputType requestBytes with
      | .ok bytes => pure bytes
      | .error error => return .error error
    let responseBytes ← match ← inner.invoke method
        (fun bytes => (Except.ok bytes : Except Unit ByteArray))
        (fun bytes => (Except.ok bytes : Except Unit ByteArray))
        deadline cancellation requestBytes with
      | .ok bytes => pure bytes
      | .error error => return .error error
    -- Start owns any transferred task before retrieval can fail. Its typed
    -- boundary below performs that traversal with the original token in hand.
    if method == Temporal.Proto.startWorkflowExecutionMethod then
      return (decode responseBytes).mapError fun _ => .responseDecoding
    let responseBytes ← match ← visitExternalPayloadBytes schema storage context
        false outputType responseBytes with
      | .ok bytes => pure bytes
      | .error error => return .error error
    match decode responseBytes with
    | .ok response => pure (.ok response)
    | .error _ => pure (.error .responseDecoding)
}

/--
Decorate every WorkflowService unary call with schema-guided external payload
storage and retrieval, including calls issued inside retained generations.
-/
def withExternalStorage
    (client : Client) (storage : Temporal.ExternalStorage.Config)
    (context : Temporal.ExternalStorage.StoreContext) :
    Except Temporal.ProtoPayloadVisitor.Error Client :=
  match externalStorageSchema with
  | .error error => .error error
  | .ok payloadSchema =>
      let decorate : TrustedUnaryInvoker → TrustedUnaryInvoker := fun invoker =>
        externalStorageInvoker invoker payloadSchema storage context
      .ok (.mk (decorate client.invoker) (fun cancellation => {
        withGeneration := fun action =>
          (client.generationInvoker cancellation).withGeneration fun invoker =>
            action (decorate invoker)
      }) (some storage))

def ofManagedChannel
    (channel :
      Grpc.ManagedChannel
        Grpc.Client.Connection) : Client :=
  .mk
    {
      invoke := fun method encode decode deadline cancellation request =>
        match deadline, cancellation with
        | none, none =>
            Grpc.ManagedChannel.unary
              channel method encode decode request
        | some deadline, none =>
            Grpc.ManagedChannel.unaryWithDeadline
              channel deadline method encode decode request
        | none, some cancellation =>
            Grpc.ManagedChannel.unaryWithCancellation
              channel cancellation method encode decode request
        | some deadline, some cancellation =>
            Grpc.ManagedChannel.unaryWithDeadlineAndCancellation
              channel deadline cancellation method encode decode request
    }
    (fun cancellation => {
      withGeneration := fun action =>
        let run := fun (generation : Grpc.ManagedChannel.Generation Grpc.Client.Connection) => do
          let pinned : TrustedUnaryInvoker := {
            invoke := fun method encode decode deadline cancellation request =>
              Grpc.ManagedChannel.Generation.invoke
                generation method encode decode deadline cancellation request
          }
          pure (.ok (← action pinned))
        match cancellation with
        | some signal =>
            Grpc.ManagedChannel.withGenerationWithFirstPolicy channel
              channel.configuration.deadline (some signal) run
        | none => Grpc.ManagedChannel.withGeneration channel run
    })
    none

def ofTrustedInvoker (invoker : TrustedUnaryInvoker) : Client :=
  .mk invoker (fun _ => {
    -- Test invokers and already-pinned invokers never reconnect.
    withGeneration := fun action => do
      pure (.ok (← action invoker))
  }) none

private def withGenerationUsing
    (client : Client)
    (cancellation : Option Grpc.Cancellation)
    (action : Client → IO Result) :
    IO (Except Grpc.CallError Result) :=
  (client.generationInvoker cancellation).withGeneration fun invoker =>
    action { ofTrustedInvoker invoker with externalStorage := client.externalStorage }

/-- Run against one exact connection generation for the callback's lifetime. -/
def withGeneration
    (client : Client)
    (action : Client → IO Result) :
    IO (Except Grpc.CallError Result) :=
  client.withGenerationUsing none action

end Client

private def invoke
    (client : Client)
    (method : Grpc.MethodName)
    (encode : Request → Except EncodeError ByteArray)
    (decode : ByteArray → Except DecodeError Response)
    (deadline : Option Grpc.RpcDeadline)
    (cancellation : Option Grpc.Cancellation)
    (request : Request) :
    IO (Except Error Response) := do
  pure ((← client.invoker.invoke method encode decode deadline cancellation request)
    |>.mapError .transport)

private def startOutcomeOf
    (request : StartRequest) (response : StartResponse) :
    Except Error StartOutcome :=
  if request.workflow_id.isEmpty || response.run_id.isEmpty ||
      (response.started && !response.first_execution_run_id.isEmpty &&
        response.first_execution_run_id != response.run_id) ||
      (response.eager_workflow_task.isSome &&
        (!request.request_eager_execution || !response.started)) then
    .error .invalidStartResponse
  else
    .ok {
      workflowId := request.workflow_id
      runId := response.run_id
      firstExecutionRunId := response.first_execution_run_id
      disposition := if response.started then
        .freshlyStarted
      else
        .existingOrDeduplicated
      status := response.status.toInt32
      eagerWorkflowTask := response.eager_workflow_task
      link := response.link
    }

/-- Shared canonical wire representation for Start submission, persistence and replay. -/
def encodeStartRequest (request : StartRequest) :
    Except Protobuf.Encoding.ProtoError ByteArray :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encodeWithOptions
    Protobuf.Encoding.EncodeOptions.withDeterministic request

private def restoreStartResponse
    (storage : Temporal.ExternalStorage.Config) (bytes : ByteArray) :
    IO (Except Error StartResponse) := do
  let failure := Error.transport .responseDecoding
  try
    let .ok schema := Client.externalStorageSchema | return .error failure
    let .ok bytes ← Client.visitExternalPayloadBytes schema storage {} false
        "temporal.api.workflowservice.v1.StartWorkflowExecutionResponse" bytes
      | return .error failure
    pure <| (_root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.decode
      bytes).mapError fun _ => failure
  catch _ => pure (.error failure)

private def getSystemInfoUsing
    (client : Client) (cancellation : Option Grpc.Cancellation) :
    IO (Except Error GetSystemInfoResponse) :=
  invoke client Temporal.Proto.getSystemInfoMethod
    _root_.temporal.api.workflowservice.v1.GetSystemInfoRequest.encode
    _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.decode
    none cancellation {}

/-- Settle an unusable task without reusing the Start cancellation signal. -/
private def containStartTask
    (client : Client) (request : StartRequest)
    (task : _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause) :
    IO (Except Error Unit) := do
  let info ← try getSystemInfoUsing client none catch _ => pure (.error (.transport .actionFailed))
  let .ok info := info
    | return .error (.eagerTaskHandoff "Could not verify SDK metadata support for eager settlement")
  unless info.capabilities.any (·.sdk_metadata) do
    return .error (.eagerTaskHandoff "Eager settlement requires Workflow Task SDK metadata support")
  let detail := "Could not validate or restore the eager Start response"
  let contained ← try
    if task.query.isSome then
      let result ← invoke client Temporal.Proto.respondQueryTaskCompletedMethod
        _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest.encode
        _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedResponse.decode
        none none {
          task_token := task.task_token
          «namespace» := request.«namespace»
          completed_type := .QUERY_RESULT_TYPE_FAILED
          error_message := detail
          failure := some { «message» := detail }
          poller_group_id := task.poller_group_id
          cause
        }
      pure result.isOk
    else
      let workflowId := task.workflow_executionD.workflow_id
      let result ← invoke client Temporal.Proto.respondWorkflowTaskFailedMethod
        _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.encode
        _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse.decode
        none none {
          task_token := task.task_token
          «namespace» := request.«namespace»
          resource_id := if workflowId.isEmpty then request.workflow_id else workflowId
          identity := request.identity
          failure := some { «message» := detail }
          cause
        }
      pure result.isOk
  catch _ => pure false
  unless contained do
    return .error (.eagerTaskHandoff s!"{detail}. Task settlement failed")
  pure (.ok ())

private def startOnGeneration
    (client : Client)
    (cancellation : Option Grpc.Cancellation)
    (request : StartRequest) :
    IO (Except Error StartOutcome) := do
  let (response, bytes) ← match ← invoke client
      Temporal.Proto.startWorkflowExecutionMethod
      encodeStartRequest
      (fun bytes =>
        (_root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.decode bytes).map
          fun response => (response, bytes))
      none cancellation request with
    | .ok response => pure response
    | .error error => return .error error
  -- A deduplicated retry need not repeat the lease. Check its identity even
  -- when the envelope is invalid and payload retrieval will be skipped.
  let expected : Execution := { workflowId := request.workflow_id, runId := response.run_id }
  let mismatched := response.eager_workflow_task.any fun task => !expected.matchesTask task
  if response.eager_workflow_task.any (·.task_token.isEmpty) then
    return .error (.eagerTaskHandoff
      "eager Start returned a Workflow Task without a task token")
  let validated := startOutcomeOf request response
  let result ← match validated, client.externalStorage with
    | .ok outcome, some storage => do
        pure <| (← restoreStartResponse storage bytes).map fun restored =>
          { outcome with eagerWorkflowTask := restored.eager_workflow_task, link := restored.link }
    | _, _ => pure validated
  let some task := response.eager_workflow_task | return result
  if result.isOk && !mismatched then return result
  let cause := match result with
    | .error (.transport .responseDecoding) =>
        _root_.temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE
    | _ => Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
  if let .error error ← containStartTask client request task cause then return .error error
  if mismatched then
    return .error (.eagerTaskHandoff
      "eager Start returned a Workflow Task for another execution")
  -- A retry can omit both the settled lease and its backlink.
  let .ok outcome := validated
    | return .error (.eagerTaskHandoff "eager Start returned an invalid Start response")
  return .ok { outcome with eagerWorkflowTask := none, eagerTaskContained := true }

private def startUsing
    (client : Client)
    (cancellation : Option Grpc.Cancellation)
    (request : StartRequest) :
    IO (Except Error StartOutcome) := do
  -- Even an ordinary Start can receive an unexpected task. Keep its issuing
  -- generation through retrieval, capability verification and containment.
  if ← Client.cancellationRequested cancellation then
    return .error (.transport .ownerCancelled)
  -- Retirement can replace the callback result with the very transport
  -- failure that prevented settlement. That is not a retryable Start.
  let handoff ← IO.mkRef (none : Option Error)
  match ← client.withGenerationUsing cancellation fun pinned => do
    let result ← startOnGeneration pinned cancellation request
    if let .error error@(.eagerTaskHandoff _) := result then
      handoff.set (some error)
    pure result
  with
  | .ok result => pure result
  | .error error => pure (.error ((← handoff.get).getD (.transport error)))

/--
Start a workflow without installing a local cancellation capability.

This is the default Start behavior. In particular, it must not acquire or
fabricate a cancellation owner at this adapter boundary.
-/
def start
    (client : Client) (request : StartRequest) :
    IO (Except Error StartOutcome) :=
  startUsing client none request

/--
Start a workflow while the transport owns the exact caller-provided local
cancellation capability. Cancellation only settles the local RPC owner; it is
not evidence that Temporal did not commit the immutable Start request.
-/
def startWithCancellation
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : StartRequest) :
    IO (Except Error StartOutcome) :=
  startUsing client (some cancellation) request

/--
Resolve the server-generated immutable ID of one exact namespace. The request
uses the namespace name (not a previously cached ID), and strong consistency
is retained so this value can fence durable workflow ownership.
-/
def namespaceIdentity
    (client : Client) (temporalNamespace : String) :
    IO (Except Error String) := do
  if temporalNamespace.isEmpty then
    return .error .invalidNamespaceResponse
  let response ← match ← invoke client
      Temporal.Proto.describeNamespaceMethod
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.decode
      none none {
        «namespace» := temporalNamespace
        weak_consistency := false
      } with
    | .ok response => pure response
    | .error error => return .error error
  let some info := response.namespace_info
    | return .error .invalidNamespaceResponse
  if info.name != temporalNamespace ||
      info.id.isEmpty ||
      256 < info.id.toUTF8.size then
    pure (.error .invalidNamespaceResponse)
  else
    pure (.ok info.id)

def registerNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : RegisterNamespaceRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty then return .error .invalidNamespaceRequest
  match ← invoke client Temporal.Proto.registerNamespaceMethod
      _root_.temporal.api.workflowservice.v1.RegisterNamespaceRequest.encode
      _root_.temporal.api.workflowservice.v1.RegisterNamespaceResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def describeNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeNamespaceRequest) : IO (Except Error DescribeNamespaceResponse) := do
  if request.«namespace».isEmpty == request.id.isEmpty then
    return .error .invalidNamespaceRequest
  invoke client Temporal.Proto.describeNamespaceMethod
    _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.encode
    _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.decode
    none (some cancellation) request

def listNamespaces
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListNamespacesRequest) : IO (Except Error ListNamespacesResponse) := do
  if request.page_size < 0 then return .error .invalidNamespaceRequest
  invoke client Temporal.Proto.listNamespacesMethod
    _root_.temporal.api.workflowservice.v1.ListNamespacesRequest.encode
    _root_.temporal.api.workflowservice.v1.ListNamespacesResponse.decode
    none (some cancellation) request

def updateNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateNamespaceRequest) : IO (Except Error UpdateNamespaceResponse) := do
  if request.«namespace».isEmpty then return .error .invalidNamespaceRequest
  invoke client Temporal.Proto.updateNamespaceMethod
    _root_.temporal.api.workflowservice.v1.UpdateNamespaceRequest.encode
    _root_.temporal.api.workflowservice.v1.UpdateNamespaceResponse.decode
    none (some cancellation) request

def deprecateNamespace
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeprecateNamespaceRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty then return .error .invalidNamespaceRequest
  match ← invoke client Temporal.Proto.deprecateNamespaceMethod
      _root_.temporal.api.workflowservice.v1.DeprecateNamespaceRequest.encode
      _root_.temporal.api.workflowservice.v1.DeprecateNamespaceResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def getClusterInfo
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error GetClusterInfoResponse) :=
  invoke client Temporal.Proto.getClusterInfoMethod
    _root_.temporal.api.workflowservice.v1.GetClusterInfoRequest.encode
    _root_.temporal.api.workflowservice.v1.GetClusterInfoResponse.decode
    none (some cancellation) {}

def getSystemInfo
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error GetSystemInfoResponse) :=
  getSystemInfoUsing client (some cancellation)

def getSearchAttributes
    (client : Client) (cancellation : Grpc.Cancellation) :
    IO (Except Error GetSearchAttributesResponse) :=
  invoke client Temporal.Proto.getSearchAttributesMethod
    _root_.temporal.api.workflowservice.v1.GetSearchAttributesRequest.encode
    _root_.temporal.api.workflowservice.v1.GetSearchAttributesResponse.decode
    none (some cancellation) {}

def pollWorkflowExecutionTimeSkipping
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : PollWorkflowExecutionTimeSkippingRequest) :
    IO (Except Error PollWorkflowExecutionTimeSkippingResponse) := do
  let some execution := request.workflow_execution
    | return .error .invalidTimeSkippingPollRequest
  if request.«namespace».isEmpty || execution.workflow_id.isEmpty ||
      execution.run_id.isEmpty || request.fast_forward_id.isEmpty then
    return .error .invalidTimeSkippingPollRequest
  let response ← match ← invoke client Temporal.Proto.pollWorkflowExecutionTimeSkippingMethod
      _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingRequest.encode
      _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  let result := response.fast_forward_polling_result.toInt32
  if result == 0 ||
      response.fast_forward_info.any (fun info =>
        info.fast_forward_id != request.fast_forward_id) ||
      (result == 3 && response.failed_reason.isEmpty) ||
      (result != 3 && !response.failed_reason.isEmpty) then
    pure (.error .invalidTimeSkippingPollResponse)
  else pure (.ok response)

def describe
    (client : Client) (request : DescribeRequest) :
    IO (Except Error Execution) := do
  let response ← match ← invoke client
      Temporal.Proto.describeWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse.decode
      none none request with
    | .ok response => pure response
    | .error error => return .error error
  let some requested := request.execution
    | return .error .invalidDescribeResponse
  let some info := response.workflow_execution_info
    | return .error .invalidDescribeResponse
  let some execution := info.execution
    | return .error .invalidDescribeResponse
  if requested.workflow_id.isEmpty ||
      execution.workflow_id != requested.workflow_id ||
      execution.run_id.isEmpty then
    pure (.error .invalidDescribeResponse)
  else
    pure (.ok {
      workflowId := execution.workflow_id
      runId := execution.run_id
    })

/--
Describe the current execution together with its stable chain identity and
server status. Recovery uses `first_run_id`, rather than the current run ID,
as the mutation fence across Continue-As-New, retry, and reset.
-/
def describeDetailed
    (client : Client) (request : DescribeRequest) :
    IO (Except Error Description) := do
  let response ← match ← invoke client
      Temporal.Proto.describeWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse.decode
      none none request with
    | .ok response => pure response
    | .error error => return .error error
  let some requested := request.execution
    | return .error .invalidDescribeResponse
  let some info := response.workflow_execution_info
    | return .error .invalidDescribeResponse
  let some execution := info.execution
    | return .error .invalidDescribeResponse
  if requested.workflow_id.isEmpty ||
      execution.workflow_id != requested.workflow_id ||
      (!requested.run_id.isEmpty &&
        execution.run_id != requested.run_id) ||
      execution.run_id.isEmpty ||
      info.first_run_id.isEmpty then
    pure (.error .invalidDescribeResponse)
  else
    let requestIds :=
      response.workflow_extended_info
        |>.map (·.request_id_infos.toList.map fun (requestId, evidence) =>
          (requestId, {
            eventType := evidence.event_type.toInt32
            eventId := evidence.event_id
            buffered := evidence.buffered
          }))
        |>.getD []
    pure (.ok {
      execution := {
        workflowId := execution.workflow_id
        runId := execution.run_id
      }
      firstRunId := info.first_run_id
      status := info.status.toInt32
      requestIds
    })

def requestCancel
    (client : Client) (request : CancelRequest) :
    IO (Except Error Unit) := do
  match ← invoke client
      Temporal.Proto.requestCancelWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def terminate
    (client : Client) (request : TerminateRequest) :
    IO (Except Error Unit) := do
  match ← invoke client
      Temporal.Proto.terminateWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

/-- Reset one Workflow execution and return the exact new run ID. -/
def reset
    (client : Client) (request : ResetRequest) :
    IO (Except Error String) := do
  let response ← match ← invoke client
      Temporal.Proto.resetWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionResponse.decode
      none none request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty then
    pure (.error .invalidResetResponse)
  else
    pure (.ok response.run_id)

/-- Delete one exact or server-selected Workflow execution. -/
def delete
    (client : Client) (request : DeleteRequest) :
    IO (Except Error Unit) := do
  match ← invoke client
      Temporal.Proto.deleteWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def pause
    (client : Client) (request : PauseRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.pauseWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def unpause
    (client : Client) (request : UnpauseRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.unpauseWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def updateOptions
    (client : Client) (request : UpdateOptionsRequest) :
    IO (Except Error UpdateOptionsResponse) :=
  invoke client Temporal.Proto.updateWorkflowExecutionOptionsMethod
    _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsRequest.encode
    _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsResponse.decode
    none none request

def startActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : StartActivityExecutionRequest) :
    IO (Except Error StartActivityExecutionResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      request.request_id.isEmpty || request.activity_id.isEmpty ||
      !request.activity_type.any (fun value => !value.name.isEmpty) ||
      !request.task_queue.any (fun value => !value.name.isEmpty) then
    return .error .invalidActivityRequest
  let response ← match ← invoke client Temporal.Proto.startActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.StartActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.StartActivityExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty then
    pure (.error .invalidActivityResponse)
  else
    pure (.ok response)

def describeActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeActivityExecutionRequest) :
    IO (Except Error DescribeActivityExecutionResponse) := do
  if request.«namespace».isEmpty || request.activity_id.isEmpty ||
      (!request.long_poll_token.isEmpty && request.run_id.isEmpty) then
    return .error .invalidActivityRequest
  let response ← match ← invoke client Temporal.Proto.describeActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.DescribeActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeActivityExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty || response.info.isNone then
    pure (.error .invalidActivityResponse)
  else
    pure (.ok response)

def pollActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : PollActivityExecutionRequest) :
    IO (Except Error PollActivityExecutionResponse) := do
  if request.«namespace».isEmpty || request.activity_id.isEmpty then
    return .error .invalidActivityRequest
  let response ← match ← invoke client Temporal.Proto.pollActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.PollActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.PollActivityExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty || response.outcome.isNone then
    pure (.error .invalidActivityResponse)
  else
    pure (.ok response)

def listActivityExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListActivityExecutionsRequest) :
    IO (Except Error ListActivityExecutionsResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidActivityRequest
  invoke client Temporal.Proto.listActivityExecutionsMethod
    _root_.temporal.api.workflowservice.v1.ListActivityExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListActivityExecutionsResponse.decode
    none (some cancellation) request

def countActivityExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CountActivityExecutionsRequest) :
    IO (Except Error CountActivityExecutionsResponse) := do
  if request.«namespace».isEmpty then return .error .invalidActivityRequest
  invoke client Temporal.Proto.countActivityExecutionsMethod
    _root_.temporal.api.workflowservice.v1.CountActivityExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.CountActivityExecutionsResponse.decode
    none (some cancellation) request

def requestCancelActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : RequestCancelActivityExecutionRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.activity_id.isEmpty ||
      request.identity.isEmpty || request.request_id.isEmpty then
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.requestCancelActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.RequestCancelActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.RequestCancelActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def terminateActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : TerminateActivityExecutionRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.activity_id.isEmpty ||
      request.identity.isEmpty || request.request_id.isEmpty then
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.terminateActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.TerminateActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.TerminateActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def deleteActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteActivityExecutionRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.activity_id.isEmpty then
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.deleteActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.DeleteActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

private def validActivityMutationIdentity
    (temporalNamespace activityId runId identity requestId : String) : Bool :=
  !temporalNamespace.isEmpty && !activityId.isEmpty && !runId.isEmpty &&
    !identity.isEmpty && !requestId.isEmpty

def pauseActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : PauseActivityExecutionRequest) : IO (Except Error Unit) := do
  unless validActivityMutationIdentity request.«namespace» request.activity_id
      request.run_id request.identity request.request_id &&
      request.workflow_id.isEmpty && !request.resource_id.isEmpty do
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.pauseActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.PauseActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.PauseActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def unpauseActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UnpauseActivityExecutionRequest) : IO (Except Error Unit) := do
  unless validActivityMutationIdentity request.«namespace» request.activity_id
      request.run_id request.identity request.request_id &&
      request.workflow_id.isEmpty && !request.resource_id.isEmpty do
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.unpauseActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def resetActivityExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ResetActivityExecutionRequest) : IO (Except Error Unit) := do
  unless validActivityMutationIdentity request.«namespace» request.activity_id
      request.run_id request.identity request.request_id &&
      request.workflow_id.isEmpty && !request.resource_id.isEmpty do
    return .error .invalidActivityRequest
  match ← invoke client Temporal.Proto.resetActivityExecutionMethod
      _root_.temporal.api.workflowservice.v1.ResetActivityExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.ResetActivityExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def updateActivityExecutionOptions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateActivityExecutionOptionsRequest) :
    IO (Except Error UpdateActivityExecutionOptionsResponse) := do
  unless validActivityMutationIdentity request.«namespace» request.activity_id
      request.run_id request.identity request.request_id &&
      request.workflow_id.isEmpty && !request.resource_id.isEmpty do
    return .error .invalidActivityRequest
  if request.restore_original then
    if request.activity_options.isSome || request.update_mask.isSome then
      return .error .invalidActivityRequest
  else if request.activity_options.isNone ||
      !request.update_mask.any (fun mask => !mask.paths.isEmpty) then
    return .error .invalidActivityRequest
  let response ← match ← invoke client
      Temporal.Proto.updateActivityExecutionOptionsMethod
      _root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsRequest.encode
      _root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.activity_options.isNone then
    pure (.error .invalidActivityResponse)
  else
    pure (.ok response)

def startNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : StartNexusOperationExecutionRequest) :
    IO (Except Error StartNexusOperationExecutionResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      request.request_id.isEmpty || request.operation_id.isEmpty ||
      request.endpoint.isEmpty || request.service.isEmpty || request.operation.isEmpty ||
      request.input.isNone then
    return .error .invalidNexusOperationRequest
  let response ← match ← invoke client Temporal.Proto.startNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty then pure (.error .invalidNexusOperationResponse)
  else pure (.ok response)

def describeNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeNexusOperationExecutionRequest) :
    IO (Except Error DescribeNexusOperationExecutionResponse) := do
  if request.«namespace».isEmpty || request.operation_id.isEmpty ||
      (!request.long_poll_token.isEmpty && request.run_id.isEmpty) then
    return .error .invalidNexusOperationRequest
  let response ← match ← invoke client Temporal.Proto.describeNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty || response.info.isNone then
    pure (.error .invalidNexusOperationResponse)
  else pure (.ok response)

def pollNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : PollNexusOperationExecutionRequest) :
    IO (Except Error PollNexusOperationExecutionResponse) := do
  if request.«namespace».isEmpty || request.operation_id.isEmpty then
    return .error .invalidNexusOperationRequest
  let response ← match ← invoke client Temporal.Proto.pollNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.run_id.isEmpty then pure (.error .invalidNexusOperationResponse)
  else pure (.ok response)

def listNexusOperationExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListNexusOperationExecutionsRequest) :
    IO (Except Error ListNexusOperationExecutionsResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidNexusOperationRequest
  invoke client Temporal.Proto.listNexusOperationExecutionsMethod
    _root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsResponse.decode
    none (some cancellation) request

def countNexusOperationExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CountNexusOperationExecutionsRequest) :
    IO (Except Error CountNexusOperationExecutionsResponse) := do
  if request.«namespace».isEmpty then return .error .invalidNexusOperationRequest
  invoke client Temporal.Proto.countNexusOperationExecutionsMethod
    _root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsResponse.decode
    none (some cancellation) request

private def validNexusOperationMutation
    (temporalNamespace operationId identity requestId : String) : Bool :=
  !temporalNamespace.isEmpty && !operationId.isEmpty &&
    !identity.isEmpty && !requestId.isEmpty

def requestCancelNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : RequestCancelNexusOperationExecutionRequest) : IO (Except Error Unit) := do
  unless validNexusOperationMutation request.«namespace» request.operation_id
      request.identity request.request_id do
    return .error .invalidNexusOperationRequest
  match ← invoke client Temporal.Proto.requestCancelNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.RequestCancelNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.RequestCancelNexusOperationExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def terminateNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : TerminateNexusOperationExecutionRequest) : IO (Except Error Unit) := do
  unless validNexusOperationMutation request.«namespace» request.operation_id
      request.identity request.request_id do
    return .error .invalidNexusOperationRequest
  match ← invoke client Temporal.Proto.terminateNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.TerminateNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.TerminateNexusOperationExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def deleteNexusOperationExecution
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteNexusOperationExecutionRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.operation_id.isEmpty then
    return .error .invalidNexusOperationRequest
  match ← invoke client Temporal.Proto.deleteNexusOperationExecutionMethod
      _root_.temporal.api.workflowservice.v1.DeleteNexusOperationExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteNexusOperationExecutionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def startBatchOperation
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : StartBatchOperationRequest) : IO (Except Error Unit) := do
  let hasQuery := !request.visibility_query.isEmpty
  let hasExecutions := !request.target_executions.isEmpty
  if request.«namespace».isEmpty || request.job_id.isEmpty || request.reason.isEmpty ||
      hasQuery == hasExecutions || request.operation.isNone ||
      !request.max_operations_per_second.isFinite ||
      request.max_operations_per_second < 0.0 then
    return .error .invalidBatchOperationRequest
  match ← invoke client Temporal.Proto.startBatchOperationMethod
      _root_.temporal.api.workflowservice.v1.StartBatchOperationRequest.encode
      _root_.temporal.api.workflowservice.v1.StartBatchOperationResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def stopBatchOperation
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : StopBatchOperationRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.job_id.isEmpty ||
      request.reason.isEmpty || request.identity.isEmpty then
    return .error .invalidBatchOperationRequest
  match ← invoke client Temporal.Proto.stopBatchOperationMethod
      _root_.temporal.api.workflowservice.v1.StopBatchOperationRequest.encode
      _root_.temporal.api.workflowservice.v1.StopBatchOperationResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def describeBatchOperation
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeBatchOperationRequest) :
    IO (Except Error DescribeBatchOperationResponse) := do
  if request.«namespace».isEmpty || request.job_id.isEmpty then
    return .error .invalidBatchOperationRequest
  let response ← match ← invoke client Temporal.Proto.describeBatchOperationMethod
      _root_.temporal.api.workflowservice.v1.DescribeBatchOperationRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeBatchOperationResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.job_id != request.job_id then
    pure (.error .invalidBatchOperationResponse)
  else pure (.ok response)

def listBatchOperations
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListBatchOperationsRequest) :
    IO (Except Error ListBatchOperationsResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidBatchOperationRequest
  invoke client Temporal.Proto.listBatchOperationsMethod
    _root_.temporal.api.workflowservice.v1.ListBatchOperationsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListBatchOperationsResponse.decode
    none (some cancellation) request

def createWorkflowRule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CreateWorkflowRuleRequest) :
    IO (Except Error CreateWorkflowRuleResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      request.request_id.isEmpty || !request.spec.any (fun spec =>
        !spec.id.isEmpty && spec.trigger.isSome && !spec.actions.isEmpty) then
    return .error .invalidWorkflowRuleRequest
  let response ← match ← invoke client Temporal.Proto.createWorkflowRuleMethod
      _root_.temporal.api.workflowservice.v1.CreateWorkflowRuleRequest.encode
      _root_.temporal.api.workflowservice.v1.CreateWorkflowRuleResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  let expectedId := request.spec.map (·.id) |>.getD ""
  if !response.rule.any (fun rule => rule.spec.any (·.id == expectedId)) then
    pure (.error .invalidWorkflowRuleResponse)
  else pure (.ok response)

def describeWorkflowRule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeWorkflowRuleRequest) :
    IO (Except Error DescribeWorkflowRuleResponse) := do
  if request.«namespace».isEmpty || request.rule_id.isEmpty then
    return .error .invalidWorkflowRuleRequest
  let response ← match ← invoke client Temporal.Proto.describeWorkflowRuleMethod
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if !response.rule.any (fun rule => rule.spec.any (·.id == request.rule_id)) then
    pure (.error .invalidWorkflowRuleResponse)
  else pure (.ok response)

def deleteWorkflowRule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteWorkflowRuleRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.rule_id.isEmpty then
    return .error .invalidWorkflowRuleRequest
  match ← invoke client Temporal.Proto.deleteWorkflowRuleMethod
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowRuleRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowRuleResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def listWorkflowRules
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListWorkflowRulesRequest) :
    IO (Except Error ListWorkflowRulesResponse) := do
  if request.«namespace».isEmpty then return .error .invalidWorkflowRuleRequest
  invoke client Temporal.Proto.listWorkflowRulesMethod
    _root_.temporal.api.workflowservice.v1.ListWorkflowRulesRequest.encode
    _root_.temporal.api.workflowservice.v1.ListWorkflowRulesResponse.decode
    none (some cancellation) request

def triggerWorkflowRule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : TriggerWorkflowRuleRequest) :
    IO (Except Error TriggerWorkflowRuleResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      !request.execution.any (fun execution => !execution.workflow_id.isEmpty) ||
      request.rule.isNone then
    return .error .invalidWorkflowRuleRequest
  invoke client Temporal.Proto.triggerWorkflowRuleMethod
    _root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleRequest.encode
    _root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleResponse.decode
    none (some cancellation) request

def recordWorkerHeartbeat
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : RecordWorkerHeartbeatRequest) : IO (Except Error Unit) := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      request.resource_id.isEmpty || request.worker_heartbeat.isEmpty ||
      request.worker_heartbeat.any (fun heartbeat =>
        heartbeat.worker_instance_key.isEmpty || heartbeat.worker_identity.isEmpty) then
    return .error .invalidWorkerVisibilityRequest
  match ← invoke client Temporal.Proto.recordWorkerHeartbeatMethod
      _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest.encode
      _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def listWorkers
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListWorkersRequest) : IO (Except Error ListWorkersResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidWorkerVisibilityRequest
  invoke client Temporal.Proto.listWorkersMethod
    _root_.temporal.api.workflowservice.v1.ListWorkersRequest.encode
    _root_.temporal.api.workflowservice.v1.ListWorkersResponse.decode
    none (some cancellation) request

def describeWorker
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeWorkerRequest) : IO (Except Error DescribeWorkerResponse) := do
  if request.«namespace».isEmpty || request.worker_instance_key.isEmpty then
    return .error .invalidWorkerVisibilityRequest
  let response ← match ← invoke client Temporal.Proto.describeWorkerMethod
      _root_.temporal.api.workflowservice.v1.DescribeWorkerRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeWorkerResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if !response.worker_info.any (fun info => info.worker_heartbeat.any
      (·.worker_instance_key == request.worker_instance_key)) then
    pure (.error .invalidWorkerVisibilityResponse)
  else pure (.ok response)

def countWorkers
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CountWorkersRequest) : IO (Except Error CountWorkersResponse) := do
  if request.«namespace».isEmpty then return .error .invalidWorkerVisibilityRequest
  invoke client Temporal.Proto.countWorkersMethod
    _root_.temporal.api.workflowservice.v1.CountWorkersRequest.encode
    _root_.temporal.api.workflowservice.v1.CountWorkersResponse.decode
    none (some cancellation) request

def describeTaskQueue
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeTaskQueueRequest) :
    IO (Except Error DescribeTaskQueueResponse) := do
  if request.«namespace».isEmpty || !request.task_queue.any (fun queue => !queue.name.isEmpty) then
    return .error .invalidTaskQueueRequest
  invoke client Temporal.Proto.describeTaskQueueMethod
    _root_.temporal.api.workflowservice.v1.DescribeTaskQueueRequest.encode
    _root_.temporal.api.workflowservice.v1.DescribeTaskQueueResponse.decode
    none (some cancellation) request

def listTaskQueuePartitions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListTaskQueuePartitionsRequest) :
    IO (Except Error ListTaskQueuePartitionsResponse) := do
  if request.«namespace».isEmpty || !request.task_queue.any (fun queue => !queue.name.isEmpty) then
    return .error .invalidTaskQueueRequest
  invoke client Temporal.Proto.listTaskQueuePartitionsMethod
    _root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsResponse.decode
    none (some cancellation) request

def updateTaskQueueConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateTaskQueueConfigRequest) :
    IO (Except Error UpdateTaskQueueConfigResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty || request.task_queue.isEmpty then
    return .error .invalidTaskQueueRequest
  invoke client Temporal.Proto.updateTaskQueueConfigMethod
    _root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigRequest.encode
    _root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigResponse.decode
    none (some cancellation) request

def fetchWorkerConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : FetchWorkerConfigRequest) : IO (Except Error FetchWorkerConfigResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty || request.reason.isEmpty ||
      request.resource_id.isEmpty || request.selector.isNone then
    return .error .invalidWorkerConfigRequest
  let response ← match ← invoke client Temporal.Proto.fetchWorkerConfigMethod
      _root_.temporal.api.workflowservice.v1.FetchWorkerConfigRequest.encode
      _root_.temporal.api.workflowservice.v1.FetchWorkerConfigResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.worker_config.isNone then pure (.error .invalidWorkerConfigResponse)
  else pure (.ok response)

def updateWorkerConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateWorkerConfigRequest) : IO (Except Error UpdateWorkerConfigResponse) := do
  if request.«namespace».isEmpty || request.identity.isEmpty || request.reason.isEmpty ||
      request.resource_id.isEmpty || request.selector.isNone ||
      request.worker_config.isNone || request.update_mask.isNone then
    return .error .invalidWorkerConfigRequest
  let response ← match ← invoke client Temporal.Proto.updateWorkerConfigMethod
      _root_.temporal.api.workflowservice.v1.UpdateWorkerConfigRequest.encode
      _root_.temporal.api.workflowservice.v1.UpdateWorkerConfigResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.response.isNone then pure (.error .invalidWorkerConfigResponse)
  else pure (.ok response)

def heartbeatActivityById
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : HeartbeatActivityByIdRequest) :
    IO (Except Error HeartbeatActivityByIdResponse) :=
  invoke client Temporal.Proto.recordActivityTaskHeartbeatByIdMethod
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdRequest.encode
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdResponse.decode
    none (some cancellation) request

def completeActivityById
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CompleteActivityByIdRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCompletedByIdMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def failActivityById
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : FailActivityByIdRequest) :
    IO (Except Error FailActivityByIdResponse) :=
  invoke client Temporal.Proto.respondActivityTaskFailedByIdMethod
    _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdRequest.encode
    _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdResponse.decode
    none (some cancellation) request

def cancelActivityById
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CancelActivityByIdRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCanceledByIdMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def heartbeatActivity
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : HeartbeatActivityRequest) :
    IO (Except Error HeartbeatActivityResponse) :=
  invoke client Temporal.Proto.recordActivityTaskHeartbeatMethod
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.encode
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse.decode
    none (some cancellation) request

def completeActivity
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CompleteActivityRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCompletedMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def failActivity
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : FailActivityRequest) : IO (Except Error FailActivityResponse) :=
  invoke client Temporal.Proto.respondActivityTaskFailedMethod
    _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.encode
    _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse.decode
    none (some cancellation) request

def cancelActivity
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CancelActivityRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCanceledMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def signal
    (client : Client) (request : SignalRequest) :
    IO (Except Error Unit) := do
  match ← invoke client
      Temporal.Proto.signalWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

/--
Atomically signal the existing Workflow execution or start and signal a new
one. The request ID belongs to the complete operation and is preserved by the
canonical request type as reconciliation evidence after an ambiguous transport
result. Server de-duplication is scoped to the current execution; the request
is not a lifecycle-wide replay fence after closure or Workflow-ID reuse.
-/
def signalWithStart
    (client : Client) (request : SignalWithStartRequest) :
    IO (Except Error SignalWithStartOutcome) := do
  let response ← match ← invoke client
      Temporal.Proto.signalWithStartWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse.decode
      none none request with
    | .ok response => pure response
    | .error error => return .error error
  if request.workflow_id.isEmpty || response.run_id.isEmpty ||
      (response.started && !response.first_execution_run_id.isEmpty &&
        response.first_execution_run_id != response.run_id) then
    pure (.error .invalidSignalWithStartResponse)
  else
    pure (.ok {
      workflowId := request.workflow_id
      runId := response.run_id
      firstExecutionRunId := response.first_execution_run_id
      disposition := if response.started then
        .freshlyStarted
      else
        .existingOrDeduplicated
      signalLink := response.signal_link
    })

/--
Fetch one visibility page. The query and continuation token are opaque server
values. A page size of zero is forwarded as Temporal's server-selected
default; negative sizes are rejected locally. The caller's exact cancellation
capability owns the unary RPC.
-/
def listWorkflowExecutions
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : ListRequest) :
    IO (Except Error ListResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidListRequest
  invoke client
    Temporal.Proto.listWorkflowExecutionsMethod
    _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse.decode
    none (some cancellation) request

def listArchivedWorkflowExecutions
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListArchivedRequest) : IO (Except Error ListArchivedResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidListRequest
  invoke client Temporal.Proto.listArchivedWorkflowExecutionsMethod
    _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsResponse.decode
    none (some cancellation) request

/--
Count executions matching one opaque visibility query. The generated canonical
response, including aggregation Payloads, is preserved without imposing a
second schema at the SDK boundary.
-/
def countWorkflowExecutions
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : CountRequest) :
    IO (Except Error CountResponse) := do
  if request.«namespace».isEmpty then
    return .error .invalidCountRequest
  invoke client
    Temporal.Proto.countWorkflowExecutionsMethod
    _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest.encode
    _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsResponse.decode
    none (some cancellation) request

private def validScheduleIdentity
    (temporalNamespace scheduleId : String) : Bool :=
  !temporalNamespace.isEmpty && !scheduleId.isEmpty

def createSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CreateScheduleRequest) :
    IO (Except Error CreateScheduleResponse) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id &&
      !request.identity.isEmpty && !request.request_id.isEmpty &&
      request.schedule.isSome do
    return .error .invalidScheduleRequest
  invoke client Temporal.Proto.createScheduleMethod
    _root_.temporal.api.workflowservice.v1.CreateScheduleRequest.encode
    _root_.temporal.api.workflowservice.v1.CreateScheduleResponse.decode
    none (some cancellation) request

def describeSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeScheduleRequest) :
    IO (Except Error DescribeScheduleResponse) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id do
    return .error .invalidScheduleRequest
  invoke client Temporal.Proto.describeScheduleMethod
    _root_.temporal.api.workflowservice.v1.DescribeScheduleRequest.encode
    _root_.temporal.api.workflowservice.v1.DescribeScheduleResponse.decode
    none (some cancellation) request

def updateSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateScheduleRequest) : IO (Except Error Unit) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id &&
      !request.identity.isEmpty && !request.request_id.isEmpty &&
      request.schedule.isSome do
    return .error .invalidScheduleRequest
  match ← invoke client Temporal.Proto.updateScheduleMethod
      _root_.temporal.api.workflowservice.v1.UpdateScheduleRequest.encode
      _root_.temporal.api.workflowservice.v1.UpdateScheduleResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def patchSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : PatchScheduleRequest) : IO (Except Error Unit) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id &&
      !request.identity.isEmpty && !request.request_id.isEmpty &&
      request.patch.isSome do
    return .error .invalidScheduleRequest
  match ← invoke client Temporal.Proto.patchScheduleMethod
      _root_.temporal.api.workflowservice.v1.PatchScheduleRequest.encode
      _root_.temporal.api.workflowservice.v1.PatchScheduleResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def deleteSchedule
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteScheduleRequest) : IO (Except Error Unit) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id &&
      !request.identity.isEmpty do
    return .error .invalidScheduleRequest
  match ← invoke client Temporal.Proto.deleteScheduleMethod
      _root_.temporal.api.workflowservice.v1.DeleteScheduleRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteScheduleResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def listSchedules
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListSchedulesRequest) :
    IO (Except Error ListSchedulesResponse) := do
  if request.«namespace».isEmpty || request.maximum_page_size < 0 then
    return .error .invalidScheduleRequest
  invoke client Temporal.Proto.listSchedulesMethod
    _root_.temporal.api.workflowservice.v1.ListSchedulesRequest.encode
    _root_.temporal.api.workflowservice.v1.ListSchedulesResponse.decode
    none (some cancellation) request

def listScheduleMatchingTimes
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListScheduleMatchingTimesRequest) :
    IO (Except Error ListScheduleMatchingTimesResponse) := do
  unless validScheduleIdentity request.«namespace» request.schedule_id &&
      request.start_time.isSome && request.end_time.isSome do
    return .error .invalidScheduleRequest
  invoke client Temporal.Proto.listScheduleMatchingTimesMethod
    _root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesRequest.encode
    _root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesResponse.decode
    none (some cancellation) request

def countSchedules
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CountSchedulesRequest) : IO (Except Error CountSchedulesResponse) := do
  if request.«namespace».isEmpty then return .error .invalidScheduleRequest
  invoke client Temporal.Proto.countSchedulesMethod
    _root_.temporal.api.workflowservice.v1.CountSchedulesRequest.encode
    _root_.temporal.api.workflowservice.v1.CountSchedulesResponse.decode
    none (some cancellation) request

private def validWorkerDeploymentIdentity
    (temporalNamespace deploymentName identity : String) : Bool :=
  !temporalNamespace.isEmpty && !deploymentName.isEmpty && !identity.isEmpty

/-- Create a named Worker Deployment with caller-owned request idempotency. -/
def createWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CreateWorkerDeploymentRequest) :
    IO (Except Error CreateWorkerDeploymentResponse) := do
  unless validWorkerDeploymentIdentity request.«namespace»
      request.deployment_name request.identity && !request.request_id.isEmpty do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.createWorkerDeploymentMethod
    _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentRequest.encode
    _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentResponse.decode
    none (some cancellation) request

def describeWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeWorkerDeploymentRequest) :
    IO (Except Error DescribeWorkerDeploymentResponse) := do
  if request.«namespace».isEmpty || request.deployment_name.isEmpty then
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.describeWorkerDeploymentMethod
    _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentRequest.encode
    _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentResponse.decode
    none (some cancellation) request

def listWorkerDeployments
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ListWorkerDeploymentsRequest) :
    IO (Except Error ListWorkerDeploymentsResponse) := do
  if request.«namespace».isEmpty || request.page_size < 0 then
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.listWorkerDeploymentsMethod
    _root_.temporal.api.workflowservice.v1.ListWorkerDeploymentsRequest.encode
    _root_.temporal.api.workflowservice.v1.ListWorkerDeploymentsResponse.decode
    none (some cancellation) request

def setWorkerDeploymentCurrentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : SetWorkerDeploymentCurrentVersionRequest) :
    IO (Except Error SetWorkerDeploymentCurrentVersionResponse) := do
  unless validWorkerDeploymentIdentity request.«namespace»
      request.deployment_name request.identity && !request.build_id.isEmpty do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.setWorkerDeploymentCurrentVersionMethod
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest.encode
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionResponse.decode
    none (some cancellation) request

def setWorkerDeploymentRampingVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : SetWorkerDeploymentRampingVersionRequest) :
    IO (Except Error SetWorkerDeploymentRampingVersionResponse) := do
  unless validWorkerDeploymentIdentity request.«namespace»
      request.deployment_name request.identity && !request.build_id.isEmpty &&
      request.percentage.isFinite && request.percentage >= 0.0 &&
      request.percentage <= 100.0 do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.setWorkerDeploymentRampingVersionMethod
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentRampingVersionRequest.encode
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentRampingVersionResponse.decode
    none (some cancellation) request

private def validWorkerDeploymentVersion
    (version : Option _root_.temporal.api.deployment.v1.WorkerDeploymentVersion) : Bool :=
  match version with
  | some version => !version.deployment_name.isEmpty && !version.build_id.isEmpty
  | none => false

def describeWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DescribeWorkerDeploymentVersionRequest) :
    IO (Except Error DescribeWorkerDeploymentVersionResponse) := do
  unless !request.«namespace».isEmpty &&
      validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.describeWorkerDeploymentVersionMethod
    _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentVersionRequest.encode
    _root_.temporal.api.workflowservice.v1.DescribeWorkerDeploymentVersionResponse.decode
    none (some cancellation) request

def createWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : CreateWorkerDeploymentVersionRequest) : IO (Except Error Unit) := do
  unless !request.«namespace».isEmpty && !request.identity.isEmpty &&
      !request.request_id.isEmpty &&
      validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  match ← invoke client Temporal.Proto.createWorkerDeploymentVersionMethod
      _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentVersionRequest.encode
      _root_.temporal.api.workflowservice.v1.CreateWorkerDeploymentVersionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def deleteWorkerDeploymentVersion
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteWorkerDeploymentVersionRequest) : IO (Except Error Unit) := do
  unless !request.«namespace».isEmpty && !request.identity.isEmpty &&
      validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  match ← invoke client Temporal.Proto.deleteWorkerDeploymentVersionMethod
      _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentVersionRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentVersionResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def deleteWorkerDeployment
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : DeleteWorkerDeploymentRequest) : IO (Except Error Unit) := do
  unless validWorkerDeploymentIdentity request.«namespace»
      request.deployment_name request.identity do
    return .error .invalidWorkerDeploymentRequest
  match ← invoke client Temporal.Proto.deleteWorkerDeploymentMethod
      _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentRequest.encode
      _root_.temporal.api.workflowservice.v1.DeleteWorkerDeploymentResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def setWorkerDeploymentManager
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : SetWorkerDeploymentManagerRequest) :
    IO (Except Error SetWorkerDeploymentManagerResponse) := do
  unless validWorkerDeploymentIdentity request.«namespace»
      request.deployment_name request.identity && request.new_manager_identity.isSome do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.setWorkerDeploymentManagerMethod
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerRequest.encode
    _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerResponse.decode
    none (some cancellation) request

def updateWorkerDeploymentVersionMetadata
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateWorkerDeploymentVersionMetadataRequest) :
    IO (Except Error UpdateWorkerDeploymentVersionMetadataResponse) := do
  unless !request.«namespace».isEmpty && !request.identity.isEmpty &&
      validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  invoke client Temporal.Proto.updateWorkerDeploymentVersionMetadataMethod
    _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataRequest.encode
    _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataResponse.decode
    none (some cancellation) request

def updateWorkerDeploymentVersionComputeConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : UpdateWorkerDeploymentVersionComputeConfigRequest) : IO (Except Error Unit) := do
  unless !request.«namespace».isEmpty && !request.identity.isEmpty &&
      !request.request_id.isEmpty && validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  match ← invoke client Temporal.Proto.updateWorkerDeploymentVersionComputeConfigMethod
      _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionComputeConfigRequest.encode
      _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionComputeConfigResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def validateWorkerDeploymentVersionComputeConfig
    (client : Client) (cancellation : Grpc.Cancellation)
    (request : ValidateWorkerDeploymentVersionComputeConfigRequest) : IO (Except Error Unit) := do
  unless !request.«namespace».isEmpty && !request.identity.isEmpty &&
      validWorkerDeploymentVersion request.deployment_version do
    return .error .invalidWorkerDeploymentRequest
  match ← invoke client Temporal.Proto.validateWorkerDeploymentVersionComputeConfigMethod
      _root_.temporal.api.workflowservice.v1.ValidateWorkerDeploymentVersionComputeConfigRequest.encode
      _root_.temporal.api.workflowservice.v1.ValidateWorkerDeploymentVersionComputeConfigResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

/--
Query one exact Workflow run, or the current run when the canonical execution
contains an empty run ID. The caller's cancellation capability owns the unary
RPC for its complete lifetime.
-/
def query
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : QueryRequest) :
    IO (Except Error QueryOutcome) := do
  let some execution := request.execution
    | return .error .invalidQueryRequest
  let some workflowQuery := request.query
    | return .error .invalidQueryRequest
  if request.«namespace».isEmpty ||
      execution.workflow_id.isEmpty || workflowQuery.query_type.isEmpty then
    return .error .invalidQueryRequest
  let response ← match ← invoke client
      Temporal.Proto.queryWorkflowMethod
      _root_.temporal.api.workflowservice.v1.QueryWorkflowRequest.encode
      _root_.temporal.api.workflowservice.v1.QueryWorkflowResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  match response.query_result, response.query_rejected with
  | some result, none => pure (.ok (.answered result))
  | none, some rejection => pure (.ok (.rejected rejection.status.toInt32))
  | _, _ => pure (.error .invalidQueryResponse)

/-- Relative bound for one server-side Workflow Update wait. -/
def updateDeadline : Grpc.RpcDeadline :=
  (Grpc.RpcDeadline.ofSeconds? 70).getD
    Grpc.RpcDeadline.default

private def updateReferenceOf?
    (reference : Option _root_.temporal.api.update.v1.UpdateRef) :
    Option UpdateReference := do
  let reference ← reference
  let execution ← reference.workflow_execution
  if execution.workflow_id.isEmpty || execution.run_id.isEmpty ||
      reference.update_id.isEmpty then
    none
  else
    some {
      execution := {
        workflowId := execution.workflow_id
        runId := execution.run_id
      }
      updateId := reference.update_id
    }

private def validUpdateWaitPolicy
    (policy : Option _root_.temporal.api.update.v1.WaitPolicy) : Bool :=
  match policy with
  | none => true
  | some policy =>
      policy.lifecycle_stage == Temporal.Proto.updateLifecycleStageAdmitted ||
        policy.lifecycle_stage == Temporal.Proto.updateLifecycleStageAccepted ||
        policy.lifecycle_stage == Temporal.Proto.updateLifecycleStageCompleted

/--
Correlation retained before an Update response resolves an optional current-run
target to one exact run. A present run remains an exact response constraint.
-/
private structure UpdateReferenceExpectation where
  workflowId : String
  runId : Option String
  updateId : String

private def UpdateReferenceExpectation.ofExact
    (reference : UpdateReference) : UpdateReferenceExpectation := {
  workflowId := reference.execution.workflowId
  runId := some reference.execution.runId
  updateId := reference.updateId
}

private def UpdateReferenceExpectation.matches
    (expected : UpdateReferenceExpectation)
    (reference : UpdateReference) : Bool :=
  expected.workflowId == reference.execution.workflowId &&
    expected.updateId == reference.updateId &&
    match expected.runId with
    | none => true
    | some runId => runId == reference.execution.runId

private def updateRequestReferenceExpectation
    (request : UpdateRequest) : Except UpdateError UpdateReferenceExpectation := do
  let some execution := request.workflow_execution
    | throw .invalidRequest
  let some update := request.request
    | throw .invalidRequest
  let some metadata := update.meta
    | throw .invalidRequest
  let some input := update.input
    | throw .invalidRequest
  if request.«namespace».isEmpty || !validUpdateWaitPolicy request.wait_policy ||
      execution.workflow_id.isEmpty || metadata.update_id.isEmpty ||
      metadata.identity.isEmpty || input.name.isEmpty then
    throw .invalidRequest
  pure {
    workflowId := execution.workflow_id
    runId := if execution.run_id.isEmpty then none else some execution.run_id
    updateId := metadata.update_id
  }

private def pollUpdateRequestReference
    (request : PollUpdateRequest) : Except UpdateError UpdateReference := do
  if request.«namespace».isEmpty || request.identity.isEmpty ||
      !validUpdateWaitPolicy request.wait_policy then
    throw .invalidRequest
  let some reference := updateReferenceOf? request.update_ref
    | throw .invalidRequest
  pure reference

private def updateOutcomeOf
    (outcome : _root_.temporal.api.update.v1.Outcome) :
    Except UpdateError UpdateOutcome :=
  match outcome.value with
  | some (.success result) => .ok (.succeeded result)
  | some (.failure failure) => .ok (.failed failure)
  | none => .error .invalidResponse

private def validateUpdateObservation
    (expected : UpdateReferenceExpectation)
    (reference : Option _root_.temporal.api.update.v1.UpdateRef)
    (wireStage :
      _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage)
    (wireOutcome : Option _root_.temporal.api.update.v1.Outcome) :
    Except UpdateError UpdateObservation := do
  let some reference := updateReferenceOf? reference
    | throw .invalidResponse
  unless expected.matches reference do
    throw .referenceMismatch
  let stage ← UpdateStage.ofWire wireStage
  let outcome ← wireOutcome.mapM updateOutcomeOf
  if (stage == .completed) != outcome.isSome then
    throw .invalidResponse
  pure { reference, stage, outcome }

/-- Correlated result of the canonical atomic Start-plus-Update operation. -/
structure UpdateWithStartOutcome where
  start : StartOutcome
  update : UpdateObservation
  startLink : Option _root_.temporal.api.common.v1.Link := none
  updateLink : Option _root_.temporal.api.common.v1.Link := none

private structure UpdateWithStartExpectation where
  startRequest : StartRequest
  updateReference : UpdateReferenceExpectation

private def validUpdateWithStartWaitPolicy
    (policy : Option _root_.temporal.api.update.v1.WaitPolicy) : Bool :=
  match policy with
  | some policy =>
      policy.lifecycle_stage == Temporal.Proto.updateLifecycleStageAccepted ||
        policy.lifecycle_stage == Temporal.Proto.updateLifecycleStageCompleted
  | none => false

private def validUpdateWithStartReusePolicy
    (policy : _root_.temporal.api.enums.v1.WorkflowIdReusePolicy) : Bool :=
  policy == Temporal.Proto.workflowIdReuseAllowDuplicate ||
    policy == Temporal.Proto.workflowIdReuseAllowDuplicateFailedOnly ||
    policy == Temporal.Proto.workflowIdReuseRejectDuplicate

private def validUpdateWithStartConflictPolicy
    (policy : _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy) : Bool :=
  policy == Temporal.Proto.workflowIdConflictFail ||
    policy == Temporal.Proto.workflowIdConflictUseExisting ||
    policy == Temporal.Proto.workflowIdConflictTerminateExisting

private def updateWithStartExpectation
    (request : UpdateWithStartRequest) :
    Except UpdateError UpdateWithStartExpectation := do
  if request.operations.size != 2 || request.«namespace».isEmpty then
    throw .invalidRequest
  let some startOperation := request.operations[0]?
    | throw .invalidRequest
  let some updateOperation := request.operations[1]?
    | throw .invalidRequest
  let some (.start_workflow startRequest) := startOperation.operation
    | throw .invalidRequest
  let some (.update_workflow updateRequest) := updateOperation.operation
    | throw .invalidRequest
  let some workflowType := startRequest.workflow_type
    | throw .invalidRequest
  let some taskQueue := startRequest.task_queue
    | throw .invalidRequest
  let some updateExecution := updateRequest.workflow_execution
    | throw .invalidRequest
  if startRequest.«namespace» != request.«namespace» ||
      updateRequest.«namespace» != request.«namespace» ||
      startRequest.workflow_id.isEmpty ||
      request.resource_id != startRequest.workflow_id ||
      workflowType.name.isEmpty || taskQueue.name.isEmpty ||
      startRequest.identity.isEmpty || startRequest.request_id.isEmpty ||
      !validUpdateWithStartReusePolicy
        startRequest.workflow_id_reuse_policy ||
      !validUpdateWithStartConflictPolicy
        startRequest.workflow_id_conflict_policy ||
      (startRequest.on_conflict_options.isSome &&
        startRequest.workflow_id_conflict_policy !=
          Temporal.Proto.workflowIdConflictUseExisting) ||
      !startRequest.cron_schedule.isEmpty ||
      startRequest.request_eager_execution ||
      startRequest.workflow_start_delay.isSome ||
      updateExecution.workflow_id != startRequest.workflow_id ||
      !updateExecution.run_id.isEmpty ||
      !updateRequest.first_execution_run_id.isEmpty ||
      !validUpdateWithStartWaitPolicy updateRequest.wait_policy then
    throw .invalidRequest
  let updateReference ← updateRequestReferenceExpectation updateRequest
  unless updateReference.runId.isNone do
    throw .invalidRequest
  pure { startRequest, updateReference }

def multiOperationFailureTypeUrl : String :=
  "type.googleapis.com/temporal.api.errordetails.v1.MultiOperationExecutionFailure"

def multiOperationAbortedTypeUrl : String :=
  "type.googleapis.com/temporal.api.failure.v1.MultiOperationExecutionAborted"

private def isCanonicalAbortedOperation
    (status : MultiOperationStatus) : Bool :=
  if status.code != 10 || status.details.size != 1 then
    false
  else
    match status.details[0]? with
    | some detail =>
        detail.type_url == multiOperationAbortedTypeUrl &&
          detail.value.isEmpty &&
          (_root_.temporal.api.failure.v1.MultiOperationExecutionAborted.decode
            detail.value).isOk
    | none => false

private def containsAbortedMarker
    (status : MultiOperationStatus) : Bool :=
  status.details.any fun detail =>
    detail.type_url == multiOperationAbortedTypeUrl

private def validNonOkGrpcCode (code : Int32) : Bool :=
  1 <= code && code <= 16

/--
Decode only the server's conclusive all-or-nothing rejection shape: every
operation is non-OK, every collateral abort has its canonical marker, and the
outer status matches the first real operation failure. An OK operation,
malformed detail, or any other shape can represent partial execution and is
deliberately left unclassified.
-/
private def definitiveMultiOperationFailure?
    (error : Error) : Option (Grpc.Status × MultiOperationFailure) :=
  match error with
  | .transport (.rpc outer (some encoded)) =>
      match _root_.google.rpc.Status.decode encoded with
      | .error _ => none
      | .ok rich =>
          if rich.details.size != 1 ||
              rich.code != Int32.ofNat outer.code.toNat then
            none
          else
            match rich.details[0]? with
            | none => none
            | some detail =>
                if detail.type_url != multiOperationFailureTypeUrl then
                  none
                else
                  match
                      _root_.temporal.api.errordetails.v1.MultiOperationExecutionFailure.decode
                        detail.value with
                  | .error _ => none
                  | .ok failure =>
                      if failure.statuses.size != 2 then
                        none
                      else
                        match failure.statuses[0]?, failure.statuses[1]? with
                        | some first, some second =>
                            let firstAborted := isCanonicalAbortedOperation first
                            let secondAborted := isCanonicalAbortedOperation second
                            let malformedAbort :=
                              (containsAbortedMarker first && !firstAborted) ||
                                (containsAbortedMarker second && !secondAborted)
                            if !validNonOkGrpcCode first.code ||
                                !validNonOkGrpcCode second.code ||
                                malformedAbort ||
                                (firstAborted && secondAborted) then
                              none
                            else
                              let firstFailure :=
                                if firstAborted then second else first
                              if firstFailure.code != rich.code then
                                none
                              else
                                some (outer, failure)
                        | _, _ => none
  | _ => none

/--
Execute the canonical atomic `[StartWorkflow, UpdateWorkflow]` operation once.
The request is validated before transport, the 70-second Update wait bound and
the caller's cancellation owner cover the single RPC, and every OK response is
positionally correlated to the same exact Workflow run.
-/
def executeUpdateWithStart
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : UpdateWithStartRequest) :
    IO (Except UpdateWithStartError UpdateWithStartOutcome) := do
  let expected ← match updateWithStartExpectation request with
    | .ok expected => pure expected
    | .error error => return .error (.update error)
  let response ← match ← invoke client
      Temporal.Proto.executeMultiOperationMethod
      _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest.encode
      _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse.decode
      (some updateDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error =>
        match definitiveMultiOperationFailure? error with
        | some (status, failure) =>
            return .error (.operationFailure status failure)
        | none => return .error (.update (.client error))
  if response.responses.size != 2 then
    return .error (.responseValidation .invalidResponse response)
  let some startResponseEnvelope := response.responses[0]?
    | return .error (.responseValidation .invalidResponse response)
  let some updateResponseEnvelope := response.responses[1]?
    | return .error (.responseValidation .invalidResponse response)
  let some (.start_workflow startResponse) := startResponseEnvelope.response
    | return .error (.responseValidation .invalidResponse response)
  let some (.update_workflow updateResponse) := updateResponseEnvelope.response
    | return .error (.responseValidation .invalidResponse response)
  let start ← match startOutcomeOf expected.startRequest startResponse with
    | .ok start => pure start
    | .error error =>
        return .error (.responseValidation (.client error) response)
  let update ← match validateUpdateObservation expected.updateReference
      updateResponse.update_ref updateResponse.stage updateResponse.outcome with
    | .ok update => pure update
    | .error error => return .error (.responseValidation error response)
  if update.reference.execution.runId != start.runId then
    return .error (.responseValidation .referenceMismatch response)
  pure (.ok {
    start
    update
    startLink := startResponse.link
    updateLink := updateResponse.link
  })

/--
Issue one Workflow Update against an exact run or the server-selected current
run. The caller's cancellation owns the complete server wait. Every successful
response must resolve to an exact run and match the requested Workflow and
Update IDs; a nonempty requested run remains an exact correlation constraint.
-/
def updateWorkflowExecution
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : UpdateRequest) :
    IO (Except UpdateError UpdateObservation) := do
  let expected ← match updateRequestReferenceExpectation request with
    | .ok reference => pure reference
    | .error error => return .error error
  let response ← match ← invoke client
      Temporal.Proto.updateWorkflowExecutionMethod
      _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest.encode
      _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionResponse.decode
      (some updateDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error (.client error)
  pure <| validateUpdateObservation expected response.update_ref response.stage
    response.outcome

/--
Poll one previously-issued Workflow Update. Both request and response retain
the exact Workflow run and Update ID; a server response cannot silently retarget
the typed Update handle.
-/
def pollWorkflowExecutionUpdate
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : PollUpdateRequest) :
    IO (Except UpdateError UpdateObservation) := do
  let expected ← match pollUpdateRequestReference request with
    | .ok reference => pure (UpdateReferenceExpectation.ofExact reference)
    | .error error => return .error error
  let response ← match ← invoke client
      Temporal.Proto.pollWorkflowExecutionUpdateMethod
      _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest.encode
      _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateResponse.decode
      (some updateDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error (.client error)
  pure <| validateUpdateObservation expected response.update_ref response.stage
    response.outcome

def closeEventDeadline : Grpc.RpcDeadline :=
  (Grpc.RpcDeadline.ofSeconds? 70).getD
    Grpc.RpcDeadline.default

private structure HistoryEvents where
  events : Array HistoryEvent
  fromRawHistory : Bool

/-- One normalized canonical Workflow History page. -/
structure HistoryPage where
  events : Array HistoryEvent
  nextPageToken : ByteArray

/-- One canonical reverse-ordered Workflow History page. -/
structure ReverseHistoryPage where
  events : Array HistoryEvent
  nextPageToken : ByteArray

/--
Normalize the two mutually-exclusive history response encodings. `DataBlob`
describes protobuf serialization only; compression, when used by a transport,
is handled below this API boundary rather than inferred from the encoding
enum. JSON raw-history batches are rejected until the SDK has a schema-aware
Temporal history JSON decoder.
-/
private def historyEventsOf
    (response : HistoryResponse) : Except Error HistoryEvents := do
  if response.history.isSome && !response.raw_history.isEmpty then
    throw .invalidHistoryResponse
  if response.raw_history.isEmpty then
    pure {
      events := response.historyD.events
      fromRawHistory := false
    }
  else
    let mut events : Array HistoryEvent := #[]
    for blob in response.raw_history do
      if blob.encoding_type != Temporal.Proto.encodingTypeProto3 then
        throw (.unsupportedHistoryEncoding blob.encoding_type.toInt32)
      if blob.data.isEmpty then
        throw .invalidRawHistory
      let history ← match
          _root_.temporal.api.history.v1.History.decode blob.data with
        | .ok history => pure history
        | .error _ => throw .invalidRawHistory
      if history.events.isEmpty then
        throw .invalidRawHistory
      events := events ++ history.events
    pure { events, fromRawHistory := true }

/--
Fetch one Workflow History page and normalize canonical message or protobuf
raw-history encoding. The caller owns cancellation of the exact unary RPC.
-/
def getHistoryPage
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : HistoryRequest) : IO (Except Error HistoryPage) := do
  let response ← match ← invoke client
      Temporal.Proto.getWorkflowExecutionHistoryMethod
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.encode
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.decode
      none (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  match historyEventsOf response with
  | .error error => pure (.error error)
  | .ok normalized => pure (.ok {
      events := normalized.events
      nextPageToken := response.next_page_token
    })

/--
Fetch one reverse-ordered Workflow History page. Unlike the forward endpoint,
the canonical reverse response has no raw-history alternative.
-/
def getReverseHistoryPage
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : ReverseHistoryRequest) :
    IO (Except Error ReverseHistoryPage) := do
  match ← invoke client
      Temporal.Proto.getWorkflowExecutionHistoryReverseMethod
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseRequest.encode
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseResponse.decode
      none (some cancellation) request with
  | .error error => pure (.error error)
  | .ok response => pure (.ok {
      events := response.historyD.events
      nextPageToken := response.next_page_token
    })

/--
Fetch and validate event 1 of one exact workflow run. Ambiguous Start recovery
uses this together with Describe's request-ID record before it accepts a
server-described chain as the result of the persisted immutable Start request.
-/
def getStartEvidence
    (client : Client)
    (request : HistoryRequest) :
    IO (Except Error StartEvidence) := do
  let response ← match ← invoke client
      Temporal.Proto.getWorkflowExecutionHistoryMethod
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.encode
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.decode
      (some closeEventDeadline) none request with
    | .ok response => pure response
    | .error error => return .error error
  let normalized ← match historyEventsOf response with
    | .ok normalized => pure normalized
    | .error error => return .error error
  let events := normalized.events
  let some event := events[0]?
    | return .error .invalidHistoryResponse
  if event.event_id != 1 ||
      event.event_type != Temporal.Proto.eventWorkflowExecutionStarted then
    return .error .invalidHistoryResponse
  let some (.workflow_execution_started_event_attributes _) :=
      event.attributes
    | return .error .invalidHistoryResponse
  pure (.ok event)

private def closeEventOf (event : HistoryEvent) : Except Error CloseEvent := do
  if event.event_id <= 0 then
    throw .invalidHistoryResponse
  match event.event_type, event.attributes with
  | .EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
      some (.workflow_execution_completed_event_attributes attributes) =>
    pure (.completed {
      result := attributes.resultD
      workflowTaskCompletedEventId := attributes.workflow_task_completed_event_id
      newExecutionRunId := attributes.new_execution_run_id
    })
  | .EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
      some (.workflow_execution_failed_event_attributes attributes) =>
    let some failure := attributes.failure
      | throw .invalidHistoryResponse
    pure (.failed {
      failure
      retryState := attributes.retry_state.toInt32
      workflowTaskCompletedEventId := attributes.workflow_task_completed_event_id
      newExecutionRunId := attributes.new_execution_run_id
    })
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
      some (.workflow_execution_timed_out_event_attributes attributes) =>
    pure (.timedOut {
      retryState := attributes.retry_state.toInt32
      newExecutionRunId := attributes.new_execution_run_id
    })
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
      some (.workflow_execution_canceled_event_attributes attributes) =>
    pure (.canceled {
      workflowTaskCompletedEventId := attributes.workflow_task_completed_event_id
      details := attributes.details
    })
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      some (.workflow_execution_terminated_event_attributes attributes) =>
    pure (.terminated {
      reason := attributes.reason
      details := attributes.details
      identity := attributes.identity
    })
  | .EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
      some (.workflow_execution_continued_as_new_event_attributes attributes) =>
    if attributes.new_execution_run_id.isEmpty then
      throw .invalidHistoryResponse
    pure (.continuedAsNew attributes.new_execution_run_id)
  | _, _ => throw .invalidHistoryResponse

/--
One server-side long poll for the close event. Local cancellation cancels and
joins the exact HTTP/2 stream before this function returns.
-/
def getClosePage
    (client : Client)
    (cancellation : Grpc.Cancellation)
    (request : HistoryRequest) :
    IO (Except Error ClosePage) := do
  let response ← match ← invoke client
      Temporal.Proto.getWorkflowExecutionHistoryMethod
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.encode
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.decode
      (some closeEventDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  let normalized ← match historyEventsOf response with
    | .ok normalized => pure normalized
    | .error error => return .error error
  let events := normalized.events
  if !normalized.fromRawHistory && 1 < events.size then
    return .error .invalidHistoryResponse
  match events[events.size - 1]? with
  | some event =>
      if !response.next_page_token.isEmpty then
        pure (.error .invalidHistoryResponse)
      else
        match closeEventOf event with
        | .ok event => pure (.ok {
            event := some event
            nextPageToken := response.next_page_token
          })
        | .error error => pure (.error error)
  | none => pure (.ok {
      event := none
      nextPageToken := response.next_page_token
    })

/--
Universe-small capability surface retained by effectful runtime owners.  The
generic `Client` keeps its higher-rank codec seam private to construction;
workflow lifecycle owners receive only these monomorphic workflow actions.
-/
structure Service where
  start : StartRequest → IO (Except Error StartOutcome)
  startWithCancellation :
    Grpc.Cancellation →
      StartRequest → IO (Except Error StartOutcome) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  namespaceIdentity :
    String → IO (Except Error String) :=
      fun _ => pure (.error (.transport .channelClosed))
  registerNamespace :
    Grpc.Cancellation → RegisterNamespaceRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeNamespace :
    Grpc.Cancellation → DescribeNamespaceRequest →
      IO (Except Error DescribeNamespaceResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listNamespaces :
    Grpc.Cancellation → ListNamespacesRequest →
      IO (Except Error ListNamespacesResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateNamespace :
    Grpc.Cancellation → UpdateNamespaceRequest →
      IO (Except Error UpdateNamespaceResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deprecateNamespace :
    Grpc.Cancellation → DeprecateNamespaceRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  getClusterInfo :
    Grpc.Cancellation → IO (Except Error GetClusterInfoResponse) :=
      fun _ => pure (.error (.transport .channelClosed))
  getSystemInfo :
    Grpc.Cancellation → IO (Except Error GetSystemInfoResponse) :=
      fun _ => pure (.error (.transport .channelClosed))
  getSearchAttributes :
    Grpc.Cancellation → IO (Except Error GetSearchAttributesResponse) :=
      fun _ => pure (.error (.transport .channelClosed))
  pollWorkflowExecutionTimeSkipping :
    Grpc.Cancellation → PollWorkflowExecutionTimeSkippingRequest →
      IO (Except Error PollWorkflowExecutionTimeSkippingResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describe : DescribeRequest → IO (Except Error Execution)
  requestCancel : CancelRequest → IO (Except Error Unit)
  describeDetailed :
    DescribeRequest → IO (Except Error Description) :=
      fun _ => pure (.error (.transport .channelClosed))
  getStartEvidence :
    HistoryRequest → IO (Except Error StartEvidence) :=
      fun _ => pure (.error (.transport .channelClosed))
  terminate : TerminateRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  reset : ResetRequest → IO (Except Error String) :=
    fun _ => pure (.error (.transport .channelClosed))
  delete : DeleteRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  pause : PauseRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  unpause : UnpauseRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  updateOptions :
    UpdateOptionsRequest → IO (Except Error UpdateOptionsResponse) :=
    fun _ => pure (.error (.transport .channelClosed))
  startActivityExecution :
    Grpc.Cancellation → StartActivityExecutionRequest →
      IO (Except Error StartActivityExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeActivityExecution :
    Grpc.Cancellation → DescribeActivityExecutionRequest →
      IO (Except Error DescribeActivityExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  pollActivityExecution :
    Grpc.Cancellation → PollActivityExecutionRequest →
      IO (Except Error PollActivityExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listActivityExecutions :
    Grpc.Cancellation → ListActivityExecutionsRequest →
      IO (Except Error ListActivityExecutionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  countActivityExecutions :
    Grpc.Cancellation → CountActivityExecutionsRequest →
      IO (Except Error CountActivityExecutionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  requestCancelActivityExecution :
    Grpc.Cancellation → RequestCancelActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  terminateActivityExecution :
    Grpc.Cancellation → TerminateActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteActivityExecution :
    Grpc.Cancellation → DeleteActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  pauseActivityExecution :
    Grpc.Cancellation → PauseActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  unpauseActivityExecution :
    Grpc.Cancellation → UnpauseActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  resetActivityExecution :
    Grpc.Cancellation → ResetActivityExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateActivityExecutionOptions :
    Grpc.Cancellation → UpdateActivityExecutionOptionsRequest →
      IO (Except Error UpdateActivityExecutionOptionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  startNexusOperationExecution :
    Grpc.Cancellation → StartNexusOperationExecutionRequest →
      IO (Except Error StartNexusOperationExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeNexusOperationExecution :
    Grpc.Cancellation → DescribeNexusOperationExecutionRequest →
      IO (Except Error DescribeNexusOperationExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  pollNexusOperationExecution :
    Grpc.Cancellation → PollNexusOperationExecutionRequest →
      IO (Except Error PollNexusOperationExecutionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listNexusOperationExecutions :
    Grpc.Cancellation → ListNexusOperationExecutionsRequest →
      IO (Except Error ListNexusOperationExecutionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  countNexusOperationExecutions :
    Grpc.Cancellation → CountNexusOperationExecutionsRequest →
      IO (Except Error CountNexusOperationExecutionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  requestCancelNexusOperationExecution :
    Grpc.Cancellation → RequestCancelNexusOperationExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  terminateNexusOperationExecution :
    Grpc.Cancellation → TerminateNexusOperationExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteNexusOperationExecution :
    Grpc.Cancellation → DeleteNexusOperationExecutionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  startBatchOperation :
    Grpc.Cancellation → StartBatchOperationRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  stopBatchOperation :
    Grpc.Cancellation → StopBatchOperationRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeBatchOperation :
    Grpc.Cancellation → DescribeBatchOperationRequest →
      IO (Except Error DescribeBatchOperationResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listBatchOperations :
    Grpc.Cancellation → ListBatchOperationsRequest →
      IO (Except Error ListBatchOperationsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  createWorkflowRule :
    Grpc.Cancellation → CreateWorkflowRuleRequest →
      IO (Except Error CreateWorkflowRuleResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeWorkflowRule :
    Grpc.Cancellation → DescribeWorkflowRuleRequest →
      IO (Except Error DescribeWorkflowRuleResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteWorkflowRule :
    Grpc.Cancellation → DeleteWorkflowRuleRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listWorkflowRules :
    Grpc.Cancellation → ListWorkflowRulesRequest →
      IO (Except Error ListWorkflowRulesResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  triggerWorkflowRule :
    Grpc.Cancellation → TriggerWorkflowRuleRequest →
      IO (Except Error TriggerWorkflowRuleResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  recordWorkerHeartbeat :
    Grpc.Cancellation → RecordWorkerHeartbeatRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listWorkers :
    Grpc.Cancellation → ListWorkersRequest →
      IO (Except Error ListWorkersResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeWorker :
    Grpc.Cancellation → DescribeWorkerRequest →
      IO (Except Error DescribeWorkerResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  countWorkers :
    Grpc.Cancellation → CountWorkersRequest →
      IO (Except Error CountWorkersResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeTaskQueue :
    Grpc.Cancellation → DescribeTaskQueueRequest →
      IO (Except Error DescribeTaskQueueResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listTaskQueuePartitions :
    Grpc.Cancellation → ListTaskQueuePartitionsRequest →
      IO (Except Error ListTaskQueuePartitionsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateTaskQueueConfig :
    Grpc.Cancellation → UpdateTaskQueueConfigRequest →
      IO (Except Error UpdateTaskQueueConfigResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  fetchWorkerConfig :
    Grpc.Cancellation → FetchWorkerConfigRequest →
      IO (Except Error FetchWorkerConfigResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateWorkerConfig :
    Grpc.Cancellation → UpdateWorkerConfigRequest →
      IO (Except Error UpdateWorkerConfigResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  heartbeatActivityById :
    Grpc.Cancellation → HeartbeatActivityByIdRequest →
      IO (Except Error HeartbeatActivityByIdResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  completeActivityById :
    Grpc.Cancellation → CompleteActivityByIdRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  failActivityById :
    Grpc.Cancellation → FailActivityByIdRequest →
      IO (Except Error FailActivityByIdResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  cancelActivityById :
    Grpc.Cancellation → CancelActivityByIdRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  heartbeatActivity :
    Grpc.Cancellation → HeartbeatActivityRequest →
      IO (Except Error HeartbeatActivityResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  completeActivity :
    Grpc.Cancellation → CompleteActivityRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  failActivity :
    Grpc.Cancellation → FailActivityRequest →
      IO (Except Error FailActivityResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  cancelActivity :
    Grpc.Cancellation → CancelActivityRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  signal : SignalRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  signalWithStart :
    SignalWithStartRequest → IO (Except Error SignalWithStartOutcome) :=
      fun _ => pure (.error (.transport .channelClosed))
  listWorkflowExecutions :
    Grpc.Cancellation →
      ListRequest → IO (Except Error ListResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listArchivedWorkflowExecutions :
    Grpc.Cancellation →
      ListArchivedRequest → IO (Except Error ListArchivedResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  countWorkflowExecutions :
    Grpc.Cancellation →
      CountRequest → IO (Except Error CountResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  createSchedule :
    Grpc.Cancellation → CreateScheduleRequest →
      IO (Except Error CreateScheduleResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeSchedule :
    Grpc.Cancellation → DescribeScheduleRequest →
      IO (Except Error DescribeScheduleResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateSchedule :
    Grpc.Cancellation → UpdateScheduleRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  patchSchedule :
    Grpc.Cancellation → PatchScheduleRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteSchedule :
    Grpc.Cancellation → DeleteScheduleRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listSchedules :
    Grpc.Cancellation → ListSchedulesRequest →
      IO (Except Error ListSchedulesResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listScheduleMatchingTimes :
    Grpc.Cancellation → ListScheduleMatchingTimesRequest →
      IO (Except Error ListScheduleMatchingTimesResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  countSchedules :
    Grpc.Cancellation → CountSchedulesRequest →
      IO (Except Error CountSchedulesResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  createWorkerDeployment :
    Grpc.Cancellation → CreateWorkerDeploymentRequest →
      IO (Except Error CreateWorkerDeploymentResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeWorkerDeployment :
    Grpc.Cancellation → DescribeWorkerDeploymentRequest →
      IO (Except Error DescribeWorkerDeploymentResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  listWorkerDeployments :
    Grpc.Cancellation → ListWorkerDeploymentsRequest →
      IO (Except Error ListWorkerDeploymentsResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  setWorkerDeploymentCurrentVersion :
    Grpc.Cancellation → SetWorkerDeploymentCurrentVersionRequest →
      IO (Except Error SetWorkerDeploymentCurrentVersionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  setWorkerDeploymentRampingVersion :
    Grpc.Cancellation → SetWorkerDeploymentRampingVersionRequest →
      IO (Except Error SetWorkerDeploymentRampingVersionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  describeWorkerDeploymentVersion :
    Grpc.Cancellation → DescribeWorkerDeploymentVersionRequest →
      IO (Except Error DescribeWorkerDeploymentVersionResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  createWorkerDeploymentVersion :
    Grpc.Cancellation → CreateWorkerDeploymentVersionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteWorkerDeploymentVersion :
    Grpc.Cancellation → DeleteWorkerDeploymentVersionRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  deleteWorkerDeployment :
    Grpc.Cancellation → DeleteWorkerDeploymentRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  setWorkerDeploymentManager :
    Grpc.Cancellation → SetWorkerDeploymentManagerRequest →
      IO (Except Error SetWorkerDeploymentManagerResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateWorkerDeploymentVersionMetadata :
    Grpc.Cancellation → UpdateWorkerDeploymentVersionMetadataRequest →
      IO (Except Error UpdateWorkerDeploymentVersionMetadataResponse) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateWorkerDeploymentVersionComputeConfig :
    Grpc.Cancellation → UpdateWorkerDeploymentVersionComputeConfigRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  validateWorkerDeploymentVersionComputeConfig :
    Grpc.Cancellation → ValidateWorkerDeploymentVersionComputeConfigRequest →
      IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  query :
    Grpc.Cancellation →
      QueryRequest → IO (Except Error QueryOutcome) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  updateWorkflowExecution :
    Grpc.Cancellation →
      UpdateRequest → IO (Except UpdateError UpdateObservation) :=
      fun _ _ => pure (.error (.client (.transport .channelClosed)))
  executeUpdateWithStart :
    Grpc.Cancellation →
      UpdateWithStartRequest →
        IO (Except UpdateWithStartError UpdateWithStartOutcome) :=
      fun _ _ => pure (.error
        (.update (.client (.transport .channelClosed))))
  pollWorkflowExecutionUpdate :
    Grpc.Cancellation →
      PollUpdateRequest → IO (Except UpdateError UpdateObservation) :=
      fun _ _ => pure (.error (.client (.transport .channelClosed)))
  getClosePage :
    Grpc.Cancellation →
      HistoryRequest → IO (Except Error ClosePage)
  getHistoryPage :
    Grpc.Cancellation →
      HistoryRequest → IO (Except Error HistoryPage) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  getReverseHistoryPage :
    Grpc.Cancellation →
      ReverseHistoryRequest → IO (Except Error ReverseHistoryPage) :=
      fun _ _ => pure (.error (.transport .channelClosed))

/--
Namespace-pinned owner for one exact WorkflowService action. Production
implementations retain one transport generation, verify the namespace's
immutable server identity, and only then expose that generation's service to
the action. The higher-rank callback prevents the service capability from
escaping its generation.
-/
structure ServiceScope where
  temporalNamespace : String
  run : {Result : Type} →
    (Service → IO (Except Error Result)) →
      IO (Except Error Result)

def Client.service (client : Client) : Service := {
  start := WorkflowClient.start client
  startWithCancellation := WorkflowClient.startWithCancellation client
  namespaceIdentity := WorkflowClient.namespaceIdentity client
  registerNamespace := WorkflowClient.registerNamespace client
  describeNamespace := WorkflowClient.describeNamespace client
  listNamespaces := WorkflowClient.listNamespaces client
  updateNamespace := WorkflowClient.updateNamespace client
  deprecateNamespace := WorkflowClient.deprecateNamespace client
  getClusterInfo := WorkflowClient.getClusterInfo client
  getSystemInfo := WorkflowClient.getSystemInfo client
  getSearchAttributes := WorkflowClient.getSearchAttributes client
  pollWorkflowExecutionTimeSkipping :=
    WorkflowClient.pollWorkflowExecutionTimeSkipping client
  describe := WorkflowClient.describe client
  requestCancel := WorkflowClient.requestCancel client
  describeDetailed := WorkflowClient.describeDetailed client
  getStartEvidence := WorkflowClient.getStartEvidence client
  terminate := WorkflowClient.terminate client
  reset := WorkflowClient.reset client
  delete := WorkflowClient.delete client
  pause := WorkflowClient.pause client
  unpause := WorkflowClient.unpause client
  updateOptions := WorkflowClient.updateOptions client
  startActivityExecution := WorkflowClient.startActivityExecution client
  describeActivityExecution := WorkflowClient.describeActivityExecution client
  pollActivityExecution := WorkflowClient.pollActivityExecution client
  listActivityExecutions := WorkflowClient.listActivityExecutions client
  countActivityExecutions := WorkflowClient.countActivityExecutions client
  requestCancelActivityExecution :=
    WorkflowClient.requestCancelActivityExecution client
  terminateActivityExecution := WorkflowClient.terminateActivityExecution client
  deleteActivityExecution := WorkflowClient.deleteActivityExecution client
  pauseActivityExecution := WorkflowClient.pauseActivityExecution client
  unpauseActivityExecution := WorkflowClient.unpauseActivityExecution client
  resetActivityExecution := WorkflowClient.resetActivityExecution client
  updateActivityExecutionOptions :=
    WorkflowClient.updateActivityExecutionOptions client
  startNexusOperationExecution := WorkflowClient.startNexusOperationExecution client
  describeNexusOperationExecution :=
    WorkflowClient.describeNexusOperationExecution client
  pollNexusOperationExecution := WorkflowClient.pollNexusOperationExecution client
  listNexusOperationExecutions := WorkflowClient.listNexusOperationExecutions client
  countNexusOperationExecutions := WorkflowClient.countNexusOperationExecutions client
  requestCancelNexusOperationExecution :=
    WorkflowClient.requestCancelNexusOperationExecution client
  terminateNexusOperationExecution :=
    WorkflowClient.terminateNexusOperationExecution client
  deleteNexusOperationExecution := WorkflowClient.deleteNexusOperationExecution client
  startBatchOperation := WorkflowClient.startBatchOperation client
  stopBatchOperation := WorkflowClient.stopBatchOperation client
  describeBatchOperation := WorkflowClient.describeBatchOperation client
  listBatchOperations := WorkflowClient.listBatchOperations client
  createWorkflowRule := WorkflowClient.createWorkflowRule client
  describeWorkflowRule := WorkflowClient.describeWorkflowRule client
  deleteWorkflowRule := WorkflowClient.deleteWorkflowRule client
  listWorkflowRules := WorkflowClient.listWorkflowRules client
  triggerWorkflowRule := WorkflowClient.triggerWorkflowRule client
  recordWorkerHeartbeat := WorkflowClient.recordWorkerHeartbeat client
  listWorkers := WorkflowClient.listWorkers client
  describeWorker := WorkflowClient.describeWorker client
  countWorkers := WorkflowClient.countWorkers client
  describeTaskQueue := WorkflowClient.describeTaskQueue client
  listTaskQueuePartitions := WorkflowClient.listTaskQueuePartitions client
  updateTaskQueueConfig := WorkflowClient.updateTaskQueueConfig client
  fetchWorkerConfig := WorkflowClient.fetchWorkerConfig client
  updateWorkerConfig := WorkflowClient.updateWorkerConfig client
  heartbeatActivityById := WorkflowClient.heartbeatActivityById client
  completeActivityById := WorkflowClient.completeActivityById client
  failActivityById := WorkflowClient.failActivityById client
  cancelActivityById := WorkflowClient.cancelActivityById client
  heartbeatActivity := WorkflowClient.heartbeatActivity client
  completeActivity := WorkflowClient.completeActivity client
  failActivity := WorkflowClient.failActivity client
  cancelActivity := WorkflowClient.cancelActivity client
  signal := WorkflowClient.signal client
  signalWithStart := WorkflowClient.signalWithStart client
  listWorkflowExecutions := WorkflowClient.listWorkflowExecutions client
  listArchivedWorkflowExecutions := WorkflowClient.listArchivedWorkflowExecutions client
  countWorkflowExecutions := WorkflowClient.countWorkflowExecutions client
  createSchedule := WorkflowClient.createSchedule client
  describeSchedule := WorkflowClient.describeSchedule client
  updateSchedule := WorkflowClient.updateSchedule client
  patchSchedule := WorkflowClient.patchSchedule client
  deleteSchedule := WorkflowClient.deleteSchedule client
  listSchedules := WorkflowClient.listSchedules client
  listScheduleMatchingTimes := WorkflowClient.listScheduleMatchingTimes client
  countSchedules := WorkflowClient.countSchedules client
  createWorkerDeployment := WorkflowClient.createWorkerDeployment client
  describeWorkerDeployment := WorkflowClient.describeWorkerDeployment client
  listWorkerDeployments := WorkflowClient.listWorkerDeployments client
  setWorkerDeploymentCurrentVersion :=
    WorkflowClient.setWorkerDeploymentCurrentVersion client
  setWorkerDeploymentRampingVersion :=
    WorkflowClient.setWorkerDeploymentRampingVersion client
  describeWorkerDeploymentVersion :=
    WorkflowClient.describeWorkerDeploymentVersion client
  createWorkerDeploymentVersion :=
    WorkflowClient.createWorkerDeploymentVersion client
  deleteWorkerDeploymentVersion :=
    WorkflowClient.deleteWorkerDeploymentVersion client
  deleteWorkerDeployment := WorkflowClient.deleteWorkerDeployment client
  setWorkerDeploymentManager := WorkflowClient.setWorkerDeploymentManager client
  updateWorkerDeploymentVersionMetadata :=
    WorkflowClient.updateWorkerDeploymentVersionMetadata client
  updateWorkerDeploymentVersionComputeConfig :=
    WorkflowClient.updateWorkerDeploymentVersionComputeConfig client
  validateWorkerDeploymentVersionComputeConfig :=
    WorkflowClient.validateWorkerDeploymentVersionComputeConfig client
  query := WorkflowClient.query client
  updateWorkflowExecution := WorkflowClient.updateWorkflowExecution client
  executeUpdateWithStart := WorkflowClient.executeUpdateWithStart client
  pollWorkflowExecutionUpdate :=
    WorkflowClient.pollWorkflowExecutionUpdate client
  getClosePage := WorkflowClient.getClosePage client
  getHistoryPage := WorkflowClient.getHistoryPage client
  getReverseHistoryPage := WorkflowClient.getReverseHistoryPage client
}

/--
Domain-specific view of `Client.withGeneration`.  This is the capability
stored by production Temporal owners: every service passed to the callback is
backed by the exact generation selected for that scope.
-/
def Client.withServiceGeneration
    (client : Client)
    (action : Service → IO Result) :
    IO (Except Grpc.CallError Result) :=
  client.withGeneration fun pinned => action pinned.service

end Temporal.WorkflowClient
