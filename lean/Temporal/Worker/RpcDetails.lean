module

public import Google.Rpc.status
public import Temporal.Api.Errordetails.V1.message
public import Grpc.ManagedChannel

public section

/-!
# Temporal RPC error details

Temporal services attach typed protobuf details to selected non-OK gRPC
statuses. This module recognizes those details conservatively so callers do
not infer retry semantics from a status code or an untyped description alone.
-/

namespace Temporal.Worker.RpcDetails

private abbrev RichStatus := _root_.google.rpc.Status
private abbrev AnyDetail := _root_.google.protobuf.Any

/-- Canonical protobuf `Any` type URL for lost Workflow Task completion pages. -/
def workflowTaskCompletionBufferLostTypeUrl : String :=
  "type.googleapis.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure"

private def isValidBufferLostDetail (detail : AnyDetail) : Bool :=
  detail.type_url == workflowTaskCompletionBufferLostTypeUrl &&
    detail.value.isEmpty &&
    (_root_.temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure.decode
      detail.value).isOk

private def hasOneBufferLostDetail (status : RichStatus) : Bool :=
  if status.code != 10 then
    false
  else
    let matching := status.details.filter fun detail =>
      detail.type_url == workflowTaskCompletionBufferLostTypeUrl
    match matching[0]? with
    | some detail => matching.size == 1 && isValidBufferLostDetail detail
    | none => false

/--
Recognize the service's typed signal that buffered Workflow Task completion
pages were lost. Both the outer gRPC status and the embedded rich status must
be `ABORTED`; exactly one canonical, decodable detail must identify the
empty failure message.
-/
def isWorkflowTaskCompletionBufferLost :
    Grpc.CallError → Bool
  | .rpc status (some details) =>
      status.code == .aborted &&
        match _root_.google.rpc.Status.decode details with
        | .ok richStatus => hasOneBufferLostDetail richStatus
        | .error _ => false
  | _ => false

end Temporal.Worker.RpcDetails
