import Temporal.Client.Client

namespace Temporal.Test.AsyncActivityHandle

open Temporal
open Temporal.AsyncActivityHandle

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Temporal.Payloads.stringPayload value]
  }
  decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "value"
}

private structure Captured where
  heartbeats : Array Temporal.WorkflowClient.HeartbeatActivityByIdRequest := #[]
  completions : Array Temporal.WorkflowClient.CompleteActivityByIdRequest := #[]
  failures : Array Temporal.WorkflowClient.FailActivityByIdRequest := #[]
  cancellations : Array Temporal.WorkflowClient.CancelActivityByIdRequest := #[]
  cancellationCapabilities : Array Temporal.Cancellation := #[]

private def baseService : Temporal.WorkflowClient.Service := {
  start := fun _ => pure (.error .invalidStartResponse)
  describe := fun _ => pure (.error .invalidDescribeResponse)
  requestCancel := fun _ => pure (.error .invalidHistoryResponse)
  getClosePage := fun _ _ => pure (.error .invalidHistoryResponse)
}

private def service (captured : IO.Ref Captured) : Temporal.WorkflowClient.Service := {
  baseService with
  heartbeatActivityById := fun cancellation request => do
    captured.modify fun state => { state with
      heartbeats := state.heartbeats.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok {
      cancel_requested := true
      activity_paused := true
      activity_reset := false
    })
  completeActivityById := fun cancellation request => do
    captured.modify fun state => { state with
      completions := state.completions.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok ())
  failActivityById := fun cancellation request => do
    captured.modify fun state => { state with
      failures := state.failures.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok { failures := #[{ «message» := "server validation" }] })
  cancelActivityById := fun cancellation request => do
    captured.modify fun state => { state with
      cancellations := state.cancellations.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok ())
}

private def testTypedHandle : IO Unit := do
  let captured ← IO.mkRef {}
  let client ← match Temporal.Client.Client.ofService (service captured) {
      temporalNamespace := "default"
      defaultTaskQueue := "queue"
      identity := "client-1"
    } { next := pure "request-id" } with
    | .ok client => pure client
    | .error error => fail s!"could not create Client: {repr error}"
  let handle ← match client.asyncActivityHandle
      "workflow-1" "run-1" "activity-1" with
    | .ok handle => pure handle
    | .error error => fail s!"could not create Activity handle: {repr error}"
  let cancellation ← Temporal.Cancellation.create
  let converter := Temporal.PayloadCodec.DataConverter.ofCodec stringCodec
  let heartbeat ← match ← handle.heartbeat cancellation converter "progress" with
    | .ok status => pure status
    | .error error => fail s!"heartbeat failed: {repr error}"
  expect (heartbeat == {
      cancelRequested := true
      activityPaused := true
      activityReset := false
    }) "heartbeat control flags changed"
  match ← handle.complete cancellation converter "result" with
  | .ok () => pure ()
  | .error error => fail s!"completion failed: {repr error}"
  let failure ← match Temporal.Failure.application "boom" "ExampleFailure" with
    | .ok failure => pure failure
    | .error error => fail s!"could not construct failure: {repr error}"
  let serverFailures ← match ← handle.fail cancellation failure with
    | .ok failures => pure failures
    | .error error => fail s!"failure settlement failed: {repr error}"
  expect (serverFailures.size == 1 &&
      serverFailures[0]!.«message» == "server validation")
    "failure settlement discarded server validation failures"
  match ← handle.reportCancellation cancellation converter "canceled" with
  | .ok () => pure ()
  | .error error => fail s!"cancellation report failed: {repr error}"

  let requests ← captured.get
  expect (requests.heartbeats.size == 1 && requests.completions.size == 1 &&
      requests.failures.size == 1 && requests.cancellations.size == 1)
    "typed handle issued the wrong RPC counts"
  let exact (namespaceValue workflowId runId activityId identity resourceId : String) :=
    namespaceValue == "default" && workflowId == "workflow-1" && runId == "run-1" &&
      activityId == "activity-1" && identity == "client-1" &&
      resourceId == "workflow:workflow-1"
  expect (requests.heartbeats.all fun request => exact request.«namespace»
      request.workflow_id request.run_id request.activity_id request.identity
      request.resource_id) "heartbeat lost exact Activity routing"
  expect (requests.completions.all fun request => exact request.«namespace»
      request.workflow_id request.run_id request.activity_id request.identity
      request.resource_id) "completion lost exact Activity routing"
  expect (requests.failures.all fun request => exact request.«namespace»
      request.workflow_id request.run_id request.activity_id request.identity
      request.resource_id) "failure lost exact Activity routing"
  expect (requests.cancellations.all fun request => exact request.«namespace»
      request.workflow_id request.run_id request.activity_id request.identity
      request.resource_id) "cancellation lost exact Activity routing"
  expect (requests.cancellationCapabilities.size == 4)
    "handle did not propagate caller cancellation"
  Temporal.Cancellation.cancel cancellation
  for observed in requests.cancellationCapabilities do
    expect (← observed.isCancelled)
      "handle substituted the caller's cancellation capability"
  expect (requests.heartbeats[0]!.details.any fun payloads =>
      match stringCodec.decode payloads with
      | .ok value => value == "progress"
      | .error _ => false)
    "typed heartbeat details changed"
  expect (requests.completions[0]!.result.any fun payloads =>
      match stringCodec.decode payloads with
      | .ok value => value == "result"
      | .error _ => false)
    "typed completion result changed"
  expect (requests.failures[0]!.failure.any fun wire =>
      wire.«message» == "boom") "typed failure changed"
  expect (requests.cancellations[0]!.details.any fun payloads =>
      match stringCodec.decode payloads with
      | .ok value => value == "canceled"
      | .error _ => false)
    "typed cancellation details changed"

private structure RawCall where
  method : Grpc.MethodName
  bytes : ByteArray
  cancellation : Bool

private def testLowLevelRouting : IO Unit := do
  let calls ← IO.mkRef (#[] : Array RawCall)
  let client := Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      calls.modify (·.push { method, bytes, cancellation := cancellation.isSome })
      let response ←
        if method == Temporal.Proto.recordActivityTaskHeartbeatByIdMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdResponse.encode {
            cancel_requested := true
          }
        else if method == Temporal.Proto.respondActivityTaskCompletedByIdMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedByIdResponse.encode {}
        else if method == Temporal.Proto.respondActivityTaskFailedByIdMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedByIdResponse.encode {}
        else if method == Temporal.Proto.respondActivityTaskCanceledByIdMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledByIdResponse.encode {}
        else
          return .error .actionFailed
      match response with
      | .error _ => pure (.error .responseDecoding)
      | .ok bytes => pure <| decode bytes |>.mapError fun _ => .responseDecoding
  }
  let cancellation ← Temporal.Cancellation.create
  let common : Temporal.WorkflowClient.HeartbeatActivityByIdRequest := {
    «namespace» := "default"
    workflow_id := "workflow-1"
    run_id := "run-1"
    activity_id := "activity-1"
    identity := "client-1"
    resource_id := "workflow:workflow-1"
  }
  match ← Temporal.WorkflowClient.heartbeatActivityById client cancellation common with
  | .ok response =>
    expect response.cancel_requested
      "By-ID heartbeat response flags changed"
  | .error error => fail s!"low-level heartbeat failed: {repr error}"
  match ← Temporal.WorkflowClient.completeActivityById client cancellation {
    «namespace» := common.«namespace»
    workflow_id := common.workflow_id
    run_id := common.run_id
    activity_id := common.activity_id
    identity := common.identity
    resource_id := common.resource_id
  } with
  | .ok () => pure ()
  | .error error => fail s!"low-level completion failed: {repr error}"
  match ← Temporal.WorkflowClient.failActivityById client cancellation {
    «namespace» := common.«namespace»
    workflow_id := common.workflow_id
    run_id := common.run_id
    activity_id := common.activity_id
    identity := common.identity
    resource_id := common.resource_id
  } with
  | .ok _ => pure ()
  | .error error => fail s!"low-level failure settlement failed: {repr error}"
  match ← Temporal.WorkflowClient.cancelActivityById client cancellation {
    «namespace» := common.«namespace»
    workflow_id := common.workflow_id
    run_id := common.run_id
    activity_id := common.activity_id
    identity := common.identity
    resource_id := common.resource_id
  } with
  | .ok () => pure ()
  | .error error => fail s!"low-level cancellation failed: {repr error}"
  let observed ← calls.get
  expect (observed.map (·.method.path) == #[
      "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailedById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById",
    ]) "By-ID Activity calls used the wrong generated methods"
  expect (observed.all (·.cancellation))
    "By-ID Activity calls lost caller cancellation"
  let first ← match observed[0]? with
    | some call => pure call
    | none => fail "By-ID heartbeat call was not captured"
  let decoded ← match
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatByIdRequest.decode
        first.bytes with
    | .ok request => pure request
    | .error _ => fail "encoded By-ID heartbeat request did not decode"
  expect (decoded.«namespace» == common.«namespace» &&
      decoded.workflow_id == common.workflow_id &&
      decoded.run_id == common.run_id && decoded.activity_id == common.activity_id &&
      decoded.identity == common.identity && decoded.resource_id == common.resource_id)
    "generated transport encoding changed By-ID Activity routing"

private def testValidationAndErrors : IO Unit := do
  expect (match Identity.create "default" "workflow" "" "activity" with
    | .error (.invalidField .runId _) => true
    | _ => false) "empty exact Run ID was accepted"
  let identity ← match Identity.create "default" "workflow" "run" "activity" with
    | .ok identity => pure identity
    | .error error => fail s!"valid identity failed: {repr error}"
  expect (match Handle.ofService baseService identity "bad\u0000identity" with
    | .error (.invalidField .clientIdentity _) => true
    | _ => false) "unsafe client identity was accepted"
  let rejecting ← match Handle.ofService {
      baseService with
      heartbeatActivityById := fun _ _ => pure (.error .invalidHistoryResponse)
    } identity "client" with
    | .ok handle => pure handle
    | .error error => fail s!"rejecting handle failed: {repr error}"
  let cancellation ← Temporal.Cancellation.create
  match ← rejecting.heartbeatRaw cancellation with
  | .error (.client .invalidHistoryResponse) => pure ()
  | .error error => fail s!"client error changed: {repr error}"
  | .ok _ => fail "client error was accepted"

def run : IO Unit := do
  testTypedHandle
  testLowLevelRouting
  testValidationAndErrors
  IO.println "Temporal asynchronous Activity handle tests passed"

end Temporal.Test.AsyncActivityHandle

def main : IO Unit :=
  Temporal.Test.AsyncActivityHandle.run
