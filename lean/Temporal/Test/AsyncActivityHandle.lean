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
  tokenHeartbeats : Array Temporal.WorkflowClient.HeartbeatActivityRequest := #[]
  tokenCompletions : Array Temporal.WorkflowClient.CompleteActivityRequest := #[]
  tokenFailures : Array Temporal.WorkflowClient.FailActivityRequest := #[]
  tokenCancellations : Array Temporal.WorkflowClient.CancelActivityRequest := #[]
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
  heartbeatActivity := fun cancellation request => do
    captured.modify fun state => { state with
      tokenHeartbeats := state.tokenHeartbeats.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok { activity_reset := true })
  completeActivity := fun cancellation request => do
    captured.modify fun state => { state with
      tokenCompletions := state.tokenCompletions.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok ())
  failActivity := fun cancellation request => do
    captured.modify fun state => { state with
      tokenFailures := state.tokenFailures.push request
      cancellationCapabilities := state.cancellationCapabilities.push cancellation
    }
    pure (.ok { failures := #[{ «message» := "token validation" }] })
  cancelActivity := fun cancellation request => do
    captured.modify fun state => { state with
      tokenCancellations := state.tokenCancellations.push request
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

private def testTaskTokenHandle : IO Unit := do
  let captured ← IO.mkRef {}
  let client ← match Temporal.Client.Client.ofService (service captured) {
      temporalNamespace := "default"
      defaultTaskQueue := "queue"
      identity := "client-1"
    } { next := pure "request-id" } with
    | .ok client => pure client
    | .error error => fail s!"could not create Client: {repr error}"
  let token := "opaque-task-token".toUTF8
  let handle ← match client.asyncActivityHandleForTaskToken token "workflow-1" with
    | .ok handle => pure handle
    | .error error => fail s!"could not create token Activity handle: {repr error}"
  let cancellation ← Temporal.Cancellation.create
  let converter := Temporal.PayloadCodec.DataConverter.ofCodec stringCodec
  let status ← match ← handle.heartbeat cancellation converter "progress" with
    | .ok status => pure status
    | .error error => fail s!"token heartbeat failed: {repr error}"
  expect (status == {
      cancelRequested := false
      activityPaused := false
      activityReset := true
    }) "token heartbeat control flags changed"
  match ← handle.complete cancellation converter "result" with
  | .ok () => pure ()
  | .error error => fail s!"token completion failed: {repr error}"
  let failure ← match Temporal.Failure.application "boom" "TokenFailure" with
    | .ok failure => pure failure
    | .error error => fail s!"could not construct token failure: {repr error}"
  let serverFailures ← match ← handle.fail cancellation failure with
    | .ok failures => pure failures
    | .error error => fail s!"token failure settlement failed: {repr error}"
  expect (serverFailures.size == 1 &&
      serverFailures[0]!.«message» == "token validation")
    "token settlement discarded server validation failures"
  match ← handle.reportCancellation cancellation converter "canceled" with
  | .ok () => pure ()
  | .error error => fail s!"token cancellation report failed: {repr error}"
  let requests ← captured.get
  expect (requests.tokenHeartbeats.size == 1 &&
      requests.tokenCompletions.size == 1 && requests.tokenFailures.size == 1 &&
      requests.tokenCancellations.size == 1)
    "task-token handle issued the wrong RPC counts"
  let exact (observedToken : ByteArray) (namespaceValue identity resourceId : String) :=
    observedToken == token && namespaceValue == "default" &&
      identity == "client-1" && resourceId == "workflow-1"
  expect (requests.tokenHeartbeats.all fun request => exact request.task_token
      request.«namespace» request.identity request.resource_id)
    "token heartbeat changed opaque routing"
  expect (requests.tokenCompletions.all fun request => exact request.task_token
      request.«namespace» request.identity request.resource_id)
    "token completion changed opaque routing"
  expect (requests.tokenFailures.all fun request => exact request.task_token
      request.«namespace» request.identity request.resource_id)
    "token failure changed opaque routing"
  expect (requests.tokenCancellations.all fun request => exact request.task_token
      request.«namespace» request.identity request.resource_id)
    "token cancellation changed opaque routing"
  expect (requests.tokenCompletions[0]!.deployment_options.isNone)
    "Client-side completion fabricated Worker deployment ownership"
  expect (requests.cancellationCapabilities.size == 4)
    "task-token handle lost caller cancellation"
  Temporal.Cancellation.cancel cancellation
  for observed in requests.cancellationCapabilities do
    expect (← observed.isCancelled)
      "task-token handle substituted caller cancellation"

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
        else if method == Temporal.Proto.recordActivityTaskHeartbeatMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse.encode {
            activity_paused := true
          }
        else if method == Temporal.Proto.respondActivityTaskCompletedMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse.encode {}
        else if method == Temporal.Proto.respondActivityTaskFailedMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse.encode {}
        else if method == Temporal.Proto.respondActivityTaskCanceledMethod then
          pure <| _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse.encode {}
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
  let token := "opaque-token".toUTF8
  let tokenCommon : Temporal.WorkflowClient.HeartbeatActivityRequest := {
    task_token := token
    identity := "client-1"
    «namespace» := "default"
    resource_id := "workflow-1"
  }
  match ← Temporal.WorkflowClient.heartbeatActivity client cancellation tokenCommon with
  | .ok response =>
    expect response.activity_paused
      "task-token heartbeat response flags changed"
  | .error error => fail s!"low-level token heartbeat failed: {repr error}"
  match ← Temporal.WorkflowClient.completeActivity client cancellation {
      task_token := tokenCommon.task_token
      identity := tokenCommon.identity
      «namespace» := tokenCommon.«namespace»
      resource_id := tokenCommon.resource_id
    } with
  | .ok () => pure ()
  | .error error => fail s!"low-level token completion failed: {repr error}"
  match ← Temporal.WorkflowClient.failActivity client cancellation {
      task_token := tokenCommon.task_token
      identity := tokenCommon.identity
      «namespace» := tokenCommon.«namespace»
      resource_id := tokenCommon.resource_id
    } with
  | .ok _ => pure ()
  | .error error => fail s!"low-level token failure failed: {repr error}"
  match ← Temporal.WorkflowClient.cancelActivity client cancellation {
      task_token := tokenCommon.task_token
      identity := tokenCommon.identity
      «namespace» := tokenCommon.«namespace»
      resource_id := tokenCommon.resource_id
    } with
  | .ok () => pure ()
  | .error error => fail s!"low-level token cancellation failed: {repr error}"
  let observed ← calls.get
  expect (observed.map (·.method.path) == #[
      "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeatById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompletedById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailedById",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceledById",
      "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
      "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled",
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
  let tokenCall ← match observed[4]? with
    | some call => pure call
    | none => fail "task-token heartbeat call was not captured"
  let decodedToken ← match
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.decode
        tokenCall.bytes with
    | .ok request => pure request
    | .error _ => fail "encoded task-token heartbeat request did not decode"
  expect (decodedToken.task_token == tokenCommon.task_token &&
      decodedToken.«namespace» == tokenCommon.«namespace» &&
      decodedToken.identity == tokenCommon.identity &&
      decodedToken.resource_id == tokenCommon.resource_id)
    "generated transport encoding changed opaque Activity routing"

private def testValidationAndErrors : IO Unit := do
  expect (match Identity.create "default" "workflow" "" "activity" with
    | .error (.invalidField .runId _) => true
    | _ => false) "empty exact Run ID was accepted"
  expect (match TaskTokenIdentity.create "default" ByteArray.empty with
    | .error (.invalidField .taskToken _) => true
    | _ => false) "empty Activity task token was accepted"
  expect (match TaskTokenIdentity.create "default" "token".toUTF8 "bad\u0000route" with
    | .error (.invalidField .resourceId _) => true
    | _ => false) "unsafe Activity resource ID was accepted"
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
  testTaskTokenHandle
  testLowLevelRouting
  testValidationAndErrors
  IO.println "Temporal asynchronous Activity handle tests passed"

end Temporal.Test.AsyncActivityHandle

def main : IO Unit :=
  Temporal.Test.AsyncActivityHandle.run
