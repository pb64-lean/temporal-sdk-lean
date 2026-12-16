module

import all Temporal.Client.WorkflowClient

namespace Temporal.Test.WorkflowClient

open Temporal
open Temporal.WorkflowClient

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectClientOk
    (detail : String) (action : IO (Except Error α)) : IO Unit := do
  match ← action with
  | .ok _ => pure ()
  | .error error => fail s!"{detail}: {repr error}"

private def exampleWorkflowType : String := "ExampleWorkflow"

private def exampleSignal : String := "example-signal"

private structure CallShape where
  path : String
  deadlineSeconds : Option Nat
  cancellation : Bool
deriving BEq, Repr

private structure Captured where
  calls : Array CallShape := #[]
  starts : Array StartRequest := #[]
  startCancellations :
    Array Grpc.Cancellation := #[]
  namespaces : Array DescribeNamespaceRequest := #[]
  descriptions : Array DescribeRequest := #[]
  cancellations : Array CancelRequest := #[]
  terminations : Array TerminateRequest := #[]
  resets : Array ResetRequest := #[]
  deletes : Array DeleteRequest := #[]
  pauses : Array PauseRequest := #[]
  unpauses : Array UnpauseRequest := #[]
  optionUpdates : Array UpdateOptionsRequest := #[]
  signals : Array SignalRequest := #[]
  signalWithStarts : Array SignalWithStartRequest := #[]
  lists : Array ListRequest := #[]
  listCancellations : Array Grpc.Cancellation := #[]
  counts : Array CountRequest := #[]
  countCancellations : Array Grpc.Cancellation := #[]
  queries : Array QueryRequest := #[]
  queryCancellations : Array Grpc.Cancellation := #[]
  histories : Array HistoryRequest := #[]
  reverseHistories : Array ReverseHistoryRequest := #[]

private structure Harness where
  captured : IO.Ref Captured
  startResponse : IO.Ref StartResponse
  signalWithStartResponse : IO.Ref SignalWithStartResponse
  resetResponse : IO.Ref ResetResponse
  namespaceResponse : IO.Ref DescribeNamespaceResponse
  describeResponse : IO.Ref DescribeResponse
  listResponse : IO.Ref ListResponse
  countResponse : IO.Ref CountResponse
  queryResponse : IO.Ref QueryResponse
  historyResponse : IO.Ref HistoryResponse
  reverseHistoryResponse : IO.Ref ReverseHistoryResponse

private structure UpdateWithStartCaptured where
  calls : Array CallShape := #[]
  requests : Array UpdateWithStartRequest := #[]
  cancellations : Array Grpc.Cancellation := #[]

private structure UpdateWithStartHarness where
  captured : IO.Ref UpdateWithStartCaptured
  result : IO.Ref
    (Except Grpc.CallError UpdateWithStartResponse)

private def systemInfoBytes (supported : Bool) : Except Grpc.CallError ByteArray :=
  _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.encode {
    capabilities := some { sdk_metadata := supported }
  } |>.mapError fun _ => .responseDecoding

private def Harness.client (h : Harness) : Client :=
  Client.ofTrustedInvoker {
    invoke := fun method encode decode deadline cancellation request => do
      h.captured.modify fun state => {
        state with calls := state.calls.push {
          path := method.path
          deadlineSeconds := deadline.map (·.seconds)
          cancellation := cancellation.isSome
        }
      }
      let encodedRequest ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.startWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  starts := state.starts.push decoded
                  startCancellations := match cancellation with
                    | some signal => state.startCancellations.push signal
                    | none => state.startCancellations
                }
              match cancellation with
              | some signal => Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode
                  (← h.startResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.getSystemInfoMethod then
          pure (systemInfoBytes true)
        else if method == Temporal.Proto.respondWorkflowTaskFailedMethod then
          let .ok failed :=
              _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.decode
                encodedRequest | return .error .requestEncoding
          unless failed.task_token == "eager-token".toUTF8 && cancellation.isNone do
            return .error .requestEncoding
          pure (.ok ByteArray.empty)
        else if method == Temporal.Proto.describeNamespaceMethod then
          match
              _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with namespaces := state.namespaces.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode
                  (← h.namespaceResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.describeWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with descriptions := state.descriptions.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse.encode
                  (← h.describeResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.requestCancelWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with cancellations := state.cancellations.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse.encode
                  {})
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.terminateWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with terminations := state.terminations.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionResponse.encode
                  {})
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.resetWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with resets := state.resets.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionResponse.encode
                  (← h.resetResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.deleteWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with deletes := state.deletes.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionResponse.encode
                  {})
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.pauseWorkflowExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionRequest.decode
              encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with pauses := state.pauses.push decoded }
              pure <| _root_.temporal.api.workflowservice.v1.PauseWorkflowExecutionResponse.encode {}
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.unpauseWorkflowExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionRequest.decode
              encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with unpauses := state.unpauses.push decoded }
              pure <| _root_.temporal.api.workflowservice.v1.UnpauseWorkflowExecutionResponse.encode {}
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.updateWorkflowExecutionOptionsMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsRequest.decode
              encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with optionUpdates := state.optionUpdates.push decoded }
              pure <| _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsResponse.encode {
                  workflow_execution_options := decoded.workflow_execution_options
                }
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.signalWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with signals := state.signals.push decoded }
              pure <|
                (_root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse.encode
                  {})
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.signalWithStartWorkflowExecutionMethod then
          match
              _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  signalWithStarts := state.signalWithStarts.push decoded
                }
              pure <|
                (_root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse.encode
                  (← h.signalWithStartResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.listWorkflowExecutionsMethod then
          match
              _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  lists := state.lists.push decoded
                  listCancellations := match cancellation with
                    | some signal => state.listCancellations.push signal
                    | none => state.listCancellations
                }
              match cancellation with
              | some signal => Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse.encode
                  (← h.listResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.countWorkflowExecutionsMethod then
          match
              _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  counts := state.counts.push decoded
                  countCancellations := match cancellation with
                    | some signal => state.countCancellations.push signal
                    | none => state.countCancellations
                }
              match cancellation with
              | some signal => Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsResponse.encode
                  (← h.countResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.queryWorkflowMethod then
          match
              _root_.temporal.api.workflowservice.v1.QueryWorkflowRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  queries := state.queries.push decoded
                  queryCancellations := match cancellation with
                    | some signal => state.queryCancellations.push signal
                    | none => state.queryCancellations
                }
              match cancellation with
              | some signal => Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.QueryWorkflowResponse.encode
                  (← h.queryResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.getWorkflowExecutionHistoryMethod then
          match
              _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with histories := state.histories.push decoded }
              match cancellation with
              | some signal =>
                  Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.encode
                  (← h.historyResponse.get))
                |>.mapError fun _ => .responseDecoding
        else if method ==
            Temporal.Proto.getWorkflowExecutionHistoryReverseMethod then
          match
              _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseRequest.decode
                encodedRequest with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              h.captured.modify fun state =>
                { state with
                  reverseHistories := state.reverseHistories.push decoded }
              match cancellation with
              | some signal => Grpc.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryReverseResponse.encode
                  (← h.reverseHistoryResponse.get))
                |>.mapError fun _ => .responseDecoding
        else
          pure (Except.error .actionFailed)
      match response with
      | .error error => pure (.error error)
      | .ok bytes =>
          pure <| (decode bytes).mapError fun _ => .responseDecoding
  }

private def harness : IO Harness := do
  let captured ← IO.mkRef ({} : Captured)
  let startResponse ← IO.mkRef ({
    run_id := "run-7"
    first_execution_run_id := "run-7"
    started := true
    status := Temporal.Proto.workflowExecutionStatusRunning
  } : StartResponse)
  let signalWithStartResponse ← IO.mkRef ({
    run_id := "run-signal-with-start"
  } : SignalWithStartResponse)
  let resetResponse ← IO.mkRef ({ run_id := "run-reset" } : ResetResponse)
  let namespaceResponse ← IO.mkRef ({
    namespace_info := some {
      name := "default"
      id := "00000000-0000-0000-0000-000000000007"
    }
  } : DescribeNamespaceResponse)
  let describeResponse ← IO.mkRef ({
    workflow_execution_info := some {
      execution := some {
        workflow_id := "workflow-7"
        run_id := "run-7"
      }
      status := Temporal.Proto.workflowExecutionStatusRunning
      first_run_id := "run-7"
    }
  } : DescribeResponse)
  let historyResponse ← IO.mkRef ({} : HistoryResponse)
  let reverseHistoryResponse ← IO.mkRef ({} : ReverseHistoryResponse)
  let listResponse ← IO.mkRef ({} : ListResponse)
  let countResponse ← IO.mkRef ({} : CountResponse)
  let queryResponse ← IO.mkRef ({
    query_result := some {}
  } : QueryResponse)
  pure {
    captured
    startResponse
    signalWithStartResponse
    resetResponse
    namespaceResponse
    describeResponse
    listResponse
    countResponse
    queryResponse
    historyResponse
    reverseHistoryResponse
  }

private def updateWithStartHarness
    (result : Except Grpc.CallError UpdateWithStartResponse) :
    IO UpdateWithStartHarness := do
  let captured ← IO.mkRef ({} : UpdateWithStartCaptured)
  let result ← IO.mkRef result
  pure { captured, result }

private def UpdateWithStartHarness.client
    (h : UpdateWithStartHarness) : Client :=
  Client.ofTrustedInvoker {
    invoke := fun method encode decode deadline cancellation request => do
      h.captured.modify fun state => {
        state with calls := state.calls.push {
          path := method.path
          deadlineSeconds := deadline.map (·.seconds)
          cancellation := cancellation.isSome
        }
      }
      let encodedRequest ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let decodedRequest ← match
          _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest.decode
            encodedRequest with
        | .ok request => pure request
        | .error _ => return .error .requestEncoding
      h.captured.modify fun state => {
        state with
          requests := state.requests.push decodedRequest
          cancellations := match cancellation with
            | some signal => state.cancellations.push signal
            | none => state.cancellations
      }
      match ← h.result.get with
      | .error error => pure (.error error)
      | .ok response =>
          match
              _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse.encode
                response with
          | .error _ => pure (.error .responseDecoding)
          | .ok bytes =>
              pure <| (decode bytes).mapError fun _ => .responseDecoding
  }

private def encodeStart (value : StartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode StartWorkflowExecutionRequest"

private def encodeSignalWithStart
    (value : SignalWithStartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ =>
      fail "could not encode SignalWithStartWorkflowExecutionRequest"

private def encodeDescribeNamespace
    (value : DescribeNamespaceRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode DescribeNamespaceRequest"

private def testDescribeNamespaceWireNumbers : IO Unit := do
  let request ← encodeDescribeNamespace {
    «namespace» := "default"
    weak_consistency := false
  }
  expect (request == ByteArray.mk #[
    0x0a, 0x07, 0x64, 0x65, 0x66, 0x61, 0x75, 0x6c, 0x74
  ]) "DescribeNamespace request did not encode namespace at field 1"
  let response ← match
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
        namespace_info := some {
          name := "default"
          id := "00000000-0000-0000-0000-000000000007"
        }
      } with
    | .ok bytes => pure bytes
    | .error _ => fail "could not encode DescribeNamespaceResponse"
  expect (response == ByteArray.mk #[
    0x0a, 0x2f,
    0x0a, 0x07, 0x64, 0x65, 0x66, 0x61, 0x75, 0x6c, 0x74,
    0x32, 0x24,
    0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30,
    0x2d,
    0x30, 0x30, 0x30, 0x30,
    0x2d,
    0x30, 0x30, 0x30, 0x30,
    0x2d,
    0x30, 0x30, 0x30, 0x30,
    0x2d,
    0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30,
    0x30, 0x30, 0x30, 0x37
  ]) "DescribeNamespace response did not encode name=1 and id=6"

private def encodeCancel (value : CancelRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode RequestCancelWorkflowExecutionRequest"

private def encodeTerminate (value : TerminateRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode TerminateWorkflowExecutionRequest"

private def encodeSignal (value : SignalRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode SignalWorkflowExecutionRequest"

private def encodeQuery (value : QueryRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.QueryWorkflowRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode QueryWorkflowRequest"

private def encodeDescribe (value : DescribeRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode DescribeWorkflowExecutionRequest"

private def encodeHistory (value : HistoryRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode GetWorkflowExecutionHistoryRequest"

private def encodeList (value : ListRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode ListWorkflowExecutionsRequest"

private def encodeCount (value : CountRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode CountWorkflowExecutionsRequest"

private def encodeUpdateWithStart
    (value : UpdateWithStartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode ExecuteMultiOperationRequest"

private def encodeUpdateWithStartResponse
    (value : UpdateWithStartResponse) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode ExecuteMultiOperationResponse"

private def encodeMultiOperationFailure
    (value : MultiOperationFailure) : IO ByteArray :=
  match
      _root_.temporal.api.errordetails.v1.MultiOperationExecutionFailure.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode MultiOperationExecutionFailure"

private def encodeRichStatus
    (value : _root_.google.rpc.Status) : IO ByteArray :=
  match _root_.google.rpc.Status.encode value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode google.rpc.Status"

private def startRequest : StartRequest := {
  «namespace» := "default"
  workflow_id := "workflow-7"
  workflow_type := some { name := exampleWorkflowType }
  task_queue := some {
    name := "client-instance"
    kind := Temporal.Proto.taskQueueKindNormal
    normal_name := "normalized"
  }
  input := some {
    payloads := #[{
      metadata := {}
      data := "41".toUTF8
    }]
  }
  workflow_execution_timeout := some { seconds := 3600 }
  workflow_run_timeout := some { seconds := 1800 }
  workflow_task_timeout := some { seconds := 10 }
  retry_policy := some {
    initial_interval := some { seconds := 1 }
    backoff_coefficient := 2.0
    maximum_interval := some { seconds := 10 }
    maximum_attempts := 4
    non_retryable_error_types := #["Fatal"]
  }
  memo := some { fields := {} }
  search_attributes := some { indexed_fields := {} }
  header := some { fields := {} }
  identity := "client-instance"
  request_id := "request-7"
  workflow_id_reuse_policy :=
    Temporal.Proto.workflowIdReuseAllowDuplicate
  request_eager_execution := false
  workflow_start_delay := some { seconds := 5 }
  completion_callbacks := #[{
    variant := some (.nexus { url := "https://callbacks.example.test/start" })
  }]
  user_metadata := some {}
  links := #[{
    variant := some (.workflow {
      «namespace» := "default"
      workflow_id := "linked-workflow"
      run_id := "linked-run"
    })
  }]
  versioning_override := some { override := some (.auto_upgrade true) }
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
  priority := some {
    priority_key := 2
    fairness_key := "tenant"
    fairness_weight := 1.5
  }
  time_skipping_config := some {
    enabled := true
    max_session_skip_count := 3
  }
}

private def cancelRequest : CancelRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  identity := "client-instance"
  request_id := "cancel-7"
  first_execution_run_id := "run-7"
  reason := "caller requested cancellation"
}

private def terminateRequest : TerminateRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
  }
  reason := "operator requested termination"
  identity := "client-instance"
  first_execution_run_id := "run-7"
}

private def resetRequest : ResetRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  reason := "operator requested reset"
  workflow_task_finish_event_id := 42
  request_id := "reset-7"
  reset_reapply_exclude_types := #[.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL]
  identity := "client-instance"
}

private def deleteRequest : DeleteRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
}

private def pauseRequest : PauseRequest := {
  «namespace» := "default"
  workflow_id := "workflow-7"
  run_id := "run-7"
  identity := "client-instance"
  reason := "maintenance"
  request_id := "pause-request"
}

private def unpauseRequest : UnpauseRequest := {
  «namespace» := "default"
  workflow_id := "workflow-7"
  run_id := "run-7"
  identity := "client-instance"
  reason := "maintenance complete"
  request_id := "unpause-request"
}

private def updateOptionsRequest : UpdateOptionsRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  workflow_execution_options := some {
    priority := some { priority_key := 7 }
  }
  update_mask := some { paths := #["priority"] }
  identity := "client-instance"
}

private def signalRequest : SignalRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  signal_name := exampleSignal
  input := some {
    payloads := #[{
      metadata := ({} : Std.HashMap String ByteArray).insert
        "encoding" "json/plain".toUTF8
      data := "\"signal-input-7\"".toUTF8
    }]
  }
  identity := "client-instance"
  request_id := "signal-7"
  header := some {}
}

private def signalWithStartRequest : SignalWithStartRequest := {
  «namespace» := "default"
  workflow_id := "workflow-signal-with-start"
  workflow_type := startRequest.workflow_type
  task_queue := startRequest.task_queue
  input := startRequest.input
  workflow_execution_timeout := startRequest.workflow_execution_timeout
  workflow_run_timeout := startRequest.workflow_run_timeout
  workflow_task_timeout := startRequest.workflow_task_timeout
  identity := "client-instance"
  request_id := "signal-with-start-7"
  workflow_id_reuse_policy := Temporal.Proto.workflowIdReuseAllowDuplicate
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictUseExisting
  signal_name := exampleSignal
  signal_input := signalRequest.input
  retry_policy := startRequest.retry_policy
  cron_schedule := "0 12 * * *"
  memo := startRequest.memo
  search_attributes := startRequest.search_attributes
  header := startRequest.header
  user_metadata := startRequest.user_metadata
  links := startRequest.links
  versioning_override := startRequest.versioning_override
  priority := startRequest.priority
  time_skipping_config := startRequest.time_skipping_config
}

private def queryRequest : QueryRequest := {
  «namespace» := "default"
  execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  query := some {
    query_type := "state"
    query_args := some {
      payloads := #[{
        metadata := ({} : Std.HashMap String ByteArray).insert
          "encoding" "json/plain".toUTF8
        data := "\"query-input-7\"".toUTF8
      }]
    }
  }
  query_reject_condition := Temporal.Proto.queryRejectConditionNone
}

private def listRequest (token : ByteArray := {}) : ListRequest := {
  «namespace» := "default"
  page_size := 2
  next_page_token := token
  query := "WorkflowType = 'ExampleWorkflow'"
}

private def countRequest : CountRequest := {
  «namespace» := "default"
  query := "GROUP BY ExecutionStatus"
}

private def testQueryWireNumbers : IO Unit := do
  let request ← encodeQuery {
    «namespace» := "default"
    execution := some {
      workflow_id := "workflow-7"
      run_id := "run-7"
    }
    query := some { query_type := "state" }
    query_reject_condition := Temporal.Proto.queryRejectConditionNone
  }
  expect (request == ByteArray.mk #[
    0x0a, 0x07, 0x64, 0x65, 0x66, 0x61, 0x75, 0x6c, 0x74,
    0x12, 0x13,
      0x0a, 0x0a,
        0x77, 0x6f, 0x72, 0x6b, 0x66, 0x6c, 0x6f, 0x77, 0x2d, 0x37,
      0x12, 0x05, 0x72, 0x75, 0x6e, 0x2d, 0x37,
    0x1a, 0x07, 0x0a, 0x05, 0x73, 0x74, 0x61, 0x74, 0x65,
    0x20, 0x01
  ]) "Query request field numbers or exact-run selector changed"

  let answered ← match
      _root_.temporal.api.workflowservice.v1.QueryWorkflowResponse.encode {
        query_result := some {}
      } with
    | .ok bytes => pure bytes
    | .error _ => fail "could not encode answered QueryWorkflowResponse"
  expect (answered == ByteArray.mk #[0x0a, 0x00])
    "Query result did not encode at response field 1"

  let rejected ← match
      _root_.temporal.api.workflowservice.v1.QueryWorkflowResponse.encode {
        query_rejected := some {
          status := Temporal.Proto.workflowExecutionStatusTerminated
        }
      } with
    | .ok bytes => pure bytes
    | .error _ => fail "could not encode rejected QueryWorkflowResponse"
  expect (rejected == ByteArray.mk #[0x12, 0x02, 0x08, 0x05])
    "Query rejection did not encode at response field 2"

private def describeRequest : DescribeRequest := {
  «namespace» := "default"
  execution := some {
    workflow_id := "workflow-7"
  }
}

private def historyRequest (token : ByteArray := {}) : HistoryRequest := {
  «namespace» := "default"
  execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  maximum_page_size := 1
  next_page_token := token
  wait_new_event := true
  history_event_filter_type := Temporal.Proto.historyCloseEventFilter
  skip_archival := true
}

private def resultPayloads : Payloads := {
  payloads := #[{
    metadata := {}
    data := "terminal-result".toUTF8
  }]
}

private def updateWithStartWorkflowId : String :=
  "workflow-update-with-start"

private def updateWithStartRunId : String :=
  "run-update-with-start"

private def updateWithStartUpdateId : String :=
  "update-with-start-7"

private def updateWithStartStartRequest : StartRequest := {
  «namespace» := "default"
  workflow_id := updateWithStartWorkflowId
  workflow_type := some { name := exampleWorkflowType }
  task_queue := some {
    name := "client-instance"
    kind := Temporal.Proto.taskQueueKindNormal
  }
  input := some { payloads := #[] }
  identity := "client-instance"
  request_id := "start-with-update-7"
  workflow_id_reuse_policy := Temporal.Proto.workflowIdReuseAllowDuplicate
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
}

private def updateWithStartUpdateRequest : UpdateRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := updateWithStartWorkflowId
  }
  wait_policy := some {
    lifecycle_stage := Temporal.Proto.updateLifecycleStageAccepted
  }
  request := some {
    «meta» := some {
      update_id := updateWithStartUpdateId
      identity := "client-instance"
    }
    input := some {
      name := "set-status"
      args := some { payloads := #[] }
    }
    request_id := "update-request-7"
  }
}

private def updateWithStartRequest : UpdateWithStartRequest := {
  «namespace» := "default"
  operations := #[
    { operation := some (.start_workflow updateWithStartStartRequest) },
    { operation := some (.update_workflow updateWithStartUpdateRequest) },
  ]
  resource_id := updateWithStartWorkflowId
}

private def updateWithStartStartResponse : StartResponse := {
  run_id := updateWithStartRunId
  first_execution_run_id := updateWithStartRunId
  started := true
  status := Temporal.Proto.workflowExecutionStatusRunning
}

private def updateWithStartUpdateResponse
    (workflowId : String := updateWithStartWorkflowId)
    (runId : String := updateWithStartRunId)
    (updateId : String := updateWithStartUpdateId)
    (stage := Temporal.Proto.updateLifecycleStageAccepted)
    (outcome : Option _root_.temporal.api.update.v1.Outcome := none) :
    UpdateResponse := {
  update_ref := some {
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    update_id := updateId
  }
  stage
  outcome
}

private def updateWithStartStartEnvelope :
    _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse.Response := {
  response := some (.start_workflow updateWithStartStartResponse)
}

private def updateWithStartUpdateEnvelope
    (response : UpdateResponse := updateWithStartUpdateResponse) :
    _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationResponse.Response := {
  response := some (.update_workflow response)
}

private def acceptedUpdateWithStartResponse : UpdateWithStartResponse := {
  responses := #[
    updateWithStartStartEnvelope,
    updateWithStartUpdateEnvelope,
  ]
}

private def completedUpdateWithStartResponse : UpdateWithStartResponse := {
  responses := #[
    updateWithStartStartEnvelope,
    updateWithStartUpdateEnvelope (updateWithStartUpdateResponse
      (stage := Temporal.Proto.updateLifecycleStageCompleted)
      (outcome := some { value := some (.success resultPayloads) })),
  ]
}

private def actualOperationFailure : MultiOperationStatus := {
  code := 3
  «message» := "invalid atomic Start request"
}

private def abortedOperationFailure : MultiOperationStatus := {
  code := 10
  «message» := "operation aborted"
  details := #[{
    type_url := WorkflowClient.multiOperationAbortedTypeUrl
    value := ByteArray.mk #[]
  }]
}

private def canonicalMultiOperationFailure : MultiOperationFailure := {
  statuses := #[actualOperationFailure, abortedOperationFailure]
}

private def richMultiOperationFailure
    (failure : MultiOperationFailure)
    (code : Int32 := 3) : IO ByteArray := do
  let payload ← encodeMultiOperationFailure failure
  encodeRichStatus {
    code
    «message» := "atomic Start-plus-Update rejected"
    details := #[{
      type_url := WorkflowClient.multiOperationFailureTypeUrl
      value := payload
    }]
  }

private def completedEvent : HistoryEvent := {
  event_id := 23
  event_type := Temporal.Proto.eventWorkflowExecutionCompleted
  attributes := some (.workflow_execution_completed_event_attributes {
    result := some resultPayloads
    workflow_task_completed_event_id := 22
  })
}

private def startHistoryRequest : HistoryRequest := {
  «namespace» := "default"
  execution := some {
    workflow_id := "workflow-7"
    run_id := "run-7"
  }
  maximum_page_size := 1
  wait_new_event := false
  history_event_filter_type :=
    _root_.temporal.api.enums.v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED
}

private def startedEvent : HistoryEvent := {
  event_id := 1
  event_type := Temporal.Proto.eventWorkflowExecutionStarted
  user_metadata := startRequest.user_metadata
  links := startRequest.links
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := startRequest.workflow_type
    task_queue := startRequest.task_queue
    input := startRequest.input
    workflow_execution_timeout := startRequest.workflow_execution_timeout
    workflow_run_timeout := startRequest.workflow_run_timeout
    workflow_task_timeout := startRequest.workflow_task_timeout
    retry_policy := startRequest.retry_policy
    cron_schedule := startRequest.cron_schedule
    first_workflow_task_backoff := startRequest.workflow_start_delay
    memo := startRequest.memo
    search_attributes := startRequest.search_attributes
    header := startRequest.header
    completion_callbacks := startRequest.completion_callbacks
    versioning_override := startRequest.versioning_override
    priority := startRequest.priority
    time_skipping_config := startRequest.time_skipping_config
    original_execution_run_id := "run-7"
    identity := startRequest.identity
    first_execution_run_id := "run-7"
    attempt := 1
  })
}

private def firstWorkflowTaskScheduledEvent : HistoryEvent := {
  event_id := 2
  event_type := Temporal.Proto.eventWorkflowTaskScheduled
  attributes := some (.workflow_task_scheduled_event_attributes {})
}

private def testStartOwnershipEvidence : IO Unit := do
  let h ← harness
  h.describeResponse.set {
    workflow_execution_info := some {
      execution := some {
        workflow_id := "workflow-7"
        run_id := "run-7"
      }
      status := Temporal.Proto.workflowExecutionStatusRunning
      first_run_id := "run-7"
    }
    workflow_extended_info := some {
      request_id_infos :=
        ({} :
          Std.HashMap String
            _root_.temporal.api.workflow.v1.RequestIdInfo)
          |>.insert "request-7" {
            event_type := Temporal.Proto.eventWorkflowExecutionStarted
            event_id := 1
          }
          |>.insert "buffered-request" {
            event_type := Temporal.Proto.eventWorkflowExecutionStarted
            event_id := -1
            buffered := true
          }
    }
  }
  let description ← match ← WorkflowClient.describeDetailed
      (Harness.client h) describeRequest with
    | .ok description => pure description
    | .error error =>
        fail s!"request-ID evidence Describe failed: {repr error}"
  expect (description.hasStartedRequest "request-7")
    "Describe lost the exact unbuffered Start request-ID evidence"
  expect (!description.hasStartedRequest "buffered-request")
    "buffered request-ID evidence was treated as a committed Start"
  expect (!description.hasStartedRequest "different-request")
    "Describe fabricated request-ID ownership"

  h.historyResponse.set {
    history := some {
      events := #[startedEvent, firstWorkflowTaskScheduledEvent]
    }
  }
  let evidence ← match ← WorkflowClient.getStartEvidence
      (Harness.client h) startHistoryRequest with
    | .ok evidence => pure evidence
    | .error error => fail s!"start-event evidence failed: {repr error}"
  expect (evidence.event_id == 1 &&
      evidence.event_type == Temporal.Proto.eventWorkflowExecutionStarted)
    "start evidence changed the canonical History event identity"
  let some (.workflow_execution_started_event_attributes attributes) :=
      evidence.attributes
    | fail "start evidence omitted canonical Started attributes"
  match attributes.workflow_type with
  | some workflowType =>
      expectEq workflowType.name exampleWorkflowType
        "start evidence lost the workflow type"
  | none => fail "start evidence omitted the workflow type"
  match attributes.task_queue with
  | some taskQueue =>
      expectEq taskQueue.name "client-instance"
        "start evidence lost the task queue"
  | none => fail "start evidence omitted the task queue"
  match attributes.input with
  | some input =>
      expectEq input.payloads.size 1
        "start evidence lost the input"
  | none => fail "start evidence omitted the input"
  expect (attributes.workflow_execution_timeout.map (·.seconds) == some 3600 &&
      attributes.workflow_run_timeout.map (·.seconds) == some 1800 &&
      attributes.workflow_task_timeout.map (·.seconds) == some 10)
    "start evidence lost configured Workflow timeouts"
  let some retryPolicy := attributes.retry_policy
    | fail "start evidence omitted the RetryPolicy"
  expect (retryPolicy.initial_interval.map (·.seconds) == some 1 &&
      retryPolicy.maximum_interval.map (·.seconds) == some 10 &&
      retryPolicy.backoff_coefficient == 2.0 &&
      retryPolicy.maximum_attempts == 4)
    "start evidence changed the RetryPolicy"
  expect (attributes.cron_schedule.isEmpty &&
      attributes.first_workflow_task_backoff.map (·.seconds) == some 5 &&
      attributes.memo.isSome && attributes.search_attributes.isSome &&
      attributes.header.isSome)
    "start evidence lost timing or payload policy"
  expect (attributes.completion_callbacks.size == 1 &&
      evidence.user_metadata.isSome && evidence.links.size == 1 &&
      attributes.versioning_override.isSome && attributes.priority.isSome &&
      attributes.time_skipping_config.isSome)
    "start evidence lost callback, metadata, Link, or routing policy"
  expectEq attributes.original_execution_run_id "run-7"
    "start evidence lost the original run"
  expectEq attributes.identity startRequest.identity
    "start evidence lost the starter identity"
  expectEq attributes.first_execution_run_id "run-7"
    "start evidence lost the first-run fence"
  expectEq attributes.attempt 1
    "start evidence accepted a non-initial attempt"

  let captured ← h.captured.get
  expectEq captured.calls.size 2
    "ownership evidence issued the wrong RPC count"
  let some describeCall := captured.calls[0]?
    | fail "ownership evidence lost the Describe call"
  let some historyCall := captured.calls[1]?
    | fail "ownership evidence lost the history call"
  expect (!describeCall.cancellation && !historyCall.cancellation)
    "ownership evidence unexpectedly installed local cancellation"
  expectEq describeCall.deadlineSeconds none
    "ownership Describe unexpectedly installed a deadline"
  expectEq historyCall.deadlineSeconds (some 70)
    "start-event evidence deadline policy changed"
  expectEq captured.histories.size 1
    "start evidence did not issue one exact history request"
  expect ((← encodeHistory captured.histories[0]!) ==
    (← encodeHistory startHistoryRequest))
    "start evidence history selector changed"

  let rawHistory ← match _root_.temporal.api.history.v1.History.encode {
      events := #[startedEvent, firstWorkflowTaskScheduledEvent]
    } with
  | .ok rawHistory => pure rawHistory
  | .error _ => fail "could not encode raw start-evidence history"
  h.historyResponse.set {
    raw_history := #[{
      encoding_type := Temporal.Proto.encodingTypeProto3
      data := rawHistory
    }]
  }
  match ← WorkflowClient.getStartEvidence
      (Harness.client h) startHistoryRequest with
  | .ok evidence =>
      expect (evidence.event_id == 1 &&
          evidence.event_type == Temporal.Proto.eventWorkflowExecutionStarted)
        "raw history batch changed event-1 Start evidence"
  | .error error =>
      fail s!"raw batched start-event evidence failed: {repr error}"

  h.historyResponse.set {
    history := some { events := #[{ startedEvent with event_id := 2 }] }
  }
  match ← WorkflowClient.getStartEvidence
      (Harness.client h) startHistoryRequest with
  | .error .invalidHistoryResponse => pure ()
  | _ => fail "a non-initial history event was accepted as Start evidence"

private def testCancellableStartDuringConnect : IO Unit := do
  let .ok endpoint := Grpc.Endpoint.parse "http://127.0.0.1:7233"
    | fail "invalid test endpoint"
  let entered : IO.Promise Unit ← IO.Promise.new
  let release : IO.Promise Unit ← IO.Promise.new
  let dependencies := Grpc.ManagedChannel.Dependencies.production
  let channel ← Grpc.ManagedChannel.createWith { dependencies with
      connector := { dependencies.connector with
        connect := fun _ _ => do
          entered.resolve ()
          discard <| IO.wait release.result?
          pure .failed }
    } { endpoint }
  try
    let .ok storage := Temporal.ExternalStorage.Config.create #[]
      | fail "could not configure payload storage"
    let .ok client := (Client.ofManagedChannel channel).withExternalStorage storage {}
      | fail "could not decorate the lazy client"
    let cancellation ← Grpc.Cancellation.create
    let caller ← IO.asTask (WorkflowClient.startWithCancellation client cancellation startRequest)
      .dedicated
    discard <| IO.wait entered.result?
    cancellation.cancel
    -- Keep the connector blocked until the caller returns. A setup deadline
    -- would report localDeadlineExceeded instead of ownerCancelled.
    match ← IO.wait caller with
    | .ok (.error (.transport .ownerCancelled)) => pure ()
    | .ok (.error error) => fail s!"lazy Start lost cancellation: {repr error}"
    | _ => fail "lazy Start did not return caller cancellation"
  finally
    release.resolve ()
    let .ok () ← channel.close | fail "could not join the blocked connector"

private def testCancellableStartCapability : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let ordinary ← match ← WorkflowClient.start client startRequest with
    | .ok outcome => pure outcome
    | .error error => fail s!"ordinary Start failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  expect (!(← cancellation.isCancelled))
    "fresh Start cancellation was already resolved"
  let cancellable ← match ←
      client.service.startWithCancellation cancellation startRequest with
    | .ok outcome => pure outcome
    | .error error => fail s!"cancellable Start failed: {repr error}"
  expectEq cancellable ordinary
    "cancellable Start changed successful response validation or mapping"
  expect (← cancellation.isCancelled)
    "the transport did not resolve the cancellable Start capability"

  let captured ← h.captured.get
  expectEq captured.calls #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"
      deadlineSeconds := none
      cancellation := true
    }
  ] "ordinary and cancellable Start transport policy changed"
  expectEq captured.starts.size 2
    "ordinary and cancellable Start did not each issue one request"
  let expectedBytes ← encodeStart startRequest
  expect ((← encodeStart captured.starts[0]!) == expectedBytes)
    "ordinary Start changed the encoded request"
  expect ((← encodeStart captured.starts[1]!) == expectedBytes)
    "cancellable Start changed the encoded request"
  expectEq captured.startCancellations.size 1
    "Start transport observed the wrong cancellation count"
  let some observedCancellation := captured.startCancellations[0]?
    | fail "Start transport lost the captured cancellation capability"
  expect (← Grpc.Cancellation.same
      observedCancellation cancellation)
    "Start transport received a different cancellation capability"

private def testFullHistoryPageNormalization : IO Unit := do
  let h ← harness
  let raw ← match _root_.temporal.api.history.v1.History.encode {
      events := #[startedEvent, firstWorkflowTaskScheduledEvent]
    } with
    | .ok bytes => pure bytes
    | .error error => fail s!"could not encode raw History page: {repr error}"
  let nextToken := ByteArray.mk #[4, 2]
  h.historyResponse.set {
    raw_history := #[{
      encoding_type := Temporal.Proto.encodingTypeProto3
      data := raw
    }]
    next_page_token := nextToken
  }
  let cancellation ← Grpc.Cancellation.create
  let request : HistoryRequest := {
    startHistoryRequest with
    maximum_page_size := 50
    history_event_filter_type := Temporal.Proto.historyAllEventFilter
  }
  let page ← match ← WorkflowClient.getHistoryPage
      (Harness.client h) cancellation request with
    | .ok page => pure page
    | .error error => fail s!"full History page failed: {repr error}"
  expect (page.events.map (·.event_id) == #[1, 2] &&
      page.nextPageToken == nextToken)
    "full History page changed raw protobuf event or token order"
  expect (← cancellation.isCancelled)
    "full History page lost the caller cancellation capability"
  let captured ← h.captured.get
  expect (captured.calls == #[{
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory"
      deadlineSeconds := none
      cancellation := true
    }] && captured.histories.size == 1)
    "full History page changed its transport policy or call count"
  expect ((← encodeHistory captured.histories[0]!) == (← encodeHistory request))
    "full History page changed the canonical request"

private def testReverseHistoryPageTransport : IO Unit := do
  let h ← harness
  let nextToken := ByteArray.mk #[6, 5, 4]
  h.reverseHistoryResponse.set {
    history := some { events := #[
      { event_id := 9 }, { event_id := 8 }
    ] }
    next_page_token := nextToken
  }
  let cancellation ← Grpc.Cancellation.create
  let request : ReverseHistoryRequest := {
    «namespace» := "default"
    execution := some {
      workflow_id := "workflow-reverse"
      run_id := "run-reverse"
    }
    maximum_page_size := 27
    next_page_token := ByteArray.mk #[1, 2]
  }
  let page ← match ← WorkflowClient.getReverseHistoryPage
      (Harness.client h) cancellation request with
    | .ok page => pure page
    | .error error => fail s!"reverse History page failed: {repr error}"
  expect (page.events.map (·.event_id) == #[9, 8] &&
      page.nextPageToken == nextToken)
    "reverse History changed canonical event or token order"
  expect (← cancellation.isCancelled)
    "reverse History lost the caller cancellation capability"
  let captured ← h.captured.get
  expect (captured.calls == #[{
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistoryReverse"
      deadlineSeconds := none
      cancellation := true
    }] && captured.reverseHistories.size == 1)
    "reverse History changed its transport policy or call count"
  let observed := captured.reverseHistories[0]!
  expect (observed.«namespace» == "default" &&
      observed.maximum_page_size == 27 &&
      observed.next_page_token == ByteArray.mk #[1, 2] &&
      observed.execution.any fun execution =>
        execution.workflow_id == "workflow-reverse" &&
          execution.run_id == "run-reverse")
    "reverse History changed the canonical request"

private def testCancellableStartFailureParity : IO Unit := do
  let h ← harness
  h.startResponse.set { run_id := "" }
  let ordinaryInvalid ←
    WorkflowClient.start (Harness.client h) startRequest
  let invalidCancellation ← Grpc.Cancellation.create
  let cancellableInvalid ← WorkflowClient.startWithCancellation
    (Harness.client h) invalidCancellation startRequest
  match ordinaryInvalid, cancellableInvalid with
  | .error .invalidStartResponse, .error .invalidStartResponse => pure ()
  | ordinary, cancellable =>
      fail (s!"Start response validation diverged: ordinary={repr ordinary}, " ++
        s!"cancellable={repr cancellable}")

  h.startResponse.set {
    run_id := "run-fresh"
    first_execution_run_id := "different-first-run"
    started := true
  }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .error .invalidStartResponse => pure ()
  | other =>
      fail s!"contradictory fresh-Start evidence was accepted: {repr other}"

  let expected := Grpc.Status.error .resourceExhausted "Temporal overloaded"
  let seen ← IO.mkRef
    (#[] : Array (Option Grpc.Cancellation))
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ cancellation _ => do
      seen.modify fun values => values.push cancellation
      pure (.error (.rpc expected))
  }
  let ordinaryPeer ← WorkflowClient.start peer startRequest
  let peerCancellation ← Grpc.Cancellation.create
  let cancellablePeer ← WorkflowClient.startWithCancellation
    peer peerCancellation startRequest
  match ordinaryPeer, cancellablePeer with
  | .error ordinaryError, .error cancellableError =>
      expectEq ordinaryError.peerStatus? (some expected)
        "ordinary Start lost the exact peer status"
      expectEq cancellableError.peerStatus? (some expected)
        "cancellable Start changed peer-error mapping"
  | ordinary, cancellable =>
      fail (s!"Start peer-error mapping diverged: ordinary={repr ordinary}, " ++
        s!"cancellable={repr cancellable}")
  let observed ← seen.get
  expectEq observed.size 2 "peer transport observed the wrong Start count"
  expect observed[0]!.isNone
    "ordinary Start unexpectedly installed cancellation on peer failure"
  let some observedCancellation := observed[1]!
    | fail "cancellable Start omitted cancellation on peer failure"
  expect (← Grpc.Cancellation.same
      observedCancellation peerCancellation)
    "peer-error transport received a different cancellation capability"

  let defaultService : Service := {
    start := fun _ => pure (.error (.transport .actionFailed))
    describe := fun _ => pure (.error (.transport .actionFailed))
    requestCancel := fun _ => pure (.error (.transport .actionFailed))
    getClosePage := fun _ _ => pure (.error (.transport .actionFailed))
  }
  let defaultCancellation ← Grpc.Cancellation.create
  match ← defaultService.startWithCancellation
      defaultCancellation startRequest with
  | .error (.transport .channelClosed) => pure ()
  | other =>
      fail s!"default cancellable Start did not fail closed: {repr other}"
  expect (!(← defaultCancellation.isCancelled))
    "fail-closed Service default consumed the caller's cancellation"

private def testSignalWithStartTransportAndResponse : IO Unit := do
  let h ← harness
  let backlink : _root_.temporal.api.common.v1.Link := {
    variant := some (.workflow {
      «namespace» := "default"
      workflow_id := "workflow-signal-with-start"
      run_id := "run-existing"
      reason := "signal-with-start-backlink"
    })
  }
  h.signalWithStartResponse.set {
    run_id := "run-existing"
    first_execution_run_id := "run-first"
    started := false
    signal_link := some backlink
  }
  let outcome ← match ← WorkflowClient.signalWithStart
      (Harness.client h) signalWithStartRequest with
    | .ok outcome => pure outcome
    | .error error => fail s!"Signal-With-Start failed: {repr error}"
  expectEq outcome.workflowId "workflow-signal-with-start"
    "Signal-With-Start changed the requested Workflow ID"
  expectEq outcome.runId "run-existing"
    "Signal-With-Start changed the acknowledged Run ID"
  expectEq outcome.firstExecutionRunId "run-first"
    "Signal-With-Start lost the existing chain's first Run ID"
  expectEq outcome.disposition .existingOrDeduplicated
    "Signal-With-Start fabricated a fresh Start"
  let some observedLink := outcome.signalLink
    | fail "Signal-With-Start omitted the signal backlink"
  match observedLink.variant with
  | some (.workflow linked) =>
      expect (linked.«namespace» == "default" &&
          linked.workflow_id == "workflow-signal-with-start" &&
          linked.run_id == "run-existing" &&
          linked.reason == "signal-with-start-backlink")
        "Signal-With-Start changed the canonical signal backlink"
  | _ => fail "Signal-With-Start changed the signal backlink family"

  let captured ← h.captured.get
  expectEq captured.calls #[{
    path :=
      "/temporal.api.workflowservice.v1.WorkflowService/SignalWithStartWorkflowExecution"
    deadlineSeconds := none
    cancellation := false
  }] "Signal-With-Start transport policy changed"
  expect (captured.signalWithStarts.size == 1 &&
      captured.starts.isEmpty && captured.signals.isEmpty)
    "Signal-With-Start was split into non-atomic RPCs"
  expect ((← encodeSignalWithStart captured.signalWithStarts[0]!) ==
      (← encodeSignalWithStart signalWithStartRequest))
    "Signal-With-Start changed the canonical request"

private def testSignalWithStartErrors : IO Unit := do
  let malformed ← harness
  malformed.signalWithStartResponse.set {}
  match ← WorkflowClient.signalWithStart
      (Harness.client malformed) signalWithStartRequest with
  | .error .invalidSignalWithStartResponse => pure ()
  | .error error =>
      fail s!"empty Signal-With-Start Run ID returned {repr error}"
  | .ok _ =>
      fail "empty Signal-With-Start Run ID was accepted"
  expectEq (← malformed.captured.get).signalWithStarts.size 1
    "malformed Signal-With-Start response changed the RPC count"

  let expected := Grpc.Status.error .resourceExhausted
    "Signal-With-Start overloaded"
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error (.rpc expected))
  }
  match ← WorkflowClient.signalWithStart peer signalWithStartRequest with
  | .error error =>
      expectEq error.peerStatus? (some expected)
        "Signal-With-Start lost the exact peer status"
  | .ok _ => fail "Signal-With-Start peer failure was accepted"

  let localClient := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error .channelClosed)
  }
  match ← WorkflowClient.signalWithStart localClient signalWithStartRequest with
  | .error (.transport .channelClosed) => pure ()
  | .error error =>
      fail s!"Signal-With-Start changed the local error: {repr error}"
  | .ok _ => fail "Signal-With-Start local transport failure was accepted"

private def testResetResponseValidation : IO Unit := do
  let malformed ← harness
  malformed.resetResponse.set {}
  match ← WorkflowClient.reset (Harness.client malformed) resetRequest with
  | .error .invalidResetResponse => pure ()
  | .error error => fail s!"empty Reset Run ID returned {repr error}"
  | .ok _ => fail "empty Reset Run ID was accepted"
  expectEq (← malformed.captured.get).resets.size 1
    "malformed Reset response changed the RPC count"

  let defaultService : Service := {
    start := fun _ => pure (.error (.transport .actionFailed))
    describe := fun _ => pure (.error (.transport .actionFailed))
    requestCancel := fun _ => pure (.error (.transport .actionFailed))
    getClosePage := fun _ _ => pure (.error (.transport .actionFailed))
  }
  match ← defaultService.signalWithStart signalWithStartRequest with
  | .error (.transport .channelClosed) => pure ()
  | .error error =>
      fail s!"default Signal-With-Start returned {repr error}"
  | .ok _ =>
      fail "default Signal-With-Start did not fail closed"

private def testUpdateWithStartAcceptedAndCompleted : IO Unit := do
  let h ← updateWithStartHarness (.ok acceptedUpdateWithStartResponse)
  let cancellation ← Grpc.Cancellation.create
  let accepted ← match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
    | .ok outcome => pure outcome
    | .error error =>
        fail s!"accepted Update-With-Start failed: {repr error}"
  expectEq accepted.start.workflowId updateWithStartWorkflowId
    "Update-With-Start changed the started Workflow ID"
  expectEq accepted.start.runId updateWithStartRunId
    "Update-With-Start changed the started Run ID"
  expectEq accepted.start.firstExecutionRunId updateWithStartRunId
    "Update-With-Start lost the first Run ID"
  expectEq accepted.start.disposition .freshlyStarted
    "Update-With-Start changed the fresh Start disposition"
  expectEq accepted.update.reference {
    execution := {
      workflowId := updateWithStartWorkflowId
      runId := updateWithStartRunId
    }
    updateId := updateWithStartUpdateId
  } "Update-With-Start changed the accepted Update reference"
  expectEq accepted.update.stage .accepted
    "Update-With-Start changed the accepted lifecycle stage"
  expect accepted.update.outcome.isNone
    "accepted Update-With-Start fabricated a terminal outcome"

  h.result.set (.ok completedUpdateWithStartResponse)
  let completed ← match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
    | .ok outcome => pure outcome
    | .error error =>
        fail s!"completed Update-With-Start failed: {repr error}"
  expectEq completed.update.stage .completed
    "Update-With-Start changed the completed lifecycle stage"
  match completed.update.outcome with
  | some (.succeeded payloads) =>
      expectEq payloads.payloads.size 1
        "completed Update-With-Start changed the result payload count"
      expect (payloads.payloads[0]!.data == "terminal-result".toUTF8)
        "completed Update-With-Start changed the result payload"
  | some (.failed _) =>
      fail "successful completed Update-With-Start became a failure"
  | none =>
      fail "completed Update-With-Start omitted its outcome"

  let captured ← h.captured.get
  expectEq captured.calls #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation"
      deadlineSeconds := some 70
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation"
      deadlineSeconds := some 70
      cancellation := true
    },
  ] "Update-With-Start method, deadline, or cancellation policy changed"
  expectEq captured.requests.size 2
    "accepted and completed Update-With-Start did not each issue one request"
  let expectedRequest ← encodeUpdateWithStart updateWithStartRequest
  expect ((← encodeUpdateWithStart captured.requests[0]!) == expectedRequest)
    "accepted Update-With-Start changed the canonical request"
  expect ((← encodeUpdateWithStart captured.requests[1]!) == expectedRequest)
    "completed Update-With-Start changed the canonical request"
  expectEq captured.cancellations.size 2
    "Update-With-Start transport observed the wrong cancellation count"
  for observed in captured.cancellations do
    expect (← Grpc.Cancellation.same observed cancellation)
      "Update-With-Start transport received a different cancellation capability"

private def testUpdateWithStartInvalidRequests : IO Unit := do
  let startOperation := {
    operation := some (.start_workflow updateWithStartStartRequest)
  }
  let updateOperation := {
    operation := some (.update_workflow updateWithStartUpdateRequest)
  }
  let invalidRequests : Array UpdateWithStartRequest := #[
    { updateWithStartRequest with operations := #[startOperation] },
    { updateWithStartRequest with
      operations := #[updateOperation, startOperation] },
    { updateWithStartRequest with operations := #[{}, updateOperation] },
    { updateWithStartRequest with resource_id := "different-workflow" },
    { updateWithStartRequest with operations := #[
      { operation := some (.start_workflow
          { updateWithStartStartRequest with
            workflow_start_delay := some { seconds := 1 } }) },
      updateOperation,
    ] },
    { updateWithStartRequest with operations := #[
      startOperation,
      { operation := some (.update_workflow
          { updateWithStartUpdateRequest with
            workflow_execution := some {
              workflow_id := updateWithStartWorkflowId
              run_id := "preselected-run"
            } }) },
    ] },
    { updateWithStartRequest with operations := #[
      startOperation,
      { operation := some (.update_workflow
          { updateWithStartUpdateRequest with
            wait_policy := some {
              lifecycle_stage := Temporal.Proto.updateLifecycleStageAdmitted
            } }) },
    ] },
  ]
  let h ← updateWithStartHarness (.ok acceptedUpdateWithStartResponse)
  for invalid in invalidRequests do
    let cancellation ← Grpc.Cancellation.create
    match ← WorkflowClient.executeUpdateWithStart
        (UpdateWithStartHarness.client h) cancellation invalid with
    | .error (.update .invalidRequest) => pure ()
    | .error error =>
        fail s!"invalid Update-With-Start returned {repr error}"
    | .ok _ =>
        fail "invalid Update-With-Start request was accepted"
  let captured ← h.captured.get
  expect captured.calls.isEmpty
    "invalid Update-With-Start request reached the transport"
  expect captured.requests.isEmpty
    "invalid Update-With-Start request was encoded by the transport"

private def expectInvalidUpdateWithStartResponse
    (response : UpdateWithStartResponse) (detail : String) : IO Unit := do
  let h ← updateWithStartHarness (.ok response)
  let cancellation ← Grpc.Cancellation.create
  match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
  | .error (.responseValidation .invalidResponse observed) =>
      expect ((← encodeUpdateWithStartResponse observed) ==
        (← encodeUpdateWithStartResponse response))
        "invalid Update-With-Start response evidence changed"
  | .error error => fail s!"{detail}: {repr error}"
  | .ok _ => fail detail
  expectEq (← h.captured.get).calls.size 1
    "invalid Update-With-Start response changed the RPC count"

private def expectMismatchedUpdateWithStartResponse
    (response : UpdateWithStartResponse) (detail : String) : IO Unit := do
  let h ← updateWithStartHarness (.ok response)
  let cancellation ← Grpc.Cancellation.create
  match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
  | .error (.responseValidation .referenceMismatch observed) =>
      expect ((← encodeUpdateWithStartResponse observed) ==
        (← encodeUpdateWithStartResponse response))
        "mismatched Update-With-Start response evidence changed"
  | .error error => fail s!"{detail}: {repr error}"
  | .ok _ => fail detail
  expectEq (← h.captured.get).calls.size 1
    "mismatched Update-With-Start response changed the RPC count"

private def testUpdateWithStartResponseShapeAndCorrelation : IO Unit := do
  let invalidResponses : Array (String × UpdateWithStartResponse) := #[
    ("empty Update-With-Start response was accepted", { responses := #[] }),
    ("short Update-With-Start response was accepted", {
      responses := #[updateWithStartStartEnvelope]
    }),
    ("long Update-With-Start response was accepted", {
      responses := #[
        updateWithStartStartEnvelope,
        updateWithStartUpdateEnvelope,
        updateWithStartUpdateEnvelope,
      ]
    }),
    ("reordered Update-With-Start response was accepted", {
      responses := #[
        updateWithStartUpdateEnvelope,
        updateWithStartStartEnvelope,
      ]
    }),
  ]
  for (detail, response) in invalidResponses do
    expectInvalidUpdateWithStartResponse response detail

  let mismatchedResponses : Array (String × UpdateWithStartResponse) := #[
    ("Update-With-Start accepted a different Workflow ID", {
      responses := #[
        updateWithStartStartEnvelope,
        updateWithStartUpdateEnvelope
          (updateWithStartUpdateResponse (workflowId := "other-workflow")),
      ]
    }),
    ("Update-With-Start accepted a different Run ID", {
      responses := #[
        updateWithStartStartEnvelope,
        updateWithStartUpdateEnvelope
          (updateWithStartUpdateResponse (runId := "other-run")),
      ]
    }),
    ("Update-With-Start accepted a different Update ID", {
      responses := #[
        updateWithStartStartEnvelope,
        updateWithStartUpdateEnvelope
          (updateWithStartUpdateResponse (updateId := "other-update")),
      ]
    }),
  ]
  for (detail, response) in mismatchedResponses do
    expectMismatchedUpdateWithStartResponse response detail

private def expectCanonicalMultiOperationFailure
    (failure : MultiOperationFailure)
    (richCode : Int32)
    (outerCode : Grpc.Code)
    (detail : String) : IO Unit := do
  let details ← richMultiOperationFailure failure richCode
  let status := Grpc.Status.error outerCode
    "atomic Start-plus-Update rejected"
  let h ← updateWithStartHarness
    (.error (.rpc status (some details)))
  let cancellation ← Grpc.Cancellation.create
  match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
  | .error error@(.operationFailure observedStatus observedFailure) =>
      expectEq observedStatus status
        s!"{detail}: definitive failure lost its outer status"
      expect ((← encodeMultiOperationFailure observedFailure) ==
          (← encodeMultiOperationFailure failure))
        s!"{detail}: definitive failure changed operation statuses"
      expect (!error.mayHaveCommitted)
        s!"{detail}: definitive rejection retained commit uncertainty"
      expectEq error.peerStatus? (some status)
        s!"{detail}: definitive rejection lost its peer status"
  | .error error =>
      fail s!"{detail}: returned {repr error}"
  | .ok _ =>
      fail s!"{detail}: failure was accepted"

private def testCanonicalMultiOperationFailure : IO Unit := do
  expectCanonicalMultiOperationFailure canonicalMultiOperationFailure 3
    .invalidArgument "real Start failure followed by collateral abort"
  expectCanonicalMultiOperationFailure {
      statuses := #[abortedOperationFailure, {
        code := 5
        «message» := "Update target not found"
      }]
    } 5 .notFound "collateral abort followed by real Update failure"
  expectCanonicalMultiOperationFailure {
      statuses := #[actualOperationFailure, {
        code := 6
        «message» := "second operation also failed"
      }]
    } 3 .invalidArgument "two real operation failures"

private def expectNonDefinitiveMultiOperationFailure
    (details : ByteArray) (detail : String)
    (outerCode : Grpc.Code := .invalidArgument) : IO Unit := do
  let status := Grpc.Status.error outerCode
    "ambiguous Start-plus-Update failure"
  let h ← updateWithStartHarness
    (.error (.rpc status (some details)))
  let cancellation ← Grpc.Cancellation.create
  match ← WorkflowClient.executeUpdateWithStart
      (UpdateWithStartHarness.client h) cancellation updateWithStartRequest with
  | .error error@(.update (.client (.transport
      (.rpc observedStatus observedDetails)))) =>
      expectEq observedStatus status
        "non-definitive multi-operation failure changed its peer status"
      expect (observedDetails == some details)
        "non-definitive multi-operation failure changed rich status bytes"
      expect error.mayHaveCommitted
        "non-definitive multi-operation failure discarded commit uncertainty"
  | .error error => fail s!"{detail}: {repr error}"
  | .ok _ => fail detail

private def testNonDefinitiveMultiOperationFailures : IO Unit := do
  let malformedRichStatus := ByteArray.mk #[0x0a]
  let malformedDetail ← encodeRichStatus {
    code := 3
    details := #[{
      type_url := WorkflowClient.multiOperationFailureTypeUrl
      value := ByteArray.mk #[0x0a]
    }]
  }
  let partialFailure : MultiOperationFailure := {
    statuses := #[actualOperationFailure, { code := 0 }]
  }
  let partialRichStatus ← richMultiOperationFailure partialFailure
  let incompleteFailure : MultiOperationFailure := {
    statuses := #[actualOperationFailure]
  }
  let incompleteRichStatus ← richMultiOperationFailure incompleteFailure
  let mismatchedRichStatus ← richMultiOperationFailure
    canonicalMultiOperationFailure (code := 5)
  let bothAbortedRichStatus ← richMultiOperationFailure {
    statuses := #[abortedOperationFailure, abortedOperationFailure]
  } (code := 10)
  let malformedAbortRichStatus ← richMultiOperationFailure {
    statuses := #[actualOperationFailure, {
      abortedOperationFailure with
      details := #[{
        type_url := WorkflowClient.multiOperationAbortedTypeUrl
        value := ByteArray.mk #[0x08, 0x01]
      }]
    }]
  }
  let unknownOperationCodeRichStatus ← richMultiOperationFailure {
    statuses := #[actualOperationFailure, {
      code := 99
      «message» := "unknown operation status"
    }]
  }
  let cases : Array (String × ByteArray) := #[
    ("malformed rich status became a definitive rejection",
      malformedRichStatus),
    ("malformed multi-operation detail became a definitive rejection",
      malformedDetail),
    ("partially successful operation statuses became a definitive rejection",
      partialRichStatus),
    ("incomplete operation statuses became a definitive rejection",
      incompleteRichStatus),
    ("mismatched rich status code became a definitive rejection",
      mismatchedRichStatus),
    ("malformed collateral-abort marker became a definitive rejection",
      malformedAbortRichStatus),
    ("unknown operation status code became a definitive rejection",
      unknownOperationCodeRichStatus),
  ]
  for (detail, richStatus) in cases do
    expectNonDefinitiveMultiOperationFailure richStatus detail
  expectNonDefinitiveMultiOperationFailure bothAbortedRichStatus
    "two collateral aborts became a definitive rejection" .aborted

private def testEagerStartResponseCustody : IO Unit := do
  let h ← harness
  let eagerTask : _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse := {
    task_token := "eager-token".toUTF8
    workflow_execution := some { workflow_id := "workflow-7", run_id := "run-7" }
  }
  let link : _root_.temporal.api.common.v1.Link := {
    variant := some (.workflow_event {
      «namespace» := "default"
      workflow_id := "workflow-7"
      run_id := "run-7"
      reference := some (.event_ref { event_id := 1 })
    })
  }
  h.startResponse.set {
    run_id := "run-7"
    first_execution_run_id := "run-7"
    started := true
    status := Temporal.Proto.workflowExecutionStatusRunning
    eager_workflow_task := some eagerTask
    link := some link
  }
  let eagerRequest := { startRequest with request_eager_execution := true }
  match ← WorkflowClient.start (Harness.client h) eagerRequest with
  | .ok outcome =>
      expect (outcome.eagerWorkflowTask.any fun task =>
          task.task_token == "eager-token".toUTF8)
        "eager Start response dropped its transferred Workflow Task"
      expect outcome.link.isSome "eager Start response dropped its canonical link"
  | .error error => fail s!"eager Start response failed: {repr error}"
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .error (.eagerTaskHandoff "eager Start returned an invalid Start response") => pure ()
  | .error error => fail s!"unexpected non-eager Start error: {repr error}"
  | .ok _ => fail "non-eager Start accepted an unexpected eager task lease"
  h.startResponse.modify fun response => { response with first_execution_run_id := "other" }
  match ← WorkflowClient.start (Harness.client h) eagerRequest with
  | .error (.eagerTaskHandoff "eager Start returned an invalid Start response") => pure ()
  | _ => fail "malformed eager Start envelope lost its handoff failure"
  let failures := (← h.captured.get).calls.filter fun call =>
    call.path == Temporal.Proto.respondWorkflowTaskFailedMethod.path
  expect (failures.size == 2) "rejected Start envelopes lost eager task custody"
  -- A readable response without external storage must enforce the same
  -- lease checks before handing the task to its caller.
  for task in #[{ eagerTask with task_token := ByteArray.empty },
      { eagerTask with workflow_execution := none },
      { eagerTask with workflow_execution := some {
        workflow_id := "workflow-7", run_id := "other-run" } }] do
    h.startResponse.modify fun response => { response with
      first_execution_run_id := "run-7", eager_workflow_task := some task }
    let .error (.eagerTaskHandoff _) ← WorkflowClient.start (Harness.client h) eagerRequest
      | fail "a malformed readable task escaped eager containment"
  let failures := (← h.captured.get).calls.filter fun call =>
    call.path == Temporal.Proto.respondWorkflowTaskFailedMethod.path
  expect (failures.size == 4) "readable malformed tasks did not settle their two usable tokens"

private def testEagerContainmentGeneration (supported : Bool) : IO Unit := do
  let current ← IO.mkRef "A"
  let calls ← IO.mkRef (#[] : Array String)
  let .ok storage := Temporal.ExternalStorage.Config.create #[{
      name := "acme:replace"
      type := "MemoryDriver"
      store := fun _ _ => fail "unexpected store"
      retrieve := fun _ => do
        calls.modify (·.push "retrieve")
        current.set "B"
        pure (.error "payload unavailable")
    }] | fail "could not configure the retrieval failure"
  let .ok reference := Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:replace"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 | fail "could not encode the eager input reference"
  let token := "from-A".toUTF8
  let .ok response := _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
      run_id := "run-7"
      started := true
      eager_workflow_task := some {
        task_token := token
        workflow_execution := some { workflow_id := startRequest.workflow_id, run_id := "run-7" }
        history := some { events := #[{
          event_id := 1
          event_type := Temporal.Proto.eventWorkflowExecutionStarted
          attributes := some (.workflow_execution_started_event_attributes {
            input := some { payloads := #[reference] }
          })
        }] }
      }
    } | fail "could not encode the eager Start response"
  -- The reconnecting invoker follows the current generation on every call.
  -- A leased invoker keeps the generation selected at entry.
  let invoker (generation : IO String) : TrustedUnaryInvoker := {
    invoke := fun method encode decode _ cancellation request => do
      let name ← generation
      calls.modify (·.push s!"{name}.{method.method}")
      if method == Temporal.Proto.startWorkflowExecutionMethod then
        if let some signal := cancellation then signal.cancel
        return (decode response).mapError fun _ => .responseDecoding
      if cancellation.isSome then return .error .ownerCancelled
      if method == Temporal.Proto.getSystemInfoMethod then
        let .ok bytes := systemInfoBytes (supported || name == "B")
          | return .error .responseDecoding
        return (decode bytes).mapError fun _ => .responseDecoding
      unless method == Temporal.Proto.respondWorkflowTaskFailedMethod do
        return .error .actionFailed
      let .ok bytes := encode request | return .error .requestEncoding
      let .ok failed :=
          _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.decode bytes
        | return .error .requestEncoding
      unless failed.task_token == token do return .error .requestEncoding
      return (decode ByteArray.empty).mapError fun _ => .responseDecoding
  }
  let raw := Client.mk (invoker current.get) (fun cancellation => {
    withGeneration := fun action => do
      expectEq cancellation.isSome supported "Start changed the setup cancellation policy"
      let name ← current.get
      calls.modify (·.push s!"lease {name}")
      let result ← action (invoker (pure name))
      calls.modify (·.push s!"release {name}")
      pure (.ok result)
  }) none
  let .ok client := raw.withExternalStorage storage {} | fail "could not wrap the Start client"
  let request := { startRequest with request_eager_execution := true }
  let result ← if supported then
      WorkflowClient.startWithCancellation client (← Grpc.Cancellation.create) request
    else WorkflowClient.start client request
  let expected := #["lease A", "A.StartWorkflowExecution", "retrieve", "A.GetSystemInfo"]
  if supported then
    let .ok outcome := result | fail "the issuing generation did not contain the token"
    expect (outcome.eagerTaskContained && outcome.eagerWorkflowTask.isNone)
      "wire containment did not consume the eager token"
    expectEq (← calls.get) (expected ++ #["A.RespondWorkflowTaskFailed", "release A"])
      "wire containment escaped the Start lease"
  else
    let .error (.eagerTaskHandoff _) := result | fail "unsupported generation confirmed Start"
    expectEq (← calls.get) (expected.push "release A")
      "an unsupported generation or its replacement received the eager token"

private def testMethodsDeadlinesCancellationAndRequests : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let startOutcome ← match ← WorkflowClient.start client startRequest with
    | .ok outcome => pure outcome
    | .error error => fail s!"start failed: {repr error}"
  expectEq startOutcome.disposition .freshlyStarted
    "start response lost its fresh-start disposition"
  expectEq startOutcome.status
    Temporal.Proto.workflowExecutionStatusRunning.toInt32
    "start response lost its raw workflow status"
  let execution := startOutcome.execution
  expectEq execution.workflowId "workflow-7"
    "start response lost the requested workflow identity"
  expectEq execution.runId "run-7"
    "start response lost the Temporal run identity"
  expectEq startOutcome.firstRunId "run-7"
    "start response lost the immutable first-run identity"

  let namespaceIdentity ← match ←
      WorkflowClient.namespaceIdentity client "default" with
    | .ok identity => pure identity
    | .error error => fail s!"namespace identity failed: {repr error}"
  expectEq namespaceIdentity "00000000-0000-0000-0000-000000000007"
    "DescribeNamespace lost the immutable namespace identity"

  let described ← match ← WorkflowClient.describe client describeRequest with
    | .ok execution => pure execution
    | .error error => fail s!"describe failed: {repr error}"
  expectEq described execution
    "describe did not return the exact workflow execution"

  let detailed ← match ← WorkflowClient.describeDetailed
      client describeRequest with
    | .ok description => pure description
    | .error error => fail s!"detailed describe failed: {repr error}"
  expectEq detailed.execution execution
    "detailed Describe changed the current execution"
  expectEq detailed.firstRunId "run-7"
    "detailed Describe lost the stable first-run identity"
  expectEq detailed.status
    Temporal.Proto.workflowExecutionStatusRunning.toInt32
    "detailed Describe lost workflow status"

  match ← WorkflowClient.requestCancel client cancelRequest with
  | .ok () => pure ()
  | .error error => fail s!"cancel failed: {repr error}"

  match ← WorkflowClient.terminate client terminateRequest with
  | .ok () => pure ()
  | .error error => fail s!"terminate failed: {repr error}"

  let resetRunId ← match ← WorkflowClient.reset client resetRequest with
    | .ok runId => pure runId
    | .error error => fail s!"reset failed: {repr error}"
  expectEq resetRunId "run-reset" "reset lost the new run identity"

  match ← WorkflowClient.delete client deleteRequest with
  | .ok () => pure ()
  | .error error => fail s!"delete failed: {repr error}"

  expectClientOk "pause failed" <| WorkflowClient.pause client pauseRequest
  expectClientOk "unpause failed" <| WorkflowClient.unpause client unpauseRequest
  match ← WorkflowClient.updateOptions client updateOptionsRequest with
  | .ok response =>
    expect response.workflow_execution_options.isSome
      "options update response changed"
  | .error error => fail s!"options update failed: {repr error}"

  match ← WorkflowClient.signal client signalRequest with
  | .ok () => pure ()
  | .error error => fail s!"signal failed: {repr error}"

  h.queryResponse.set { query_result := some resultPayloads }
  let queryCancellation ← Grpc.Cancellation.create
  expect (!(← queryCancellation.isCancelled))
    "fresh Query cancellation was already resolved"
  match ← WorkflowClient.query client queryCancellation queryRequest with
  | .ok (.answered result) =>
      expectEq result.payloads.size 1
        "Query result payload count changed"
      expect (result.payloads[0]!.data == "terminal-result".toUTF8)
        "Query result payload changed"
  | .ok (.rejected _) => fail "answered Query was mapped to a rejection"
  | .error error => fail s!"Query failed: {repr error}"
  expect (← queryCancellation.isCancelled)
    "the exact Query cancellation capability was not passed to the invoker"

  h.historyResponse.set {
    history := some { events := #[completedEvent] }
  }
  let cancellation ← Grpc.Cancellation.create
  expect (!(← cancellation.isCancelled))
    "fresh history cancellation was already resolved"
  let page ← match ← WorkflowClient.getClosePage
      client cancellation (historyRequest) with
    | .ok page => pure page
    | .error error => fail s!"history failed: {repr error}"
  expect (← cancellation.isCancelled)
    "the exact history cancellation capability was not passed to the invoker"
  expect page.nextPageToken.isEmpty
    "terminal history response fabricated a continuation token"
  match page.event with
  | some (.completed close) =>
      expect close.newExecutionRunId.isEmpty
        "completed close event fabricated a linked run"
      expectEq close.result.payloads.size 1
        "completed result payload count changed"
      expect (close.result.payloads[0]!.data == "terminal-result".toUTF8)
        "completed result payload changed"
  | _ => fail "completed history did not map to a completed close event"

  let captured ← h.captured.get
  expectEq captured.calls #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RequestCancelWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/TerminateWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ResetWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/DeleteWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/PauseWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/UnpauseWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecutionOptions"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow"
      deadlineSeconds := none
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory"
      deadlineSeconds := some 70
      cancellation := true
    }
  ] "Temporal RPC method, deadline, or cancellation policy changed"
  expectEq captured.starts.size 1 "start request was not invoked exactly once"
  expectEq captured.namespaces.size 1
    "DescribeNamespace was not invoked exactly once"
  expectEq captured.descriptions.size 2
    "Describe requests were not invoked exactly twice"
  expectEq captured.cancellations.size 1
    "cancel request was not invoked exactly once"
  expectEq captured.terminations.size 1
    "terminate request was not invoked exactly once"
  expectEq captured.resets.size 1 "reset request was not invoked exactly once"
  expectEq captured.deletes.size 1 "delete request was not invoked exactly once"
  expectEq captured.pauses.size 1 "pause request was not invoked exactly once"
  expectEq captured.unpauses.size 1 "unpause request was not invoked exactly once"
  expectEq captured.optionUpdates.size 1
    "options update was not invoked exactly once"
  expectEq captured.signals.size 1
    "signal request was not invoked exactly once"
  expectEq captured.queries.size 1
    "Query request was not invoked exactly once"
  expectEq captured.queryCancellations.size 1
    "Query transport observed the wrong cancellation count"
  let some observedQueryCancellation := captured.queryCancellations[0]?
    | fail "Query transport lost the captured cancellation capability"
  expect (← Grpc.Cancellation.same
      observedQueryCancellation queryCancellation)
    "Query transport received a different cancellation capability"
  expectEq captured.histories.size 1
    "history request was not invoked exactly once"
  expect ((← encodeStart captured.starts[0]!) == (← encodeStart startRequest))
    "start request changed across the typed invoker"
  expect ((← encodeDescribeNamespace captured.namespaces[0]!) ==
    (← encodeDescribeNamespace {
      «namespace» := "default"
      weak_consistency := false
    }))
    "namespace identity request changed across the typed invoker"
  expect ((← encodeDescribe captured.descriptions[0]!) ==
    (← encodeDescribe describeRequest))
    "describe request changed across the typed invoker"
  expect ((← encodeCancel captured.cancellations[0]!) ==
    (← encodeCancel cancelRequest))
    "cancel request changed across the typed invoker"
  expect ((← encodeTerminate captured.terminations[0]!) ==
    (← encodeTerminate terminateRequest))
    "terminate request changed across the typed invoker"
  let encodedReset ← match
      _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest.encode
        captured.resets[0]! with
    | .ok bytes => pure bytes
    | .error error => fail s!"captured reset did not encode: {repr error}"
  let expectedReset ← match
      _root_.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest.encode
        resetRequest with
    | .ok bytes => pure bytes
    | .error error => fail s!"expected reset did not encode: {repr error}"
  expect (encodedReset == expectedReset)
    "reset request changed across the typed invoker"
  let encodedDelete ← match
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest.encode
        captured.deletes[0]! with
    | .ok bytes => pure bytes
    | .error error => fail s!"captured delete did not encode: {repr error}"
  let expectedDelete ← match
      _root_.temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest.encode
        deleteRequest with
    | .ok bytes => pure bytes
    | .error error => fail s!"expected delete did not encode: {repr error}"
  expect (encodedDelete == expectedDelete)
    "delete request changed across the typed invoker"
  expect (captured.pauses[0]!.«namespace» == pauseRequest.«namespace» &&
      captured.pauses[0]!.workflow_id == pauseRequest.workflow_id &&
      captured.pauses[0]!.run_id == pauseRequest.run_id &&
      captured.pauses[0]!.identity == pauseRequest.identity &&
      captured.pauses[0]!.reason == pauseRequest.reason &&
      captured.pauses[0]!.request_id == pauseRequest.request_id)
    "pause request changed across the typed invoker"
  expect (captured.unpauses[0]!.«namespace» == unpauseRequest.«namespace» &&
      captured.unpauses[0]!.workflow_id == unpauseRequest.workflow_id &&
      captured.unpauses[0]!.run_id == unpauseRequest.run_id &&
      captured.unpauses[0]!.identity == unpauseRequest.identity &&
      captured.unpauses[0]!.reason == unpauseRequest.reason &&
      captured.unpauses[0]!.request_id == unpauseRequest.request_id)
    "unpause request changed across the typed invoker"
  expect (captured.optionUpdates[0]!.workflow_execution.any fun execution =>
      execution.workflow_id == "workflow-7" && execution.run_id == "run-7")
    "options update changed across the typed invoker"
  expect (captured.optionUpdates[0]!.update_mask.any
      (·.paths == #["priority"]))
    "options update FieldMask changed across the typed invoker"
  expect ((← encodeSignal captured.signals[0]!) ==
    (← encodeSignal signalRequest))
    "signal request changed across the typed invoker"
  expect ((← encodeQuery captured.queries[0]!) ==
    (← encodeQuery queryRequest))
    "Query request changed across the typed invoker"
  expect ((← encodeHistory captured.histories[0]!) ==
    (← encodeHistory (historyRequest)))
    "history request changed across the typed invoker"

private def testVisibilityMethodsPaginationAndCanonicalResponses : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let continuation := ByteArray.mk #[0xde, 0xad, 0xbe, 0xef]
  let firstResponse : ListResponse := {
    executions := #[{
      execution := some {
        workflow_id := "workflow-visible-1"
        run_id := "run-visible-1"
      }
      type := some { name := exampleWorkflowType }
      status := Temporal.Proto.workflowExecutionStatusRunning
      history_length := 17
      memo := some {
        fields := ({} : Std.HashMap String
          _root_.temporal.api.common.v1.Payload).insert "memo-key" {
            metadata := {}
            data := "memo-value".toUTF8
          }
      }
      task_queue := "visibility-queue"
    }]
    next_page_token := continuation
  }
  h.listResponse.set firstResponse

  let listCancellation ← Grpc.Cancellation.create
  let first ← match ← WorkflowClient.listWorkflowExecutions
      client listCancellation (listRequest) with
    | .ok response => pure response
    | .error error => fail s!"first visibility page failed: {repr error}"
  expect (first.next_page_token == continuation)
    "first visibility page changed its opaque continuation token"
  let some firstInfo := first.executions[0]?
    | fail "first visibility page omitted its canonical execution"
  let some firstExecution := firstInfo.execution
    | fail "first visibility entry omitted its execution identity"
  expectEq firstExecution.workflow_id "workflow-visible-1"
    "visibility response changed its workflow ID"
  expectEq firstExecution.run_id "run-visible-1"
    "visibility response changed its run ID"
  expectEq firstInfo.history_length 17
    "visibility response changed its history length"
  expectEq firstInfo.task_queue "visibility-queue"
    "visibility response changed its task queue"
  let some memo := firstInfo.memo
    | fail "visibility response omitted its canonical Memo"
  expect (memo.fields.contains "memo-key")
    "visibility response changed its canonical Memo fields"

  let secondResponse : ListResponse := {
    executions := #[{
      execution := some {
        workflow_id := "workflow-visible-2"
        run_id := "run-visible-2"
      }
      type := some { name := exampleWorkflowType }
      status := Temporal.Proto.workflowExecutionStatusCompleted
    }]
  }
  h.listResponse.set secondResponse
  let second ← match ← WorkflowClient.listWorkflowExecutions
      client listCancellation (listRequest continuation) with
    | .ok response => pure response
    | .error error => fail s!"second visibility page failed: {repr error}"
  expect second.next_page_token.isEmpty
    "terminal visibility page fabricated a continuation token"
  let some secondInfo := second.executions[0]?
    | fail "second visibility page omitted its canonical execution"
  let some secondExecution := secondInfo.execution
    | fail "second visibility entry omitted its execution identity"
  expectEq secondExecution.workflow_id "workflow-visible-2"
    "second visibility page changed its workflow ID"

  let groupedPayload : _root_.temporal.api.common.v1.Payload := {
    metadata := ({} : Std.HashMap String ByteArray).insert
      "encoding" "json/plain".toUTF8
    data := "\"Terminated\"".toUTF8
  }
  let countResponse : CountResponse := {
    count := 9
    groups := #[{
      group_values := #[groupedPayload]
      count := 9
    }]
  }
  h.countResponse.set countResponse
  let countCancellation ← Grpc.Cancellation.create
  let counted ← match ← WorkflowClient.countWorkflowExecutions
      client countCancellation countRequest with
    | .ok response => pure response
    | .error error => fail s!"visibility count failed: {repr error}"
  expectEq counted.count 9 "visibility count changed its total"
  let some group := counted.groups[0]?
    | fail "visibility count omitted its aggregation group"
  expectEq group.count 9 "visibility count changed its group count"
  let some groupValue := group.group_values[0]?
    | fail "visibility count omitted its typed group value"
  expect (groupValue.data == groupedPayload.data)
    "visibility count changed its typed group value"

  let captured ← h.captured.get
  expectEq captured.calls #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions"
      deadlineSeconds := none
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ListWorkflowExecutions"
      deadlineSeconds := none
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/CountWorkflowExecutions"
      deadlineSeconds := none
      cancellation := true
    }
  ] "visibility RPC method, deadline, or cancellation policy changed"
  expectEq captured.lists.size 2
    "visibility pagination issued the wrong List RPC count"
  expect ((← encodeList captured.lists[0]!) ==
      (← encodeList (listRequest)))
    "first visibility request changed across the typed invoker"
  expect ((← encodeList captured.lists[1]!) ==
      (← encodeList (listRequest continuation)))
    "visibility pagination did not feed back the exact continuation token"
  expectEq captured.listCancellations.size 2
    "visibility transport observed the wrong List cancellation count"
  for observed in captured.listCancellations do
    expect (← Grpc.Cancellation.same observed listCancellation)
      "visibility pagination substituted the caller's cancellation capability"
  expectEq captured.counts.size 1
    "visibility count was not invoked exactly once"
  expect ((← encodeCount captured.counts[0]!) ==
      (← encodeCount countRequest))
    "visibility count request changed across the typed invoker"
  let some observedCountCancellation := captured.countCancellations[0]?
    | fail "visibility count transport lost its cancellation capability"
  expect (← Grpc.Cancellation.same
      observedCountCancellation countCancellation)
    "visibility count substituted the caller's cancellation capability"

private def testVisibilityValidationAndPeerErrors : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let cancellation ← Grpc.Cancellation.create

  match ← WorkflowClient.listWorkflowExecutions client cancellation {
      (listRequest) with «namespace» := "" } with
  | .error .invalidListRequest => pure ()
  | _ => fail "empty List namespace was accepted"
  match ← WorkflowClient.listWorkflowExecutions client cancellation {
      (listRequest) with page_size := -1 } with
  | .error .invalidListRequest => pure ()
  | _ => fail "negative visibility page size was accepted"
  expectEq (← h.captured.get).calls.size 0
    "invalid List request reached the transport"

  h.listResponse.set {}
  match ← WorkflowClient.listWorkflowExecutions client cancellation {
      (listRequest) with page_size := 0 } with
  | .ok response =>
      expect response.executions.isEmpty
        "server-default page-size request fabricated executions"
  | .error error =>
      fail s!"zero visibility page size was not forwarded: {repr error}"

  h.listResponse.set { executions := #[{}] }
  match ← WorkflowClient.listWorkflowExecutions
      client cancellation (listRequest) with
  | .ok response =>
      let some raw := response.executions[0]?
        | fail "canonical identity-free visibility entry was dropped"
      expect raw.execution.isNone
        "canonical identity-free visibility entry was rewritten"
  | .error error =>
      fail s!"decodable canonical visibility page returned {repr error}"

  match ← WorkflowClient.countWorkflowExecutions client cancellation {
      countRequest with «namespace» := "" } with
  | .error .invalidCountRequest => pure ()
  | _ => fail "empty Count namespace was accepted"

  h.countResponse.set {
    count := -1
    groups := #[{ count := -1 }]
  }
  match ← WorkflowClient.countWorkflowExecutions
      client cancellation countRequest with
  | .ok response =>
      expectEq response.count (-1 : Int64)
        "canonical Count total was rewritten"
      let some group := response.groups[0]?
        | fail "canonical Count group was dropped"
      expectEq group.count (-1 : Int64)
        "canonical Count group value was rewritten"
  | .error error =>
      fail s!"decodable canonical Count response returned {repr error}"

  let defaultService : Service := {
    start := fun _ => pure (.error (.transport .actionFailed))
    describe := fun _ => pure (.error (.transport .actionFailed))
    requestCancel := fun _ => pure (.error (.transport .actionFailed))
    getClosePage := fun _ _ => pure (.error (.transport .actionFailed))
  }
  let defaultCancellation ← Grpc.Cancellation.create
  match ← defaultService.listWorkflowExecutions
      defaultCancellation (listRequest) with
  | .error (.transport .channelClosed) => pure ()
  | _ => fail "default List capability did not fail closed"
  match ← defaultService.countWorkflowExecutions
      defaultCancellation countRequest with
  | .error (.transport .channelClosed) => pure ()
  | _ => fail "default Count capability did not fail closed"
  expect (!(← defaultCancellation.isCancelled))
    "fail-closed visibility defaults consumed caller cancellation"

  let expected := Grpc.Status.error .resourceExhausted "visibility overloaded"
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error (.rpc expected))
  }
  match ← WorkflowClient.listWorkflowExecutions
      peer (← Grpc.Cancellation.create) (listRequest) with
  | .error error =>
      expectEq error.peerStatus? (some expected)
        "List peer status was not preserved exactly"
  | .ok _ => fail "List peer failure was accepted"
  match ← WorkflowClient.countWorkflowExecutions
      peer (← Grpc.Cancellation.create) countRequest with
  | .error error =>
      expectEq error.peerStatus? (some expected)
        "Count peer status was not preserved exactly"
  | .ok _ => fail "Count peer failure was accepted"

private def testQueryValidationAndResponseShape : IO Unit := do
  let h ← harness
  h.queryResponse.set {
    query_rejected := some {
      status := Temporal.Proto.workflowExecutionStatusCompleted
    }
  }
  match ← WorkflowClient.query (Harness.client h)
      (← Grpc.Cancellation.create) queryRequest with
  | .ok (.rejected status) =>
      expectEq status
        Temporal.Proto.workflowExecutionStatusCompleted.toInt32
        "Query rejection lost its exact Workflow status"
  | .ok (.answered _) => fail "rejected Query was mapped to an answer"
  | .error error => fail s!"rejected Query failed: {repr error}"

  h.queryResponse.set {}
  match ← WorkflowClient.query (Harness.client h)
      (← Grpc.Cancellation.create) queryRequest with
  | .error .invalidQueryResponse => pure ()
  | .error error => fail s!"empty Query response returned {repr error}"
  | .ok _ => fail "empty Query response was accepted"

  h.queryResponse.set {
    query_result := some resultPayloads
    query_rejected := some {
      status := Temporal.Proto.workflowExecutionStatusFailed
    }
  }
  match ← WorkflowClient.query (Harness.client h)
      (← Grpc.Cancellation.create) queryRequest with
  | .error .invalidQueryResponse => pure ()
  | .error error => fail s!"ambiguous Query response returned {repr error}"
  | .ok _ => fail "Query response containing both variants was accepted"

  h.queryResponse.set { query_result := some resultPayloads }
  let currentCancellation ← Grpc.Cancellation.create
  let currentRequest : QueryRequest := {
    queryRequest with
    execution := some {
      workflow_id := "workflow-7"
      run_id := ""
    }
  }
  match ← WorkflowClient.query (Harness.client h)
      currentCancellation currentRequest with
  | .ok (.answered _) => pure ()
  | .ok (.rejected _) => fail "current-run Query was unexpectedly rejected"
  | .error error => fail s!"current-run Query failed: {repr error}"
  let currentCaptured ← h.captured.get
  let some forwarded := currentCaptured.queries.back?
    | fail "current-run Query did not reach the transport"
  expect (forwarded.execution.map (·.run_id) == some "")
    "current-run Query changed its empty Run ID"
  expect (← currentCancellation.isCancelled)
    "current-run Query did not retain caller cancellation"

private def getPage
    (h : Harness) (response : HistoryResponse) :
    IO (Except Error ClosePage) := do
  h.historyResponse.set response
  WorkflowClient.getClosePage (Harness.client h)
    (← Grpc.Cancellation.create) (historyRequest)

private def testEmptyAndTerminalHistoryMapping : IO Unit := do
  let h ← harness
  let empty ← match ← getPage h {
      history := some { events := #[] }
      next_page_token := ByteArray.mk #[9]
    } with
    | .ok page => pure page
    | .error error => fail s!"empty history failed: {repr error}"
  expect empty.event.isNone "empty history fabricated a close event"
  expect (empty.nextPageToken == ByteArray.mk #[9])
    "empty history lost its pagination token"

  let absent ← match ← getPage h {
      history := none
      next_page_token := ByteArray.mk #[10]
    } with
    | .ok page => pure page
    | .error error => fail s!"absent history failed: {repr error}"
  expect absent.event.isNone "absent history fabricated a close event"
  expect (absent.nextPageToken == ByteArray.mk #[10])
    "absent history lost its pagination token"

  let failed ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionFailed
      attributes := some (.workflow_execution_failed_event_attributes {
        failure := some { «message» := "worker failed" }
        new_execution_run_id := "run-failed-next"
      })
    }] }
  }
  match failed with
  | .ok { event := some (.failed close), .. } =>
      expectEq close.newExecutionRunId "run-failed-next"
        "failed history lost its linked run"
      expectEq close.failure.«message» "worker failed"
        "failed history lost its complete wire failure"
  | _ => fail "failed history event mapping changed"

  let timedOut ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionTimedOut
      attributes := some (.workflow_execution_timed_out_event_attributes {
        new_execution_run_id := "run-timeout-next"
      })
    }] }
  }
  match timedOut with
  | .ok { event := some (.timedOut close), .. } =>
      expectEq close.newExecutionRunId "run-timeout-next"
        "timed-out history lost its linked run"
  | _ => fail "timed-out history event mapping changed"

  let completedWithNext ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionCompleted
      attributes := some (.workflow_execution_completed_event_attributes {
        result := some resultPayloads
        new_execution_run_id := "run-completed-next"
      })
    }] }
  }
  match completedWithNext with
  | .ok { event := some (.completed close), .. } =>
      expectEq close.newExecutionRunId "run-completed-next"
        "completed history changed its linked run"
      expectEq close.result.payloads.size 1
        "completed history lost its linked-run result"
  | _ => fail "completed history lost its linked next run"

  let canceled ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionCanceled
      attributes := some (.workflow_execution_canceled_event_attributes {})
    }] }
  }
  match canceled with
  | .ok { event := some (.canceled _), .. } => pure ()
  | _ => fail "canceled history event mapping changed"

  let terminated ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionTerminated
      attributes := some (.workflow_execution_terminated_event_attributes {
        reason := "operator request"
      })
    }] }
  }
  match terminated with
  | .ok { event := some (.terminated close), .. } =>
      expectEq close.reason "operator request"
        "terminated history changed its reason"
  | _ => fail "terminated history event mapping changed"

  let continued ← getPage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionContinuedAsNew
      attributes := some (.workflow_execution_continued_as_new_event_attributes {
        new_execution_run_id := "run-8"
      })
    }] }
  }
  match continued with
  | .ok { event := some (.continuedAsNew "run-8"), .. } => pure ()
  | _ => fail "continued-as-new history event mapping changed"

private def expectInvalidClosePage
    (h : Harness) (response : HistoryResponse) (detail : String) : IO Unit := do
  match ← getPage h response with
  | .error .invalidHistoryResponse => pure ()
  | .error error => fail s!"{detail}: returned {repr error}"
  | .ok _ => fail s!"{detail}: malformed close page was accepted"

private def testCloseEnvelopeValidation : IO Unit := do
  let h ← harness
  expectInvalidClosePage h {
    history := some { events := #[{ completedEvent with event_id := 0 }] }
  } "zero close-event ID"
  expectInvalidClosePage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionCompleted
    }] }
  } "close event without an attribute arm"
  expectInvalidClosePage h {
    history := some { events := #[{
      event_id := 23
      event_type := Temporal.Proto.eventWorkflowExecutionCompleted
      attributes := some (.workflow_execution_failed_event_attributes {
        failure := some { «message» := "wrong arm" }
      })
    }] }
  } "close event whose type and attribute arm disagree"
  expectInvalidClosePage h {
    history := some { events := #[completedEvent] }
    next_page_token := ByteArray.mk #[1]
  } "terminal close page with a continuation token"

private def testInvalidResponsesAndPeerStatus : IO Unit := do
  let h ← harness
  h.startResponse.set { run_id := "" }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .error .invalidStartResponse => pure ()
  | other => fail s!"empty start run ID was not rejected: {repr other}"

  h.startResponse.set {
    run_id := "run-7"
    started := false
    status := Temporal.Proto.workflowExecutionStatusRunning
  }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .ok outcome =>
      expectEq outcome.disposition .existingOrDeduplicated
        "idempotent Start replay was not distinguished from a fresh start"
      expectEq outcome.status
        Temporal.Proto.workflowExecutionStatusRunning.toInt32
        "idempotent Start replay lost its running status"
  | other => fail s!"idempotent Start replay was rejected: {repr other}"

  h.startResponse.set {
    run_id := "run-7"
    started := false
    status := Temporal.Proto.workflowExecutionStatusCompleted
  }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .ok outcome =>
      expectEq outcome.disposition .existingOrDeduplicated
        "terminal de-dup response was not classified as a replay"
      expectEq outcome.status
        Temporal.Proto.workflowExecutionStatusCompleted.toInt32
        "terminal de-dup response lost its terminal status"
  | other => fail s!"terminal Start replay was rejected: {repr other}"

  -- An older Temporal server returns only run_id. Proto defaults must remain
  -- a valid de-dup outcome.
  h.startResponse.set { run_id := "run-legacy" }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .ok outcome =>
      expectEq outcome.runId "run-legacy"
        "run-ID-only Start response changed its exact identity"
      expectEq outcome.disposition .existingOrDeduplicated
        "run-ID-only Start response fabricated a fresh start"
      expectEq outcome.status
        Temporal.Proto.workflowExecutionStatusUnspecified.toInt32
        "run-ID-only Start response fabricated workflow status"
  | other => fail s!"run-ID-only Start response was rejected: {repr other}"

  h.startResponse.set {
    run_id := "run-fast"
    started := true
    status := Temporal.Proto.workflowExecutionStatusCompleted
  }
  match ← WorkflowClient.start (Harness.client h) startRequest with
  | .ok outcome =>
      expectEq outcome.disposition .freshlyStarted
        "fresh terminal response lost the server's started bit"
      expectEq outcome.status
        Temporal.Proto.workflowExecutionStatusCompleted.toInt32
        "fresh terminal response lost its terminal status"
  | other => fail s!"fresh terminal Start response was rejected: {repr other}"

  h.namespaceResponse.set {
    namespace_info := some {
      name := "different"
      id := "00000000-0000-0000-0000-000000000007"
    }
  }
  match ← WorkflowClient.namespaceIdentity
      (Harness.client h) "default" with
  | .error .invalidNamespaceResponse => pure ()
  | other =>
      fail s!"mismatched namespace identity response was accepted: {repr other}"

  h.namespaceResponse.set {
    namespace_info := some {
      name := "default"
      id := ""
    }
  }
  match ← WorkflowClient.namespaceIdentity
      (Harness.client h) "default" with
  | .error .invalidNamespaceResponse => pure ()
  | other =>
      fail s!"empty immutable namespace identity was accepted: {repr other}"

  h.describeResponse.set {
    workflow_execution_info := some {
      execution := some {
        workflow_id := "different-workflow"
        run_id := "run-7"
      }
    }
  }
  match ← WorkflowClient.describe (Harness.client h) describeRequest with
  | .error .invalidDescribeResponse => pure ()
  | other =>
      fail s!"mismatched describe workflow ID was not rejected: {repr other}"

  h.describeResponse.set {
    workflow_execution_info := some {
      execution := some {
        workflow_id := "workflow-7"
        run_id := ""
      }
    }
  }
  match ← WorkflowClient.describe (Harness.client h) describeRequest with
  | .error .invalidDescribeResponse => pure ()
  | other =>
      fail s!"empty describe run ID was not rejected: {repr other}"

  h.describeResponse.set {
    workflow_execution_info := some {
      execution := some {
        workflow_id := "workflow-7"
        run_id := "run-7"
      }
      status := Temporal.Proto.workflowExecutionStatusRunning
      first_run_id := ""
    }
  }
  match ← WorkflowClient.describeDetailed
      (Harness.client h) describeRequest with
  | .error .invalidDescribeResponse => pure ()
  | other =>
      fail s!"missing first-run identity was not rejected: {repr other}"

  h.describeResponse.set {
    workflow_execution_info := some {
      execution := some {
        workflow_id := "workflow-7"
        run_id := "different-run"
      }
      status := Temporal.Proto.workflowExecutionStatusRunning
      first_run_id := "run-7"
    }
  }
  let exactRunRequest : DescribeRequest := {
    describeRequest with
    execution := some {
      workflow_id := "workflow-7"
      run_id := "run-7"
    }
  }
  match ← WorkflowClient.describeDetailed
      (Harness.client h) exactRunRequest with
  | .error .invalidDescribeResponse => pure ()
  | other =>
      fail s!"mismatched exact Describe run was not rejected: {repr other}"

  match ← getPage h {
      history := some { events := #[completedEvent, completedEvent] }
    } with
  | .error .invalidHistoryResponse => pure ()
  | _ => fail "multi-event close page was not rejected"

  match ← getPage h {
      history := some { events := #[{
        event_id := 23
        event_type := Temporal.Proto.eventWorkflowExecutionCompleted
        attributes := some (.workflow_execution_completed_event_attributes {})
      }] }
    } with
  | .ok { event := some (.completed close), .. } =>
      expect close.newExecutionRunId.isEmpty
        "empty completed event fabricated a linked run"
      expect close.result.payloads.isEmpty
        "completed event without a result was not mapped to empty Payloads"
  | _ => fail "completed event without a result was not accepted"

  let expected := Grpc.Status.error .resourceExhausted "Temporal overloaded"
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error (.rpc expected))
  }
  match ← WorkflowClient.requestCancel peer cancelRequest with
  | .error error =>
      expectEq error.peerStatus? (some expected)
        "Temporal peer status was not preserved exactly"
  | .ok () => fail "Temporal peer failure was accepted"

  let localClient := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error .channelClosed)
  }
  match ← WorkflowClient.start localClient startRequest with
  | .error error =>
      expectEq error.peerStatus? none
        "local transport failure fabricated a peer status"
  | .ok _ => fail "local Temporal transport failure was accepted"

private def testScheduleMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      unless cancellation.isSome do return .error .channelClosed
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.createScheduleMethod then
          match _root_.temporal.api.workflowservice.v1.CreateScheduleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"create:{request.schedule_id}:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.CreateScheduleResponse.encode {
                conflict_token := "token".toUTF8
              })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeScheduleMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeScheduleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.schedule_id}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeScheduleResponse.encode { schedule := some {} })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateScheduleMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateScheduleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"update:{request.schedule_id}:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateScheduleResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.patchScheduleMethod then
          match _root_.temporal.api.workflowservice.v1.PatchScheduleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"patch:{request.schedule_id}:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.PatchScheduleResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.deleteScheduleMethod then
          match _root_.temporal.api.workflowservice.v1.DeleteScheduleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"delete:{request.schedule_id}")
              pure (_root_.temporal.api.workflowservice.v1.DeleteScheduleResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listSchedulesMethod then
          match _root_.temporal.api.workflowservice.v1.ListSchedulesRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.maximum_page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListSchedulesResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listScheduleMatchingTimesMethod then
          match _root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"matching:{request.schedule_id}")
              pure (_root_.temporal.api.workflowservice.v1.ListScheduleMatchingTimesResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.countSchedulesMethod then
          match _root_.temporal.api.workflowservice.v1.CountSchedulesRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"count:{request.query}")
              pure (_root_.temporal.api.workflowservice.v1.CountSchedulesResponse.encode {})
          | .error _ => return .error .requestEncoding
        else
          return .error .requestEncoding
      match response with
      | .error _ => pure (.error .responseDecoding)
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  let create : CreateScheduleRequest := {
    «namespace» := "default", schedule_id := "daily", schedule := some {},
    identity := "worker", request_id := "create-id"
  }
  let describe : DescribeScheduleRequest := {
    «namespace» := "default", schedule_id := "daily"
  }
  let update : UpdateScheduleRequest := {
    «namespace» := "default", schedule_id := "daily", schedule := some {},
    identity := "worker", request_id := "update-id"
  }
  let patch : PatchScheduleRequest := {
    «namespace» := "default", schedule_id := "daily", patch := some {},
    identity := "worker", request_id := "patch-id"
  }
  let delete : DeleteScheduleRequest := {
    «namespace» := "default", schedule_id := "daily", identity := "worker"
  }
  let list : ListSchedulesRequest := {
    «namespace» := "default", maximum_page_size := 17
  }
  let matching : ListScheduleMatchingTimesRequest := {
    «namespace» := "default", schedule_id := "daily"
    start_time := some { seconds := 10 }
    end_time := some { seconds := 20 }
  }
  let count : CountSchedulesRequest := {
    «namespace» := "default", query := "ScheduleId = 'daily'"
  }
  expectClientOk "CreateSchedule transport failed" <|
    WorkflowClient.createSchedule client cancellation create
  expectClientOk "DescribeSchedule transport failed" <|
    WorkflowClient.describeSchedule client cancellation describe
  expectClientOk "UpdateSchedule transport failed" <|
    WorkflowClient.updateSchedule client cancellation update
  expectClientOk "PatchSchedule transport failed" <|
    WorkflowClient.patchSchedule client cancellation patch
  expectClientOk "DeleteSchedule transport failed" <|
    WorkflowClient.deleteSchedule client cancellation delete
  expectClientOk "ListSchedules transport failed" <|
    WorkflowClient.listSchedules client cancellation list
  expectClientOk "ListScheduleMatchingTimes transport failed" <|
    WorkflowClient.listScheduleMatchingTimes client cancellation matching
  expectClientOk "CountSchedules transport failed" <|
    WorkflowClient.countSchedules client cancellation count
  expectEq (← calls.get) #[
    "create:daily:create-id", "describe:daily", "update:daily:update-id",
    "patch:daily:patch-id", "delete:daily", "list:17", "matching:daily",
    "count:ScheduleId = 'daily'"
  ] "Schedule methods did not use their canonical generated RPC bindings"

private def testStandaloneActivityMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome
        "standalone Activity RPC did not retain caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.startActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.StartActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"start:{request.activity_id}")
              pure (_root_.temporal.api.workflowservice.v1.StartActivityExecutionResponse.encode {
                run_id := "run-1", started := true })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeActivityExecutionResponse.encode {
                run_id := "run-1"
                info := some { activity_id := "activity-1", run_id := "run-1" }
              })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.pollActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.PollActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"poll:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.PollActivityExecutionResponse.encode {
                run_id := "run-1"
                outcome := some { value := some (.result {}) }
              })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listActivityExecutionsMethod then
          match _root_.temporal.api.workflowservice.v1.ListActivityExecutionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListActivityExecutionsResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.countActivityExecutionsMethod then
          match _root_.temporal.api.workflowservice.v1.CountActivityExecutionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"count:{request.query}")
              pure (_root_.temporal.api.workflowservice.v1.CountActivityExecutionsResponse.encode { count := 1 })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.requestCancelActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.RequestCancelActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"cancel:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.RequestCancelActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.terminateActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.TerminateActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"terminate:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.TerminateActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.deleteActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.DeleteActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"delete:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.DeleteActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.pauseActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.PauseActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"pause:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.PauseActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.unpauseActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"unpause:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.UnpauseActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.resetActivityExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.ResetActivityExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"reset:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.ResetActivityExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateActivityExecutionOptionsMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"update:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateActivityExecutionOptionsResponse.encode {
                activity_options := some {}
              })
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "standalone Activity Start transport failed" <|
    WorkflowClient.startActivityExecution client cancellation {
      «namespace» := "default", identity := "client", request_id := "start-id"
      activity_id := "activity-1", activity_type := some { name := "Echo" }
      task_queue := some { name := "queue" }
    }
  expectClientOk "standalone Activity Describe transport failed" <|
    WorkflowClient.describeActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
    }
  expectClientOk "standalone Activity Poll transport failed" <|
    WorkflowClient.pollActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
    }
  expectClientOk "standalone Activity List transport failed" <|
    WorkflowClient.listActivityExecutions client cancellation {
      «namespace» := "default", page_size := 7
    }
  expectClientOk "standalone Activity Count transport failed" <|
    WorkflowClient.countActivityExecutions client cancellation {
      «namespace» := "default", query := "Running"
    }
  expectClientOk "standalone Activity Cancel transport failed" <|
    WorkflowClient.requestCancelActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "cancel-id"
    }
  expectClientOk "standalone Activity Terminate transport failed" <|
    WorkflowClient.terminateActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "terminate-id"
    }
  expectClientOk "standalone Activity Delete transport failed" <|
    WorkflowClient.deleteActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
    }
  expectClientOk "standalone Activity Pause transport failed" <|
    WorkflowClient.pauseActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "pause-id", resource_id := "activity:activity-1"
    }
  expectClientOk "standalone Activity Unpause transport failed" <|
    WorkflowClient.unpauseActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "unpause-id", resource_id := "activity:activity-1"
    }
  expectClientOk "standalone Activity Reset transport failed" <|
    WorkflowClient.resetActivityExecution client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "reset-id", resource_id := "activity:activity-1"
    }
  expectClientOk "standalone Activity options update transport failed" <|
    WorkflowClient.updateActivityExecutionOptions client cancellation {
      «namespace» := "default", activity_id := "activity-1", run_id := "run-1"
      identity := "client", request_id := "update-id", resource_id := "activity:activity-1"
      activity_options := some {}
      update_mask := some { paths := #["heartbeat_timeout"] }
    }
  expectEq (← calls.get) #[
    "start:activity-1", "describe:run-1", "poll:run-1", "list:7",
    "count:Running", "cancel:cancel-id", "terminate:terminate-id",
    "delete:run-1", "pause:pause-id", "unpause:unpause-id",
    "reset:reset-id", "update:update-id"
  ] "standalone Activity methods did not use canonical RPC bindings"

private def testNexusOperationExecutionMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Nexus operation RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.startNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"start:{request.operation_id}")
              pure (_root_.temporal.api.workflowservice.v1.StartNexusOperationExecutionResponse.encode {
                run_id := "nexus-run-1", started := true })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeNexusOperationExecutionResponse.encode {
                run_id := "nexus-run-1", info := some {} })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.pollNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"poll:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.PollNexusOperationExecutionResponse.encode {
                run_id := "nexus-run-1" })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listNexusOperationExecutionsMethod then
          match _root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListNexusOperationExecutionsResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.countNexusOperationExecutionsMethod then
          match _root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"count:{request.query}")
              pure (_root_.temporal.api.workflowservice.v1.CountNexusOperationExecutionsResponse.encode { count := 1 })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.requestCancelNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.RequestCancelNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"cancel:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.RequestCancelNexusOperationExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.terminateNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.TerminateNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"terminate:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.TerminateNexusOperationExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.deleteNexusOperationExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.DeleteNexusOperationExecutionRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"delete:{request.run_id}")
              pure (_root_.temporal.api.workflowservice.v1.DeleteNexusOperationExecutionResponse.encode {})
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Nexus operation Start transport failed" <|
    WorkflowClient.startNexusOperationExecution client cancellation {
      «namespace» := "default", identity := "client", request_id := "start-id"
      operation_id := "operation-1", endpoint := "endpoint", service := "Service"
      operation := "Operation", input := some {}
    }
  expectClientOk "Nexus operation Describe transport failed" <|
    WorkflowClient.describeNexusOperationExecution client cancellation {
      «namespace» := "default", operation_id := "operation-1", run_id := "nexus-run-1"
    }
  expectClientOk "Nexus operation Poll transport failed" <|
    WorkflowClient.pollNexusOperationExecution client cancellation {
      «namespace» := "default", operation_id := "operation-1", run_id := "nexus-run-1"
    }
  expectClientOk "Nexus operation List transport failed" <|
    WorkflowClient.listNexusOperationExecutions client cancellation {
      «namespace» := "default", page_size := 9
    }
  expectClientOk "Nexus operation Count transport failed" <|
    WorkflowClient.countNexusOperationExecutions client cancellation {
      «namespace» := "default", query := "Running"
    }
  expectClientOk "Nexus operation Cancel transport failed" <|
    WorkflowClient.requestCancelNexusOperationExecution client cancellation {
      «namespace» := "default", operation_id := "operation-1", run_id := "nexus-run-1"
      identity := "client", request_id := "cancel-id"
    }
  expectClientOk "Nexus operation Terminate transport failed" <|
    WorkflowClient.terminateNexusOperationExecution client cancellation {
      «namespace» := "default", operation_id := "operation-1", run_id := "nexus-run-1"
      identity := "client", request_id := "terminate-id"
    }
  expectClientOk "Nexus operation Delete transport failed" <|
    WorkflowClient.deleteNexusOperationExecution client cancellation {
      «namespace» := "default", operation_id := "operation-1", run_id := "nexus-run-1"
    }
  expectEq (← calls.get) #[
    "start:operation-1", "describe:nexus-run-1", "poll:nexus-run-1",
    "list:9", "count:Running", "cancel:cancel-id",
    "terminate:terminate-id", "delete:nexus-run-1"
  ] "Nexus operation execution methods did not use canonical RPC bindings"

private def testBatchOperationMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Batch Operation RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.startBatchOperationMethod then
          match _root_.temporal.api.workflowservice.v1.StartBatchOperationRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"start:{request.job_id}")
              pure (_root_.temporal.api.workflowservice.v1.StartBatchOperationResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.stopBatchOperationMethod then
          match _root_.temporal.api.workflowservice.v1.StopBatchOperationRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"stop:{request.job_id}")
              pure (_root_.temporal.api.workflowservice.v1.StopBatchOperationResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeBatchOperationMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeBatchOperationRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.job_id}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeBatchOperationResponse.encode {
                job_id := request.job_id })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listBatchOperationsMethod then
          match _root_.temporal.api.workflowservice.v1.ListBatchOperationsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListBatchOperationsResponse.encode {})
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Batch Start transport failed" <|
    WorkflowClient.startBatchOperation client cancellation {
      «namespace» := "default", visibility_query := "Running"
      job_id := "batch-1", reason := "maintenance"
      operation := some (.cancellation_operation { identity := "client" })
    }
  expectClientOk "Batch Stop transport failed" <|
    WorkflowClient.stopBatchOperation client cancellation {
      «namespace» := "default", job_id := "batch-1"
      reason := "stop", identity := "client"
    }
  expectClientOk "Batch Describe transport failed" <|
    WorkflowClient.describeBatchOperation client cancellation {
      «namespace» := "default", job_id := "batch-1"
    }
  expectClientOk "Batch List transport failed" <|
    WorkflowClient.listBatchOperations client cancellation {
      «namespace» := "default", page_size := 13
    }
  expectEq (← calls.get)
    #["start:batch-1", "stop:batch-1", "describe:batch-1", "list:13"]
    "Batch Operation methods did not use canonical RPC bindings"

private def testWorkflowRuleMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let ruleSpec : _root_.temporal.api.rules.v1.WorkflowRuleSpec := {
    id := "rule-1"
    trigger := some (.activity_start {})
    actions := #[{ variant := some (.activity_pause {}) }]
  }
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Workflow Rule RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.createWorkflowRuleMethod then
          match _root_.temporal.api.workflowservice.v1.CreateWorkflowRuleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"create:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.CreateWorkflowRuleResponse.encode {
                rule := some { spec := request.spec } })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeWorkflowRuleMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.rule_id}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeWorkflowRuleResponse.encode {
                rule := some { spec := some ruleSpec } })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.deleteWorkflowRuleMethod then
          match _root_.temporal.api.workflowservice.v1.DeleteWorkflowRuleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"delete:{request.rule_id}")
              pure (_root_.temporal.api.workflowservice.v1.DeleteWorkflowRuleResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listWorkflowRulesMethod then
          match _root_.temporal.api.workflowservice.v1.ListWorkflowRulesRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.next_page_token.size}")
              pure (_root_.temporal.api.workflowservice.v1.ListWorkflowRulesResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.triggerWorkflowRuleMethod then
          match _root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"trigger:{request.identity}")
              pure (_root_.temporal.api.workflowservice.v1.TriggerWorkflowRuleResponse.encode {
                applied := true })
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Workflow Rule Create transport failed" <|
    WorkflowClient.createWorkflowRule client cancellation {
      «namespace» := "default", spec := some ruleSpec, request_id := "create-id",
      identity := "client"
    }
  expectClientOk "Workflow Rule Describe transport failed" <|
    WorkflowClient.describeWorkflowRule client cancellation {
      «namespace» := "default", rule_id := "rule-1"
    }
  expectClientOk "Workflow Rule Delete transport failed" <|
    WorkflowClient.deleteWorkflowRule client cancellation {
      «namespace» := "default", rule_id := "rule-1"
    }
  expectClientOk "Workflow Rule List transport failed" <|
    WorkflowClient.listWorkflowRules client cancellation { «namespace» := "default" }
  expectClientOk "Workflow Rule Trigger transport failed" <|
    WorkflowClient.triggerWorkflowRule client cancellation {
      «namespace» := "default"
      execution := some { workflow_id := "workflow-1" }
      identity := "client", rule := some (.id "rule-1")
    }
  expectEq (← calls.get) #["create:create-id", "describe:rule-1",
    "delete:rule-1", "list:0", "trigger:client"]
    "Workflow Rule methods did not use canonical RPC bindings"

private def testWorkerVisibilityMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Worker visibility RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.recordWorkerHeartbeatMethod then
          match _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"heartbeat:{request.resource_id}")
              pure (_root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listWorkersMethod then
          match _root_.temporal.api.workflowservice.v1.ListWorkersRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListWorkersResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeWorkerMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeWorkerRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.worker_instance_key}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeWorkerResponse.encode {
                worker_info := some { worker_heartbeat := some {
                  worker_instance_key := request.worker_instance_key } } })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.countWorkersMethod then
          match _root_.temporal.api.workflowservice.v1.CountWorkersRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"count:{request.query}")
              pure (_root_.temporal.api.workflowservice.v1.CountWorkersResponse.encode { count := 2 })
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  let heartbeat : _root_.temporal.api.worker.v1.WorkerHeartbeat := {
    worker_instance_key := "worker-1"
    worker_identity := "worker"
    task_queue := "queue"
  }
  expectClientOk "Worker heartbeat transport failed" <|
    WorkflowClient.recordWorkerHeartbeat client cancellation {
      «namespace» := "default", identity := "client", resource_id := "grouping-1",
      worker_heartbeat := #[heartbeat]
    }
  expectClientOk "Worker List transport failed" <|
    WorkflowClient.listWorkers client cancellation {
      «namespace» := "default", page_size := 7
    }
  expectClientOk "Worker Describe transport failed" <|
    WorkflowClient.describeWorker client cancellation {
      «namespace» := "default", worker_instance_key := "worker-1"
    }
  expectClientOk "Worker Count transport failed" <|
    WorkflowClient.countWorkers client cancellation {
      «namespace» := "default", query := "Running"
    }
  expectEq (← calls.get)
    #["heartbeat:grouping-1", "list:7", "describe:worker-1", "count:Running"]
    "Worker visibility methods did not use canonical RPC bindings"

private def testNamespaceMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Namespace management RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.registerNamespaceMethod then
          match _root_.temporal.api.workflowservice.v1.RegisterNamespaceRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"register:{request.«namespace»}")
              pure (_root_.temporal.api.workflowservice.v1.RegisterNamespaceResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.describeNamespaceMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.«namespace»}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
                namespace_info := some { name := request.«namespace», id := "namespace-id" } })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listNamespacesMethod then
          match _root_.temporal.api.workflowservice.v1.ListNamespacesRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"list:{request.page_size}")
              pure (_root_.temporal.api.workflowservice.v1.ListNamespacesResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateNamespaceMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateNamespaceRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"update:{request.«namespace»}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateNamespaceResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.deprecateNamespaceMethod then
          match _root_.temporal.api.workflowservice.v1.DeprecateNamespaceRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"deprecate:{request.«namespace»}")
              pure (_root_.temporal.api.workflowservice.v1.DeprecateNamespaceResponse.encode {})
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Namespace Register transport failed" <|
    WorkflowClient.registerNamespace client cancellation { «namespace» := "payments" }
  expectClientOk "Namespace Describe transport failed" <|
    WorkflowClient.describeNamespace client cancellation { «namespace» := "payments" }
  expectClientOk "Namespace List transport failed" <|
    WorkflowClient.listNamespaces client cancellation { page_size := 11 }
  expectClientOk "Namespace Update transport failed" <|
    WorkflowClient.updateNamespace client cancellation { «namespace» := "payments" }
  expectClientOk "Namespace Deprecate transport failed" <|
    WorkflowClient.deprecateNamespace client cancellation { «namespace» := "payments" }
  expectEq (← calls.get)
    #["register:payments", "describe:payments", "list:11", "update:payments",
      "deprecate:payments"]
    "Namespace methods did not use canonical RPC bindings"

private def testTaskQueueMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Task Queue RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.describeTaskQueueMethod then
          match _root_.temporal.api.workflowservice.v1.DescribeTaskQueueRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"describe:{request.task_queue.map (fun queue => queue.name) |>.getD ""}")
              pure (_root_.temporal.api.workflowservice.v1.DescribeTaskQueueResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.listTaskQueuePartitionsMethod then
          match _root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"partitions:{request.task_queue.map (fun queue => queue.name) |>.getD ""}")
              pure (_root_.temporal.api.workflowservice.v1.ListTaskQueuePartitionsResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateTaskQueueConfigMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"update:{request.task_queue}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateTaskQueueConfigResponse.encode {})
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Task Queue Describe transport failed" <|
    WorkflowClient.describeTaskQueue client cancellation {
      «namespace» := "default", task_queue := some { name := "payments" }
    }
  expectClientOk "Task Queue partitions transport failed" <|
    WorkflowClient.listTaskQueuePartitions client cancellation {
      «namespace» := "default", task_queue := some { name := "payments" }
    }
  expectClientOk "Task Queue config update transport failed" <|
    WorkflowClient.updateTaskQueueConfig client cancellation {
      «namespace» := "default", identity := "client", task_queue := "payments"
    }
  expectEq (← calls.get) #["describe:payments", "partitions:payments", "update:payments"]
    "Task Queue methods did not use canonical RPC bindings"

private def testWorkerConfigMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let config : _root_.temporal.api.sdk.v1.WorkerConfig := {
    workflow_cache_size := 100
    poller_behavior := some (.simple_poller_behavior { max_pollers := 4 })
  }
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Worker config RPC lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.fetchWorkerConfigMethod then
          match _root_.temporal.api.workflowservice.v1.FetchWorkerConfigRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"fetch:{request.resource_id}")
              pure (_root_.temporal.api.workflowservice.v1.FetchWorkerConfigResponse.encode {
                worker_config := some config })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateWorkerConfigMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateWorkerConfigRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"update:{request.resource_id}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateWorkerConfigResponse.encode {
                response := some (.worker_config config) })
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let selector : _root_.temporal.api.common.v1.WorkerSelector := {
    selector := some (.worker_instance_key "worker-1")
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Worker config Fetch transport failed" <|
    WorkflowClient.fetchWorkerConfig client cancellation {
      «namespace» := "default", identity := "client", reason := "inspect"
      selector := some selector, resource_id := "grouping-1"
    }
  expectClientOk "Worker config Update transport failed" <|
    WorkflowClient.updateWorkerConfig client cancellation {
      «namespace» := "default", identity := "client", reason := "scale"
      worker_config := some config, update_mask := some { paths := #["workflow_cache_size"] }
      selector := some selector, resource_id := "grouping-1"
    }
  expectEq (← calls.get) #["fetch:grouping-1", "update:grouping-1"]
    "Worker config methods did not use canonical RPC bindings"

private def testWorkerDeploymentManagementMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "Worker Deployment management RPC lost cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.setWorkerDeploymentManagerMethod then
          match _root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"manager:{request.deployment_name}")
              pure (_root_.temporal.api.workflowservice.v1.SetWorkerDeploymentManagerResponse.encode {
                conflict_token := "manager-token".toUTF8 })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateWorkerDeploymentVersionMetadataMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"metadata:{request.identity}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionMetadataResponse.encode {
                metadata := some {} })
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.updateWorkerDeploymentVersionComputeConfigMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionComputeConfigRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"compute:{request.request_id}")
              pure (_root_.temporal.api.workflowservice.v1.UpdateWorkerDeploymentVersionComputeConfigResponse.encode {})
          | .error _ => return .error .requestEncoding
        else if method == Temporal.Proto.validateWorkerDeploymentVersionComputeConfigMethod then
          match _root_.temporal.api.workflowservice.v1.ValidateWorkerDeploymentVersionComputeConfigRequest.decode bytes with
          | .ok request =>
              calls.modify (·.push s!"validate:{request.identity}")
              pure (_root_.temporal.api.workflowservice.v1.ValidateWorkerDeploymentVersionComputeConfigResponse.encode {})
          | .error _ => return .error .requestEncoding
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let version : _root_.temporal.api.deployment.v1.WorkerDeploymentVersion := {
    deployment_name := "payments", build_id := "build-1"
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Worker Deployment manager transport failed" <|
    WorkflowClient.setWorkerDeploymentManager client cancellation {
      «namespace» := "default", deployment_name := "payments"
      new_manager_identity := some (.self true), identity := "client"
    }
  expectClientOk "Worker Deployment metadata transport failed" <|
    WorkflowClient.updateWorkerDeploymentVersionMetadata client cancellation {
      «namespace» := "default", deployment_version := some version, identity := "client"
    }
  expectClientOk "Worker Deployment compute update transport failed" <|
    WorkflowClient.updateWorkerDeploymentVersionComputeConfig client cancellation {
      «namespace» := "default", deployment_version := some version
      identity := "client", request_id := "request-1"
    }
  expectClientOk "Worker Deployment compute validation transport failed" <|
    WorkflowClient.validateWorkerDeploymentVersionComputeConfig client cancellation {
      «namespace» := "default", deployment_version := some version, identity := "client"
    }
  expectEq (← calls.get)
    #["manager:payments", "metadata:client", "compute:request-1", "validate:client"]
    "Worker Deployment management methods did not use canonical RPC bindings"

private def testClusterMetadataMethodsUseCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect cancellation.isSome "cluster metadata RPC lost caller cancellation"
      let _ ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.getClusterInfoMethod then
          calls.modify (·.push "cluster")
          pure (_root_.temporal.api.workflowservice.v1.GetClusterInfoResponse.encode {
            server_version := "1.31.1", cluster_id := "cluster-id" })
        else if method == Temporal.Proto.getSystemInfoMethod then
          calls.modify (·.push "system")
          pure (_root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.encode {
            server_version := "1.31.1", capabilities := some { nexus := true } })
        else if method == Temporal.Proto.getSearchAttributesMethod then
          calls.modify (·.push "search-attributes")
          pure (_root_.temporal.api.workflowservice.v1.GetSearchAttributesResponse.encode {})
        else return .error .requestEncoding
      match response with
      | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
      | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "Cluster Info transport failed" <|
    WorkflowClient.getClusterInfo client cancellation
  expectClientOk "System Info transport failed" <|
    WorkflowClient.getSystemInfo client cancellation
  expectClientOk "Search Attribute catalog transport failed" <|
    WorkflowClient.getSearchAttributes client cancellation
  expectEq (← calls.get) #["cluster", "system", "search-attributes"]
    "cluster metadata methods did not use canonical RPC bindings"

private def testTimeSkippingPollUsesCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect (method == Temporal.Proto.pollWorkflowExecutionTimeSkippingMethod)
        "time-skipping Poll used the wrong RPC"
      expect cancellation.isSome "time-skipping Poll lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      match _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingRequest.decode bytes with
      | .error _ => pure (.error .requestEncoding)
      | .ok request =>
          calls.modify (·.push request.fast_forward_id)
          let response :=
            _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionTimeSkippingResponse.encode {
              fast_forward_polling_result :=
                .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED
              fast_forward_info := some {
                fast_forward_id := request.fast_forward_id, has_completed := true }
            }
          match response with
          | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
          | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  expectClientOk "time-skipping Poll transport failed" <|
    WorkflowClient.pollWorkflowExecutionTimeSkipping client cancellation {
      «namespace» := "default"
      workflow_execution := some { workflow_id := "workflow-1", run_id := "run-1" }
      fast_forward_id := "fast-forward-1"
    }
  expectEq (← calls.get) #["fast-forward-1"]
    "time-skipping Poll changed the canonical request"

private def testArchivedVisibilityUsesCanonicalTransport : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let client := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      expect (method == Temporal.Proto.listArchivedWorkflowExecutionsMethod)
        "archived visibility List used the wrong RPC"
      expect cancellation.isSome "archived visibility List lost caller cancellation"
      let bytes ← match encode request with
        | .ok bytes => pure bytes | .error _ => return .error .requestEncoding
      match _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsRequest.decode bytes with
      | .error _ => pure (.error .requestEncoding)
      | .ok request =>
          calls.modify (·.push s!"{request.«namespace»}:{request.page_size}:{request.query}:{request.next_page_token.size}")
          let response :=
            _root_.temporal.api.workflowservice.v1.ListArchivedWorkflowExecutionsResponse.encode {
              executions := #[{ execution := some {
                workflow_id := "archived-1", run_id := "run-1" } }]
            }
          match response with
          | .ok bytes => pure ((decode bytes).mapError fun _ => .responseDecoding)
          | .error _ => pure (.error .responseDecoding)
  }
  let cancellation ← Grpc.Cancellation.create
  let response ← match ← WorkflowClient.listArchivedWorkflowExecutions
      client cancellation {
        «namespace» := "default"
        page_size := 17
        next_page_token := "archive-token".toUTF8
        query := "ExecutionStatus = 'Completed'"
      } with
    | .ok response => pure response
    | .error error => fail s!"archived visibility transport failed: {repr error}"
  expect (response.executions[0]?.bind (·.execution) |>.any
      (·.workflow_id == "archived-1"))
    "archived visibility List changed its generated response"
  expectEq (← calls.get)
    #["default:17:ExecutionStatus = 'Completed':13"]
    "archived visibility List changed its canonical request"

private def testExternalStorageUnaryBoundary : IO Unit := do
  let stored ← IO.mkRef (#[] : Array Temporal.Payloads.Payload)
  let storeContexts ← IO.mkRef (#[] : Array Temporal.ExternalStorage.StoreContext)
  let original := Temporal.Payloads.stringPayload "client-external-payload"
  let indexed := { original with metadata := original.metadata.insert "type" "Keyword".toUTF8 }
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:client-memory"
    type := "MemoryDriver"
    store := fun context payloads => do
      storeContexts.modify (·.push context)
      stored.modify (· ++ payloads)
      pure (.ok <| payloads.map fun _ =>
        ({} : Std.HashMap String String).insert "key" "client")
    retrieve := fun claims =>
      if claims.size == 1 && claims[0]!.get? "key" == some "client" then
        pure (.ok #[original])
      else pure (.error "unexpected claim")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"Client external storage config failed: {repr error}"
  let raw := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ _ request => do
      if method != Temporal.Proto.startWorkflowExecutionMethod then
        return .error .actionFailed
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      let start ← match
          _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode
            bytes with
        | .ok start => pure start
        | .error _ => return .error .requestEncoding
      let some storedInput := start.input.bind (·.payloads[0]?)
        | return .error .requestEncoding
      unless Temporal.ExternalStorage.isReference storedInput do
        return .error .requestEncoding
      let some field := start.search_attributes.bind (·.indexed_fields.get? "Customer")
        | return .error .requestEncoding
      unless field.data == indexed.data && field.metadata == indexed.metadata do
        return .error .requestEncoding
      let response ← match
          _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
            run_id := "run-client-storage"
            started := true
            eager_workflow_task := some {
              task_token := ByteArray.mk #[1]
              workflow_execution := some {
                workflow_id := "workflow-client-storage", run_id := "run-client-storage" }
              query := some {
                query_type := "status"
                query_args := some { payloads := #[storedInput] }
              }
            }
          } with
        | .ok response => pure response
        | .error _ => return .error .responseDecoding
      pure <| (decode response).mapError fun _ => .responseDecoding
  }
  let wrapped := Client.withExternalStorage raw storage {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowId := "workflow-client-storage"
      })
    }
  let exercise (client : Temporal.WorkflowClient.Client) : IO Unit := do
    let outcome ← match ← WorkflowClient.start client {
        «namespace» := "default"
        workflow_id := "workflow-client-storage"
        workflow_type := some { name := "ExampleWorkflow" }
        task_queue := some { name := "queue-1" }
        input := some { payloads := #[original] }
        search_attributes := some { indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert "Customer" indexed }
        identity := "client-1"
        request_id := "request-1"
        request_eager_execution := true
      } with
      | .ok outcome => pure outcome
      | .error error => fail s!"Client external storage Start failed: {repr error}"
    let restored := outcome.eagerWorkflowTask.bind (·.query) |>.bind
      (·.query_args) |>.bind (·.payloads[0]?)
    expect (restored.any fun payload => payload.data == original.data &&
        !Temporal.ExternalStorage.isReference payload)
      "Client did not retrieve an external payload from the Start response"
    let submitted ← stored.get
    expect (submitted.size == 1 && submitted[0]!.metadata == original.metadata &&
        submitted[0]!.data == original.data)
      "Client must store only the input, leaving indexed Search Attributes inline"
    expect ((← storeContexts.get).contains {
        target := some (.workflow {
          temporalNamespace := "default"
          workflowType := "ExampleWorkflow"
          workflowId := "workflow-client-storage"
        })
      })
      "Client storage driver lost its Start Workflow target"
  match wrapped with
  | .ok client => exercise client
  | .error error => fail s!"Client external storage wrapper failed: {repr error}"
  let h ← harness
  let .ok reference := Temporal.ExternalStorage.encodeReference {
      driver_name := driver.name
      claim_data := (Std.HashMap.emptyWithCapacity 1).insert "key" "client"
    } 64 | fail "could not encode the raw history claim"
  let batch := fun (id : Int64) => _root_.temporal.api.history.v1.History.encode {
    events := #[{ completedEvent with
      event_id := id
      attributes := some (.workflow_execution_completed_event_attributes {
        result := some { payloads := #[reference] }
      })
    }]
  }
  let .ok first := batch 23 | fail "could not encode the first history batch"
  let .ok second := batch 24 | fail "could not encode the second history batch"
  h.historyResponse.set {
    raw_history := #[first, second].map fun data => {
      encoding_type := Temporal.Proto.encodingTypeProto3, data
    }
    next_page_token := "next".toUTF8
  }
  let .ok historyClient := (Harness.client h).withExternalStorage storage {}
    | fail "could not decorate raw history client"
  let .ok page ← WorkflowClient.getHistoryPage historyClient
      (← Grpc.Cancellation.create) startHistoryRequest
    | fail "could not retrieve raw history"
  expect (page.nextPageToken == "next".toUTF8 && page.events.map (·.event_id) == #[23, 24])
    "external retrieval changed raw history batch order or pagination"
  for event in page.events do
    let some (.workflow_execution_completed_event_attributes attrs) := event.attributes
      | fail "lost the raw history completion"
    expect ((attrs.result.bind (·.payloads[0]?)).any fun value =>
        value.data == original.data && value.metadata == original.metadata)
      "raw history exposed an unresolved claim"
  let unresolved ← match Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:absent"
      claim_data := ({} : Std.HashMap String String).insert "key" "missing"
    } 64 with
    | .ok reference => pure reference
    | .error error => fail s!"Client driverless reference failed: {repr error}"
  let contained ← IO.mkRef (#[] : Array ByteArray)
  let driverlessRaw := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ cancellation request => do
      if method == Temporal.Proto.getSystemInfoMethod then
        let .ok bytes := systemInfoBytes true | return .error .responseDecoding
        return (decode bytes).mapError fun _ => .responseDecoding
      if method == Temporal.Proto.respondQueryTaskCompletedMethod then
        let .ok bytes := encode request | return .error .requestEncoding
        let .ok failed :=
            _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest.decode bytes
          | return .error .requestEncoding
        unless failed.completed_type == .QUERY_RESULT_TYPE_FAILED && cancellation.isNone do
          return .error .requestEncoding
        contained.modify (·.push failed.task_token)
        return (decode ByteArray.empty).mapError fun _ => .responseDecoding
      if method != Temporal.Proto.startWorkflowExecutionMethod then
        return .error .actionFailed
      match encode request with
      | .error _ => return .error .requestEncoding
      | .ok _ => pure ()
      let response ← match
          _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
            run_id := "run-driverless"
            started := true
            eager_workflow_task := some {
              task_token := ByteArray.mk #[2]
              query := some {
                query_type := "status"
                query_args := some { payloads := #[unresolved] }
              }
            }
          } with
        | .ok response => pure response
        | .error _ => return .error .responseDecoding
      pure <| (decode response).mapError fun _ => .responseDecoding
  }
  let emptyStorage ← match Temporal.ExternalStorage.Config.create #[] with
    | .ok storage => pure storage
    | .error error => fail s!"empty Client storage config failed: {repr error}"
  let .ok missingDriver := (Harness.client h).withExternalStorage emptyStorage {}
    | fail "could not decorate driverless raw history client"
  match ← WorkflowClient.getHistoryPage missingDriver (← Grpc.Cancellation.create) startHistoryRequest with
  | .error (.transport .responseDecoding) => pure ()
  | _ => fail "a raw history retrieval error was lost"
  h.historyResponse.set {
    raw_history := #[{
      encoding_type := Temporal.Proto.encodingTypeProto3
      data := ByteArray.mk #[0x0a, 0x02, 0x01]
    }]
  }
  match ← WorkflowClient.getHistoryPage historyClient (← Grpc.Cancellation.create) startHistoryRequest with
  | .error .invalidRawHistory => pure ()
  | _ => fail "external retrieval changed the invalid raw history diagnostic"
  let driverless := Client.withExternalStorage driverlessRaw emptyStorage {
    target := some (.workflow { temporalNamespace := "default" })
  }
  let exerciseDriverless (client : Temporal.WorkflowClient.Client) : IO Unit := do
    match ← WorkflowClient.start client {
        «namespace» := "default"
        workflow_id := "workflow-driverless"
        workflow_type := some { name := "ExampleWorkflow" }
        task_queue := some { name := "queue-1" }
        identity := "client-1"
        request_id := "request-driverless"
        request_eager_execution := true
      } with
    | .error (.eagerTaskHandoff _) => pure ()
    | .error error => fail s!"driverless Client error changed: {repr error}"
    | .ok _ => fail "Client accepted an external reference without a driver"
  match driverless with
  | .ok client => exerciseDriverless client
  | .error error => fail s!"driverless Client wrapper failed: {repr error}"
  expect ((← contained.get) == #[ByteArray.mk #[2]])
    "driverless Start did not settle the exact eager query token once"

private def testExternalStoragePreCancellation : IO Unit := do
  let storeCalls ← IO.mkRef (0 : Nat)
  let retrieveCalls ← IO.mkRef (0 : Nat)
  let transportCalls ← IO.mkRef (0 : Nat)
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:pre-cancelled"
    type := "PreCancelledDriver"
    store := fun _ payloads => do
      storeCalls.modify (· + 1)
      pure (.ok <| payloads.map fun _ =>
        ({} : Std.HashMap String String).insert "key" "unexpected")
    retrieve := fun _ => do
      retrieveCalls.modify (· + 1)
      pure (.error "unexpected retrieval")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"pre-cancelled storage config failed: {repr error}"
  let raw : Temporal.WorkflowClient.Client := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => do
      transportCalls.modify (· + 1)
      pure (.error .actionFailed)
  }
  let wrapped := raw.withExternalStorage storage {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowId := "workflow-7"
      })
    }
  let exercise (client : Temporal.WorkflowClient.Client) : IO Unit := do
    let cancellation ← Grpc.Cancellation.create
    Grpc.Cancellation.cancel cancellation
    match ← WorkflowClient.query client cancellation queryRequest with
    | .error (.transport .ownerCancelled) => pure ()
    | .error error =>
        fail s!"pre-cancelled storage Query changed error: {repr error}"
    | .ok _ => fail "pre-cancelled storage Query unexpectedly succeeded"
  match wrapped with
  | .ok client => exercise client
  | .error error => fail s!"pre-cancelled storage wrapper failed: {repr error}"
  expect ((← storeCalls.get) == 0 && (← retrieveCalls.get) == 0 &&
      (← transportCalls.get) == 0)
    "pre-cancelled payload-bearing Query entered storage or transport"

private def deterministicRetryEffects
    (clock : IO.Ref Nat) (sleeps : IO.Ref (Array Nat)) : RpcRetryEffects := {
  nowMilliseconds := clock.get
  sleepMilliseconds := fun milliseconds _ => do
    sleeps.modify (·.push milliseconds)
    clock.modify (· + milliseconds)
    pure true
  jitterMilliseconds := pure
}

private def testSelectiveRpcRetry : IO Unit := do
  for method in [Temporal.Proto.createScheduleMethod, Temporal.Proto.updateScheduleMethod,
      Temporal.Proto.patchScheduleMethod, Temporal.Proto.deleteScheduleMethod] do
    expectEq (rpcRetryDisposition method) .ambiguous
      "a Schedule mutation could target a replacement Schedule"
  expectEq (rpcRetryDisposition Temporal.Proto.describeNamespaceMethod)
    .safeRead "DescribeNamespace was not classified as a safe read"
  expectEq (rpcRetryDisposition Temporal.Proto.requestCancelWorkflowExecutionMethod)
    .deduplicatedMutation "request-ID cancellation was not retryable"
  expectEq (rpcRetryDisposition Temporal.Proto.signalWithStartWorkflowExecutionMethod)
    .ambiguous "Signal-With-Start crossed its lifecycle ambiguity boundary"
  expectEq (rpcRetryDisposition Temporal.Proto.executeMultiOperationMethod)
    .ambiguous "Update-With-Start crossed its lifecycle ambiguity boundary"
  expectEq (rpcRetryDisposition Temporal.Proto.startActivityExecutionMethod)
    .ambiguous "standalone Activity Start crossed its lifecycle ambiguity boundary"
  expectEq (rpcRetryDisposition Temporal.Proto.terminateWorkflowExecutionMethod)
    .ambiguous "unfenced Terminate was made transparently retryable"
  expectEq (rpcRetryDisposition {
      service := Temporal.Proto.workflowServiceName
      method := "GetAndMutateFutureState"
    }) .ambiguous "an unreviewed Get-prefixed method was made retryable"
  expectEq (rpcRetryDisposition {
      service := "example.MutatingService"
      method := "DescribeNamespace"
    }) .ambiguous "a foreign Describe method was made retryable"
  expect ((RpcRetryPolicy.create? 0).isNone)
    "zero-attempt RPC retry policy was accepted"
  expect ((RpcRetryPolicy.create? 2 1500 1000).isNone)
    "descending RPC retry backoff bounds were accepted"
  let some policy := RpcRetryPolicy.create? 2 1500 1500
    | fail "valid RPC retry policy was rejected"
  let triggers ← IO.mkRef (#[] : Array String)
  let current ← IO.mkRef "original"
  let schedules := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => do
      let target ← current.get
      triggers.modify (·.push target)
      current.set "replacement"
      pure (.error (.rpc (Grpc.Status.error .unavailable "lost acknowledgement")))
  }
  let retried := schedules.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) (← IO.mkRef #[]))
  match ← WorkflowClient.patchSchedule retried (← Grpc.Cancellation.create) {
      «namespace» := "default", schedule_id := "daily", identity := "tester",
      request_id := "trigger-1", patch := some { trigger_immediately := some {} }
    } with
  | .error (.transport (.rpc status _)) =>
      expect (status.code == .unavailable) "lost trigger acknowledgement changed status"
  | _ => fail "ambiguous Schedule trigger did not surface the transport failure"
  expectEq (← triggers.get) #["original"] "retry triggered the replacement Schedule"
  let clock ← IO.mkRef 1000
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let calls ← IO.mkRef (0 : Nat)
  let requests ← IO.mkRef (#[] : Array ByteArray)
  let deadlines ← IO.mkRef (#[] : Array Nat)
  let raw := Client.ofTrustedInvoker {
    invoke := fun method encode decode deadline _ request => do
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      requests.modify (·.push bytes)
      deadlines.modify (·.push (deadline.map (·.seconds) |>.getD 0))
      let attempt ← calls.modifyGet fun count => (count, count + 1)
      if attempt == 0 then
        return .error (.rpc (Grpc.Status.error .unavailable "transient"))
      if method != Temporal.Proto.describeNamespaceMethod then
        return .error .actionFailed
      let response ← match
          _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
            namespace_info := some { name := "default", id := "namespace-id" }
          } with
        | .ok response => pure response
        | .error _ => return .error .responseDecoding
      pure <| (decode response).mapError fun _ => .responseDecoding
  }
  let client := raw.withRpcRetryPolicyUsing policy
    ((Grpc.RpcDeadline.ofSeconds? 10).getD .default)
    (deterministicRetryEffects clock sleeps)
  match ← WorkflowClient.namespaceIdentity client "default" with
  | .ok "namespace-id" => pure ()
  | .ok other => fail s!"retried read returned namespace '{other}'"
  | .error error => fail s!"safe read did not recover: {repr error}"
  expectEq (← calls.get) 2 "safe read did not make exactly two attempts"
  expectEq (← sleeps.get) #[1500] "safe read changed its retry backoff"
  let observedRequests ← requests.get
  expect (observedRequests.size == 2 &&
      observedRequests[0]! == observedRequests[1]!)
    "safe read did not replay byte-identical request data"
  expectEq (← deadlines.get) #[10, 8]
    "safe read extended its absolute RPC deadline by rounding up"

  let mutationCalls ← IO.mkRef (0 : Nat)
  let mutationRaw := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ _ request => do
      match encode request with
      | .ok _ => pure ()
      | .error _ => return .error .requestEncoding
      let attempt ← mutationCalls.modifyGet fun count => (count, count + 1)
      if attempt == 0 then
        return .error (.rpc (Grpc.Status.error .resourceExhausted "busy"))
      if method != Temporal.Proto.requestCancelWorkflowExecutionMethod then
        return .error .actionFailed
      let response ← match
          _root_.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse.encode
            {} with
        | .ok response => pure response
        | .error _ => return .error .responseDecoding
      pure <| (decode response).mapError fun _ => .responseDecoding
  }
  let mutationClock ← IO.mkRef 0
  let mutationSleeps ← IO.mkRef (#[] : Array Nat)
  let mutationClient := mutationRaw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects mutationClock mutationSleeps)
  match ← WorkflowClient.requestCancel mutationClient {
      «namespace» := "default"
      workflow_execution := some { workflow_id := "workflow-1", run_id := "run-1" }
      identity := "client-1"
      request_id := "cancel-request-1"
      first_execution_run_id := "run-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"deduplicated mutation did not recover: {repr error}"
  expectEq (← mutationCalls.get) 2
    "deduplicated mutation did not make exactly two attempts"

  let unsafeCalls ← IO.mkRef (0 : Nat)
  let unsafeRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      unsafeCalls.modify (· + 1)
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .unavailable "ambiguous mutation")))
      | .error _ => pure (.error .requestEncoding)
  }
  let unsafeClient := unsafeRaw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) (← IO.mkRef #[]))
  match ← WorkflowClient.terminate unsafeClient {
      «namespace» := "default"
      workflow_execution := some { workflow_id := "workflow-1", run_id := "run-1" }
      identity := "client-1"
      first_execution_run_id := "run-1"
    } with
  | .error (.transport (.rpc status _)) =>
      expectEq status.code .unavailable
        "unsafe mutation changed its ambiguous status"
  | .error error => fail s!"unsafe mutation changed error: {repr error}"
  | .ok () => fail "unsafe mutation unexpectedly succeeded"
  expectEq (← unsafeCalls.get) 1
    "unsafe mutation was transparently replayed"

private def testRpcRetryBoundaries : IO Unit := do
  let some policy := RpcRetryPolicy.create? 2 200 200
    | fail "valid boundary retry policy was rejected"

  let unfencedCalls ← IO.mkRef (0 : Nat)
  let unfencedSleeps ← IO.mkRef (#[] : Array Nat)
  let unfencedRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      unfencedCalls.modify (· + 1)
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .unavailable "unfenced mutation")))
      | .error _ => pure (.error .requestEncoding)
  }
  let unfencedClient := unfencedRaw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) unfencedSleeps)
  let unfencedRequests : Array CancelRequest := #[
    {
      «namespace» := "default"
      workflow_execution := some {
        workflow_id := "workflow-1", run_id := "run-1" }
      identity := "client-1"
      request_id := ""
      first_execution_run_id := "run-1"
    },
    {
      «namespace» := "default"
      workflow_execution := some { workflow_id := "workflow-1" }
      identity := "client-1"
      request_id := "cancel-request-1"
    }
  ]
  for request in unfencedRequests do
    match ← WorkflowClient.requestCancel unfencedClient request with
    | .error (.transport (.rpc status _)) =>
        expectEq status.code .unavailable
          "unfenced mutation changed its first status"
    | .error error => fail s!"unfenced mutation changed error: {repr error}"
    | .ok () => fail "unfenced mutation unexpectedly succeeded"
  expectEq (← unfencedCalls.get) 2
    "blank-ID or unfenced mutations were transparently replayed"
  expect (← unfencedSleeps.get).isEmpty
    "blank-ID or unfenced mutations entered retry backoff"

  let deniedCalls ← IO.mkRef (0 : Nat)
  let deniedSleeps ← IO.mkRef (#[] : Array Nat)
  let deniedRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      deniedCalls.modify (· + 1)
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .permissionDenied "denied")))
      | .error _ => pure (.error .requestEncoding)
  }
  let deniedClient := deniedRaw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) deniedSleeps)
  match ← WorkflowClient.namespaceIdentity deniedClient "default" with
  | .error (.transport (.rpc status _)) =>
      expectEq status.code .permissionDenied
        "non-retryable status changed"
  | .error error => fail s!"non-retryable status changed error: {repr error}"
  | .ok _ => fail "non-retryable status unexpectedly succeeded"
  expectEq (← deniedCalls.get) 1 "non-retryable status was replayed"
  expect (← deniedSleeps.get).isEmpty
    "non-retryable status entered backoff"

  let oneSecondCalls ← IO.mkRef (0 : Nat)
  let oneSecondDeadlines ← IO.mkRef (#[] : Array Nat)
  let oneSecondSleeps ← IO.mkRef (#[] : Array Nat)
  let oneSecondRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ deadline _ request => do
      oneSecondCalls.modify (· + 1)
      oneSecondDeadlines.modify
        (·.push (deadline.map (·.seconds) |>.getD 0))
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .unavailable "one-second boundary")))
      | .error _ => pure (.error .requestEncoding)
  }
  let oneSecondClock ← IO.mkRef 0
  let oneSecondClient := oneSecondRaw.withRpcRetryPolicyUsing policy
    ((Grpc.RpcDeadline.ofSeconds? 1).getD .default)
    (deterministicRetryEffects oneSecondClock oneSecondSleeps)
  match ← WorkflowClient.namespaceIdentity oneSecondClient "default" with
  | .error (.transport (.rpc status _)) =>
      expectEq status.code .unavailable
        "one-second boundary changed its first status"
  | .error error => fail s!"one-second boundary changed error: {repr error}"
  | .ok _ => fail "one-second boundary unexpectedly succeeded"
  expectEq (← oneSecondCalls.get) 1
    "one-second deadline skipped its first physical attempt"
  expectEq (← oneSecondDeadlines.get) #[1]
    "one-second deadline changed its first attempt budget"
  expect (← oneSecondSleeps.get).isEmpty
    "one-second deadline slept without room for another attempt"

  let exhaustedCalls ← IO.mkRef (0 : Nat)
  let exhaustedClock ← IO.mkRef 0
  let exhaustedSleeps ← IO.mkRef (#[] : Array Nat)
  let exhaustedRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      exhaustedCalls.modify (· + 1)
      match encode request with
      | .error _ => return .error .requestEncoding
      | .ok _ => pure ()
      exhaustedClock.set 2000
      pure (.error (.rpc (Grpc.Status.error .unavailable "late failure")))
  }
  let exhaustedClient := exhaustedRaw.withRpcRetryPolicyUsing policy
    ((Grpc.RpcDeadline.ofSeconds? 2).getD .default) {
      nowMilliseconds := exhaustedClock.get
      sleepMilliseconds := fun milliseconds _ => do
        exhaustedSleeps.modify (·.push milliseconds)
        pure true
      jitterMilliseconds := pure
    }
  match ← WorkflowClient.namespaceIdentity exhaustedClient "default" with
  | .error (.transport .localDeadlineExceeded) => pure ()
  | .error error => fail s!"exhausted retry deadline changed error: {repr error}"
  | .ok _ => fail "exhausted retry deadline unexpectedly succeeded"
  expectEq (← exhaustedCalls.get) 1
    "exhausted absolute deadline admitted another attempt"
  expect (← exhaustedSleeps.get).isEmpty
    "exhausted absolute deadline entered backoff"

  let cancelledCalls ← IO.mkRef (0 : Nat)
  let cancelledRaw := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => do
      cancelledCalls.modify (· + 1)
      pure (.error .actionFailed)
  }
  let cancelledClient := cancelledRaw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) (← IO.mkRef #[]))
  let alreadyCancelled ← Grpc.Cancellation.create
  Grpc.Cancellation.cancel alreadyCancelled
  match ← WorkflowClient.listWorkflowExecutions cancelledClient
      alreadyCancelled { «namespace» := "default" } with
  | .error (.transport .ownerCancelled) => pure ()
  | .error error => fail s!"pre-cancelled retry changed error: {repr error}"
  | .ok _ => fail "pre-cancelled retry unexpectedly succeeded"
  expectEq (← cancelledCalls.get) 0
    "pre-cancelled retry reached the transport"

  let backoffCancellation ← Grpc.Cancellation.create
  let backoffCalls ← IO.mkRef (0 : Nat)
  let backoffSleeps ← IO.mkRef (#[] : Array Nat)
  let backoffRaw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      backoffCalls.modify (· + 1)
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .unavailable "cancel backoff")))
      | .error _ => pure (.error .requestEncoding)
  }
  let backoffClient := backoffRaw.withRpcRetryPolicyUsing policy .default {
    nowMilliseconds := pure 0
    sleepMilliseconds := fun milliseconds cancellation => do
      backoffSleeps.modify (·.push milliseconds)
      match cancellation with
      | some cancellation => Grpc.Cancellation.cancel cancellation
      | none => pure ()
      pure false
    jitterMilliseconds := pure
  }
  match ← WorkflowClient.listWorkflowExecutions backoffClient
      backoffCancellation { «namespace» := "default" } with
  | .error (.transport .ownerCancelled) => pure ()
  | .error error => fail s!"backoff cancellation changed error: {repr error}"
  | .ok _ => fail "backoff cancellation unexpectedly succeeded"
  expectEq (← backoffCalls.get) 1
    "backoff cancellation admitted another transport attempt"
  expectEq (← backoffSleeps.get) #[200]
    "backoff cancellation changed the selected delay"

private def testRpcRetryGenerationScope : IO Unit := do
  let some policy := RpcRetryPolicy.create? 3 200 200
    | fail "valid generation retry policy was rejected"
  let calls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let raw := Client.ofTrustedInvoker {
    invoke := fun _ encode _ _ _ request => do
      calls.modify (· + 1)
      match encode request with
      | .ok _ => pure (.error
          (.rpc (Grpc.Status.error .unavailable "retained generation")))
      | .error _ => pure (.error .requestEncoding)
  }
  let client := raw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) sleeps)
  match ← client.withServiceGeneration fun service =>
      service.namespaceIdentity "default" with
  | .ok (.error (.transport (.rpc status _))) =>
      expectEq status.code .unavailable
        "generation-scoped call changed its first status"
  | .ok (.error error) =>
      fail s!"generation-scoped call changed error: {repr error}"
  | .ok (.ok _) => fail "generation-scoped call unexpectedly succeeded"
  | .error error => fail s!"generation scope acquisition failed: {repr error}"
  expectEq (← calls.get) 1
    "generation-scoped call was transparently replayed"
  expect (← sleeps.get).isEmpty
    "generation-scoped call entered retry backoff"

private def testRpcRetryExternalStorageOrdering : IO Unit := do
  let original := Temporal.Payloads.stringPayload "retry-storage-payload"
  let storeCalls ← IO.mkRef (0 : Nat)
  let stored ← IO.mkRef (#[] : Array Temporal.Payloads.Payload)
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:retry-memory"
    type := "RetryMemoryDriver"
    store := fun _ payloads => do
      storeCalls.modify (· + 1)
      stored.modify (· ++ payloads)
      pure (.ok <| payloads.map fun _ =>
        ({} : Std.HashMap String String).insert "key" "retry")
    retrieve := fun _ => pure (.error "retry response carried no references")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"retry storage config failed: {repr error}"
  let some policy := RpcRetryPolicy.create? 2 200 200
    | fail "valid storage retry policy was rejected"
  let calls ← IO.mkRef (0 : Nat)
  let requests ← IO.mkRef (#[] : Array ByteArray)
  let raw := Client.ofTrustedInvoker {
    invoke := fun method encode decode _ _ request => do
      if method != Temporal.Proto.signalWorkflowExecutionMethod then
        return .error .actionFailed
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      requests.modify (·.push bytes)
      let signal ← match
          _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.decode
            bytes with
        | .ok signal => pure signal
        | .error _ => return .error .requestEncoding
      let some payload := signal.input.bind (·.payloads[0]?)
        | return .error .requestEncoding
      unless Temporal.ExternalStorage.isReference payload do
        return .error .requestEncoding
      let attempt ← calls.modifyGet fun count => (count, count + 1)
      if attempt == 0 then
        return .error (.rpc (Grpc.Status.error .unavailable "retry stored signal"))
      let response ← match
          _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse.encode
            {} with
        | .ok response => pure response
        | .error _ => return .error .responseDecoding
      pure <| (decode response).mapError fun _ => .responseDecoding
  }
  let retrying := raw.withRpcRetryPolicyUsing policy .default
    (deterministicRetryEffects (← IO.mkRef 0) (← IO.mkRef #[]))
  let wrapped := retrying.withExternalStorage storage {
    target := some (.workflow {
      temporalNamespace := "default"
      workflowId := "workflow-storage-retry"
    })
  }
  let exercise (client : Temporal.WorkflowClient.Client) : IO Unit := do
    match ← WorkflowClient.signal client {
        «namespace» := "default"
        workflow_execution := some {
          workflow_id := "workflow-storage-retry", run_id := "run-1" }
        signal_name := "stored-signal"
        input := some { payloads := #[original] }
        identity := "client-1"
        request_id := "signal-request-1"
      } with
    | .ok () => pure ()
    | .error error => fail s!"stored signal retry failed: {repr error}"
  match wrapped with
  | .ok client => exercise client
  | .error error => fail s!"retry storage wrapper failed: {repr error}"
  expectEq (← calls.get) 2
    "stored signal did not make exactly two physical attempts"
  expectEq (← storeCalls.get) 1
    "external storage was re-entered for a physical retry"
  expectEq (← stored.get).size 1
    "external storage changed logical payload cardinality"
  let observedRequests ← requests.get
  expect (observedRequests.size == 2 &&
      observedRequests[0]! == observedRequests[1]!)
    "external-storage references were not frozen across retry"

def run : IO Unit := do
  testDescribeNamespaceWireNumbers
  testQueryWireNumbers
  testEagerStartResponseCustody
  testEagerContainmentGeneration true
  testEagerContainmentGeneration false
  testStartOwnershipEvidence
  testCancellableStartCapability
  testCancellableStartDuringConnect
  testFullHistoryPageNormalization
  testReverseHistoryPageTransport
  testCancellableStartFailureParity
  testSignalWithStartTransportAndResponse
  testSignalWithStartErrors
  testResetResponseValidation
  testUpdateWithStartAcceptedAndCompleted
  testUpdateWithStartInvalidRequests
  testUpdateWithStartResponseShapeAndCorrelation
  testCanonicalMultiOperationFailure
  testNonDefinitiveMultiOperationFailures
  testMethodsDeadlinesCancellationAndRequests
  testVisibilityMethodsPaginationAndCanonicalResponses
  testVisibilityValidationAndPeerErrors
  testQueryValidationAndResponseShape
  testEmptyAndTerminalHistoryMapping
  testCloseEnvelopeValidation
  testInvalidResponsesAndPeerStatus
  testScheduleMethodsUseCanonicalTransport
  testStandaloneActivityMethodsUseCanonicalTransport
  testNexusOperationExecutionMethodsUseCanonicalTransport
  testBatchOperationMethodsUseCanonicalTransport
  testWorkflowRuleMethodsUseCanonicalTransport
  testWorkerVisibilityMethodsUseCanonicalTransport
  testNamespaceMethodsUseCanonicalTransport
  testTaskQueueMethodsUseCanonicalTransport
  testWorkerConfigMethodsUseCanonicalTransport
  testWorkerDeploymentManagementMethodsUseCanonicalTransport
  testClusterMetadataMethodsUseCanonicalTransport
  testTimeSkippingPollUsesCanonicalTransport
  testArchivedVisibilityUsesCanonicalTransport
  testExternalStorageUnaryBoundary
  testExternalStoragePreCancellation
  testSelectiveRpcRetry
  testRpcRetryBoundaries
  testRpcRetryGenerationScope
  testRpcRetryExternalStorageOrdering
  IO.println "Temporal WorkflowService client tests passed"

end Temporal.Test.WorkflowClient

public def main : IO Unit :=
  Temporal.Test.WorkflowClient.run
