import Temporal.Client.WorkflowClient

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
    Array Temporal.Cancellation := #[]
  namespaces : Array DescribeNamespaceRequest := #[]
  descriptions : Array DescribeRequest := #[]
  cancellations : Array CancelRequest := #[]
  terminations : Array TerminateRequest := #[]
  signals : Array SignalRequest := #[]
  queries : Array QueryRequest := #[]
  queryCancellations : Array Temporal.Cancellation := #[]
  histories : Array HistoryRequest := #[]

private structure Harness where
  captured : IO.Ref Captured
  startResponse : IO.Ref StartResponse
  namespaceResponse : IO.Ref DescribeNamespaceResponse
  describeResponse : IO.Ref DescribeResponse
  queryResponse : IO.Ref QueryResponse
  historyResponse : IO.Ref HistoryResponse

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
              | some signal => Temporal.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode
                  (← h.startResponse.get))
                |>.mapError fun _ => .responseDecoding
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
              | some signal => Temporal.Cancellation.cancel signal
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
                  Temporal.Cancellation.cancel signal
              | none => pure ()
              pure <|
                (_root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.encode
                  (← h.historyResponse.get))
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
    started := true
    status := Temporal.Proto.workflowExecutionStatusRunning
  } : StartResponse)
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
  let queryResponse ← IO.mkRef ({
    query_result := some {}
  } : QueryResponse)
  pure {
    captured
    startResponse
    namespaceResponse
    describeResponse
    queryResponse
    historyResponse
  }

private def encodeStart (value : StartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
        value with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode StartWorkflowExecutionRequest"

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
  identity := "client-instance"
  request_id := "request-7"
  workflow_id_reuse_policy :=
    Temporal.Proto.workflowIdReuseAllowDuplicate
  request_eager_execution := false
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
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
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := startRequest.workflow_type
    task_queue := startRequest.task_queue
    input := startRequest.input
    original_execution_run_id := "run-7"
    identity := startRequest.identity
    first_execution_run_id := "run-7"
    attempt := 1
  })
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
    history := some { events := #[startedEvent] }
  }
  let evidence ← match ← WorkflowClient.getStartEvidence
      (Harness.client h) startHistoryRequest with
    | .ok evidence => pure evidence
    | .error error => fail s!"start-event evidence failed: {repr error}"
  match evidence.workflowType with
  | some workflowType =>
      expectEq workflowType.name exampleWorkflowType
        "start evidence lost the workflow type"
  | none => fail "start evidence omitted the workflow type"
  match evidence.taskQueue with
  | some taskQueue =>
      expectEq taskQueue.name "client-instance"
        "start evidence lost the task queue"
  | none => fail "start evidence omitted the task queue"
  match evidence.input with
  | some input =>
      expectEq input.payloads.size 1
        "start evidence lost the input"
  | none => fail "start evidence omitted the input"
  expectEq evidence.originalExecutionRunId "run-7"
    "start evidence lost the original run"
  expectEq evidence.identity startRequest.identity
    "start evidence lost the starter identity"
  expectEq evidence.firstExecutionRunId "run-7"
    "start evidence lost the first-run fence"
  expectEq evidence.attempt 1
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

  h.historyResponse.set {
    history := some { events := #[{ startedEvent with event_id := 2 }] }
  }
  match ← WorkflowClient.getStartEvidence
      (Harness.client h) startHistoryRequest with
  | .error .invalidHistoryResponse => pure ()
  | _ => fail "a non-initial history event was accepted as Start evidence"

private def testCancellableStartCapability : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let ordinary ← match ← WorkflowClient.start client startRequest with
    | .ok outcome => pure outcome
    | .error error => fail s!"ordinary Start failed: {repr error}"
  let cancellation ← Temporal.Cancellation.create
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
  expect (← Temporal.Cancellation.same
      observedCancellation cancellation)
    "Start transport received a different cancellation capability"

private def testCancellableStartFailureParity : IO Unit := do
  let h ← harness
  h.startResponse.set { run_id := "" }
  let ordinaryInvalid ←
    WorkflowClient.start (Harness.client h) startRequest
  let invalidCancellation ← Temporal.Cancellation.create
  let cancellableInvalid ← WorkflowClient.startWithCancellation
    (Harness.client h) invalidCancellation startRequest
  match ordinaryInvalid, cancellableInvalid with
  | .error .invalidStartResponse, .error .invalidStartResponse => pure ()
  | ordinary, cancellable =>
      fail (s!"Start response validation diverged: ordinary={repr ordinary}, " ++
        s!"cancellable={repr cancellable}")

  let expected := Grpc.Status.error .resourceExhausted "Temporal overloaded"
  let seen ← IO.mkRef
    (#[] : Array (Option Temporal.Cancellation))
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ cancellation _ => do
      seen.modify fun values => values.push cancellation
      pure (.error (.rpc expected))
  }
  let ordinaryPeer ← WorkflowClient.start peer startRequest
  let peerCancellation ← Temporal.Cancellation.create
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
  expect (← Temporal.Cancellation.same
      observedCancellation peerCancellation)
    "peer-error transport received a different cancellation capability"

  let defaultService : Service := {
    start := fun _ => pure (.error (.transport .actionFailed))
    describe := fun _ => pure (.error (.transport .actionFailed))
    requestCancel := fun _ => pure (.error (.transport .actionFailed))
    getClosePage := fun _ _ => pure (.error (.transport .actionFailed))
  }
  let defaultCancellation ← Temporal.Cancellation.create
  match ← defaultService.startWithCancellation
      defaultCancellation startRequest with
  | .error (.transport .channelClosed) => pure ()
  | other =>
      fail s!"default cancellable Start did not fail closed: {repr other}"
  expect (!(← defaultCancellation.isCancelled))
    "fail-closed Service default consumed the caller's cancellation"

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

  match ← WorkflowClient.signal client signalRequest with
  | .ok () => pure ()
  | .error error => fail s!"signal failed: {repr error}"

  h.queryResponse.set { query_result := some resultPayloads }
  let queryCancellation ← Temporal.Cancellation.create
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
  let cancellation ← Temporal.Cancellation.create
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
  expectEq captured.signals.size 1
    "signal request was not invoked exactly once"
  expectEq captured.queries.size 1
    "Query request was not invoked exactly once"
  expectEq captured.queryCancellations.size 1
    "Query transport observed the wrong cancellation count"
  let some observedQueryCancellation := captured.queryCancellations[0]?
    | fail "Query transport lost the captured cancellation capability"
  expect (← Temporal.Cancellation.same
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
  expect ((← encodeSignal captured.signals[0]!) ==
    (← encodeSignal signalRequest))
    "signal request changed across the typed invoker"
  expect ((← encodeQuery captured.queries[0]!) ==
    (← encodeQuery queryRequest))
    "Query request changed across the typed invoker"
  expect ((← encodeHistory captured.histories[0]!) ==
    (← encodeHistory (historyRequest)))
    "history request changed across the typed invoker"

private def testQueryValidationAndResponseShape : IO Unit := do
  let h ← harness
  h.queryResponse.set {
    query_rejected := some {
      status := Temporal.Proto.workflowExecutionStatusCompleted
    }
  }
  match ← WorkflowClient.query (Harness.client h)
      (← Temporal.Cancellation.create) queryRequest with
  | .ok (.rejected status) =>
      expectEq status
        Temporal.Proto.workflowExecutionStatusCompleted.toInt32
        "Query rejection lost its exact Workflow status"
  | .ok (.answered _) => fail "rejected Query was mapped to an answer"
  | .error error => fail s!"rejected Query failed: {repr error}"

  h.queryResponse.set {}
  match ← WorkflowClient.query (Harness.client h)
      (← Temporal.Cancellation.create) queryRequest with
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
      (← Temporal.Cancellation.create) queryRequest with
  | .error .invalidQueryResponse => pure ()
  | .error error => fail s!"ambiguous Query response returned {repr error}"
  | .ok _ => fail "Query response containing both variants was accepted"

  let invalidCancellation ← Temporal.Cancellation.create
  let invalidRequest : QueryRequest := {
    queryRequest with
    execution := some {
      workflow_id := "workflow-7"
      run_id := ""
    }
  }
  let callsBefore := (← h.captured.get).calls.size
  match ← WorkflowClient.query (Harness.client h)
      invalidCancellation invalidRequest with
  | .error .invalidQueryRequest => pure ()
  | .error error => fail s!"inexact Query request returned {repr error}"
  | .ok _ => fail "Query request without an exact run ID was accepted"
  expect ((← h.captured.get).calls.size == callsBefore)
    "invalid exact-run Query request reached the transport"
  expect (!(← invalidCancellation.isCancelled))
    "rejected Query request consumed its caller cancellation"

private def getPage
    (h : Harness) (response : HistoryResponse) :
    IO (Except Error ClosePage) := do
  h.historyResponse.set response
  WorkflowClient.getClosePage (Harness.client h)
    (← Temporal.Cancellation.create) (historyRequest)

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

def run : IO Unit := do
  testDescribeNamespaceWireNumbers
  testQueryWireNumbers
  testStartOwnershipEvidence
  testCancellableStartCapability
  testCancellableStartFailureParity
  testMethodsDeadlinesCancellationAndRequests
  testQueryValidationAndResponseShape
  testEmptyAndTerminalHistoryMapping
  testCloseEnvelopeValidation
  testInvalidResponsesAndPeerStatus
  IO.println "Temporal WorkflowService client tests passed"

end Temporal.Test.WorkflowClient

def main : IO Unit :=
  Temporal.Test.WorkflowClient.run
