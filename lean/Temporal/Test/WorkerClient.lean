import Temporal.Worker.Client

namespace Temporal.Test.WorkerClient

open Temporal
open Temporal.WorkerClient

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def exampleWorkflowType : String := "ExampleWorkflow"

private def exampleActivityType : String := "ExampleActivity"

private structure CallShape where
  path : String
  deadlineSeconds : Option Nat
  cancellation : Bool
deriving BEq, Repr

private structure Harness where
  calls : IO.Ref (Array CallShape)
  requests : IO.Ref (Array ByteArray)
  workflowTaskCompletionPagination : IO.Ref (Option Bool)
  workflowTaskCompletionSizeLimitError : IO.Ref (Option Int64)
  sdkMetadata : IO.Ref Bool
  workflowResponse : IO.Ref PollWorkflowResponse
  activityResponse : IO.Ref PollActivityResponse
  nexusResponse : IO.Ref PollNexusResponse

private def encodeResponse
    (method : Grpc.MethodName) (h : Harness) :
    IO (Except Temporal.Transport.CallError ByteArray) := do
  if method == Temporal.Proto.describeNamespaceMethod then
    let pagination ← h.workflowTaskCompletionPagination.get
    let completionLimit ← h.workflowTaskCompletionSizeLimitError.get
    pure <|
      (_root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
        namespace_info := some {
          name := "default"
          id := "00000000-0000-0000-0000-0000000000cc"
          capabilities := pagination.map fun supported => {
            workflow_task_completion_pagination := supported
            worker_heartbeats := supported
            worker_commands := supported
            worker_poll_complete_on_shutdown := supported
            poller_autoscaling_auto_enroll := supported
            poller_autoscaling := supported
          }
          limits := completionLimit.map fun limit => {
            workflow_task_completion_size_limit_error := limit
          }
        }
        poller_groups_info := some {
          version := 7
          poller_groups := #[{ id := "group-a", weight := 1.0 }]
        }
      }).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.getSystemInfoMethod then
    let sdkMetadata ← h.sdkMetadata.get
    pure <|
      (_root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.encode {
        capabilities := some { sdk_metadata := sdkMetadata }
      }).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.pollWorkflowTaskQueueMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.encode
        (← h.workflowResponse.get)).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondWorkflowTaskCompletedMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondWorkflowTaskFailedMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondQueryTaskCompletedMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.resetStickyTaskQueueMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.shutdownWorkerMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.ShutdownWorkerResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.recordWorkerHeartbeatMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.pollActivityTaskQueueMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse.encode
        (← h.activityResponse.get)).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondActivityTaskCompletedMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondActivityTaskFailedMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.respondActivityTaskCanceledMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse.encode
        {}).mapError fun _ => .responseDecoding
  else if method ==
      Temporal.Proto.recordActivityTaskHeartbeatMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse.encode
        { cancel_requested := true }).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.getWorkflowExecutionHistoryMethod then
    pure <|
      (_root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.encode
        { history := some {} }).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.pollNexusTaskQueueMethod then
    pure <| (_root_.temporal.api.workflowservice.v1.PollNexusTaskQueueResponse.encode
      (← h.nexusResponse.get)).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.respondNexusTaskCompletedMethod then
    pure <| (_root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedResponse.encode
      {}).mapError fun _ => .responseDecoding
  else if method == Temporal.Proto.respondNexusTaskFailedMethod then
    pure <| (_root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedResponse.encode
      {}).mapError fun _ => .responseDecoding
  else
    pure (.error .actionFailed)

private def Harness.client (h : Harness) : Client :=
  Client.ofTrustedInvoker {
    invoke := fun method encode decode deadline cancellation request => do
      h.calls.modify (·.push {
        path := method.path
        deadlineSeconds := deadline.map (·.seconds)
        cancellation := cancellation.isSome
      })
      let bytes ← match encode request with
        | .ok bytes => pure bytes
        | .error _ => return .error .requestEncoding
      h.requests.modify (·.push bytes)
      if let some signal := cancellation then
        Temporal.Cancellation.cancel signal
      match ← encodeResponse method h with
      | .error error => pure (.error error)
      | .ok response =>
          pure <| decode response |>.mapError fun _ => .responseDecoding
  }

private def harness : IO Harness := do
  let calls ← IO.mkRef (#[] : Array CallShape)
  let requests ← IO.mkRef (#[] : Array ByteArray)
  let workflowTaskCompletionPagination ← IO.mkRef (some true)
  let workflowTaskCompletionSizeLimitError ← IO.mkRef (some (1024 : Int64))
  let sdkMetadata ← IO.mkRef true
  let workflowResponse ← IO.mkRef ({
    task_token := ByteArray.mk #[1, 2]
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := "run-1"
    }
    workflow_type := some { name := exampleWorkflowType }
    history := some { events := #[] }
  } : PollWorkflowResponse)
  let activityResponse ← IO.mkRef ({
    task_token := ByteArray.mk #[3, 4]
    workflow_namespace := "default"
    workflow_type := some { name := exampleWorkflowType }
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := "run-1"
    }
    activity_type := some {
      name := exampleActivityType
    }
    activity_id := "1"
    input := some { payloads := #[] }
    attempt := 1
  } : PollActivityResponse)
  let nexusResponse ← IO.mkRef ({
    task_token := ByteArray.mk #[5, 6]
    poller_group_id := "nexus-group"
    request := some {
      variant := some (.start_operation {
        service := "payments", operation := "charge"
      })
    }
  } : PollNexusResponse)
  pure {
    calls
    requests
    workflowTaskCompletionPagination
    workflowTaskCompletionSizeLimitError
    sdkMetadata
    workflowResponse
    activityResponse
    nexusResponse
  }

private def workflowPollRequest : PollWorkflowRequest := {
  «namespace» := "default"
  task_queue := some { name := "queue-1" }
  identity := "worker-1"
}

private def activityPollRequest : PollActivityRequest := {
  «namespace» := "default"
  task_queue := some { name := "queue-1" }
  identity := "worker-1"
}

private def nexusPollRequest : PollNexusRequest := {
  «namespace» := "default"
  task_queue := some { name := "queue-1" }
  identity := "worker-1"
}

private def testNamespaceIdentityUsesWorkerInvoker : IO Unit := do
  let h ← harness
  match ← namespaceIdentity (Harness.client h) "default" with
  | .ok identity =>
      expectEq identity "00000000-0000-0000-0000-0000000000cc"
        "worker namespace probe lost the immutable server identity"
  | .error error => fail s!"worker namespace probe failed: {repr error}"
  expectEq (← h.calls.get) #[{
    path :=
      "/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace"
    deadlineSeconds := none
    cancellation := false
  }] "worker namespace evidence did not use the selected invoker"

private def testNamespaceDescriptionCarriesInitialRouting : IO Unit := do
  let h ← harness
  match ← namespaceDescription (Harness.client h) "default" with
  | .error error => fail s!"worker namespace description failed: {repr error}"
  | .ok description =>
      expectEq description.identity
        "00000000-0000-0000-0000-0000000000cc"
        "namespace description changed the immutable identity"
      expect description.workflowTaskCompletionPaginationSupported
        "namespace description lost Workflow Task completion pagination support"
      expect description.workerHeartbeatsSupported
        "namespace description lost Worker heartbeat support"
      expect description.workerCommandsSupported
        "namespace description lost Worker Commands support"
      expect description.workerPollCompleteOnShutdownSupported
        "namespace description lost server-assisted poll shutdown support"
      expect description.pollerAutoscalingAutoEnrollSupported
        "namespace description lost poller autoscaling auto-enrollment"
      expect description.pollerAutoscalingSupported
        "namespace description lost poller autoscaling support"
      expectEq description.workflowTaskCompletionSizeLimitError 1024
        "namespace description changed the Workflow Task completion size limit"
      let some groups := description.pollerGroupsInfo
        | fail "namespace description omitted initial poller groups"
      expect (groups.version == 7 && groups.poller_groups.size == 1 &&
          groups.poller_groups[0]!.id == "group-a")
        "namespace description changed initial poller routing"

private def testNamespaceCompletionCapabilityNormalization : IO Unit := do
  let defaults : NamespaceDescription := { identity := "namespace-id" }
  expect (!defaults.workflowTaskCompletionPaginationSupported)
    "namespace description default fabricated completion pagination support"
  expect (!defaults.workerHeartbeatsSupported)
    "namespace description default fabricated Worker heartbeat support"
  expect (!defaults.workerCommandsSupported)
    "namespace description default fabricated Worker Commands support"
  expect (!defaults.workerPollCompleteOnShutdownSupported)
    "namespace description default fabricated poll shutdown support"
  expect (!defaults.pollerAutoscalingAutoEnrollSupported)
    "namespace description default fabricated poller auto-enrollment"
  expect (!defaults.pollerAutoscalingSupported)
    "namespace description default fabricated poller autoscaling support"
  expectEq defaults.workflowTaskCompletionSizeLimitError 0
    "namespace description default fabricated a completion size limit"

  let absent ← harness
  absent.workflowTaskCompletionPagination.set none
  absent.workflowTaskCompletionSizeLimitError.set none
  match ← namespaceDescription (Harness.client absent) "default" with
  | .error error =>
      fail s!"absent namespace completion settings failed: {repr error}"
  | .ok description =>
      expect (!description.workflowTaskCompletionPaginationSupported)
        "absent namespace capabilities fabricated completion pagination support"
      expectEq description.workflowTaskCompletionSizeLimitError 0
        "absent namespace limits fabricated a completion size limit"

  let unsupported ← harness
  unsupported.workflowTaskCompletionPagination.set (some false)
  unsupported.workflowTaskCompletionSizeLimitError.set (some (-1))
  match ← namespaceDescription (Harness.client unsupported) "default" with
  | .error error =>
      fail s!"negative namespace completion limit failed: {repr error}"
  | .ok description =>
      expect (!description.workflowTaskCompletionPaginationSupported)
        "false namespace capability became supported"
      expectEq description.workflowTaskCompletionSizeLimitError 0
        "negative namespace completion limit did not normalize to disabled"

  let zero ← harness
  zero.workflowTaskCompletionPagination.set (some true)
  zero.workflowTaskCompletionSizeLimitError.set (some 0)
  match ← namespaceDescription (Harness.client zero) "default" with
  | .error error =>
      fail s!"zero namespace completion limit failed: {repr error}"
  | .ok description =>
      expect description.workflowTaskCompletionPaginationSupported
        "true namespace completion capability became unsupported"
      expectEq description.workflowTaskCompletionSizeLimitError 0
        "zero namespace completion limit did not remain disabled"

private def testSdkMetadataCapabilityUsesWorkerInvoker : IO Unit := do
  let h ← harness
  match ← sdkMetadataSupported (Harness.client h) with
  | .ok true => pure ()
  | .ok false => fail "worker capability probe lost SDK metadata support"
  | .error error => fail s!"worker capability probe failed: {repr error}"
  expectEq (← h.calls.get) #[{
    path := "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
    deadlineSeconds := none
    cancellation := false
  }] "worker capability evidence did not use the selected invoker"

  let unsupported ← harness
  unsupported.sdkMetadata.set false
  match ← sdkMetadataSupported (Harness.client unsupported) with
  | .ok false => pure ()
  | .ok true => fail "worker capability probe fabricated SDK metadata support"
  | .error error =>
      fail s!"unsupported worker capability probe failed: {repr error}"

private def testWorkerMethodsAndOwnership : IO Unit := do
  let h ← harness
  let client := Harness.client h
  let workflowCancellation ← Temporal.Cancellation.create
  match ← pollWorkflowTask client workflowCancellation workflowPollRequest with
  | .ok (some response) =>
      expect (response.task_token == ByteArray.mk #[1, 2])
        "workflow poll changed the task token"
  | _ => fail "valid workflow task was not returned"
  expect (← workflowCancellation.isCancelled)
    "workflow poll did not carry the exact cancellation capability"

  let activityCancellation ← Temporal.Cancellation.create
  match ← pollActivityTask client activityCancellation activityPollRequest with
  | .ok (some response) =>
      expect (response.task_token == ByteArray.mk #[3, 4])
        "activity poll changed the task token"
  | _ => fail "valid activity task was not returned"
  expect (← activityCancellation.isCancelled)
    "activity poll did not carry the exact cancellation capability"

  let nexusCancellation ← Temporal.Cancellation.create
  match ← pollNexusTask client nexusCancellation nexusPollRequest with
  | .ok (some response) =>
      expect (response.task_token == ByteArray.mk #[5, 6] &&
          response.poller_group_id == "nexus-group")
        "Nexus poll changed its settlement fence"
  | _ => fail "valid Nexus task was not returned"
  expect (← nexusCancellation.isCancelled)
    "Nexus poll did not carry the exact cancellation capability"
  match ← completeNexusTask client {
      «namespace» := "default", identity := "worker-1"
      task_token := ByteArray.mk #[5, 6], poller_group_id := "nexus-group"
      response := some { variant := some (.cancel_operation {}) }
    } with
  | .ok () => pure ()
  | .error error => fail s!"Nexus completion failed: {repr error}"
  match ← failNexusTask client {
      «namespace» := "default", identity := "worker-1"
      task_token := ByteArray.mk #[5, 6], poller_group_id := "nexus-group"
      failure := some { «message» := "handler failed" }
    } with
  | .ok () => pure ()
  | .error error => fail s!"Nexus failure response failed: {repr error}"

  match ← completeWorkflowTask client {
      task_token := ByteArray.mk #[1, 2]
      commands := #[]
      identity := "worker-1"
      sticky_attributes := some {
        worker_task_queue := some {
          name := "sticky-worker-1"
          kind := Temporal.Proto.taskQueueKindSticky
          normal_name := "queue-1"
        }
        schedule_to_start_timeout := some { seconds := 10 }
      }
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok _ => pure ()
  | .error error => fail s!"workflow completion failed: {repr error}"
  match ← failWorkflowTask client {
      task_token := ByteArray.mk #[1, 2]
      failure := some { «message» := "replay failed" }
      identity := "worker-1"
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"workflow failure response failed: {repr error}"
  match ← client.service.respondQueryTaskCompleted {
      task_token := ByteArray.mk #[5, 0, 6]
      completed_type := Temporal.Proto.queryResultTypeFailed
      error_message := "query failed"
      «namespace» := "default"
      failure := some { «message» := "query failed" }
      cause := Temporal.Proto.workflowTaskFailedCauseNonDeterministic
      poller_group_id := "pollers-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"query completion response failed: {repr error}"
  match ← completeActivityTask client {
      task_token := ByteArray.mk #[3, 4]
      result := some { payloads := #[] }
      identity := "worker-1"
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"activity completion failed: {repr error}"
  match ← failActivityTask client {
      task_token := ByteArray.mk #[3, 4]
      failure := some { «message» := "activity failed" }
      identity := "worker-1"
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"activity failure response failed: {repr error}"
  match ← cancelActivityTask client {
      task_token := ByteArray.mk #[3, 4]
      identity := "worker-1"
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok () => pure ()
  | .error error => fail s!"activity cancellation response failed: {repr error}"
  match ← heartbeatActivityTask client {
      task_token := ByteArray.mk #[3, 4]
      identity := "worker-1"
      «namespace» := "default"
      resource_id := "workflow-1"
    } with
  | .ok response =>
      expect response.cancel_requested
        "activity heartbeat lost the cancellation response"
  | .error error => fail s!"activity heartbeat failed: {repr error}"

  let historyCancellation ← Temporal.Cancellation.create
  match ← getHistoryPage client historyCancellation {
      «namespace» := "default"
      execution := some {
        workflow_id := "workflow-1"
        run_id := "run-1"
      }
      next_page_token := ByteArray.mk #[9]
    } with
  | .ok _ => pure ()
  | .error error => fail s!"history continuation failed: {repr error}"
  expect (← historyCancellation.isCancelled)
    "history continuation did not carry shutdown cancellation"

  let requests ← h.requests.get
  expectEq requests.size 13
    "worker request-shape capture count changed"
  let workflowCompleted ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.decode
        requests[5]! with
    | .ok request => pure request
    | .error _ => fail "workflow completion request did not decode"
  let workflowFailed ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.decode
        requests[6]! with
    | .ok request => pure request
    | .error _ => fail "workflow failure request did not decode"
  let queryCompleted ← match
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest.decode
        requests[7]! with
    | .ok request => pure request
    | .error _ => fail "query completion request did not decode"
  let activityCompleted ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.decode
        requests[8]! with
    | .ok request => pure request
    | .error _ => fail "activity completion request did not decode"
  let activityFailed ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.decode
        requests[9]! with
    | .ok request => pure request
    | .error _ => fail "activity failure request did not decode"
  let activityCanceled ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.decode
        requests[10]! with
    | .ok request => pure request
    | .error _ => fail "activity cancellation request did not decode"
  let activityHeartbeat ← match
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.decode
        requests[11]! with
    | .ok request => pure request
    | .error _ => fail "activity heartbeat request did not decode"
  let some sticky := workflowCompleted.sticky_attributes
    | fail "workflow completion lost its sticky execution attributes"
  let some stickyQueue := sticky.worker_task_queue
    | fail "workflow completion lost its sticky task queue"
  expect (stickyQueue.name == "sticky-worker-1" &&
      stickyQueue.kind == Temporal.Proto.taskQueueKindSticky &&
      stickyQueue.normal_name == "queue-1" &&
      sticky.schedule_to_start_timeout.map (·.seconds) == some 10)
    "workflow completion changed its canonical sticky execution attributes"
  for resourceId in #[
      workflowCompleted.resource_id,
      workflowFailed.resource_id,
      activityCompleted.resource_id,
      activityFailed.resource_id,
      activityCanceled.resource_id,
      activityHeartbeat.resource_id] do
    expectEq resourceId "workflow-1"
      "token-based worker request lost its workflow resource ID on the wire"
  expect (queryCompleted.task_token == ByteArray.mk #[5, 0, 6] &&
      queryCompleted.completed_type == Temporal.Proto.queryResultTypeFailed &&
      queryCompleted.query_result.isNone &&
      queryCompleted.error_message == "query failed" &&
      queryCompleted.«namespace» == "default" &&
      queryCompleted.failure.map (·.«message») == some "query failed" &&
      queryCompleted.cause ==
        Temporal.Proto.workflowTaskFailedCauseNonDeterministic &&
      queryCompleted.poller_group_id == "pollers-1")
    "query completion changed its exact terminal response envelope"

  expectEq (← h.calls.get) #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowTaskQueue"
      deadlineSeconds := some 70
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue"
      deadlineSeconds := some 70
      cancellation := true
    },
    {
      path := "/temporal.api.workflowservice.v1.WorkflowService/PollNexusTaskQueue"
      deadlineSeconds := some 70
      cancellation := true
    },
    {
      path := "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskCompleted"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path := "/temporal.api.workflowservice.v1.WorkflowService/RespondNexusTaskFailed"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskFailed"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondQueryTaskCompleted"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory"
      deadlineSeconds := none
      cancellation := true
    }
  ] "worker RPC method/deadline/cancellation policy changed"

private def testStickyControlMethods : IO Unit := do
  let h ← harness
  let client := Harness.client h
  match ← client.service.resetStickyTaskQueue {
      «namespace» := "default"
      execution := some {
        workflow_id := "workflow-1"
        run_id := "run-1"
      }
    } with
  | .ok () => pure ()
  | .error error => fail s!"sticky reset failed: {repr error}"
  match ← client.service.shutdownWorker {
      «namespace» := "default"
      sticky_task_queue := "sticky-worker-1"
      identity := "worker-1"
      reason := "worker closing"
      worker_instance_key := "instance-1"
      task_queue := "queue-1"
      task_queue_types := #[
        Temporal.Proto.taskQueueTypeWorkflow,
        Temporal.Proto.taskQueueTypeActivity
      ]
    } with
  | .ok () => pure ()
  | .error error => fail s!"worker shutdown notification failed: {repr error}"

  let requests ← h.requests.get
  expectEq requests.size 2 "sticky control request-shape capture count changed"
  let reset ← match
      _root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueRequest.decode
        requests[0]! with
    | .ok request => pure request
    | .error _ => fail "sticky reset request did not decode"
  let shutdown ← match
      _root_.temporal.api.workflowservice.v1.ShutdownWorkerRequest.decode
        requests[1]! with
    | .ok request => pure request
    | .error _ => fail "worker shutdown request did not decode"
  let some execution := reset.execution
    | fail "sticky reset lost its Workflow execution"
  expect (reset.«namespace» == "default" &&
      execution.workflow_id == "workflow-1" && execution.run_id == "run-1")
    "sticky reset changed its canonical request envelope"
  expect (shutdown.«namespace» == "default" &&
      shutdown.sticky_task_queue == "sticky-worker-1" &&
      shutdown.identity == "worker-1" &&
      shutdown.reason == "worker closing" &&
      shutdown.worker_heartbeat.isNone &&
      shutdown.worker_instance_key == "instance-1" &&
      shutdown.task_queue == "queue-1" &&
      shutdown.task_queue_types == #[
        Temporal.Proto.taskQueueTypeWorkflow,
        Temporal.Proto.taskQueueTypeActivity
      ])
    "worker shutdown changed its canonical request envelope"
  expectEq (← h.calls.get) #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/ResetStickyTaskQueue"
      deadlineSeconds := none
      cancellation := false
    },
    {
      path := "/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker"
      deadlineSeconds := none
      cancellation := false
    }
  ] "sticky control RPC method policy changed"

private def testEmptyPollsAndTokenBearingResponses : IO Unit := do
  let h ← harness
  let client := Harness.client h
  h.workflowResponse.set {}
  match ← pollWorkflowTask client (← Temporal.Cancellation.create)
      workflowPollRequest with
  | .ok none => pure ()
  | _ => fail "empty workflow long poll fabricated a task"
  h.workflowResponse.set {
    poller_groups_info := some {
      version := 8
      poller_groups := #[{ id := "group-b", weight := 2.0 }]
    }
  }
  match ← pollWorkflowTask client (← Temporal.Cancellation.create)
      workflowPollRequest with
  | .ok (some response) =>
      expect (response.task_token.isEmpty &&
          response.poller_groups_info.map (·.version) == some 8)
        "workflow poll discarded its routing-only response"
  | _ => fail "workflow poll discarded a routing-only response"
  h.workflowResponse.set {
    poller_scaling_decision := some { poll_request_delta_suggestion := 2 }
  }
  match ← pollWorkflowTask client (← Temporal.Cancellation.create)
      workflowPollRequest with
  | .ok (some response) =>
      expect (response.task_token.isEmpty &&
          response.poller_scaling_decision.map
            (·.poll_request_delta_suggestion) == some 2)
        "workflow poll discarded its scaling-only response"
  | _ => fail "workflow poll discarded a scaling-only response"
  h.workflowResponse.set { task_token := ByteArray.mk #[1] }
  match ← pollWorkflowTask client (← Temporal.Cancellation.create)
      workflowPollRequest with
  | .ok (some response) =>
      expect (response.task_token == ByteArray.mk #[1])
        "malformed workflow response lost its exact task token"
      expect response.workflow_execution.isNone
        "worker client fabricated a workflow execution"
  | _ => fail "token-bearing workflow response was discarded"

  h.activityResponse.set {}
  match ← pollActivityTask client (← Temporal.Cancellation.create)
      activityPollRequest with
  | .ok none => pure ()
  | _ => fail "empty activity long poll fabricated a task"
  h.activityResponse.set {
    poller_groups_info := some {
      version := 9
      poller_groups := #[{ id := "group-c", weight := 3.0 }]
    }
  }
  match ← pollActivityTask client (← Temporal.Cancellation.create)
      activityPollRequest with
  | .ok (some response) =>
      expect (response.task_token.isEmpty &&
          response.poller_groups_info.map (·.version) == some 9)
        "activity poll discarded its routing-only response"
  | _ => fail "activity poll discarded a routing-only response"
  h.activityResponse.set {
    poller_scaling_decision := some { poll_request_delta_suggestion := -1 }
  }
  match ← pollActivityTask client (← Temporal.Cancellation.create)
      activityPollRequest with
  | .ok (some response) =>
      expect (response.task_token.isEmpty &&
          response.poller_scaling_decision.map
            (·.poll_request_delta_suggestion) == some (-1))
        "activity poll discarded its scaling-only response"
  | _ => fail "activity poll discarded a scaling-only response"
  h.activityResponse.set { task_token := ByteArray.mk #[2] }
  match ← pollActivityTask client (← Temporal.Cancellation.create)
      activityPollRequest with
  | .ok (some response) =>
      expect (response.task_token == ByteArray.mk #[2])
        "malformed activity response lost its exact task token"
      expect response.activity_type.isNone
        "worker client fabricated an activity type"
  | _ => fail "token-bearing activity response was discarded"

  h.nexusResponse.set {
    poller_scaling_decision := some { poll_request_delta_suggestion := 2 }
  }
  match ← pollNexusTask client (← Temporal.Cancellation.create)
      nexusPollRequest with
  | .ok (some response) =>
      expect (response.task_token.isEmpty &&
          response.poller_scaling_decision.map
            (·.poll_request_delta_suggestion) == some 2)
        "Nexus poll discarded its scaling-only response"
  | _ => fail "Nexus poll discarded a scaling-only response"

private def testRecordWorkerHeartbeatUsesCanonicalRpc : IO Unit := do
  let h ← harness
  let cancellation ← Temporal.Cancellation.create
  match ← recordWorkerHeartbeat (Harness.client h) cancellation {
      «namespace» := "default"
      identity := "worker-1"
      resource_id := "worker-group-1"
      worker_heartbeat := #[{
        worker_instance_key := "instance-1"
        worker_identity := "worker-1"
        task_queue := "queue-1"
      }]
    } with
  | .ok () => pure ()
  | .error error => fail s!"Worker heartbeat RPC failed: {repr error}"
  expectEq (← h.calls.get) #[{
    path := "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat"
    deadlineSeconds := none
    cancellation := true
  }] "Worker heartbeat used the wrong RPC policy"

private def testProtocolFieldNumbersAndPeerStatus : IO Unit := do
  let encoded ← match
      _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest.encode {
        «namespace» := "ns"
        task_queue := some { name := "q" }
        identity := "id"
      } with
    | .ok bytes => pure bytes
    | .error _ => fail "worker poll request did not encode"
  expect (encoded == ByteArray.mk #[
    0x0a, 0x02, 0x6e, 0x73,
    0x12, 0x03, 0x0a, 0x01, 0x71,
    0x1a, 0x02, 0x69, 0x64
  ]) "worker poll field numbers diverged from the canonical Temporal API schema"

  let workflowCompleted ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "workflow completion resource ID did not encode"
  let workflowFailed ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "workflow failure resource ID did not encode"
  let activityCompleted ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "activity completion resource ID did not encode"
  let activityFailed ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "activity failure resource ID did not encode"
  let activityCanceled ← match
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "activity cancellation resource ID did not encode"
  let activityHeartbeat ← match
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.encode
        { resource_id := "w" } with
    | .ok bytes => pure bytes
    | .error _ => fail "activity heartbeat resource ID did not encode"
  expect (#[
      workflowCompleted,
      workflowFailed,
      activityCompleted,
      activityFailed,
      activityCanceled,
      activityHeartbeat] == #[
      ByteArray.mk #[0x92, 0x01, 0x01, 0x77],
      ByteArray.mk #[0x5a, 0x01, 0x77],
      ByteArray.mk #[0x42, 0x01, 0x77],
      ByteArray.mk #[0x4a, 0x01, 0x77],
      ByteArray.mk #[0x42, 0x01, 0x77],
      ByteArray.mk #[0x2a, 0x01, 0x77]])
    "worker resource ID field numbers diverged from the Temporal API"

  let status := Grpc.Status.error .resourceExhausted "pollers exhausted"
  let peer := Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => pure (.error (.rpc status))
  }
  match ← pollWorkflowTask peer (← Temporal.Cancellation.create)
      workflowPollRequest with
  | .error error =>
      expectEq error.peerStatus? (some status)
        "worker client lost the exact Temporal peer status"
  | .ok _ => fail "worker client accepted a peer failure"

def main : IO Unit := do
  testNamespaceIdentityUsesWorkerInvoker
  testNamespaceDescriptionCarriesInitialRouting
  testNamespaceCompletionCapabilityNormalization
  testSdkMetadataCapabilityUsesWorkerInvoker
  testWorkerMethodsAndOwnership
  testStickyControlMethods
  testEmptyPollsAndTokenBearingResponses
  testRecordWorkerHeartbeatUsesCanonicalRpc
  testProtocolFieldNumbersAndPeerStatus
  IO.println "Temporal worker transport tests passed"

end Temporal.Test.WorkerClient

def main : IO Unit :=
  Temporal.Test.WorkerClient.main
