import Temporal.Transport.Channel
import Temporal.Proto.WorkerWire

/-!
# Typed Temporal worker client

This module owns raw WorkflowService worker RPCs over the shared channel.
Polls carry an explicit shutdown cancellation and a bounded long-poll
deadline. It is transport only: it does not acknowledge a task, invent replay
semantics, or run an activity.
-/

namespace Temporal.WorkerClient

abbrev PollWorkflowRequest :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest
abbrev PollWorkflowResponse :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse
abbrev CompleteWorkflowRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest
abbrev CompleteWorkflowResponse :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse
abbrev FailWorkflowRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest
abbrev FailWorkflowResponse :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse
abbrev CompleteQueryRequest :=
  _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest
abbrev CompleteQueryResponse :=
  _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedResponse
abbrev PollActivityRequest :=
  _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest
abbrev PollActivityResponse :=
  _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse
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
abbrev HeartbeatRequest :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest
abbrev HeartbeatResponse :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse
abbrev PollNexusRequest :=
  _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueRequest
abbrev PollNexusResponse :=
  _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueResponse
abbrev CompleteNexusRequest :=
  _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest
abbrev CompleteNexusResponse :=
  _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedResponse
abbrev FailNexusRequest :=
  _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest
abbrev FailNexusResponse :=
  _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedResponse
abbrev HistoryRequest :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest
abbrev HistoryResponse :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse
abbrev StickyExecutionAttributes :=
  _root_.temporal.api.taskqueue.v1.StickyExecutionAttributes
abbrev ResetStickyTaskQueueRequest :=
  _root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueRequest
abbrev ResetStickyTaskQueueResponse :=
  _root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueResponse
abbrev ShutdownWorkerRequest :=
  _root_.temporal.api.workflowservice.v1.ShutdownWorkerRequest
abbrev ShutdownWorkerResponse :=
  _root_.temporal.api.workflowservice.v1.ShutdownWorkerResponse
abbrev RecordWorkerHeartbeatRequest :=
  _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest
abbrev PollerGroupInfo :=
  _root_.temporal.api.taskqueue.v1.PollerGroupInfo
abbrev PollerGroupsInfo :=
  _root_.temporal.api.taskqueue.v1.PollerGroupsInfo

/--
Validated namespace identity together with generation-local server features
and its initial poll-routing view.
-/
structure NamespaceDescription where
  identity : String
  /-- Whether this namespace accepts paginated Workflow Task completions. -/
  workflowTaskCompletionPaginationSupported : Bool := false
  /-- Whether this namespace accepts Worker heartbeat snapshots. -/
  workerHeartbeatsSupported : Bool := false
  /-- Whether this namespace delivers server-to-worker control commands. -/
  workerCommandsSupported : Bool := false
  /-- Whether `ShutdownWorker` completes outstanding polls server-side. -/
  workerPollCompleteOnShutdownSupported : Bool := false
  /-- Whether unset poller behavior should default to server autoscaling. -/
  pollerAutoscalingAutoEnrollSupported : Bool := false
  /-- Whether empty polls may safely reduce autoscaled poller counts. -/
  pollerAutoscalingSupported : Bool := false
  /--
  Maximum cumulative encoded size of standalone Commands Temporal buffers
  across intermediate Workflow Task completion pages. The pagination-capable
  service currently exposes its per-Workflow-Task buffer setting through this
  field and charges each intermediate Command's standalone protobuf-encoded
  size. Zero disables this buffer cap; it does not disable pagination.
  -/
  workflowTaskCompletionSizeLimitError : Nat := 0
  pollerGroupsInfo : Option PollerGroupsInfo := none
  legacyPollerGroups : Array PollerGroupInfo := #[]

inductive Error where
  | transport (error : Temporal.Transport.CallError)
  | invalidNamespaceResponse
deriving Repr

namespace Error

def peerStatus? : Error → Option Grpc.Status
  | .transport (.rpc status _) => some status
  | _ => none

end Error

structure TrustedUnaryInvoker where
  invoke :
    {Request Response EncodeError DecodeError : Type} →
      Grpc.MethodName →
      (Request → Except EncodeError ByteArray) →
      (ByteArray → Except DecodeError Response) →
      Option Temporal.Transport.RpcDeadline →
      Option Temporal.Cancellation →
      Request →
      IO (Except Temporal.Transport.CallError Response)

/--
Higher-rank owner for one exact worker transport generation.  A worker task
token must never escape this scope: the poll, any history/heartbeat calls, and
its terminal response all use the `TrustedUnaryInvoker` supplied here. The
runtime generation gate also revokes captured invokers after callback return.
-/
structure TrustedGenerationInvoker where
  withGeneration :
    {Result : Type} →
      (TrustedUnaryInvoker → IO Result) →
      IO (Except Temporal.Transport.CallError Result)

structure Client where
  private mk ::
  private invoker : TrustedUnaryInvoker
  private generationInvoker : TrustedGenerationInvoker

namespace Client

def ofSharedChannel
    (channel :
      Temporal.Transport.SharedChannel
        Grpc.Client.Connection) : Client :=
  .mk
    {
      invoke := fun method encode decode deadline cancellation request =>
        match deadline, cancellation with
        | none, none =>
            Temporal.Transport.SharedChannel.unary
              channel method encode decode request
        | some deadline, none =>
            Temporal.Transport.SharedChannel.unaryWithDeadline
              channel deadline method encode decode request
        | none, some cancellation =>
            Temporal.Transport.SharedChannel.unaryWithCancellation
              channel cancellation method encode decode request
        | some deadline, some cancellation =>
            Temporal.Transport.SharedChannel.unaryWithDeadlineAndCancellation
              channel deadline cancellation method encode decode request
    }
    {
      withGeneration := fun action =>
        Temporal.Transport.SharedChannel.withGeneration channel fun generation => do
          let pinned : TrustedUnaryInvoker := {
            invoke := fun method encode decode deadline cancellation request =>
              Temporal.Transport.SharedChannel.Generation.invoke
                generation method encode decode deadline cancellation request
          }
          pure (.ok (← action pinned))
    }

def ofTrustedInvoker (invoker : TrustedUnaryInvoker) : Client :=
  .mk invoker {
    -- A deterministic invoker has no reconnecting resource below it, but it
    -- retains the same scoped API shape used by production.
    withGeneration := fun action => do
      pure (.ok (← action invoker))
  }

def withGeneration
    (client : Client)
    (action : Client → IO Result) :
    IO (Except Temporal.Transport.CallError Result) :=
  client.generationInvoker.withGeneration fun invoker =>
    action (.mk invoker {
      -- Nested scopes remain on the already-retained generation.
      withGeneration := fun nested => do
        pure (.ok (← nested invoker))
    })

end Client

private def invoke
    (client : Client)
    (method : Grpc.MethodName)
    (encode : Request → Except EncodeError ByteArray)
    (decode : ByteArray → Except DecodeError Response)
    (deadline : Option Temporal.Transport.RpcDeadline)
    (cancellation : Option Temporal.Cancellation)
    (request : Request) :
    IO (Except Error Response) := do
  pure ((← client.invoker.invoke method encode decode deadline cancellation request)
    |>.mapError .transport)

/-- Normalize the signed wire limit into a safe, zero-disabled byte count. -/
private def normalizeWorkflowTaskCompletionSizeLimit (limit : Int64) : Nat :=
  if limit <= 0 then 0 else limit.toInt.toNat

/--
Resolve the immutable namespace identity, generation-local Workflow Task
completion settings, and initial poller-group snapshot through one
strong-consistency DescribeNamespace call.
-/
def namespaceDescription
    (client : Client) (temporalNamespace : String) :
    IO (Except Error NamespaceDescription) := do
  if temporalNamespace.isEmpty then
    return .error .invalidNamespaceResponse
  let response ← match ← invoke client
      Temporal.Proto.describeNamespaceMethod
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceRequest.encode
      _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.decode
      none none {
        «namespace» := temporalNamespace
        -- This call also fences the immutable namespace ID across reconnects.
        -- A strong read prevents a stale pre-recreation identity from being
        -- accepted merely to optimize startup capability discovery.
        weak_consistency := false
      } with
    | .ok response => pure response
    | .error error => return .error error
  let some info := response.namespace_info
    | return .error .invalidNamespaceResponse
  if info.name != temporalNamespace || info.id.isEmpty ||
      256 < info.id.toUTF8.size then
    pure (.error .invalidNamespaceResponse)
  else
    pure (.ok {
      identity := info.id
      workflowTaskCompletionPaginationSupported :=
        info.capabilities.any
          (fun capabilities =>
            capabilities.workflow_task_completion_pagination)
      workerHeartbeatsSupported := info.capabilities.any
        (fun capabilities => capabilities.worker_heartbeats)
      workerCommandsSupported := info.capabilities.any
        (fun capabilities => capabilities.worker_commands)
      workerPollCompleteOnShutdownSupported := info.capabilities.any
        (fun capabilities => capabilities.worker_poll_complete_on_shutdown)
      pollerAutoscalingAutoEnrollSupported := info.capabilities.any
        (fun capabilities => capabilities.poller_autoscaling_auto_enroll)
      pollerAutoscalingSupported := info.capabilities.any
        (fun capabilities => capabilities.poller_autoscaling)
      workflowTaskCompletionSizeLimitError :=
        info.limits.map
          (fun limits => normalizeWorkflowTaskCompletionSizeLimit
            limits.workflow_task_completion_size_limit_error)
          |>.getD 0
      pollerGroupsInfo := response.poller_groups_info
      legacyPollerGroups := response.poller_group_infos
    })

/-- Resolve only the immutable server identity of the worker's namespace. -/
def namespaceIdentity
    (client : Client) (temporalNamespace : String) :
    IO (Except Error String) := do
  pure ((← namespaceDescription client temporalNamespace).map (·.identity))

/-- Probe whether Workflow Task completion SDK metadata is supported. -/
def sdkMetadataSupported (client : Client) : IO (Except Error Bool) := do
  let response ← invoke client Temporal.Proto.getSystemInfoMethod
    _root_.temporal.api.workflowservice.v1.GetSystemInfoRequest.encode
    _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.decode
    none none {}
  pure (response.map fun response =>
    response.capabilities.any (fun capabilities => capabilities.sdk_metadata))

def pollDeadline : Temporal.Transport.RpcDeadline :=
  (Temporal.Transport.RpcDeadline.ofSeconds? 70).getD
    Temporal.Transport.RpcDeadline.default

def pollWorkflowTask
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (request : PollWorkflowRequest) :
    IO (Except Error (Option PollWorkflowResponse)) := do
  let response ← match ← invoke client
      Temporal.Proto.pollWorkflowTaskQueueMethod
      _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest.encode
      _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.decode
      (some pollDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.task_token.isEmpty && response.poller_scaling_decision.isNone &&
      response.poller_groups_info.isNone &&
      response.poller_group_infos.isEmpty then
    pure (.ok none)
  else
    pure (.ok (some response))

def pollActivityTask
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (request : PollActivityRequest) :
    IO (Except Error (Option PollActivityResponse)) := do
  let response ← match ← invoke client
      Temporal.Proto.pollActivityTaskQueueMethod
      _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest.encode
      _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse.decode
      (some pollDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.task_token.isEmpty && response.poller_scaling_decision.isNone &&
      response.poller_groups_info.isNone &&
      response.poller_group_infos.isEmpty then
    pure (.ok none)
  else
    pure (.ok (some response))

/-- Poll one canonical Nexus task. Metadata-only responses are surfaced. -/
def pollNexusTask
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (request : PollNexusRequest) :
    IO (Except Error (Option PollNexusResponse)) := do
  let response ← match ← invoke client
      Temporal.Proto.pollNexusTaskQueueMethod
      _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueRequest.encode
      _root_.temporal.api.workflowservice.v1.PollNexusTaskQueueResponse.decode
      (some pollDeadline) (some cancellation) request with
    | .ok response => pure response
    | .error error => return .error error
  if response.task_token.isEmpty && response.poller_scaling_decision.isNone &&
      response.poller_groups_info.isNone &&
      response.poller_group_infos.isEmpty && response.poller_group_id.isEmpty then
    pure (.ok none)
  else
    pure (.ok (some response))

def completeWorkflowTask
    (client : Client) (request : CompleteWorkflowRequest) :
    IO (Except Error CompleteWorkflowResponse) :=
  invoke client Temporal.Proto.respondWorkflowTaskCompletedMethod
    _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
    _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse.decode
    none none request

/-- Clear sticky routing for one exact Workflow execution after cache eviction. -/
def resetStickyTaskQueue
    (client : Client) (request : ResetStickyTaskQueueRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.resetStickyTaskQueueMethod
      _root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueRequest.encode
      _root_.temporal.api.workflowservice.v1.ResetStickyTaskQueueResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

/-- Notify Temporal after this worker's pollers have stopped. -/
def shutdownWorker
    (client : Client) (request : ShutdownWorkerRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.shutdownWorkerMethod
      _root_.temporal.api.workflowservice.v1.ShutdownWorkerRequest.encode
      _root_.temporal.api.workflowservice.v1.ShutdownWorkerResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def recordWorkerHeartbeat
    (client : Client) (cancellation : Temporal.Cancellation)
    (request : RecordWorkerHeartbeatRequest) : IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.recordWorkerHeartbeatMethod
      _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatRequest.encode
      _root_.temporal.api.workflowservice.v1.RecordWorkerHeartbeatResponse.decode
      none (some cancellation) request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def failWorkflowTask
    (client : Client) (request : FailWorkflowRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondWorkflowTaskFailedMethod
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def respondQueryTaskCompleted
    (client : Client) (request : CompleteQueryRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondQueryTaskCompletedMethod
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def completeActivityTask
    (client : Client) (request : CompleteActivityRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCompletedMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def failActivityTask
    (client : Client) (request : FailActivityRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskFailedMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def cancelActivityTask
    (client : Client) (request : CancelActivityRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondActivityTaskCanceledMethod
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def heartbeatActivityTask
    (client : Client) (request : HeartbeatRequest) :
    IO (Except Error HeartbeatResponse) :=
  invoke client Temporal.Proto.recordActivityTaskHeartbeatMethod
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest.encode
    _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse.decode
    none none request

def completeNexusTask
    (client : Client) (request : CompleteNexusRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondNexusTaskCompletedMethod
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

def failNexusTask
    (client : Client) (request : FailNexusRequest) :
    IO (Except Error Unit) := do
  match ← invoke client Temporal.Proto.respondNexusTaskFailedMethod
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedRequest.encode
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskFailedResponse.decode
      none none request with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

/--
Fetch one non-long-poll history continuation for a workflow task. The caller
must concatenate every page before replay; acknowledging a partial history is
never valid.
-/
def getHistoryPage
    (client : Client)
    (cancellation : Temporal.Cancellation)
    (request : HistoryRequest) :
    IO (Except Error HistoryResponse) :=
  invoke client Temporal.Proto.getWorkflowExecutionHistoryMethod
    _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest.encode
    _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse.decode
    none (some cancellation) request

structure Service where
  /-- Present on production clients; optional only for deterministic seams. -/
  namespaceDescription? : Option
    (String → IO (Except Error NamespaceDescription)) := none
  namespaceIdentity :
    String → IO (Except Error String) :=
      fun _ => pure (.error (.transport .channelClosed))
  /--
  Trusted deterministic-test default. Production `Client.service` replaces it
  with the same-generation `GetSystemInfo` probe.
  -/
  sdkMetadataSupported : IO (Except Error Bool) := pure (.ok true)
  pollWorkflowTask :
    Temporal.Cancellation →
      PollWorkflowRequest →
      IO (Except Error (Option PollWorkflowResponse))
  pollActivityTask :
    Temporal.Cancellation →
      PollActivityRequest →
      IO (Except Error (Option PollActivityResponse))
  pollNexusTask :
    Temporal.Cancellation →
      PollNexusRequest →
      IO (Except Error (Option PollNexusResponse)) :=
        fun _ _ => pure (.error (.transport .channelClosed))
  completeWorkflowTask :
    CompleteWorkflowRequest → IO (Except Error CompleteWorkflowResponse)
  resetStickyTaskQueue :
    ResetStickyTaskQueueRequest → IO (Except Error Unit) :=
      fun _ => pure (.error (.transport .channelClosed))
  shutdownWorker :
    ShutdownWorkerRequest → IO (Except Error Unit) :=
      fun _ => pure (.error (.transport .channelClosed))
  recordWorkerHeartbeat :
    Temporal.Cancellation → RecordWorkerHeartbeatRequest → IO (Except Error Unit) :=
      fun _ _ => pure (.error (.transport .channelClosed))
  failWorkflowTask : FailWorkflowRequest → IO (Except Error Unit)
  respondQueryTaskCompleted :
    CompleteQueryRequest → IO (Except Error Unit) :=
      fun _ => pure (.error (.transport .channelClosed))
  completeActivityTask : CompleteActivityRequest → IO (Except Error Unit)
  failActivityTask : FailActivityRequest → IO (Except Error Unit)
  cancelActivityTask : CancelActivityRequest → IO (Except Error Unit)
  heartbeatActivityTask :
    HeartbeatRequest → IO (Except Error HeartbeatResponse)
  completeNexusTask : CompleteNexusRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  failNexusTask : FailNexusRequest → IO (Except Error Unit) :=
    fun _ => pure (.error (.transport .channelClosed))
  getHistoryPage :
    Temporal.Cancellation →
      HistoryRequest → IO (Except Error HistoryResponse)

def Client.service (client : Client) : Service := {
  namespaceDescription? := some (WorkerClient.namespaceDescription client)
  namespaceIdentity := WorkerClient.namespaceIdentity client
  sdkMetadataSupported := WorkerClient.sdkMetadataSupported client
  pollWorkflowTask := WorkerClient.pollWorkflowTask client
  pollActivityTask := WorkerClient.pollActivityTask client
  pollNexusTask := WorkerClient.pollNexusTask client
  completeWorkflowTask := WorkerClient.completeWorkflowTask client
  resetStickyTaskQueue := WorkerClient.resetStickyTaskQueue client
  shutdownWorker := WorkerClient.shutdownWorker client
  recordWorkerHeartbeat := WorkerClient.recordWorkerHeartbeat client
  failWorkflowTask := WorkerClient.failWorkflowTask client
  respondQueryTaskCompleted := WorkerClient.respondQueryTaskCompleted client
  completeActivityTask := WorkerClient.completeActivityTask client
  failActivityTask := WorkerClient.failActivityTask client
  cancelActivityTask := WorkerClient.cancelActivityTask client
  heartbeatActivityTask := WorkerClient.heartbeatActivityTask client
  completeNexusTask := WorkerClient.completeNexusTask client
  failNexusTask := WorkerClient.failNexusTask client
  getHistoryPage := WorkerClient.getHistoryPage client
}

/--
Run a complete worker lifecycle against one exact retained connection
generation.  Production keeps this scope alive until every accepted task token
has either received its terminal response or the worker has failed closed.
-/
def Client.withServiceGeneration
    (client : Client)
    (action : Service → IO Result) :
    IO (Except Temporal.Transport.CallError Result) :=
  client.withGeneration fun pinned => action pinned.service

end Temporal.WorkerClient
