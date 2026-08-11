import Temporal.Client.WorkflowClient
import Temporal.Failure
import Temporal.Identifiers
import Temporal.PayloadCodec

/-!
# Asynchronous Activity completion handles

An asynchronous Activity handle settles work after the original Worker handler
has returned without completing its task. Every operation targets one exact
Workflow run and Activity ID through Temporal's canonical `*ById` requests.
-/

namespace Temporal.AsyncActivityHandle

abbrev Service := Temporal.WorkflowClient.Service
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev WireFailure := _root_.temporal.api.failure.v1.Failure

inductive Field where
  | temporalNamespace
  | workflowId
  | runId
  | activityId
  | taskToken
  | clientIdentity
  | resourceId
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidField (field : Field) (value : String)
  | payloadCodec (error : Temporal.PayloadCodec.Error)
  | failureEncoding (error : Temporal.Failure.Error)
  | client (error : Temporal.WorkflowClient.Error)
deriving Repr

/-- Exact identity of one Workflow-scheduled Activity. -/
structure Identity where
  temporalNamespace : String
  workflowId : String
  runId : String
  activityId : String
deriving BEq, Repr

namespace Identity

private def validateField
    (field : Field) (value : String) : Except Error Unit := do
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidField field value)

def create
    (temporalNamespace workflowId runId activityId : String) :
    Except Error Identity := do
  validateField .temporalNamespace temporalNamespace
  validateField .workflowId workflowId
  validateField .runId runId
  validateField .activityId activityId
  pure { temporalNamespace, workflowId, runId, activityId }

end Identity

/-- Current server control state returned by an Activity heartbeat. -/
structure HeartbeatStatus where
  cancelRequested : Bool
  activityPaused : Bool
  activityReset : Bool
deriving BEq, Repr

structure Handle where
  identity : Identity
  private service : Service
  private clientIdentity : String

namespace Handle

def ofService
    (service : Service) (identity : Identity) (clientIdentity : String) :
    Except Error Handle := do
  unless Temporal.Identifiers.isSafeNonBlank clientIdentity do
    throw (.invalidField .clientIdentity clientIdentity)
  pure { identity, service, clientIdentity }

private def resourceId (handle : Handle) : String :=
  s!"workflow:{handle.identity.workflowId}"

def heartbeatRaw
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (details : Option Payloads := none) :
    IO (Except Error HeartbeatStatus) := do
  match ← handle.service.heartbeatActivityById cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
      activity_id := handle.identity.activityId
      details
      identity := handle.clientIdentity
      resource_id := handle.resourceId
    } with
  | .ok response => pure (.ok {
      cancelRequested := response.cancel_requested
      activityPaused := response.activity_paused
      activityReset := response.activity_reset
    })
  | .error error => pure (.error (.client error))

def heartbeat
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) : IO (Except Error HeartbeatStatus) := do
  let encoded ← match converter.encode details with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.heartbeatRaw cancellation (some encoded)

def completeRaw
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (result : Option Payloads := none) : IO (Except Error Unit) := do
  match ← handle.service.completeActivityById cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
      activity_id := handle.identity.activityId
      result
      identity := handle.clientIdentity
      resource_id := handle.resourceId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

def complete
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Output)
    (result : Output) : IO (Except Error Unit) := do
  let encoded ← match converter.encode result with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.completeRaw cancellation (some encoded)

/--
Report an Activity failure. The returned array preserves any canonical
server-side validation failures supplied by the response.
-/
def fail
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (failure : Temporal.Failure.View)
    (lastHeartbeatDetails : Option Payloads := none) :
    IO (Except Error (Array WireFailure)) := do
  let wire ← match Temporal.Failure.toWire failure with
    | .ok wire => pure wire
    | .error error => return .error (.failureEncoding error)
  match ← handle.service.failActivityById cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
      activity_id := handle.identity.activityId
      failure := some wire
      identity := handle.clientIdentity
      last_heartbeat_details := lastHeartbeatDetails
      resource_id := handle.resourceId
    } with
  | .ok response => pure (.ok response.failures)
  | .error error => pure (.error (.client error))

def reportCancellationRaw
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (details : Option Payloads := none) : IO (Except Error Unit) := do
  match ← handle.service.cancelActivityById cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
      activity_id := handle.identity.activityId
      details
      identity := handle.clientIdentity
      resource_id := handle.resourceId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

def reportCancellation
    (handle : Handle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) : IO (Except Error Unit) := do
  let encoded ← match converter.encode details with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.reportCancellationRaw cancellation (some encoded)

end Handle

/-- Opaque routing identity received with one polled Activity task. -/
structure TaskTokenIdentity where
  temporalNamespace : String
  taskToken : ByteArray
  /-- Optional server routing hint; empty remains valid for opaque tokens. -/
  resourceId : String := ""
deriving BEq

namespace TaskTokenIdentity

def create
    (temporalNamespace : String) (taskToken : ByteArray)
    (resourceId : String := "") : Except Error TaskTokenIdentity := do
  unless Temporal.Identifiers.isSafeNonBlank temporalNamespace do
    throw (.invalidField .temporalNamespace temporalNamespace)
  if taskToken.isEmpty then
    throw (.invalidField .taskToken "")
  unless resourceId.isEmpty do
    unless Temporal.Identifiers.isSafeNonBlank resourceId do
      throw (.invalidField .resourceId resourceId)
  pure { temporalNamespace, taskToken, resourceId }

end TaskTokenIdentity

/-- Client-side asynchronous Activity capability routed by an opaque task token. -/
structure TaskTokenHandle where
  identity : TaskTokenIdentity
  private service : Service
  private clientIdentity : String

namespace TaskTokenHandle

def ofService
    (service : Service) (identity : TaskTokenIdentity) (clientIdentity : String) :
    Except Error TaskTokenHandle := do
  unless Temporal.Identifiers.isSafeNonBlank clientIdentity do
    throw (.invalidField .clientIdentity clientIdentity)
  pure { identity, service, clientIdentity }

def heartbeatRaw
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (details : Option Payloads := none) :
    IO (Except Error HeartbeatStatus) := do
  match ← handle.service.heartbeatActivity cancellation {
      task_token := handle.identity.taskToken
      details
      identity := handle.clientIdentity
      «namespace» := handle.identity.temporalNamespace
      resource_id := handle.identity.resourceId
    } with
  | .ok response => pure (.ok {
      cancelRequested := response.cancel_requested
      activityPaused := response.activity_paused
      activityReset := response.activity_reset
    })
  | .error error => pure (.error (.client error))

def heartbeat
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) : IO (Except Error HeartbeatStatus) := do
  let encoded ← match converter.encode details with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.heartbeatRaw cancellation (some encoded)

def completeRaw
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (result : Option Payloads := none) : IO (Except Error Unit) := do
  match ← handle.service.completeActivity cancellation {
      task_token := handle.identity.taskToken
      result
      identity := handle.clientIdentity
      «namespace» := handle.identity.temporalNamespace
      resource_id := handle.identity.resourceId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

def complete
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Output)
    (result : Output) : IO (Except Error Unit) := do
  let encoded ← match converter.encode result with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.completeRaw cancellation (some encoded)

def fail
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (failure : Temporal.Failure.View)
    (lastHeartbeatDetails : Option Payloads := none) :
    IO (Except Error (Array WireFailure)) := do
  let wire ← match Temporal.Failure.toWire failure with
    | .ok wire => pure wire
    | .error error => return .error (.failureEncoding error)
  match ← handle.service.failActivity cancellation {
      task_token := handle.identity.taskToken
      failure := some wire
      identity := handle.clientIdentity
      «namespace» := handle.identity.temporalNamespace
      resource_id := handle.identity.resourceId
      last_heartbeat_details := lastHeartbeatDetails
    } with
  | .ok response => pure (.ok response.failures)
  | .error error => pure (.error (.client error))

def reportCancellationRaw
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (details : Option Payloads := none) : IO (Except Error Unit) := do
  match ← handle.service.cancelActivity cancellation {
      task_token := handle.identity.taskToken
      details
      identity := handle.clientIdentity
      «namespace» := handle.identity.temporalNamespace
      resource_id := handle.identity.resourceId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

def reportCancellation
    (handle : TaskTokenHandle) (cancellation : Temporal.Cancellation)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) : IO (Except Error Unit) := do
  let encoded ← match converter.encode details with
    | .ok encoded => pure encoded
    | .error error => return .error (.payloadCodec error)
  handle.reportCancellationRaw cancellation (some encoded)

end TaskTokenHandle

end Temporal.AsyncActivityHandle
