import Temporal.Client.WorkflowClient
import Temporal.Failure
import Temporal.Identifiers
import Temporal.Payloads

/-!
# Typed Workflow handles and terminal results

This module is a thin language-facing layer over `WorkflowClient.Service`.
It validates one exact Workflow execution identity, long-polls its close event
through every pagination token with the caller's cancellation capability,
optionally follows every server-linked Continue-As-New, retry, and cron run,
and decodes successful results through an application codec.  Workflow
failures are converted to the complete bounded `Temporal.Failure.View`;
recursive causes and typed failure information are never reduced to
diagnostic strings.

No transport or connection owner is introduced here.  Production handles use
the existing `WorkflowClient.Client.service`, while deterministic tests may
provide the same monomorphic service seam directly.
-/

namespace Temporal.WorkflowHandle

abbrev Client := Temporal.WorkflowClient.Client
abbrev ClientError := Temporal.WorkflowClient.Error
abbrev Service := Temporal.WorkflowClient.Service
abbrev StartOutcome := Temporal.WorkflowClient.StartOutcome
abbrev Payloads := _root_.temporal.api.common.v1.Payloads

inductive IdentityField where
  | temporalNamespace
  | workflowId
  | runId
  | clientIdentity
deriving BEq, DecidableEq, Repr

inductive RequestField where
  | signalName
  | queryName
  | requestId
  | cancellationReason
  | terminationReason
deriving BEq, DecidableEq, Repr

/-- One exact run, refined before it can enter a handle or RPC request. -/
structure Identity where
  private mk ::
  temporalNamespace : String
  workflowId : String
  runId : String
deriving BEq, Repr

inductive Error where
  | invalidIdentity (field : IdentityField) (value : String)
  | invalidRequest (field : RequestField) (value : String)
  | client (error : ClientError)
  | resultDecoding (error : Temporal.Payloads.Error)
  | queryDecoding (error : Temporal.Payloads.Error)
  | queryRejected (status : Int32)
  | failureDecoding (error : Temporal.Failure.Error)
  | paginationLimitExceeded (maximumEmptyPages : Nat)
  | runChainCycle (runId : String)
deriving Repr

/-- Server-side state under which a Workflow Query should be rejected. -/
inductive QueryRejectCondition where
  /-- Never reject solely because the exact run has closed. -/
  | none
  /-- Reject unless the exact run is still open. -/
  | notOpen
  /-- Reject if the exact run did not complete successfully. -/
  | notCompletedCleanly
deriving BEq, DecidableEq, Repr

namespace QueryRejectCondition

private def toWire : QueryRejectCondition →
    _root_.temporal.api.enums.v1.QueryRejectCondition
  | .none => Temporal.Proto.queryRejectConditionNone
  | .notOpen => Temporal.Proto.queryRejectConditionNotOpen
  | .notCompletedCleanly =>
      Temporal.Proto.queryRejectConditionNotCompletedCleanly

end QueryRejectCondition

structure QueryOptions where
  rejectCondition : QueryRejectCondition := .none
deriving BEq, DecidableEq, Repr

namespace Identity

private def validate
    (field : IdentityField) (value : String) : Except Error Unit := do
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidIdentity field value)

def create
    (temporalNamespace workflowId runId : String) : Except Error Identity := do
  validate .temporalNamespace temporalNamespace
  validate .workflowId workflowId
  validate .runId runId
  pure (.mk temporalNamespace workflowId runId)

def ofExecution
    (temporalNamespace : String)
    (execution : Temporal.WorkflowClient.Execution) : Except Error Identity :=
  create temporalNamespace execution.workflowId execution.runId

def ofStartOutcome
    (temporalNamespace : String) (outcome : StartOutcome) :
    Except Error Identity :=
  create temporalNamespace outcome.workflowId outcome.runId

private def nextRun
    (identity : Identity) (runId : String) : Except Error Identity := do
  validate .runId runId
  pure { identity with runId }

end Identity

/--
A result-typed capability for one exact Workflow run.  `Result` is phantom at
the identity layer and becomes concrete only through its payload codec.
-/
structure Handle (Result : Type) where
  private mk ::
  identity : Identity
  private service : Service
  private codec : Temporal.Payloads.Codec Result
  private clientIdentity : String

namespace Handle

def defaultClientIdentity : String :=
  "temporal-sdk-lean"

/-- Construct a deterministic/fake-service handle from an already refined ID. -/
def ofService
    (service : Service) (identity : Identity)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) : Handle Result :=
  .mk identity service codec clientIdentity

/-- Construct a production handle without creating another transport owner. -/
def ofClient
    (client : Client) (identity : Identity)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) : Handle Result :=
  ofService client.service identity codec clientIdentity

def create
    (service : Service)
    (temporalNamespace workflowId runId : String)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) :
    Except Error (Handle Result) := do
  let identity ← Identity.create temporalNamespace workflowId runId
  Identity.validate .clientIdentity clientIdentity
  pure (ofService service identity codec clientIdentity)

def createForClient
    (client : Client)
    (temporalNamespace workflowId runId : String)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) :
    Except Error (Handle Result) := do
  let identity ← Identity.create temporalNamespace workflowId runId
  Identity.validate .clientIdentity clientIdentity
  pure (ofClient client identity codec clientIdentity)

def fromStartOutcome
    (client : Client)
    (temporalNamespace : String) (outcome : StartOutcome)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) :
    Except Error (Handle Result) := do
  let identity ← Identity.ofStartOutcome temporalNamespace outcome
  Identity.validate .clientIdentity clientIdentity
  pure (ofClient client identity codec clientIdentity)

private def execution (handle : Handle Result) :
    _root_.temporal.api.common.v1.WorkflowExecution := {
  workflow_id := handle.identity.workflowId
  run_id := handle.identity.runId
}

private def validateClientIdentity
    (handle : Handle Result) : Except Error Unit :=
  Identity.validate .clientIdentity handle.clientIdentity

private def validateOptionalText
    (field : RequestField) (value : String) : Except Error Unit := do
  unless value.isEmpty do
    unless Temporal.Identifiers.isSafeNonBlank value do
      throw (.invalidRequest field value)

private def validateRequestText
    (field : RequestField) (value : String) : Except Error Unit := do
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidRequest field value)

/-- Signal this exact run with an explicitly injected request ID. -/
def signal
    (handle : Handle Result)
    (name requestId : String)
    (input : SignalInput)
    (codec : Temporal.Payloads.Codec SignalInput) :
    IO (Except Error Unit) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .signalName name with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId requestId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.signal {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.execution
      signal_name := name
      input := some (codec.encode input)
      identity := handle.clientIdentity
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

/--
Execute a typed Query against this exact Workflow run.  Arguments and the
answer cross the payload boundary through caller-selected codecs, while
server rejection retains the exact Workflow execution status.
-/
def query
    (handle : Handle Result)
    (cancellation : Temporal.Cancellation)
    (name : String)
    (input : QueryInput)
    (inputCodec : Temporal.Payloads.Codec QueryInput)
    (outputCodec : Temporal.Payloads.Codec QueryResult)
    (options : QueryOptions := {}) :
    IO (Except Error QueryResult) := do
  match validateRequestText .queryName name with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.query cancellation {
      «namespace» := handle.identity.temporalNamespace
      execution := some handle.execution
      query := some {
        query_type := name
        query_args := some (inputCodec.encode input)
      }
      query_reject_condition := options.rejectCondition.toWire
    } with
  | .ok (.answered payloads) =>
      match outputCodec.decode payloads with
      | .ok result => pure (.ok result)
      | .error error => pure (.error (.queryDecoding error))
  | .ok (.rejected status) => pure (.error (.queryRejected status))
  | .error error => pure (.error (.client error))

/-- Request cancellation of this exact run with caller-owned idempotency. -/
def requestCancel
    (handle : Handle Result)
    (requestId : String)
    (reason : String := "") : IO (Except Error Unit) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId requestId with
  | .error error => return .error error
  | .ok () => pure ()
  match validateOptionalText .cancellationReason reason with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.requestCancel {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.execution
      identity := handle.clientIdentity
      request_id := requestId
      reason
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

private def terminateUsing
    (handle : Handle Result)
    (reason : String)
    (details : Option Payloads) : IO (Except Error Unit) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .terminationReason reason with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.terminate {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.execution
      reason
      details
      identity := handle.clientIdentity
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

/-- Terminate this exact run without details. -/
def terminate
    (handle : Handle Result) (reason : String) : IO (Except Error Unit) :=
  handle.terminateUsing reason none

/-- Terminate this exact run with codec-produced details. -/
def terminateWithDetails
    (handle : Handle Result)
    (reason : String)
    (details : Details)
    (codec : Temporal.Payloads.Codec Details) : IO (Except Error Unit) :=
  handle.terminateUsing reason (some (codec.encode details))

/-- Describe the exact run, retaining current status and first-run identity. -/
def describe
    (handle : Handle Result) :
    IO (Except Error Temporal.WorkflowClient.Description) := do
  match ← handle.service.describeDetailed {
      «namespace» := handle.identity.temporalNamespace
      execution := some handle.execution
    } with
  | .ok description => pure (.ok description)
  | .error error => pure (.error (.client error))

end Handle

/-- Terminal observation of a result-typed handle. -/
inductive Outcome (Result : Type) where
  | completed (result : Result)
  | failed (failure : Temporal.Failure.View)
  | timedOut
  | canceled
  | terminated (reason : String)
  /-- Returned only when automatic Continue-As-New following is disabled. -/
  | continuedAsNew (next : Handle Result)

structure ResultOptions where
  /-- Follow server-linked Continue-As-New, retry, and cron runs. -/
  followRunChain : Bool := true
  failureLimits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits
  /-- Empty long-poll pages inspected before one result call stops polling. -/
  maxEmptyPages : Nat := 1024
deriving BEq, DecidableEq, Repr

private def closeRequest
    (identity : Identity) (nextPageToken : ByteArray) :
    Temporal.WorkflowClient.HistoryRequest := {
  «namespace» := identity.temporalNamespace
  execution := some {
    workflow_id := identity.workflowId
    run_id := identity.runId
  }
  maximum_page_size := 1
  next_page_token := nextPageToken
  wait_new_event := true
  history_event_filter_type := Temporal.Proto.historyCloseEventFilter
  skip_archival := true
}

private def nextRun
    (handle : Handle Result)
    (runId : String)
    (visitedRunIds : List String) :
    Except Error (Handle Result × List String) := do
  if visitedRunIds.any fun visited => visited == runId then
    throw (.runChainCycle runId)
  let identity ← Identity.nextRun handle.identity runId
  let next : Handle Result := { handle with identity }
  pure (next, visitedRunIds ++ [runId])

private def completedOutcome
    (handle : Handle Result) (payloads : Payloads) :
    Except Error (Outcome Result) :=
  match handle.codec.decode payloads with
  | .ok result => .ok (.completed result)
  | .error error => .error (.resultDecoding error)

private def failedOutcome
    (wireFailure : Temporal.WorkflowClient.WireFailure)
    (options : ResultOptions) : Except Error (Outcome Result) :=
  match Temporal.Failure.fromWire wireFailure options.failureLimits with
  | .ok failure => .ok (.failed failure)
  | .error error => .error (.failureDecoding error)

private partial def poll
    (handle : Handle Result)
    (cancellation : Temporal.Cancellation)
    (options : ResultOptions)
    (nextPageToken : ByteArray)
    (emptyPages : Nat)
    (visitedRunIds : List String) : IO (Except Error (Outcome Result)) := do
  let page ← match ← handle.service.getClosePage cancellation
      (closeRequest handle.identity nextPageToken) with
    | .ok page => pure page
    | .error error => return .error (.client error)
  match page.event with
  | none =>
      if options.maxEmptyPages <= emptyPages + 1 then
        pure (.error (.paginationLimitExceeded options.maxEmptyPages))
      else
        poll handle cancellation options page.nextPageToken
          (emptyPages + 1) visitedRunIds
  | some (.completed close) =>
      if close.newExecutionRunId.isEmpty then
        pure (completedOutcome handle close.result)
      else
        match nextRun handle close.newExecutionRunId visitedRunIds with
        | .error error => pure (.error error)
        | .ok (next, visitedRunIds) =>
            if options.followRunChain then
              poll next cancellation options ByteArray.empty emptyPages
                visitedRunIds
            else
              pure (completedOutcome handle close.result)
  | some (.failed close) =>
      if close.newExecutionRunId.isEmpty then
        pure (failedOutcome close.failure options)
      else
        match nextRun handle close.newExecutionRunId visitedRunIds with
        | .error error => pure (.error error)
        | .ok (next, visitedRunIds) =>
            if options.followRunChain then
              poll next cancellation options ByteArray.empty emptyPages
                visitedRunIds
            else
              pure (failedOutcome close.failure options)
  | some (.timedOut close) =>
      if close.newExecutionRunId.isEmpty then
        pure (.ok .timedOut)
      else
        match nextRun handle close.newExecutionRunId visitedRunIds with
        | .error error => pure (.error error)
        | .ok (next, visitedRunIds) =>
            if options.followRunChain then
              poll next cancellation options ByteArray.empty emptyPages
                visitedRunIds
            else
              pure (.ok .timedOut)
  | some (.canceled _) => pure (.ok .canceled)
  | some (.terminated close) => pure (.ok (.terminated close.reason))
  | some (.continuedAsNew runId) =>
      match nextRun handle runId visitedRunIds with
      | .error error => pure (.error error)
      | .ok (next, visitedRunIds) =>
          if options.followRunChain then
            poll next cancellation options ByteArray.empty emptyPages
              visitedRunIds
          else
            pure (.ok (.continuedAsNew next))

namespace Handle

/--
Long-poll a Workflow close result using one caller-owned cancellation
capability for every page and followed run.  Empty long-poll responses are
polled again up to the configured bound; nonempty pagination tokens are
opaque and are fed back exactly, including when a server repeats one. Run-chain
cycles are rejected. No host sleep or additional connection owner is used.
-/
def result
    (handle : Handle Result)
    (cancellation : Temporal.Cancellation)
    (options : ResultOptions := {}) : IO (Except Error (Outcome Result)) :=
  poll handle cancellation options ByteArray.empty 0
    [handle.identity.runId]

end Handle

end Temporal.WorkflowHandle
