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
  | updateName
  | updateId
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
  | updateClient (error : Temporal.WorkflowClient.UpdateError)
  | resultDecoding (error : Temporal.Payloads.Error)
  | queryDecoding (error : Temporal.Payloads.Error)
  | updateDecoding (error : Temporal.Payloads.Error)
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

abbrev UpdateStage := Temporal.WorkflowClient.UpdateStage

/-- A valid lifecycle stage at which an Update RPC may return. -/
inductive UpdateWaitStage where
  | admitted
  | accepted
  | completed
deriving BEq, DecidableEq, Repr

namespace UpdateWaitStage

def toWire : UpdateWaitStage →
    _root_.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage
  | .admitted => Temporal.Proto.updateLifecycleStageAdmitted
  | .accepted => Temporal.Proto.updateLifecycleStageAccepted
  | .completed => Temporal.Proto.updateLifecycleStageCompleted

end UpdateWaitStage

/-- Typed name and payload conversion contract for one Workflow Update. -/
structure UpdateDefinition (Input Output : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output

/-- Stable identifiers and failure bounds for one logical Workflow Update. -/
structure UpdateOptions where
  /-- Workflow-scoped logical Update and result-correlation identifier. -/
  updateId : String
  /-- Stable identifier carried by the initiating service request. -/
  requestId : String
  failureLimits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits
deriving BEq, DecidableEq, Repr

/-- Typed terminal outcome of a completed Workflow Update. -/
inductive UpdateOutcome (Output : Type) where
  | succeeded (result : Output)
  | failed (failure : Temporal.Failure.View)

/-- One typed server observation of a Workflow Update. -/
structure UpdateObservation (Output : Type) where
  stage : UpdateStage
  /-- Present exactly when `stage` is `completed`. -/
  outcome : Option (UpdateOutcome Output)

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

/--
A typed capability for one Workflow Update on one exact Workflow run.  The
exact run, Update ID, output codec, and failure bounds are retained across
every Poll RPC.
-/
structure UpdateHandle (Output : Type) where
  private mk ::
  identity : Identity
  updateId : String
  private service : Service
  private outputCodec : Temporal.Payloads.Codec Output
  private failureLimits : Temporal.Failure.Limits
  private clientIdentity : String

/-- The retained Update handle and the lifecycle stage reached by its start RPC. -/
structure StartedUpdate (Output : Type) where
  handle : UpdateHandle Output
  observation : UpdateObservation Output

private def typedUpdateOutcome
    (codec : Temporal.Payloads.Codec Output)
    (limits : Temporal.Failure.Limits) :
    Temporal.WorkflowClient.UpdateOutcome → Except Error (UpdateOutcome Output)
  | .succeeded payloads =>
      match codec.decode payloads with
      | .ok result => .ok (.succeeded result)
      | .error error => .error (.updateDecoding error)
  | .failed failure =>
      match Temporal.Failure.fromWire failure limits with
      | .ok failure => .ok (.failed failure)
      | .error error => .error (.failureDecoding error)

private def typedUpdateObservation
    (codec : Temporal.Payloads.Codec Output)
    (limits : Temporal.Failure.Limits)
    (observation : Temporal.WorkflowClient.UpdateObservation) :
    Except Error (UpdateObservation Output) := do
  pure {
    stage := observation.stage
    outcome := ← observation.outcome.mapM (typedUpdateOutcome codec limits)
  }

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

private def updateWaitPolicy
    (stage : Option UpdateWaitStage) :
    Option _root_.temporal.api.update.v1.WaitPolicy :=
  stage.map fun stage => { lifecycle_stage := stage.toWire }

/--
Recover a typed handle for an existing Workflow Update on this exact run.
This is useful when an initiating RPC had an ambiguous transport outcome: the
caller can retain the logical Update ID and resume polling without issuing a
second initiation request.
-/
def updateHandle
    (handle : Handle Result)
    (updateId : String)
    (outputCodec : Temporal.Payloads.Codec Output)
    (failureLimits : Temporal.Failure.Limits :=
      Temporal.Failure.defaultLimits) :
    Except Error (UpdateHandle Output) := do
  handle.validateClientIdentity
  validateRequestText .updateId updateId
  pure {
    identity := handle.identity
    updateId
    service := handle.service
    outputCodec
    failureLimits
    clientIdentity := handle.clientIdentity
  }

/--
Start one typed Workflow Update on this exact run. The two caller-provided IDs
retain their canonical roles: `updateId` identifies the logical Update while
`requestId` identifies the initiating service request. The returned Update
handle retains the exact run and Update ID for every subsequent Poll.
-/
def startUpdate
    (handle : Handle Result)
    (cancellation : Temporal.Cancellation)
    (update : UpdateDefinition Input Output)
    (input : Input)
    (options : UpdateOptions)
    (waitFor : Option UpdateWaitStage := some .accepted) :
    IO (Except Error (StartedUpdate Output)) := do
  let updateHandle ← match handle.updateHandle options.updateId
      update.outputCodec options.failureLimits with
    | .ok updateHandle => pure updateHandle
    | .error error => return .error error
  match validateRequestText .updateName update.name with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId options.requestId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.updateWorkflowExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.execution
      wait_policy := updateWaitPolicy waitFor
      request := some {
        «meta» := some {
          update_id := options.updateId
          identity := handle.clientIdentity
        }
        input := some {
          name := update.name
          args := some (update.inputCodec.encode input)
        }
        request_id := options.requestId
      }
    } with
  | .error error => pure (.error (.updateClient error))
  | .ok observation =>
      match typedUpdateObservation update.outputCodec options.failureLimits
          observation with
      | .ok observation => pure (.ok { handle := updateHandle, observation })
      | .error error => pure (.error error)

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

namespace UpdateHandle

private def execution (handle : UpdateHandle Output) :
    _root_.temporal.api.common.v1.WorkflowExecution := {
  workflow_id := handle.identity.workflowId
  run_id := handle.identity.runId
}

/--
Poll this exact Workflow Update once. `none` requests the canonical nonblocking
poll; `some stage` asks the server to wait until that lifecycle stage, subject
to the bounded service wait and caller cancellation.
-/
def poll
    (handle : UpdateHandle Output)
    (cancellation : Temporal.Cancellation)
    (waitFor : Option UpdateWaitStage := some .completed) :
    IO (Except Error (UpdateObservation Output)) := do
  match Identity.validate .clientIdentity handle.clientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  unless Temporal.Identifiers.isSafeNonBlank handle.updateId do
    return .error (.invalidRequest .updateId handle.updateId)
  match ← handle.service.pollWorkflowExecutionUpdate cancellation {
      «namespace» := handle.identity.temporalNamespace
      update_ref := some {
        workflow_execution := some handle.execution
        update_id := handle.updateId
      }
      identity := handle.clientIdentity
      wait_policy := waitFor.map fun stage => {
        lifecycle_stage := stage.toWire
      }
    } with
  | .error error => pure (.error (.updateClient error))
  | .ok observation =>
      pure (typedUpdateObservation handle.outputCodec handle.failureLimits
        observation)

/-- Await and decode this Update's terminal outcome across bounded Poll RPCs. -/
partial def result
    (handle : UpdateHandle Output)
    (cancellation : Temporal.Cancellation) :
    IO (Except Error (UpdateOutcome Output)) := do
  match ← handle.poll cancellation (some .completed) with
  | .error error => pure (.error error)
  | .ok observation =>
      match observation.outcome with
      | some outcome => pure (.ok outcome)
      | none =>
          -- A server wait bound may return before the requested stage. Yield a
          -- small host-side backoff so an immediately returning service cannot
          -- turn that condition into a hot polling loop.
          IO.sleep 10
          handle.result cancellation

end UpdateHandle

namespace Handle

/--
Start one Update and await its terminal success or Failure. If the initiating
RPC returns before completion because the server-side wait bound elapsed, the
returned exact Update reference is polled until completion with the same caller
cancellation capability.
-/
def executeUpdate
    (handle : Handle Result)
    (cancellation : Temporal.Cancellation)
    (update : UpdateDefinition Input Output)
    (input : Input)
    (options : UpdateOptions) :
    IO (Except Error (UpdateOutcome Output)) := do
  match ← handle.startUpdate cancellation update input options
      (some .completed) with
  | .error error => pure (.error error)
  | .ok started =>
      match started.observation.outcome with
      | some outcome => pure (.ok outcome)
      | none => started.handle.result cancellation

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
