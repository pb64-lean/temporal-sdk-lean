module

public import Temporal.Client.WorkflowClient
public import Temporal.Failure
public import Temporal.Identifiers
public import Temporal.Payloads
public import Temporal.PayloadCodec
public import Temporal.Workflow.Definition

public section

/-!
# Typed Workflow handles and terminal results

This module is a thin language-facing layer over `WorkflowClient.Service`.
It keeps result traversal rooted at one exact Workflow run while independently
addressing lifecycle operations either to that exact run or to the
server-selected current run for its Workflow ID. Mutation requests retain the
immutable first-run fence where the canonical API supports it. Close events are
long-polled through every pagination token with the caller's cancellation
capability, optionally following every server-linked Continue-As-New, retry,
and cron run. Workflow failures are converted to the complete bounded
`Temporal.Failure.View`; recursive causes and typed failure information are
never reduced to diagnostic strings.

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
abbrev Header := _root_.temporal.api.common.v1.Header
abbrev Callback := _root_.temporal.api.common.v1.Callback
abbrev Link := _root_.temporal.api.common.v1.Link
abbrev ResetReapplyExcludeType :=
  _root_.temporal.api.enums.v1.ResetReapplyExcludeType
abbrev PostResetOperation := _root_.temporal.api.workflow.v1.PostResetOperation
abbrev WorkflowExecutionOptions :=
  _root_.temporal.api.workflow.v1.WorkflowExecutionOptions
abbrev UpdateOptionsResponse := Temporal.WorkflowClient.UpdateOptionsResponse
abbrev TimeSkippingPollResponse :=
  Temporal.WorkflowClient.PollWorkflowExecutionTimeSkippingResponse

inductive IdentityField where
  | temporalNamespace
  | workflowId
  | runId
  | firstExecutionRunId
  | clientIdentity
deriving BEq, DecidableEq, Repr

/-- Canonical mutable fields of a running Workflow execution. -/
inductive ExecutionOptionsField where
  | versioningOverride
  | priority
  | timeSkippingConfig
deriving BEq, DecidableEq, Repr

namespace ExecutionOptionsField

def wirePath : ExecutionOptionsField → String
  | .versioningOverride => "versioning_override"
  | .priority => "priority"
  | .timeSkippingConfig => "time_skipping_config"

end ExecutionOptionsField

/--
Canonical option values plus the exact fields to set or unset. A selected field
whose generated option value is absent is explicitly cleared by Temporal.
-/
structure ExecutionOptionsUpdate where
  options : WorkflowExecutionOptions
  fields : Array ExecutionOptionsField

inductive RequestField where
  | signalName
  | queryName
  | updateName
  | updateId
  | requestId
  | cancellationReason
  | terminationReason
  | resetReason
  | pauseReason
  | unpauseReason
  | fastForwardId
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
  | resultPayloadCodec (error : Temporal.PayloadCodec.Error)
  | signalPayloadCodec (error : Temporal.PayloadCodec.Error)
  | queryDecoding (error : Temporal.Payloads.Error)
  | queryPayloadCodec (error : Temporal.PayloadCodec.Error)
  | updateDecoding (error : Temporal.Payloads.Error)
  | updatePayloadCodec (error : Temporal.PayloadCodec.Error)
  | queryRejected (status : Int32)
  | failureDecoding (error : Temporal.Failure.Error)
  | paginationLimitExceeded (maximumEmptyPages : Nat)
  | runChainCycle (runId : String)
  | currentRunUpdateRequiresExactReference
  | invalidResetEventId (eventId : Int64)
  | emptyExecutionOptionsUpdate
  | duplicateExecutionOptionsField (field : ExecutionOptionsField)
  | invalidHistoryPageSize (pageSize : Nat)
  | invalidHistoryPageLimit (maximumPages : Nat)
  | historyPageLimitExceeded (maximumPages : Nat)
deriving Repr

/-- Canonical controls for resetting a Workflow at a Workflow Task boundary. -/
structure ResetOptions where
  reason : String
  workflowTaskFinishEventId : Int64
  requestId : String
  reapplyExcludeTypes : Array ResetReapplyExcludeType := #[]
  postResetOperations : Array PostResetOperation := #[]

/-- Bounds and archival policy for one canonical Workflow History page. -/
structure HistoryPageOptions where
  pageSize : Nat := 1000
  skipArchival : Bool := false
deriving BEq, DecidableEq, Repr

/-- Bounds for collecting a complete canonical Workflow History. -/
structure HistoryOptions extends HistoryPageOptions where
  maximumPages : Nat := 10_000
deriving BEq, DecidableEq, Repr

/-- Bounds for one canonical reverse-ordered Workflow History page. -/
structure ReverseHistoryPageOptions where
  pageSize : Nat := 1000
deriving BEq, DecidableEq, Repr

/-- Bounds for collecting reverse-ordered canonical Workflow History. -/
structure ReverseHistoryOptions extends ReverseHistoryPageOptions where
  maximumPages : Nat := 10_000
deriving BEq, DecidableEq, Repr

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

abbrev SignalDefinition := Temporal.Workflow.SignalDefinition
abbrev QueryDefinition := Temporal.Workflow.QueryDefinition
abbrev UpdateDefinition := Temporal.Workflow.UpdateDefinition

/-- Stable identifiers, canonical metadata, and failure bounds for one Update. -/
structure UpdateOptions where
  /-- Workflow-scoped logical Update and result-correlation identifier. -/
  updateId : String
  /-- Stable identifier carried by the initiating service request. -/
  requestId : String
  /-- Header propagated to the deterministic Update handler input. -/
  header : Option Header := none
  /-- Server-owned callbacks for terminal Update completion. -/
  completionCallbacks : Array Callback := #[]
  /-- Canonical links associated with this Update. -/
  links : Array Link := #[]
  failureLimits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits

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
A result-typed Workflow capability. `identity.runId` is always the exact run
where close-result traversal begins. `operationRunId = none` deliberately asks
the server for the current run associated with the Workflow ID; a present value
pins lifecycle calls to that exact run. The optional first-run ID fences only
mutations which expose the canonical `first_execution_run_id` field. Signal,
Query, and Describe have no such request field and retain the service's
Workflow-ID reuse race.
-/
structure Handle (Result : Type) where
  private mk ::
  identity : Identity
  private operationRunId : Option String
  private firstExecutionRunId : Option String
  private service : Service
  private converter : Temporal.PayloadCodec.DataConverter Result
  private clientIdentity : String

/--
A typed capability for one Workflow Update on one exact Workflow run.  The
exact run, Update ID, output converter, and failure bounds are retained across
every Poll RPC.
-/
structure UpdateHandle (Output : Type) where
  private mk ::
  identity : Identity
  updateId : String
  private service : Service
  private outputConverter : Temporal.PayloadCodec.DataConverter Output
  private failureLimits : Temporal.Failure.Limits
  private clientIdentity : String

/-- The retained Update handle and the lifecycle stage reached by its start RPC. -/
structure StartedUpdate (Output : Type) where
  handle : UpdateHandle Output
  observation : UpdateObservation Output

private def typedUpdateOutcome
    (converter : Temporal.PayloadCodec.DataConverter Output)
    (limits : Temporal.Failure.Limits) :
    Temporal.WorkflowClient.UpdateOutcome → Except Error (UpdateOutcome Output)
  | .succeeded payloads =>
      match converter.decode payloads with
      | .ok result => .ok (.succeeded result)
      | .error (.payloadConversion error) => .error (.updateDecoding error)
      | .error error => .error (.updatePayloadCodec error)
  | .failed failure =>
      match Temporal.Failure.fromWire failure limits with
      | .ok failure => .ok (.failed failure)
      | .error error => .error (.failureDecoding error)

private def typedUpdateObservation
    (converter : Temporal.PayloadCodec.DataConverter Output)
    (limits : Temporal.Failure.Limits)
    (observation : Temporal.WorkflowClient.UpdateObservation) :
    Except Error (UpdateObservation Output) := do
  pure {
    stage := observation.stage
    outcome := ← observation.outcome.mapM (typedUpdateOutcome converter limits)
  }

namespace Handle

def defaultClientIdentity : String :=
  "temporal-sdk-lean"

/-- Construct a deterministic/fake-service handle from an already refined ID. -/
def ofService
    (service : Service) (identity : Identity)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) : Handle Result :=
  .mk identity (some identity.runId) none service
    (.ofCodec codec) clientIdentity

def ofServiceWithConverter
    (service : Service) (identity : Identity)
    (converter : Temporal.PayloadCodec.DataConverter Result)
    (clientIdentity : String := defaultClientIdentity) : Handle Result :=
  .mk identity (some identity.runId) none service converter clientIdentity

/--
Construct a handle whose results start at `identity.runId` while lifecycle
operations use the server's current-run selector. Mutating RPCs carry
`firstExecutionRunId` wherever the canonical service exposes that fence;
Signal, Query, and Describe cannot enforce it atomically.
-/
def ofServiceForChain
    (service : Service) (identity : Identity)
    (firstExecutionRunId : String)
    (codec : Temporal.Payloads.Codec Result)
    (clientIdentity : String := defaultClientIdentity) :
    Except Error (Handle Result) := do
  Identity.validate .firstExecutionRunId firstExecutionRunId
  Identity.validate .clientIdentity clientIdentity
  pure (.mk identity none (some firstExecutionRunId) service (.ofCodec codec)
    clientIdentity)

def ofServiceForChainWithConverter
    (service : Service) (identity : Identity)
    (firstExecutionRunId : String)
    (converter : Temporal.PayloadCodec.DataConverter Result)
    (clientIdentity : String := defaultClientIdentity) :
    Except Error (Handle Result) := do
  Identity.validate .firstExecutionRunId firstExecutionRunId
  Identity.validate .clientIdentity clientIdentity
  pure (.mk identity none (some firstExecutionRunId) service converter
    clientIdentity)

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
  if outcome.disposition == .freshlyStarted &&
      outcome.firstRunId != outcome.runId then
    throw (.client .invalidStartResponse)
  let identity ← Identity.ofStartOutcome temporalNamespace outcome
  ofServiceForChain client.service identity outcome.firstRunId codec
    clientIdentity

/--
Pin lifecycle operations to the exact run where this handle's result traversal
begins. This removes current-run routing, including its Workflow-ID reuse race,
and makes ambiguous Update recovery possible for Updates initiated through the
returned handle. It does not follow a later Continue-As-New or retry run.
-/
def pinToResultRun (handle : Handle Result) : Handle Result :=
  { handle with operationRunId := some handle.identity.runId }

/-- Immutable first-run mutation fence retained by a chain handle. -/
def firstRunId (handle : Handle Result) : Option String :=
  handle.firstExecutionRunId

private def operationExecution (handle : Handle Result) :
    _root_.temporal.api.common.v1.WorkflowExecution := {
  workflow_id := handle.identity.workflowId
  run_id := handle.operationRunId.getD ""
}

private def firstRunFence (handle : Handle Result) : String :=
  handle.firstExecutionRunId.getD ""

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
second initiation request. A current-run selector cannot safely recover this
way because the lost response is the only evidence of which exact run accepted
the Update; use an explicitly exact Workflow handle or `pinToResultRun` before
initiating the Update when this recovery capability is required.
-/
def updateHandleWithConverter
    (handle : Handle Result)
    (updateId : String)
    (outputConverter : Temporal.PayloadCodec.DataConverter Output)
    (failureLimits : Temporal.Failure.Limits :=
      Temporal.Failure.defaultLimits) :
    Except Error (UpdateHandle Output) := do
  handle.validateClientIdentity
  validateRequestText .updateId updateId
  let some runId := handle.operationRunId
    | throw .currentRunUpdateRequiresExactReference
  let identity ← Identity.create handle.identity.temporalNamespace
    handle.identity.workflowId runId
  pure {
    identity
    updateId
    service := handle.service
    outputConverter
    failureLimits
    clientIdentity := handle.clientIdentity
  }

def updateHandle
    (handle : Handle Result)
    (updateId : String)
    (outputCodec : Temporal.Payloads.Codec Output)
    (failureLimits : Temporal.Failure.Limits :=
      Temporal.Failure.defaultLimits) :
    Except Error (UpdateHandle Output) := do
  handle.updateHandleWithConverter updateId
    (.ofCodec outputCodec) failureLimits

/--
Refine the durable reference in an already-correlated wire observation into an
ordinary exact typed Update handle without decoding a terminal payload. This
keeps capability custody available when the server committed an Update whose
result cannot be decoded by the selected language codec.
-/
def updateHandleFromObservation
    (handle : Handle Result)
    (update : UpdateDefinition Input Output)
    (options : UpdateOptions)
    (observation : Temporal.WorkflowClient.UpdateObservation) :
    Except Error (UpdateHandle Output) := do
  let updateHandle ← handle.updateHandleWithConverter options.updateId
    update.outputConverter
    options.failureLimits
  if observation.reference.execution.workflowId !=
        handle.identity.workflowId ||
      observation.reference.execution.runId !=
        updateHandle.identity.runId ||
      observation.reference.updateId != options.updateId then
    throw (.updateClient .referenceMismatch)
  pure updateHandle

/--
Decode an already-correlated wire Update observation and pair it with the
ordinary exact Update capability. Compound Client operations use
`updateHandleFromObservation` first so a decoding failure cannot discard a
definitely committed handle.
-/
def startedUpdateFromObservation
    (handle : Handle Result)
    (update : UpdateDefinition Input Output)
    (options : UpdateOptions)
    (observation : Temporal.WorkflowClient.UpdateObservation) :
    Except Error (StartedUpdate Output) := do
  let updateHandle ← handle.updateHandleFromObservation update options
    observation
  let typed ← typedUpdateObservation update.outputConverter options.failureLimits
    observation
  pure { handle := updateHandle, observation := typed }

/--
Start one typed Workflow Update on this handle's addressed run. The two
caller-provided IDs retain their canonical roles: `updateId` identifies the
logical Update while `requestId` identifies the initiating service request.
Even when the server selects the chain's current run, its response must return
an exact run before the typed Update handle is constructed.
-/
def startUpdate
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (update : UpdateDefinition Input Output)
    (input : Input)
    (options : UpdateOptions)
    (waitFor : Option UpdateWaitStage := some .accepted) :
    IO (Except Error (StartedUpdate Output)) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .updateId options.updateId with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .updateName update.name with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId options.requestId with
  | .error error => return .error error
  | .ok () => pure ()
  let encodedInput ← match update.inputConverter.encode input with
    | .ok payloads => pure payloads
    | .error error => return .error (.updatePayloadCodec error)
  match ← handle.service.updateWorkflowExecution cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.operationExecution
      first_execution_run_id := handle.firstRunFence
      wait_policy := updateWaitPolicy waitFor
      request := some {
        «meta» := some {
          update_id := options.updateId
          identity := handle.clientIdentity
        }
        input := some {
          header := options.header
          name := update.name
          args := some encodedInput
        }
        request_id := options.requestId
        completion_callbacks := options.completionCallbacks
        links := options.links
      }
    } with
  | .error error => pure (.error (.updateClient error))
  | .ok observation =>
      let identity ← match Identity.ofExecution
          handle.identity.temporalNamespace observation.reference.execution with
        | .ok identity => pure identity
        | .error error => return .error error
      let updateHandle : UpdateHandle Output := {
        identity
        updateId := observation.reference.updateId
        service := handle.service
        outputConverter := update.outputConverter
        failureLimits := options.failureLimits
        clientIdentity := handle.clientIdentity
      }
      match typedUpdateObservation update.outputConverter options.failureLimits
          observation with
      | .ok observation => pure (.ok { handle := updateHandle, observation })
      | .error error => pure (.error error)

/--
Signal this handle's exact run or the Workflow ID's server-selected current
run. The Signal RPC has no first-run fence, so a current selector can target a
later unrelated execution after Workflow-ID reuse.
-/
def signalTyped
    (handle : Handle Result)
    (signal : SignalDefinition SignalInput)
    (requestId : String)
    (input : SignalInput) :
    IO (Except Error Unit) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .signalName signal.name with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId requestId with
  | .error error => return .error error
  | .ok () => pure ()
  let encodedInput ← match signal.inputConverter.encode input with
    | .ok payloads => pure payloads
    | .error error => return .error (.signalPayloadCodec error)
  match ← handle.service.signal {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.operationExecution
      signal_name := signal.name
      input := some encodedInput
      identity := handle.clientIdentity
      request_id := requestId
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

def signal
    (handle : Handle Result)
    (name requestId : String)
    (input : SignalInput)
    (codec : Temporal.Payloads.Codec SignalInput) :
    IO (Except Error Unit) :=
  handle.signalTyped { name, inputCodec := codec } requestId input

/--
Execute a typed Query against this handle's exact run or the Workflow ID's
server-selected current run. Arguments and the answer cross the payload
boundary through caller-selected codecs, while server rejection retains the
exact Workflow execution status. Query has no first-run fence, so a current
selector can observe a later unrelated execution after Workflow-ID reuse.
-/
def queryTyped
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (query : QueryDefinition QueryInput QueryResult)
    (input : QueryInput)
    (options : QueryOptions := {}) :
    IO (Except Error QueryResult) := do
  match validateRequestText .queryName query.name with
  | .error error => return .error error
  | .ok () => pure ()
  let encodedInput ← match query.inputConverter.encode input with
    | .ok payloads => pure payloads
    | .error error => return .error (.queryPayloadCodec error)
  match ← handle.service.query cancellation {
      «namespace» := handle.identity.temporalNamespace
      execution := some handle.operationExecution
      query := some {
        query_type := query.name
        query_args := some encodedInput
      }
      query_reject_condition := options.rejectCondition.toWire
  } with
  | .ok (.answered payloads) =>
      match query.outputConverter.decode payloads with
      | .ok result => pure (.ok result)
      | .error (.payloadConversion error) =>
          pure (.error (.queryDecoding error))
      | .error error => pure (.error (.queryPayloadCodec error))
  | .ok (.rejected status) => pure (.error (.queryRejected status))
  | .error error => pure (.error (.client error))

def query
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (name : String)
    (input : QueryInput)
    (inputCodec : Temporal.Payloads.Codec QueryInput)
    (outputCodec : Temporal.Payloads.Codec QueryResult)
    (options : QueryOptions := {}) :
    IO (Except Error QueryResult) :=
  handle.queryTyped cancellation { name, inputCodec, outputCodec } input options

/-- Request cancellation with caller-owned idempotency and any retained chain fence. -/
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
      workflow_execution := some handle.operationExecution
      identity := handle.clientIdentity
      request_id := requestId
      first_execution_run_id := handle.firstRunFence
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
      workflow_execution := some handle.operationExecution
      reason
      details
      identity := handle.clientIdentity
      first_execution_run_id := handle.firstRunFence
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

/-- Terminate this handle's addressed run without details. -/
def terminate
    (handle : Handle Result) (reason : String) : IO (Except Error Unit) :=
  handle.terminateUsing reason none

/-- Terminate this handle's addressed run with codec-produced details. -/
def terminateWithDetails
    (handle : Handle Result)
    (reason : String)
    (details : Details)
    (codec : Temporal.Payloads.Codec Details) : IO (Except Error Unit) :=
  handle.terminateUsing reason (some (codec.encode details))

/--
Reset this handle's addressed execution and return a handle pinned to the exact
new run. The returned handle deliberately does not inherit a first-run mutation
fence: Reset has no such request field, and a current-run selector may race
Workflow-ID reuse. Pinning the new run preserves honest ownership evidence.
-/
def reset
    (handle : Handle Result) (options : ResetOptions) :
    IO (Except Error (Handle Result)) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .resetReason options.reason with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId options.requestId with
  | .error error => return .error error
  | .ok () => pure ()
  if options.workflowTaskFinishEventId <= 0 then
    return .error (.invalidResetEventId options.workflowTaskFinishEventId)
  match ← handle.service.reset {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some handle.operationExecution
      reason := options.reason
      workflow_task_finish_event_id := options.workflowTaskFinishEventId
      request_id := options.requestId
      reset_reapply_exclude_types := options.reapplyExcludeTypes
      post_reset_operations := options.postResetOperations
      identity := handle.clientIdentity
    } with
  | .error error => pure (.error (.client error))
  | .ok runId =>
      match Identity.nextRun handle.identity runId with
      | .error error => pure (.error error)
      | .ok identity => pure (.ok (.mk identity (some runId) none
          handle.service handle.converter handle.clientIdentity))

/--
Delete this handle's exact result run. Deletion never uses the mutable
current-run selector because the canonical request has no first-run fence or
idempotency key; acquire a current handle first when current-run deletion is
intended.
-/
def delete (handle : Handle Result) : IO (Except Error Unit) := do
  match ← handle.service.delete {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some {
        workflow_id := handle.identity.workflowId
        run_id := handle.identity.runId
      }
    } with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

/-- Long-poll one fast-forward outcome on this handle's exact result run. -/
def pollTimeSkipping
    (handle : Handle Result) (cancellation : Grpc.Cancellation)
    (fastForwardId : String) : IO (Except Error TimeSkippingPollResponse) := do
  match validateRequestText .fastForwardId fastForwardId with
  | .error error => return .error error
  | .ok () => pure ()
  match ← handle.service.pollWorkflowExecutionTimeSkipping cancellation {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some {
        workflow_id := handle.identity.workflowId
        run_id := handle.identity.runId
      }
      fast_forward_id := fastForwardId
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.client error))

private def setPaused
    (handle : Handle Result) (paused : Bool) (requestId reason : String) :
    IO (Except Error Unit) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  match validateRequestText .requestId requestId with
  | .error error => return .error error
  | .ok () => pure ()
  let reasonField := if paused then .pauseReason else .unpauseReason
  match validateOptionalText reasonField reason with
  | .error error => return .error error
  | .ok () => pure ()
  let result ← if paused then
      handle.service.pause {
        «namespace» := handle.identity.temporalNamespace
        workflow_id := handle.identity.workflowId
        run_id := handle.operationRunId.getD ""
        identity := handle.clientIdentity
        reason
        request_id := requestId
      }
    else
      handle.service.unpause {
        «namespace» := handle.identity.temporalNamespace
        workflow_id := handle.identity.workflowId
        run_id := handle.operationRunId.getD ""
        identity := handle.clientIdentity
        reason
        request_id := requestId
      }
  match result with
  | .ok () => pure (.ok ())
  | .error error => pure (.error (.client error))

/-- Pause this handle's exact or current-chain addressed run idempotently. -/
def pause
    (handle : Handle Result) (requestId : String) (reason : String := "") :
    IO (Except Error Unit) :=
  handle.setPaused true requestId reason

/-- Unpause this handle's exact or current-chain addressed run idempotently. -/
def unpause
    (handle : Handle Result) (requestId : String) (reason : String := "") :
    IO (Except Error Unit) :=
  handle.setPaused false requestId reason

/--
Update mutable options on this handle's exact or current-chain addressed run.
The canonical request has neither a request ID nor a first-run fence.
-/
def updateExecutionOptions
    (handle : Handle Result) (update : ExecutionOptionsUpdate) :
    IO (Except Error UpdateOptionsResponse) := do
  match handle.validateClientIdentity with
  | .error error => return .error error
  | .ok () => pure ()
  if update.fields.isEmpty then return .error .emptyExecutionOptionsUpdate
  let mut seen : Array ExecutionOptionsField := #[]
  for field in update.fields do
    if seen.contains field then
      return .error (.duplicateExecutionOptionsField field)
    seen := seen.push field
  match ← handle.service.updateOptions {
      «namespace» := handle.identity.temporalNamespace
      workflow_execution := some {
        workflow_id := handle.identity.workflowId
        run_id := handle.operationRunId.getD ""
      }
      workflow_execution_options := some update.options
      update_mask := some { paths := update.fields.map (·.wirePath) }
      identity := handle.clientIdentity
    } with
  | .ok response => pure (.ok response)
  | .error error => pure (.error (.client error))

/--
Describe this handle's exact run or the Workflow ID's server-selected current
run. Describe has no first-run fence, so a current selector can observe a later
unrelated execution after Workflow-ID reuse.
-/
def describe
    (handle : Handle Result) :
    IO (Except Error Temporal.WorkflowClient.Description) := do
  match ← handle.service.describeDetailed {
      «namespace» := handle.identity.temporalNamespace
      execution := some handle.operationExecution
    } with
  | .ok description => pure (.ok description)
  | .error error => pure (.error (.client error))

private def historyPageSize (pageSize : Nat) : Except Error Int32 := do
  if pageSize == 0 || pageSize > 2_147_483_647 then
    throw (.invalidHistoryPageSize pageSize)
  pure (Int32.ofInt (Int.ofNat pageSize))

private def historyRequest
    (handle : Handle Result) (nextPageToken : ByteArray)
    (options : HistoryPageOptions) : Except Error Temporal.WorkflowClient.HistoryRequest := do
  pure {
    «namespace» := handle.identity.temporalNamespace
    execution := some {
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
    }
    maximum_page_size := ← historyPageSize options.pageSize
    next_page_token := nextPageToken
    wait_new_event := false
    history_event_filter_type := Temporal.Proto.historyAllEventFilter
    skip_archival := options.skipArchival
  }

/-- Fetch one normalized canonical page from this handle's exact result run. -/
def fetchHistoryPage
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (nextPageToken : ByteArray := ByteArray.empty)
    (options : HistoryPageOptions := {}) :
    IO (Except Error Temporal.WorkflowClient.HistoryPage) := do
  let request ← match handle.historyRequest nextPageToken options with
    | .ok request => pure request
    | .error error => return .error error
  match ← handle.service.getHistoryPage cancellation request with
  | .ok page => pure (.ok page)
  | .error error => pure (.error (.client error))

private partial def fetchHistoryFrom
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (options : HistoryOptions)
    (pageNumber : Nat)
    (nextPageToken : ByteArray)
    (events : Array Temporal.WorkflowClient.HistoryEvent) :
    IO (Except Error (Array Temporal.WorkflowClient.HistoryEvent)) := do
  if pageNumber >= options.maximumPages then
    return .error (.historyPageLimitExceeded options.maximumPages)
  match ← handle.fetchHistoryPage cancellation nextPageToken options.toHistoryPageOptions with
  | .error error => pure (.error error)
  | .ok page =>
      let events := events ++ page.events
      if page.nextPageToken.isEmpty then
        pure (.ok events)
      else
        handle.fetchHistoryFrom cancellation options (pageNumber + 1)
          page.nextPageToken events

/-- Collect this handle's exact run History under an explicit page bound. -/
def fetchHistory
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (options : HistoryOptions := {}) :
    IO (Except Error (Array Temporal.WorkflowClient.HistoryEvent)) := do
  if options.maximumPages == 0 then
    return .error (.invalidHistoryPageLimit options.maximumPages)
  match historyPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ => handle.fetchHistoryFrom cancellation options 0 ByteArray.empty #[]

private def reverseHistoryRequest
    (handle : Handle Result) (nextPageToken : ByteArray)
    (options : ReverseHistoryPageOptions) :
    Except Error Temporal.WorkflowClient.ReverseHistoryRequest := do
  pure {
    «namespace» := handle.identity.temporalNamespace
    execution := some {
      workflow_id := handle.identity.workflowId
      run_id := handle.identity.runId
    }
    maximum_page_size := ← historyPageSize options.pageSize
    next_page_token := nextPageToken
  }

/-- Fetch one newest-to-oldest page from this handle's exact result run. -/
def fetchReverseHistoryPage
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (nextPageToken : ByteArray := ByteArray.empty)
    (options : ReverseHistoryPageOptions := {}) :
    IO (Except Error Temporal.WorkflowClient.ReverseHistoryPage) := do
  let request ← match handle.reverseHistoryRequest nextPageToken options with
    | .ok request => pure request
    | .error error => return .error error
  match ← handle.service.getReverseHistoryPage cancellation request with
  | .ok page => pure (.ok page)
  | .error error => pure (.error (.client error))

private partial def fetchReverseHistoryFrom
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (options : ReverseHistoryOptions)
    (pageNumber : Nat)
    (nextPageToken : ByteArray)
    (events : Array Temporal.WorkflowClient.HistoryEvent) :
    IO (Except Error (Array Temporal.WorkflowClient.HistoryEvent)) := do
  if pageNumber >= options.maximumPages then
    return .error (.historyPageLimitExceeded options.maximumPages)
  match ← handle.fetchReverseHistoryPage cancellation nextPageToken
      options.toReverseHistoryPageOptions with
  | .error error => pure (.error error)
  | .ok page =>
      let events := events ++ page.events
      if page.nextPageToken.isEmpty then
        pure (.ok events)
      else
        handle.fetchReverseHistoryFrom cancellation options (pageNumber + 1)
          page.nextPageToken events

/-- Collect this exact run's History newest-to-oldest under a page bound. -/
def fetchReverseHistory
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
    (options : ReverseHistoryOptions := {}) :
    IO (Except Error (Array Temporal.WorkflowClient.HistoryEvent)) := do
  if options.maximumPages == 0 then
    return .error (.invalidHistoryPageLimit options.maximumPages)
  match historyPageSize options.pageSize with
  | .error error => pure (.error error)
  | .ok _ =>
      handle.fetchReverseHistoryFrom cancellation options 0 ByteArray.empty #[]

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
    (cancellation : Grpc.Cancellation)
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
      pure (typedUpdateObservation handle.outputConverter handle.failureLimits
        observation)

/-- Await and decode this Update's terminal outcome across bounded Poll RPCs. -/
partial def result
    (handle : UpdateHandle Output)
    (cancellation : Grpc.Cancellation) :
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
    (cancellation : Grpc.Cancellation)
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
  let next : Handle Result := {
    handle with
    identity
    operationRunId := handle.operationRunId.map fun _ => runId
  }
  pure (next, visitedRunIds ++ [runId])

private def completedOutcome
    (handle : Handle Result) (payloads : Payloads) :
    Except Error (Outcome Result) :=
  match handle.converter.decode payloads with
  | .ok result => .ok (.completed result)
  | .error (.payloadConversion error) => .error (.resultDecoding error)
  | .error error => .error (.resultPayloadCodec error)

private def failedOutcome
    (wireFailure : Temporal.WorkflowClient.WireFailure)
    (options : ResultOptions) : Except Error (Outcome Result) :=
  match Temporal.Failure.fromWire wireFailure options.failureLimits with
  | .ok failure => .ok (.failed failure)
  | .error error => .error (.failureDecoding error)

private partial def poll
    (handle : Handle Result)
    (cancellation : Grpc.Cancellation)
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
    (cancellation : Grpc.Cancellation)
    (options : ResultOptions := {}) : IO (Except Error (Outcome Result)) :=
  poll handle cancellation options ByteArray.empty 0
    [handle.identity.runId]

end Handle

end Temporal.WorkflowHandle
