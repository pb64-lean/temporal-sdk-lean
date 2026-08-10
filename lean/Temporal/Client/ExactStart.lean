import Temporal.Client.WorkflowClient

/-!
# Exact Temporal workflow Start ownership

This module owns the protocol proof behind exactly-once workflow starts.  A
local timeout or cancellation never proves that Start did not commit.  Every
retry replays the byte-equivalent immutable request through plain
`StartWorkflowExecution`; only an exact `ALREADY_EXISTS` replay permits a
Describe `NOT_FOUND` to prove absence, and a described chain is accepted only
after request-ID event-1 and immutable Start-event evidence both match.

The caller supplies a higher-rank service scope.  Production uses it to probe
the immutable namespace identity and retain one exact connection generation
for each compound RPC action.  The optional first-attempt action may install a
local cancellation capability; all later retries deliberately use
`Service.start`, because the original local cancellation may already be set.
-/

namespace Temporal.ExactStart

abbrev Service := Temporal.WorkflowClient.Service
abbrev ClientError := Temporal.WorkflowClient.Error
abbrev Execution := Temporal.WorkflowClient.Execution
abbrev StartOutcome := Temporal.WorkflowClient.StartOutcome
abbrev Description := Temporal.WorkflowClient.Description
abbrev StartEvidence := Temporal.WorkflowClient.StartEvidence
abbrev StartRequest :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest
abbrev DescribeRequest :=
  _root_.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest
abbrev HistoryRequest :=
  _root_.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest

/--
Run one compound action under the caller's exact namespace/connection proof.
The service capability cannot be stored by this module or escape the callback.
-/
structure Scope where
  /-- Namespace name whose immutable server identity is proved by `run`. -/
  temporalNamespace : String
  run : {Result : Type} →
    (Service → IO (Except ClientError Result)) →
      IO (Except ClientError Result)

structure Effects where
  sleepMs : Nat → IO Unit
  maximumAttempts : Nat := 3
  retryDelayMs : Nat := 200

/-- A raised scope may follow a committed Start, so collapse it to ambiguity. -/
private def runScoped
    (scope : Scope)
    (action : Service → IO (Except ClientError Result)) :
    IO (Except ClientError Result) := do
  try
    scope.run action
  catch _ =>
    pure (.error (.transport .actionFailed))

/--
The current run starts close-history traversal.  `firstRunId` is the immutable
mutation fence across Continue-As-New, retry, and reset.
-/
structure WorkflowChain where
  private mk ::
  current : Execution
  firstRunId : String
deriving BEq, Repr

/--
Only the initial attempt may carry a local cancellation capability.  The
engine, rather than its caller, chooses the concrete Start operation so the
immutable request cannot be substituted or ignored at this proof boundary.
-/
inductive InitialCall where
  | plain
  | withCancellation
      (cancellation : Temporal.Cancellation)

inductive StartOwnership where
  | confirmed (chain : WorkflowChain)
  /-- The exact immutable request remains the only safe replay capability. -/
  | uncertain (request : StartRequest)

inductive ReplayFence where
  | confirmed (chain : WorkflowChain)
  | absent
  | unresolved (error : ClientError)

private def alreadyExists : ClientError → Bool
  | .transport (.rpc status _) => status.code == .alreadyExists
  | _ => false

private def ambiguousStart : ClientError → Bool
  | .invalidStartResponse => true
  | .invalidNamespaceResponse
  | .invalidDescribeResponse
  | .invalidQueryRequest
  | .invalidQueryResponse
  | .invalidListRequest
  | .invalidCountRequest
  | .invalidHistoryResponse
  | .invalidRawHistory
  | .unsupportedHistoryEncoding _ => false
  | .transport .requestEncoding
  | .transport .channelDraining
  | .transport .channelClosed
  | .transport .scopeClosed => false
  | .transport (.rpc status _) =>
      status.code == .cancelled ||
      status.code == .unknown ||
      status.code == .deadlineExceeded ||
      status.code == .resourceExhausted ||
      status.code == .aborted ||
      status.code == .internal ||
      status.code == .unavailable ||
      status.code == .dataLoss
  | .transport .actionFailed
  | .transport .localDeadlineExceeded
  | .transport .ownerCancelled
  | .transport .supervisorInvariant
  | .transport .responseDecoding
  | .transport .callActionFailed
  | .transport .cleanupUncertain => true

private def definitelyAbsent : ClientError → Bool
  | .transport (.rpc status _) => status.code == .notFound
  | _ => false

private def validCurrentStatus (status : Int32) : Bool :=
  status == Temporal.Proto.workflowExecutionStatusRunning.toInt32 ||
    status == Temporal.Proto.workflowExecutionStatusCompleted.toInt32 ||
    status == Temporal.Proto.workflowExecutionStatusFailed.toInt32 ||
    status == Temporal.Proto.workflowExecutionStatusCanceled.toInt32 ||
    status == Temporal.Proto.workflowExecutionStatusTerminated.toInt32 ||
    status == Temporal.Proto.workflowExecutionStatusTimedOut.toInt32

/-- Reject characters unsafe in identifiers, headers, or log metadata. -/
private def isSafeCharacter (character : Char) : Bool :=
  let value := character.toNat
  0x20 <= value && (value < 0x7f || 0x9f < value)

/-- Nonempty, non-blank text without C0/C1 controls or DEL. -/
private def isSafeNonBlank (value : String) : Bool :=
  !value.isEmpty &&
    !value.toList.all Char.isWhitespace &&
    value.toList.all isSafeCharacter

private def validIdentifier (value : String) : Bool :=
  isSafeNonBlank value

/--
An OK response is ownership evidence only with safe nonblank workflow and
immutable request IDs plus reject/fail workflow-ID policy.  `USE_EXISTING`
would make the same bare response insufficient.
-/
private def successfulStartIsFenced (request : StartRequest) : Bool :=
  validIdentifier request.workflow_id &&
    validIdentifier request.request_id &&
    request.workflow_id_reuse_policy ==
      Temporal.Proto.workflowIdReuseRejectDuplicate &&
    request.workflow_id_conflict_policy ==
      Temporal.Proto.workflowIdConflictFail

private def requestMatchesScope
    (scope : Scope) (request : StartRequest) : Bool :=
  validIdentifier scope.temporalNamespace &&
    request.«namespace» == scope.temporalNamespace &&
    successfulStartIsFenced request

private def chainFromStart
    (request : StartRequest) (outcome : StartOutcome) :
    Except ClientError WorkflowChain :=
  if request.workflow_id.isEmpty ||
      !successfulStartIsFenced request ||
      outcome.workflowId != request.workflow_id ||
      !validIdentifier outcome.runId then
    .error .invalidStartResponse
  else
    .ok {
      current := outcome.execution
      firstRunId := outcome.runId
    }

private def chainFromDescription
    (workflowId : String) (description : Description) :
    Except ClientError WorkflowChain :=
  if !validIdentifier workflowId ||
      description.execution.workflowId != workflowId ||
      !validIdentifier description.execution.runId ||
      !validIdentifier description.firstRunId ||
      !validCurrentStatus description.status then
    .error .invalidDescribeResponse
  else
    .ok {
      current := description.execution
      firstRunId := description.firstRunId
    }

private def describeRequest
    (request : StartRequest) (runId : String := "") : DescribeRequest := {
  «namespace» := request.«namespace»
  execution := some {
    workflow_id := request.workflow_id
    run_id := runId
  }
}

private def startEvidenceRequest
    (request : StartRequest) (firstRunId : String) : HistoryRequest := {
  «namespace» := request.«namespace»
  execution := some {
    workflow_id := request.workflow_id
    run_id := firstRunId
  }
  maximum_page_size := 1
  wait_new_event := false
  history_event_filter_type :=
    _root_.temporal.api.enums.v1.HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_UNSPECIFIED
}

private def workflowTypeMatches
    (expected actual :
      Option _root_.temporal.api.common.v1.WorkflowType) : Bool :=
  match expected, actual with
  | some expected, some actual => expected.name == actual.name
  | _, _ => false

private def taskQueueMatches
    (expected actual :
      Option _root_.temporal.api.taskqueue.v1.TaskQueue) : Bool :=
  match expected, actual with
  | some expected, some actual =>
      expected.name == actual.name &&
        expected.normal_name == actual.normal_name &&
        (actual.kind == expected.kind ||
          (expected.kind ==
              _root_.temporal.api.enums.v1.TaskQueueKind.TASK_QUEUE_KIND_UNSPECIFIED &&
            actual.kind ==
              Temporal.Proto.taskQueueKindNormal))
  | _, _ => false

private def payloadMatches
    (expected actual : _root_.temporal.api.common.v1.Payload) : Bool :=
  expected.data == actual.data &&
    expected.metadata.size == actual.metadata.size &&
    expected.metadata.toList.all fun (key, value) =>
      actual.metadata.get? key == some value

private def payloadsMatch
    (expected actual :
      Option _root_.temporal.api.common.v1.Payloads) : Bool :=
  match expected, actual with
  | some expected, some actual =>
      expected.payloads.size == actual.payloads.size &&
        (List.range expected.payloads.size).all fun index =>
          payloadMatches expected.payloads[index]! actual.payloads[index]!
  | _, _ => false

private def startEvidenceMatches
    (request : StartRequest)
    (chain : WorkflowChain)
    (evidence : StartEvidence) : Bool :=
  workflowTypeMatches request.workflow_type evidence.workflowType &&
    taskQueueMatches request.task_queue evidence.taskQueue &&
    payloadsMatch request.input evidence.input &&
    evidence.originalExecutionRunId == chain.firstRunId &&
    evidence.identity == request.identity &&
    evidence.firstExecutionRunId == chain.firstRunId &&
    evidence.attempt == 1

private inductive Reconciliation where
  | found (chain : WorkflowChain)
  | absent
  | unresolved (error : ClientError)

private def reconcile
    (scope : Scope) (request : StartRequest) : IO Reconciliation := do
  let result ← runScoped scope fun service =>
    service.describeDetailed (describeRequest request)
  match result with
  | .ok description =>
      match chainFromDescription request.workflow_id description with
      | .ok chain => pure (.found chain)
      | .error error => pure (.unresolved error)
  | .error error =>
      if definitelyAbsent error then pure .absent
      else pure (.unresolved error)

/--
Prove that an `ALREADY_EXISTS`-described chain belongs to this exact immutable
request.  Both request-ID and event-1 checks are pinned to the stable first run.
-/
private def certifyFencedChain
    (scope : Scope) (request : StartRequest) (chain : WorkflowChain) :
    IO (Except ClientError WorkflowChain) := do
  let described ← runScoped scope fun service =>
    service.describeDetailed (describeRequest request chain.firstRunId)
  let firstRun ← match described with
    | .ok description => pure description
    | .error error => return .error error
  unless firstRun.execution.workflowId == request.workflow_id &&
      firstRun.execution.runId == chain.firstRunId &&
      firstRun.firstRunId == chain.firstRunId &&
      firstRun.hasStartedRequest request.request_id do
    return .error .invalidDescribeResponse
  let observed ← runScoped scope fun service =>
    service.getStartEvidence (startEvidenceRequest request chain.firstRunId)
  let evidence ← match observed with
    | .ok evidence => pure evidence
    | .error error => return .error error
  unless startEvidenceMatches request chain evidence do
    return .error .invalidHistoryResponse
  pure (.ok chain)

/--
Only an exact replay's `ALREADY_EXISTS` result creates this fence.  Therefore a
following Describe `NOT_FOUND` is meaningful; a bare post-timeout Describe is
never consulted as absence evidence.
-/
private def describeAfterReplayFence
    (scope : Scope) (request : StartRequest) : IO ReplayFence := do
  match ← reconcile scope request with
  | .found chain =>
      match ← certifyFencedChain scope request chain with
      | .ok certified => pure (.confirmed certified)
      | .error error => pure (.unresolved error)
  | .absent => pure .absent
  | .unresolved error => pure (.unresolved error)

/-- Replay retained uncertain ownership.  This action is always uncancelled. -/
def replayUncertainStart
    (scope : Scope) (request : StartRequest) : IO ReplayFence := do
  unless requestMatchesScope scope request do
    return .unresolved .invalidStartResponse
  let result ← runScoped scope fun service => service.start request
  match result with
  | .ok outcome =>
      match chainFromStart request outcome with
      | .ok chain => pure (.confirmed chain)
      | .error error => pure (.unresolved error)
  | .error error =>
      if alreadyExists error then describeAfterReplayFence scope request
      else pure (.unresolved error)

private partial def startWithOwnershipFrom
    (scope : Scope)
    (effects : Effects)
    (initialCall : InitialCall)
    (request : StartRequest)
    (attempt : Nat)
    (sawAmbiguity : Bool) :
    IO (Except ClientError StartOwnership) := do
  let result ← runScoped scope fun service =>
    if attempt == 0 then
      match initialCall with
      | .plain => service.start request
      | .withCancellation cancellation =>
          service.startWithCancellation cancellation request
    else
      service.start request
  let checked : Except ClientError WorkflowChain :=
    match result with
    | .ok outcome => chainFromStart request outcome
    | .error error => .error error
  match checked with
  | .ok chain => pure (.ok (.confirmed chain))
  | .error error =>
      if alreadyExists error && sawAmbiguity then
        match ← describeAfterReplayFence scope request with
        | .confirmed chain => pure (.ok (.confirmed chain))
        | .absent => pure (.error error)
        | .unresolved _ => pure (.ok (.uncertain request))
      else if ambiguousStart error then
        if attempt + 1 < effects.maximumAttempts then
          let slept ← try
            effects.sleepMs effects.retryDelayMs
            pure true
          catch _ => pure false
          if slept then
            startWithOwnershipFrom scope effects initialCall request
              (attempt + 1) true
          else
            pure (.ok (.uncertain request))
        else
          pure (.ok (.uncertain request))
      else if sawAmbiguity then
        pure (.ok (.uncertain request))
      else
        pure (.error error)

/--
Acquire exact Start ownership with bounded immutable replay.  `initialCall` is
used once; every retry uses plain `Service.start` under a fresh exact scope.
-/
def startWithOwnership
    (scope : Scope)
    (effects : Effects)
    (initialCall : InitialCall)
    (request : StartRequest) :
    IO (Except ClientError StartOwnership) := do
  unless requestMatchesScope scope request do
    return .error .invalidStartResponse
  startWithOwnershipFrom scope effects initialCall request 0 false

end Temporal.ExactStart
