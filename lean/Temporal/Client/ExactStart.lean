module

public import Temporal.Client.WorkflowClient

public section

/-!
# Exact Temporal workflow Start ownership

This module owns the protocol proof behind exactly-once workflow starts.  A
local timeout or cancellation never proves that Start did not commit. Every
retry replays the same immutable generated request through plain
`StartWorkflowExecution`; without external claim-check transformation this is
byte-equivalent on the wire. An exact `ALREADY_EXISTS` replay followed by
Describe `NOT_FOUND` establishes only that no execution is recoverable at that
observation, and a described chain is accepted only after request-ID event-1
and immutable Start-event evidence both match.

The caller supplies a higher-rank service scope.  Production uses it to probe
the immutable namespace identity and retain one exact connection generation
for each compound RPC action.  The optional first-attempt action may install a
local cancellation capability; all later retries deliberately use
`Service.start`, because the original local cancellation may already be set.

Low-level callers must freeze defaultable request fields to the values the
server will persist in event 1. The high-level `Temporal.Client.Client` does
this before handing a request to this module. A raw request that the server
normalizes remains safely unresolved after ambiguity rather than receiving a
fabricated ownership proof.
-/

namespace Temporal.ExactStart

abbrev Service := Temporal.WorkflowClient.Service
abbrev ServiceScope := Temporal.WorkflowClient.ServiceScope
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
structure Effects where
  sleepMs : Nat → IO Unit
  maximumAttempts : Nat := 3
  retryDelayMs : Nat := 200

/-- A raised scope may follow a committed Start, so collapse it to ambiguity. -/
private def runScoped
    (scope : ServiceScope)
    (action : Service → IO (Except ClientError Result)) :
    IO (Except ClientError Result) := do
  try
    scope.run action
  catch _ =>
    pure (.error (.transport .actionFailed))

/-- Only the inner RPC status can establish a Start or Describe fence.
The outer result covers namespace validation and connection acquisition. -/
private def runScopedRpc
    (scope : ServiceScope)
    (action : Service → IO (Except ClientError Result)) :
    IO (Except ClientError (Except ClientError Result)) := do
  -- The namespace scope can own the outermost generation lease. Its
  -- teardown must not turn an unresolved task into an ambiguous Start.
  let handoff ← IO.mkRef (none : Option ClientError)
  let scopeResult ← runScoped scope fun service => do
    let result ← action service
    if let .error error@(.eagerTaskHandoff _) := result then
      handoff.set (some error)
    pure (.ok result)
  if let .error (.transport _) := scopeResult then
    if let some error ← handoff.get then return .ok (.error error)
  pure scopeResult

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
  /-- Uncancelled replay of a retained, already ambiguous Start. -/
  | replay
  | withCancellation
      (cancellation : Grpc.Cancellation)

/-- Whether an eager task has already been transferred out of each OK response. -/
inductive StartMode where
  | ordinary
  | eagerTransferred
deriving BEq, Repr

inductive StartOwnership where
  | confirmed (chain : WorkflowChain)
  /-- The exact immutable request remains the only safe replay capability. -/
  | uncertain (request : StartRequest)

inductive ReplayFence where
  | confirmed (chain : WorkflowChain)
  /-- No execution was recoverable at the fenced Describe observation. -/
  | absent
  | unresolved (error : ClientError)

private def alreadyExists : ClientError → Bool
  | .transport (.rpc status _) => status.code == .alreadyExists
  | _ => false

private def ambiguousStart : ClientError → Bool
  | .interceptor _ | .eagerTaskHandoff _ => false
  | .invalidStartResponse => true
  | .invalidSignalWithStartResponse => false
  | .invalidResetResponse => false
  | .invalidNamespaceRequest
  | .invalidNamespaceResponse
  | .invalidDescribeResponse
  | .invalidQueryRequest
  | .invalidQueryResponse
  | .invalidListRequest
  | .invalidCountRequest
  | .invalidScheduleRequest
  | .invalidWorkerDeploymentRequest
  | .invalidActivityRequest
  | .invalidActivityResponse
  | .invalidNexusOperationRequest
  | .invalidNexusOperationResponse
  | .invalidBatchOperationRequest
  | .invalidBatchOperationResponse
  | .invalidWorkflowRuleRequest
  | .invalidWorkflowRuleResponse
  | .invalidWorkerVisibilityRequest
  | .invalidWorkerVisibilityResponse
  | .invalidTaskQueueRequest
  | .invalidWorkerConfigRequest
  | .invalidWorkerConfigResponse
  | .invalidTimeSkippingPollRequest
  | .invalidTimeSkippingPollResponse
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

/-- The namespace can disappear between the scope probe and Describe.
An unreadable or inconsistent rich status cannot establish absence either. -/
private def definitelyAbsent : ClientError → Bool
  | .transport (.rpc status none) => status.code == .notFound
  | .transport (.rpc status (some encoded)) =>
      status.code == .notFound &&
        match _root_.google.rpc.Status.decode encoded with
        | .error _ => false
        | .ok rich =>
            rich.code == Int32.ofNat status.code.toNat &&
              !rich.details.any fun detail =>
                detail.type_url.endsWith "/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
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

/-- Temporal drops these literal data values from event-one payload maps. -/
def retainedMapPayload
    (payload : _root_.temporal.api.common.v1.Payload) : Bool :=
  !payload.data.isEmpty && payload.data != "[]".toUTF8 && payload.data != "null".toUTF8

private def canonicalSearchAttributeType (value : ByteArray) : Bool :=
  #["Text", "Keyword", "Int", "Double", "Bool", "Datetime", "KeywordList"]
    |>.any fun candidate => candidate.toUTF8 == value

private def evidenceStableSearchAttributes
    (attributes : Option
      _root_.temporal.api.common.v1.SearchAttributes) : Bool :=
  match attributes with
  | none => true
  | some attributes =>
      attributes.indexed_fields.toList.all fun (_, payload) =>
        !retainedMapPayload payload ||
          (payload.metadata.get? "type").any canonicalSearchAttributeType

private def evidenceStableVersioningOverride
    (versioning : Option
      _root_.temporal.api.workflow.v1.VersioningOverride) : Bool :=
  match versioning with
  | none => true
  | some versioning =>
      let currentOnly : _root_.temporal.api.workflow.v1.VersioningOverride := {
        override := versioning.override
      }
      let currentFieldsOnly := match
          _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
            Protobuf.Encoding.EncodeOptions.withDeterministic versioning,
          _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
            Protobuf.Encoding.EncodeOptions.withDeterministic currentOnly with
        | .ok versioning, .ok currentOnly => versioning == currentOnly
        | _, _ => false
      currentFieldsOnly && match versioning.override with
        | some (.pinned pinned) =>
            pinned.behavior.isKnown && pinned.version.any (fun version =>
              validIdentifier version.deployment_name &&
                validIdentifier version.build_id)
        | some (.auto_upgrade enabled) => enabled
        | some (.one_time oneTime) =>
            oneTime.target_deployment_version.any fun version =>
              validIdentifier version.deployment_name &&
                validIdentifier version.build_id
        | _ => false

private def positiveCanonicalDuration
    (duration : _root_.google.protobuf.Duration) : Bool :=
  duration.seconds >= 0 && duration.seconds <= 315_576_000_000 &&
    duration.nanos >= 0 && duration.nanos < 1_000_000_000 &&
    (duration.seconds > 0 || duration.nanos > 0)

private def evidenceStableTimeSkippingConfig
    (config : Option _root_.temporal.api.common.v1.TimeSkippingConfig) : Bool :=
  match config with
  | none => true
  | some config =>
      config.max_session_skip_count >= 0 &&
        match config.fast_forward_config with
        | none => true
        | some fastForward =>
            config.enabled && validIdentifier fastForward.id &&
              fastForward.duration.any positiveCanonicalDuration

/--
An OK response is ownership evidence only with safe nonblank workflow and
immutable request IDs plus reject/fail workflow-ID policy. Ordinary mode
requires eager execution off; eager-transferred mode requires the request flag
and proves that the response's task lease was removed by the scoped handoff
before this proof boundary. Server-internal and conflict-only payloads remain
outside this capability; `USE_EXISTING` would make the same bare response
insufficient.
-/
private def successfulStartIsFenced
    (mode : StartMode) (request : StartRequest) : Bool :=
  validIdentifier request.workflow_id &&
    validIdentifier request.request_id &&
    request.workflow_id_reuse_policy ==
      Temporal.Proto.workflowIdReuseRejectDuplicate &&
    request.workflow_id_conflict_policy ==
      Temporal.Proto.workflowIdConflictFail &&
    (request.request_eager_execution == (mode == .eagerTransferred)) &&
    request.continued_failure.isNone &&
    request.last_completion_result.isNone &&
    request.on_conflict_options.isNone &&
    request.eager_worker_deployment_options.isNone &&
    evidenceStableTimeSkippingConfig request.time_skipping_config &&
    evidenceStableSearchAttributes request.search_attributes &&
    evidenceStableVersioningOverride request.versioning_override

private def requestMatchesScope
    (mode : StartMode) (scope : ServiceScope) (request : StartRequest) : Bool :=
  validIdentifier scope.temporalNamespace &&
    request.«namespace» == scope.temporalNamespace &&
    successfulStartIsFenced mode request

/--
Validate an ordinary immutable Start request without performing any RPC. This
is the admission check used by durable prepared-start restoration before the
request can be replayed through the ownership proof.
-/
def validateOrdinaryRequest
    (scope : ServiceScope) (request : StartRequest) : Except ClientError Unit := do
  unless requestMatchesScope .ordinary scope request do
    throw .invalidStartResponse

private def chainFromStart
    (mode : StartMode) (request : StartRequest) (outcome : StartOutcome) :
    Except ClientError WorkflowChain :=
  if outcome.eagerWorkflowTask.isSome then
    .error (.eagerTaskHandoff "Start returned a Workflow Task without transferring custody")
  else if request.workflow_id.isEmpty ||
      !successfulStartIsFenced mode request ||
      outcome.workflowId != request.workflow_id ||
      !validIdentifier outcome.runId ||
      !validIdentifier outcome.firstRunId ||
      (outcome.disposition == .freshlyStarted &&
        outcome.firstRunId != outcome.runId) then
    .error .invalidStartResponse
  else
    .ok {
      current := outcome.execution
      firstRunId := outcome.firstRunId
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
    (expected.metadata.toList.all fun (key, value) =>
      actual.metadata.get? key == some value) &&
    expected.external_payloads.size == actual.external_payloads.size &&
    (List.range expected.external_payloads.size).all fun index =>
      expected.external_payloads[index]!.size_bytes ==
        actual.external_payloads[index]!.size_bytes

private def filteredPayloadMapMatches
    (valueMatches :
      _root_.temporal.api.common.v1.Payload →
        _root_.temporal.api.common.v1.Payload → Bool)
    (expected actual :
      Std.HashMap String _root_.temporal.api.common.v1.Payload) : Bool :=
  let expectedEntries := expected.toList.filter fun (_, payload) =>
    retainedMapPayload payload
  let actualEntries := actual.toList.filter fun (_, payload) =>
    retainedMapPayload payload
  expectedEntries.length == actualEntries.length &&
    expectedEntries.all fun (key, expectedPayload) =>
      match actual.get? key with
      | some actualPayload =>
          retainedMapPayload actualPayload &&
            valueMatches expectedPayload actualPayload
      | none => false

private def memoMatches
    (expected actual : Option _root_.temporal.api.common.v1.Memo) : Bool :=
  let expectedFields := expected.map (·.fields) |>.getD {}
  let actualFields := actual.map (·.fields) |>.getD {}
  filteredPayloadMapMatches payloadMatches expectedFields actualFields

private def searchAttributesMatch
    (expected actual :
      Option _root_.temporal.api.common.v1.SearchAttributes) : Bool :=
  let expectedFields := expected.map (·.indexed_fields) |>.getD {}
  let actualFields := actual.map (·.indexed_fields) |>.getD {}
  filteredPayloadMapMatches
    payloadMatches expectedFields actualFields

private def payloadsMatch
    (expected actual :
      Option _root_.temporal.api.common.v1.Payloads) : Bool :=
  match expected, actual with
  | some expected, some actual =>
      expected.payloads.size == actual.payloads.size &&
        (List.range expected.payloads.size).all fun index =>
          payloadMatches expected.payloads[index]! actual.payloads[index]!
  | _, _ => false

private def encodedMatches
    (encode :
      Protobuf.Encoding.EncodeOptions → Value →
        Except EncodeError ByteArray)
    (expected actual : Value) : Bool :=
  match encode Protobuf.Encoding.EncodeOptions.withDeterministic expected,
      encode Protobuf.Encoding.EncodeOptions.withDeterministic actual with
  | .ok expected, .ok actual => expected == actual
  | _, _ => false

private def optionalEncodedMatches
    (encode :
      Protobuf.Encoding.EncodeOptions → Value →
        Except EncodeError ByteArray)
    (expected actual : Option Value) : Bool :=
  match expected, actual with
  | none, none => true
  | some expected, some actual => encodedMatches encode expected actual
  | _, _ => false

private def encodedArrayMatches
    (encode :
      Protobuf.Encoding.EncodeOptions → Value →
        Except EncodeError ByteArray)
    (expected actual : Array Value) : Bool :=
  expected.size == actual.size &&
    (List.range expected.size).all fun index =>
      match expected[index]?, actual[index]? with
      | some expected, some actual => encodedMatches encode expected actual
      | _, _ => false

/-- Cron backoff is derived by the server from the matched cron schedule. -/
private def firstWorkflowTaskBackoffMatches
    (request : StartRequest) (actual : Option _root_.google.protobuf.Duration) :
    Bool :=
  if request.cron_schedule.isEmpty then
    optionalEncodedMatches
      _root_.google.protobuf.Duration.encodeWithOptions
      request.workflow_start_delay actual
  else
    request.workflow_start_delay.isNone

private def startEvidenceMatches
    (request : StartRequest)
    (chain : WorkflowChain)
    (evidence : StartEvidence) : Bool :=
  if evidence.event_id != 1 ||
      evidence.event_type != Temporal.Proto.eventWorkflowExecutionStarted then
    false
  else
    match evidence.attributes with
    | some (.workflow_execution_started_event_attributes attributes) =>
        workflowTypeMatches request.workflow_type attributes.workflow_type &&
          taskQueueMatches request.task_queue attributes.task_queue &&
          payloadsMatch request.input attributes.input &&
          optionalEncodedMatches
            _root_.google.protobuf.Duration.encodeWithOptions
            request.workflow_execution_timeout
            attributes.workflow_execution_timeout &&
          optionalEncodedMatches
            _root_.google.protobuf.Duration.encodeWithOptions
            request.workflow_run_timeout attributes.workflow_run_timeout &&
          optionalEncodedMatches
            _root_.google.protobuf.Duration.encodeWithOptions
            request.workflow_task_timeout attributes.workflow_task_timeout &&
          optionalEncodedMatches
            _root_.temporal.api.common.v1.RetryPolicy.encodeWithOptions
            request.retry_policy attributes.retry_policy &&
          request.cron_schedule == attributes.cron_schedule &&
          firstWorkflowTaskBackoffMatches
            request attributes.first_workflow_task_backoff &&
          memoMatches request.memo attributes.memo &&
          searchAttributesMatch
            request.search_attributes attributes.search_attributes &&
          optionalEncodedMatches
            _root_.temporal.api.common.v1.Header.encodeWithOptions
            request.header attributes.header &&
          encodedArrayMatches
            _root_.temporal.api.common.v1.Callback.encodeWithOptions
            request.completion_callbacks attributes.completion_callbacks &&
          optionalEncodedMatches
            _root_.temporal.api.sdk.v1.UserMetadata.encodeWithOptions
            request.user_metadata evidence.user_metadata &&
          encodedArrayMatches
            _root_.temporal.api.common.v1.Link.encodeWithOptions
            request.links evidence.links &&
          optionalEncodedMatches
            _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
            request.versioning_override attributes.versioning_override &&
          optionalEncodedMatches
            _root_.temporal.api.common.v1.Priority.encodeWithOptions
            request.priority attributes.priority &&
          optionalEncodedMatches
            _root_.temporal.api.common.v1.TimeSkippingConfig.encodeWithOptions
            request.time_skipping_config attributes.time_skipping_config &&
          attributes.original_execution_run_id == chain.firstRunId &&
          attributes.identity == request.identity &&
          attributes.first_execution_run_id == chain.firstRunId &&
          attributes.attempt == 1
    | _ => false

private inductive Reconciliation where
  | found (chain : WorkflowChain)
  | absent
  | unresolved (error : ClientError)

private def reconcile
    (scope : ServiceScope) (request : StartRequest) : IO Reconciliation := do
  let result ← runScopedRpc scope fun service =>
    service.describeDetailed (describeRequest request)
  match result with
  | .error error => pure (.unresolved error)
  | .ok (.ok description) =>
      match chainFromDescription request.workflow_id description with
      | .ok chain => pure (.found chain)
      | .error error => pure (.unresolved error)
  | .ok (.error error) =>
      if definitelyAbsent error then pure .absent
      else pure (.unresolved error)

/--
Prove that an `ALREADY_EXISTS`-described chain belongs to this exact immutable
request.  Both request-ID and event-1 checks are pinned to the stable first run.
-/
private def certifyFencedChain
    (scope : ServiceScope) (request : StartRequest) (chain : WorkflowChain) :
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
Only an exact replay's `ALREADY_EXISTS` result creates this fence. Therefore a
following Describe `NOT_FOUND` is a meaningful current observation; it does not
prove that the original Start never committed. A bare post-timeout Describe is
never consulted as absence evidence.
-/
private def describeAfterReplayFence
    (scope : ServiceScope) (request : StartRequest) : IO ReplayFence := do
  match ← reconcile scope request with
  | .found chain =>
      match ← certifyFencedChain scope request chain with
      | .ok certified => pure (.confirmed certified)
      | .error error => pure (.unresolved error)
  | .absent => pure .absent
  | .unresolved error => pure (.unresolved error)

/-- Replay retained uncertain ownership.  This action is always uncancelled. -/
def replayUncertainStart
    (scope : ServiceScope) (request : StartRequest) : IO ReplayFence := do
  unless requestMatchesScope .ordinary scope request do
    return .unresolved .invalidStartResponse
  let result ← runScopedRpc scope fun service => do
    pure <| (← service.start request).bind (chainFromStart .ordinary request)
  match result with
  | .error error => pure (.unresolved error)
  | .ok (.ok chain) => pure (.confirmed chain)
  | .ok (.error error) =>
      if alreadyExists error then describeAfterReplayFence scope request
      else pure (.unresolved error)

private partial def startWithOwnershipFrom
    (mode : StartMode)
    (scope : ServiceScope)
    (effects : Effects)
    (initialCall : InitialCall)
    (request : StartRequest)
    (attempt : Nat)
    (sawAmbiguity : Bool) :
    IO (Except ClientError StartOwnership) := do
  let result ← runScopedRpc scope fun service => do
    let response ← match attempt, initialCall with
      | 0, .withCancellation cancellation => service.startWithCancellation cancellation request
      | _, _ => service.start request
    -- Classify an unconsumed task while the scope still owns its generation.
    pure <| response.bind (chainFromStart mode request)
  match result.bind id with
  | .ok chain => pure (.ok (.confirmed chain))
  -- A returned task needs immediate attention even after an ambiguous Start.
  | .error error@(.eagerTaskHandoff _) => pure (.error error)
  | .error error =>
      if result.isOk && alreadyExists error && sawAmbiguity then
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
            startWithOwnershipFrom mode scope effects initialCall request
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
def startWithOwnershipMode
    (mode : StartMode)
    (scope : ServiceScope)
    (effects : Effects)
    (initialCall : InitialCall)
    (request : StartRequest) :
    IO (Except ClientError StartOwnership) := do
  unless requestMatchesScope mode scope request do
    return .error .invalidStartResponse
  startWithOwnershipFrom mode scope effects initialCall request 0
    (initialCall matches .replay)

/-- Acquire ordinary non-eager exact Start ownership. -/
def startWithOwnership
    (scope : ServiceScope)
    (effects : Effects)
    (initialCall : InitialCall)
    (request : StartRequest) :
    IO (Except ClientError StartOwnership) :=
  startWithOwnershipMode .ordinary scope effects initialCall request

end Temporal.ExactStart
