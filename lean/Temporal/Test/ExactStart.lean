import Temporal.Client.ExactStart

namespace Temporal.Test.ExactStart

open Temporal
open Temporal.ExactStart

private abbrev Service := Temporal.WorkflowClient.Service
private abbrev ClientError := Temporal.WorkflowClient.Error
private abbrev StartRequest :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest

private def temporalNamespace : String :=
  "exact-start-test"

private def workflowId : String :=
  "exact-start-workflow"

private def firstRunId : String :=
  "run-first"

private def currentRunId : String :=
  "run-current"

private def validPayload :
    _root_.temporal.api.common.v1.Payload := {
  metadata := ({} : Std.HashMap String ByteArray).insert
    "encoding" "json/plain".toUTF8
  data := "{\"input\":41}".toUTF8
}

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def validRequest : StartRequest := {
  «namespace» := temporalNamespace
  workflow_id := workflowId
  workflow_type := some { name := "ExactStartWorkflow" }
  task_queue := some {
    name := "exact-start-task-queue"
    kind := Temporal.Proto.taskQueueKindNormal
    normal_name := "exact-start-task-queue"
  }
  input := some {
    payloads := #[validPayload]
  }
  workflow_execution_timeout := some {}
  workflow_run_timeout := some {}
  workflow_task_timeout := some { seconds := 10 }
  identity := "lean-exact-start@test"
  request_id := "request-exact-start-41"
  workflow_id_reuse_policy :=
    Temporal.Proto.workflowIdReuseRejectDuplicate
  workflow_id_conflict_policy := Temporal.Proto.workflowIdConflictFail
  header := some {}
  workflow_start_delay := some {}
}

private def validOutcome
    (runId : String := firstRunId)
    (responseFirstRunId : String := "") :
    Temporal.WorkflowClient.StartOutcome := {
  workflowId
  runId
  firstExecutionRunId := responseFirstRunId
  disposition :=
    if responseFirstRunId.isEmpty || responseFirstRunId == runId then
      .freshlyStarted
    else
      .existingOrDeduplicated
}

private def currentDescription :
    Temporal.WorkflowClient.Description := {
  execution := {
    workflowId
    runId := currentRunId
  }
  firstRunId
  status := Temporal.Proto.workflowExecutionStatusRunning.toInt32
}

private def firstDescription
    (requestId : String := validRequest.request_id) :
    Temporal.WorkflowClient.Description := {
  execution := {
    workflowId
    runId := firstRunId
  }
  firstRunId
  status := Temporal.Proto.workflowExecutionStatusCompleted.toInt32
  requestIds := [(requestId, {
    eventType := Temporal.Proto.eventWorkflowExecutionStarted.toInt32
    eventId := 1
    buffered := false
  })]
}

private abbrev StartedAttributes :=
  _root_.temporal.api.history.v1.WorkflowExecutionStartedEventAttributes

private def attributesForRequest
    (request : StartRequest)
    (identity : String := request.identity) : StartedAttributes := {
  workflow_type := request.workflow_type
  task_queue := request.task_queue
  input := request.input
  workflow_execution_timeout := request.workflow_execution_timeout
  workflow_run_timeout := request.workflow_run_timeout
  workflow_task_timeout := request.workflow_task_timeout
  retry_policy := request.retry_policy
  cron_schedule := request.cron_schedule
  first_workflow_task_backoff := request.workflow_start_delay
  memo := request.memo
  search_attributes := request.search_attributes
  header := request.header
  completion_callbacks := request.completion_callbacks
  versioning_override := request.versioning_override
  priority := request.priority
  time_skipping_config := request.time_skipping_config
  original_execution_run_id := firstRunId
  identity
  first_execution_run_id := firstRunId
  attempt := 1
}

private def evidenceForRequest
    (request : StartRequest)
    (identity : String := request.identity) :
    Temporal.WorkflowClient.StartEvidence := {
  event_id := 1
  event_type := Temporal.Proto.eventWorkflowExecutionStarted
  user_metadata := request.user_metadata
  links := request.links
  attributes := some (.workflow_execution_started_event_attributes
    (attributesForRequest request identity))
}

private def matchingEvidence
    (identity : String := validRequest.identity) :
    Temporal.WorkflowClient.StartEvidence :=
  evidenceForRequest validRequest identity

private def updateAttributes
    (evidence : Temporal.WorkflowClient.StartEvidence)
    (update : StartedAttributes → StartedAttributes) :
    Temporal.WorkflowClient.StartEvidence :=
  match evidence.attributes with
  | some (.workflow_execution_started_event_attributes attributes) =>
      { evidence with
        attributes := some (.workflow_execution_started_event_attributes
          (update attributes)) }
  | _ => evidence

private def richPayload (value : String) :
    _root_.temporal.api.common.v1.Payload := {
  metadata := ({} : Std.HashMap String ByteArray).insert
    "encoding" "json/plain".toUTF8
  data := value.toUTF8
}

private def richSearchAttributePayload (value type : String) :
    _root_.temporal.api.common.v1.Payload :=
  let payload := richPayload value
  { payload with metadata := payload.metadata.insert "type" type.toUTF8 }

private def richRequest : StartRequest := {
  validRequest with
  workflow_execution_timeout := some { seconds := 300, nanos := 1 }
  workflow_run_timeout := some { seconds := 240, nanos := 2 }
  workflow_task_timeout := some { seconds := 30, nanos := 3 }
  retry_policy := some {
    initial_interval := some { seconds := 1, nanos := 4 }
    backoff_coefficient := 2.0
    maximum_interval := some { seconds := 9, nanos := 5 }
    maximum_attempts := 6
    non_retryable_error_types := #["Fatal"]
  }
  memo := some {
    fields := (Std.HashMap.emptyWithCapacity 2)
      |>.insert "memo" (richPayload "\"memo\"")
      |>.insert "memo-extra" (richPayload "\"memo-extra\"")
  }
  search_attributes := some {
    indexed_fields := (Std.HashMap.emptyWithCapacity 2)
      |>.insert "Tenant" (richSearchAttributePayload "\"tenant\"" "Keyword")
      |>.insert "Region" (richSearchAttributePayload "\"region\"" "Keyword")
  }
  header := some {
    fields := (Std.HashMap.emptyWithCapacity 2)
      |>.insert "trace" (richPayload "\"trace\"")
      |>.insert "baggage" (richPayload "\"baggage\"")
  }
  workflow_start_delay := some { seconds := 8, nanos := 6 }
  completion_callbacks := #[{
    variant := some (.nexus {
      url := "https://callbacks.example.test/exact-start"
      header := (Std.HashMap.emptyWithCapacity 2)
        |>.insert "x-first" "first"
        |>.insert "x-second" "second"
    })
  }]
  user_metadata := some {
    summary := some (richPayload "\"summary\"")
    details := some (richPayload "\"details\"")
  }
  links := #[{
    variant := some (.workflow {
      «namespace» := temporalNamespace
      workflow_id := "linked-workflow"
      run_id := "linked-run"
      reason := "proof"
    })
  }]
  versioning_override := some { override := some (.one_time {
    target_deployment_version := some {
      deployment_name := "payments"
      build_id := "2026-08-11"
    }
  }) }
  priority := some {
    priority_key := 2
    fairness_key := "tenant"
    fairness_weight := 1.5
  }
  time_skipping_config := some {
    enabled := true
    fast_forward_config := some {
      id := "fast-forward-2026-08-11"
      duration := some { seconds := 90, nanos := 7 }
    }
    disable_propagation := true
    max_session_skip_count := 8
  }
}

private def unavailable (detail : String) : ClientError :=
  .transport (.rpc (Grpc.Status.error .unavailable detail))

private def alreadyExists (detail : String) : ClientError :=
  .transport (.rpc (Grpc.Status.error .alreadyExists detail))

private def notFound (detail : String) : ClientError :=
  .transport (.rpc (Grpc.Status.error .notFound detail))

private def inertService
    (start : StartRequest →
      IO (Except ClientError Temporal.WorkflowClient.StartOutcome)) :
    Service := {
  start
  describe := fun _ => fail "unexpected bare Describe"
  requestCancel := fun _ => fail "unexpected cancellation"
  getClosePage := fun _ _ => fail "unexpected close-history poll"
}

private def scope
    (service : Service)
    (scopeNamespace : String := temporalNamespace) : ServiceScope := {
  temporalNamespace := scopeNamespace
  run := fun action => action service
}

private def countingEffects
    (sleeps : IO.Ref Nat)
    (maximumAttempts : Nat := 3) : Effects := {
  sleepMs := fun _ => sleeps.modify (· + 1)
  maximumAttempts
  retryDelayMs := 0
}

private def expectInvalidPreflight
    (result : Except ClientError StartOwnership)
    (detail : String) : IO Unit :=
  match result with
  | .error .invalidStartResponse => pure ()
  | .error error =>
      fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: invalid request acquired ownership"

private def expectInvalidReplay
    (result : ReplayFence)
    (detail : String) : IO Unit :=
  match result with
  | .unresolved .invalidStartResponse => pure ()
  | .unresolved error =>
      fail s!"{detail}: wrong unresolved error {repr error}"
  | .absent => fail s!"{detail}: invalid replay fabricated absence"
  | .confirmed _ => fail s!"{detail}: invalid replay acquired ownership"

/-!
A syntactically successful response is still ambiguous when it omits the run
identity.  The engine must retry the exact retained request and, after its
bound, return custody rather than turn protocol-invalid OK into an outer error.
-/
private def testMalformedOkRemainsUncertain : IO Unit := do
  let starts ← IO.mkRef (#[] : Array (String × String))
  let sleeps ← IO.mkRef (0 : Nat)
  let service := inertService fun request => do
    let attempt := (← starts.get).size
    starts.modify (·.push (request.workflow_id, request.request_id))
    pure (.ok {
      workflowId :=
        if attempt == 4 then "foreign-workflow" else request.workflow_id
      runId :=
        if attempt == 0 then ""
        else if attempt == 1 then "run\u0000unsafe"
        else "run-safe-but-wrong-workflow"
      firstExecutionRunId :=
        if attempt == 2 then "first\u0000unsafe"
        else if attempt == 3 then "different-first-run"
        else ""
    })
  match ← startWithOwnership (scope service) (countingEffects sleeps 5)
      .plain validRequest with
  | .error error =>
      fail s!"malformed OK escaped as an outer error: {repr error}"
  | .ok (.confirmed _) =>
      fail "malformed OK fabricated confirmed workflow ownership"
  | .ok (.uncertain retained) =>
      expectEq retained.workflow_id validRequest.workflow_id
        "uncertain custody changed workflow identity"
      expectEq retained.request_id validRequest.request_id
        "uncertain custody changed request identity"
  expectEq (← starts.get) #[(workflowId, validRequest.request_id),
      (workflowId, validRequest.request_id),
      (workflowId, validRequest.request_id),
      (workflowId, validRequest.request_id),
      (workflowId, validRequest.request_id)]
    "malformed OK did not replay the immutable request to its bound"
  expectEq (← sleeps.get) 4
    "malformed Start outcomes changed the bounded retry delay count"

private def testUnconsumedTaskStopsReplay : IO Unit := do
  let starts ← IO.mkRef 0
  let sleeps ← IO.mkRef 0
  let service := inertService fun _ => do
    starts.modify (· + 1)
    pure (.ok { validOutcome with
      firstExecutionRunId := "conflicting-first-run"
      eagerWorkflowTask := some { task_token := "unconsumed".toUTF8 } })
  let .error (.eagerTaskHandoff _) ← startWithOwnershipMode .eagerTransferred
      (scope service) (countingEffects sleeps) .replay { validRequest with
        request_eager_execution := true }
    | fail "an unconsumed eager task became an ambiguous Start"
  expectEq (← starts.get) 1 "an unconsumed eager task triggered a Start retry"
  expectEq (← sleeps.get) 0 "an unconsumed eager task triggered a retry delay"

/-!
The preflight fence is deliberately outside `Scope.run`. Blank identities,
unsafe ownership policies, eager or server-internal payloads, and a
namespace/scope mismatch therefore make no RPC and cannot use replay's
`ALREADY_EXISTS`/`NOT_FOUND` absence rule.
-/
private def testInvalidPreflightMakesNoRpc : IO Unit := do
  let rpcCalls ← IO.mkRef (0 : Nat)
  let countRpc : IO Unit := rpcCalls.modify (· + 1)
  let service : Service := {
    start := fun _ => do
      countRpc
      pure (.error (alreadyExists "must not be reached"))
    startWithCancellation := fun _ _ => do
      countRpc
      pure (.error (alreadyExists "must not be reached"))
    namespaceIdentity := fun _ => do
      countRpc
      pure (.ok "must-not-be-reached")
    describe := fun _ => do
      countRpc
      pure (.error (notFound "must not be reached"))
    describeDetailed := fun _ => do
      countRpc
      pure (.error (notFound "must not be reached"))
    getStartEvidence := fun _ => do
      countRpc
      pure (.error .invalidHistoryResponse)
    requestCancel := fun _ => do
      countRpc
      pure (.ok ())
    terminate := fun _ => do
      countRpc
      pure (.ok ())
    signal := fun _ => do
      countRpc
      pure (.ok ())
    getClosePage := fun _ _ => do
      countRpc
      fail "must not poll history"
  }
  let cases : Array (StartRequest × String) := #[
    ({ validRequest with workflow_id := "" }, temporalNamespace),
    ({ validRequest with request_id := "" }, temporalNamespace),
    ({ validRequest with workflow_id := "workflow\u0000suffix" },
      temporalNamespace),
    ({ validRequest with request_id := "request\u0000suffix" },
      temporalNamespace),
    ({ validRequest with
        workflow_id_reuse_policy :=
          Temporal.Proto.workflowIdReuseAllowDuplicate }, temporalNamespace),
    ({ validRequest with workflow_id_conflict_policy :=
        _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED },
      temporalNamespace),
    ({ validRequest with request_eager_execution := true },
      temporalNamespace),
    ({ validRequest with continued_failure := some {} }, temporalNamespace),
    ({ validRequest with last_completion_result := some {} },
      temporalNamespace),
    ({ validRequest with on_conflict_options := some {} },
      temporalNamespace),
    ({ validRequest with eager_worker_deployment_options := some {} },
      temporalNamespace),
    ({ validRequest with time_skipping_config := some {
        enabled := true
        max_session_skip_count := -1
      } }, temporalNamespace),
    ({ validRequest with search_attributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
          "Tenant" (richPayload "\"tenant\"")
      } }, temporalNamespace),
    ({ validRequest with versioning_override := some {
        behavior := .VERSIONING_BEHAVIOR_PINNED
      } }, temporalNamespace),
    ({ validRequest with versioning_override := some {
        override := some (.one_time {})
      } }, temporalNamespace),
    (validRequest, "different-temporal-namespace")
  ]
  for (candidate, scopeNamespace) in cases do
    let candidateScope := scope service scopeNamespace
    let sleeps ← IO.mkRef (0 : Nat)
    expectInvalidPreflight
      (← startWithOwnership candidateScope (countingEffects sleeps)
        .plain candidate)
      "invalid Start preflight"
    expectInvalidReplay (← replayUncertainStart candidateScope candidate)
      "invalid uncertain-Start replay"
    expectEq (← sleeps.get) 0
      "invalid Start preflight entered its retry effects"
  expectEq (← rpcCalls.get) 0
    "invalid Start crossed an RPC boundary"

/-!
Describe is not a trusted source of an execution fence until both its current
and stable-first run IDs pass the same control-byte refinement as direct Start
outcomes.  Blank and NUL-bearing variants all remain unresolved.
-/
private def testUnsafeDescribedRunIdsRemainUnresolved : IO Unit := do
  let unsafeDescriptions : Array Temporal.WorkflowClient.Description := #[
    { currentDescription with
      execution := { workflowId, runId := "" } },
    { currentDescription with
      execution := { workflowId, runId := "current\u0000unsafe" } },
    { currentDescription with firstRunId := "" },
    { currentDescription with firstRunId := "first\u0000unsafe" }
  ]
  for described in unsafeDescriptions do
    let starts ← IO.mkRef (0 : Nat)
    let descriptions ← IO.mkRef (0 : Nat)
    let histories ← IO.mkRef (0 : Nat)
    let service : Service := {
      start := fun _ => do
        starts.modify (· + 1)
        pure (.error (alreadyExists "unsafe described execution"))
      describe := fun _ => fail "unsafe run-ID proof used bare Describe"
      describeDetailed := fun _ => do
        descriptions.modify (· + 1)
        pure (.ok described)
      getStartEvidence := fun _ => do
        histories.modify (· + 1)
        pure (.ok matchingEvidence)
      requestCancel := fun _ =>
        fail "unsafe run-ID proof emitted cancellation"
      getClosePage := fun _ _ =>
        fail "unsafe run-ID proof polled close history"
    }
    match ← replayUncertainStart (scope service) validRequest with
    | .unresolved .invalidDescribeResponse => pure ()
    | .unresolved error =>
        fail s!"unsafe described run ID changed error: {repr error}"
    | .absent => fail "unsafe described run ID fabricated absence"
    | .confirmed _ => fail "unsafe described run ID acquired ownership"
    expectEq (← starts.get) 1
      "unsafe described run ID changed replay count"
    expectEq (← descriptions.get) 1
      "unsafe described run ID changed Describe count"
    expectEq (← histories.get) 0
      "unsafe described run ID reached Start event evidence"

/-!
Only attempt zero may use the caller's local cancellation.  Once that attempt
is ambiguous, every byte-equivalent replay must use plain Start because the
original cancellation capability may already be set.
-/
private def testCancellationOnlyOnInitialAttempt : IO Unit := do
  let cancellation ← Grpc.Cancellation.create
  let cancellableStarts ← IO.mkRef (0 : Nat)
  let plainStarts ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let service : Service := {
    start := fun request => do
      expectEq request.request_id validRequest.request_id
        "plain replay changed request identity"
      let attempt ← plainStarts.get
      plainStarts.modify (· + 1)
      if attempt == 0 then
        pure (.error (unavailable "first plain replay remained ambiguous"))
      else
        pure (.ok (validOutcome "run-after-plain-replay" firstRunId))
    startWithCancellation := fun observed request => do
      expect (← Grpc.Cancellation.same observed cancellation)
        "initial Start received a different cancellation capability"
      expectEq request.request_id validRequest.request_id
        "cancellable initial Start changed request identity"
      cancellableStarts.modify (· + 1)
      pure (.error (unavailable "cancelled response remained ambiguous"))
    describe := fun _ => fail "plain successful replay used Describe"
    requestCancel := fun _ => fail "Start acquisition emitted cancellation"
    getClosePage := fun _ _ => fail "Start acquisition polled history"
  }
  match ← startWithOwnership (scope service) (countingEffects sleeps)
      (.withCancellation cancellation) validRequest with
  | .error error =>
      fail s!"plain replay did not recover cancellable Start: {repr error}"
  | .ok (.uncertain _) =>
      fail "successful plain replay retained uncertain ownership"
  | .ok (.confirmed chain) =>
      expectEq chain.current.runId "run-after-plain-replay"
        "plain replay lost the acknowledged run"
      expectEq chain.firstRunId firstRunId
        "plain replay ignored the response's immutable first run"
  expectEq (← cancellableStarts.get) 1
    "local cancellation was not confined to the initial attempt"
  expectEq (← plainStarts.get) 2
    "bounded recovery did not use two plain Start replays"
  expectEq (← sleeps.get) 2
    "cancellable recovery changed retry delay count"

private def expectOuterAlreadyExists
    (result : Except ClientError StartOwnership)
    (detail : String) : IO Unit :=
  match result with
  | .error (.transport (.rpc status _)) =>
      expectEq status.code Grpc.Code.alreadyExists detail
  | .error error =>
      fail s!"{detail}: wrong outer error {repr error}"
  | .ok _ => fail s!"{detail}: collision returned an owner"

/-!
`startWithOwnership` does not treat an initial workflow-ID collision as proof
that this request owns the existing workflow.  After ambiguity, an exact
`ALREADY_EXISTS` does create a Describe fence, but fenced absence still means
the acquisition failed with no owner rather than succeeding synthetically.
-/
private def testAcquisitionAlreadyExistsBoundaries : IO Unit := do
  let initialStarts ← IO.mkRef (0 : Nat)
  let initialDescriptions ← IO.mkRef (0 : Nat)
  let initialHistories ← IO.mkRef (0 : Nat)
  let initialSleeps ← IO.mkRef (0 : Nat)
  let initialService : Service := {
    start := fun _ => do
      initialStarts.modify (· + 1)
      pure (.error (alreadyExists "first attempt collided"))
    describe := fun _ => fail "initial collision used bare Describe"
    describeDetailed := fun _ => do
      initialDescriptions.modify (· + 1)
      pure (.error (notFound "must not be consulted"))
    getStartEvidence := fun _ => do
      initialHistories.modify (· + 1)
      pure (.ok matchingEvidence)
    requestCancel := fun _ => fail "initial collision emitted cancellation"
    getClosePage := fun _ _ => fail "initial collision polled close history"
  }
  expectOuterAlreadyExists
    (← startWithOwnership (scope initialService)
      (countingEffects initialSleeps) .plain validRequest)
    "first-attempt ALREADY_EXISTS did not remain an outer collision"
  expectEq (← initialStarts.get) 1
    "first-attempt collision changed Start count"
  expectEq (← initialDescriptions.get) 0
    "first-attempt collision consulted Describe without ambiguity"
  expectEq (← initialHistories.get) 0
    "first-attempt collision consulted Start history without ambiguity"
  expectEq (← initialSleeps.get) 0
    "first-attempt collision entered retry delay"

  let replayStarts ← IO.mkRef (0 : Nat)
  let replayDescriptions ← IO.mkRef (0 : Nat)
  let replayHistories ← IO.mkRef (0 : Nat)
  let replaySleeps ← IO.mkRef (0 : Nat)
  let replayService : Service := {
    start := fun _ => do
      let attempt ← replayStarts.get
      replayStarts.modify (· + 1)
      if attempt == 0 then
        pure (.error (unavailable "first acknowledgement was lost"))
      else
        pure (.error (alreadyExists "exact replay fenced collision"))
    describe := fun _ => fail "fenced acquisition used bare Describe"
    describeDetailed := fun _ => do
      replayDescriptions.modify (· + 1)
      pure (.error (notFound "fenced workflow is absent"))
    getStartEvidence := fun _ => do
      replayHistories.modify (· + 1)
      pure (.ok matchingEvidence)
    requestCancel := fun _ => fail "fenced acquisition emitted cancellation"
    getClosePage := fun _ _ => fail "fenced acquisition polled close history"
  }
  expectOuterAlreadyExists
    (← startWithOwnership (scope replayService)
      (countingEffects replaySleeps) .plain validRequest)
    "ambiguity/fenced-absence acquisition did not fail without an owner"
  expectEq (← replayStarts.get) 2
    "ambiguity/fenced-absence changed exact Start count"
  expectEq (← replayDescriptions.get) 1
    "ambiguity/fenced-absence changed current Describe count"
  expectEq (← replayHistories.get) 0
    "fenced NOT_FOUND unexpectedly consulted Start history"
  expectEq (← replaySleeps.get) 1
    "ambiguity/fenced-absence changed retry delay count"

/-!
A scope implementation may raise after admitting a committed Start.  The
engine converts that exception into ambiguous custody for acquisition and an
unresolved replay result; it never leaks the exception past its API boundary.
-/
private def testThrowingScopeIsFailClosed : IO Unit := do
  let invocations ← IO.mkRef (0 : Nat)
  let throwingScope : ServiceScope := {
    temporalNamespace
    run := fun _ => do
      invocations.modify (· + 1)
      throw (IO.userError "scope failed after admission")
  }
  let sleeps ← IO.mkRef (0 : Nat)
  match ← startWithOwnership throwingScope
      (countingEffects sleeps 1) .plain validRequest with
  | .ok (.uncertain retained) =>
      expectEq retained.request_id validRequest.request_id
        "throwing scope changed retained request identity"
  | .ok (.confirmed _) => fail "throwing scope fabricated ownership"
  | .error error =>
      fail s!"throwing scope escaped as acquisition error: {repr error}"
  expectEq (← invocations.get) 1
    "single-attempt throwing scope changed acquisition count"
  expectEq (← sleeps.get) 0
    "single-attempt throwing scope entered retry delay"
  match ← replayUncertainStart throwingScope validRequest with
  | .unresolved (.transport .actionFailed) => pure ()
  | .unresolved error =>
      fail s!"throwing replay changed unresolved error: {repr error}"
  | .absent => fail "throwing replay fabricated absence"
  | .confirmed _ => fail "throwing replay fabricated ownership"
  expectEq (← invocations.get) 2
    "throwing replay did not cross exactly one scope boundary"

/-!
An `ALREADY_EXISTS` replay is confirmation only after both described links,
the exact first-run request-ID/event-1 record, and immutable Start event fields
agree.  The positive branch records every proof RPC; a foreign identity in the
event evidence must leave the result unresolved.
-/
private def testAlreadyExistsRequiresCompleteProof : IO Unit := do
  let starts ← IO.mkRef (0 : Nat)
  let descriptions ← IO.mkRef (#[] : Array (Option String))
  let histories ← IO.mkRef (#[] : Array (Option String))
  let service : Service := {
    start := fun _ => do
      starts.modify (· + 1)
      pure (.error (alreadyExists "exact replay reached existing chain"))
    describe := fun _ => fail "exact replay used bare Describe"
    describeDetailed := fun request => do
      let selected := request.execution.map (·.run_id)
      descriptions.modify (·.push selected)
      match selected with
      | some "" => pure (.ok currentDescription)
      | some runId =>
          expectEq runId firstRunId
            "certification selected a run other than the stable first run"
          pure (.ok firstDescription)
      | none => fail "certification omitted its execution selector"
    getStartEvidence := fun request => do
      histories.modify (·.push (request.execution.map (·.run_id)))
      expectEq request.maximum_page_size 1
        "Start evidence changed its event-1 history bound"
      expectEq request.wait_new_event false
        "Start evidence unexpectedly long-polled"
      pure (.ok matchingEvidence)
    requestCancel := fun _ => fail "proof acquisition emitted cancellation"
    getClosePage := fun _ _ => fail "proof acquisition polled close history"
  }
  match ← replayUncertainStart (scope service) validRequest with
  | .confirmed chain =>
      expectEq chain.current.runId currentRunId
        "certified chain lost its current execution"
      expectEq chain.firstRunId firstRunId
        "certified chain lost its stable first execution"
  | .absent => fail "existing certified chain was reported absent"
  | .unresolved error =>
      fail s!"complete ownership proof remained unresolved: {repr error}"
  expectEq (← starts.get) 1
    "uncertain replay changed exact Start count"
  expectEq (← descriptions.get) #[some "", some firstRunId]
    "ownership proof changed current/exact-first Describe order"
  expectEq (← histories.get) #[some firstRunId]
    "ownership proof fetched Start evidence from the wrong run"

  let describeProofCases :
      Array (String × Temporal.WorkflowClient.Description) := #[
    ("wrong request ID", firstDescription "foreign-request-id"),
    ("wrong request event type", { firstDescription with
      requestIds := [(validRequest.request_id, {
        eventType := Temporal.Proto.eventWorkflowExecutionCompleted.toInt32
        eventId := 1
        buffered := false
      })]
    }),
    ("wrong request event ID", { firstDescription with
      requestIds := [(validRequest.request_id, {
        eventType := Temporal.Proto.eventWorkflowExecutionStarted.toInt32
        eventId := 2
        buffered := false
      })]
    }),
    ("buffered request event", { firstDescription with
      requestIds := [(validRequest.request_id, {
        eventType := Temporal.Proto.eventWorkflowExecutionStarted.toInt32
        eventId := 1
        buffered := true
      })]
    }),
    ("wrong exact-first workflow", { firstDescription with
      execution := {
        workflowId := "foreign-workflow"
        runId := firstRunId
      }
    }),
    ("wrong exact-first run", { firstDescription with
      execution := {
        workflowId
        runId := "foreign-run"
      }
    }),
    ("wrong exact-first first run", { firstDescription with
      firstRunId := "foreign-first-run"
    })
  ]
  for (label, exactFirst) in describeProofCases do
    let negativeStarts ← IO.mkRef (0 : Nat)
    let negativeDescriptions ← IO.mkRef (0 : Nat)
    let negativeHistories ← IO.mkRef (0 : Nat)
    let negativeService : Service := {
      start := fun _ => do
        negativeStarts.modify (· + 1)
        pure (.error (alreadyExists s!"{label} collision"))
      describe := fun _ => fail s!"{label} used bare Describe"
      describeDetailed := fun request => do
        negativeDescriptions.modify (· + 1)
        if request.execution.map (·.run_id) == some "" then
          pure (.ok currentDescription)
        else
          pure (.ok exactFirst)
      getStartEvidence := fun _ => do
        negativeHistories.modify (· + 1)
        pure (.ok matchingEvidence)
      requestCancel := fun _ => fail s!"{label} emitted cancellation"
      getClosePage := fun _ _ => fail s!"{label} polled close history"
    }
    match ← replayUncertainStart (scope negativeService) validRequest with
    | .unresolved .invalidDescribeResponse => pure ()
    | .unresolved error =>
        fail s!"{label} changed Describe-proof error: {repr error}"
    | .absent => fail s!"{label} fabricated absence"
    | .confirmed _ => fail s!"{label} acquired ownership"
    expectEq (← negativeStarts.get) 1
      s!"{label} changed replay count"
    expectEq (← negativeDescriptions.get) 2
      s!"{label} bypassed current or exact-first Describe"
    expectEq (← negativeHistories.get) 0
      s!"{label} failed to short-circuit before Start history"

  let evidenceProofCases :
      Array (String × Temporal.WorkflowClient.StartEvidence) := #[
    ("wrong History event ID", { matchingEvidence with event_id := 2 }),
    ("wrong History event type", { matchingEvidence with
      event_type := Temporal.Proto.eventWorkflowExecutionCompleted
    }),
    ("wrong History attributes", { matchingEvidence with attributes := none }),
    ("wrong workflow type", updateAttributes matchingEvidence fun attributes =>
      { attributes with workflow_type := some { name := "ForeignWorkflow" } }),
    ("wrong task queue", updateAttributes matchingEvidence fun attributes =>
      { attributes with task_queue := some {
        name := "foreign-task-queue"
        kind := Temporal.Proto.taskQueueKindNormal
        normal_name := "exact-start-task-queue"
      } }),
    ("wrong payload", updateAttributes matchingEvidence fun attributes =>
      { attributes with input := some {
        payloads := #[{ validPayload with
          data := "{\"input\":99}".toUTF8
        }]
      } }),
    ("wrong payload metadata", updateAttributes matchingEvidence fun attributes =>
      { attributes with input := some {
        payloads := #[{ validPayload with
          metadata := ({} : Std.HashMap String ByteArray).insert
            "encoding" "binary/plain".toUTF8
        }]
      } }),
    ("wrong external payload details",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with input := some {
        payloads := #[{ validPayload with
          external_payloads := #[{ size_bytes := 41 }]
        }]
      } }),
    ("wrong original first run",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with original_execution_run_id := "foreign-first-run" }),
    ("wrong first execution run",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with first_execution_run_id := "foreign-first-run" }),
    ("wrong identity", matchingEvidence "foreign-worker@test"),
    ("wrong attempt", updateAttributes matchingEvidence fun attributes =>
      { attributes with attempt := 2 })
  ]
  for (label, evidence) in evidenceProofCases do
    let negativeStarts ← IO.mkRef (0 : Nat)
    let negativeDescriptions ← IO.mkRef (0 : Nat)
    let negativeHistories ← IO.mkRef (0 : Nat)
    let negativeService : Service := {
      start := fun _ => do
        negativeStarts.modify (· + 1)
        pure (.error (alreadyExists s!"{label} collision"))
      describe := fun _ => fail s!"{label} used bare Describe"
      describeDetailed := fun request => do
        negativeDescriptions.modify (· + 1)
        if request.execution.map (·.run_id) == some "" then
          pure (.ok currentDescription)
        else
          pure (.ok firstDescription)
      getStartEvidence := fun _ => do
        negativeHistories.modify (· + 1)
        pure (.ok evidence)
      requestCancel := fun _ => fail s!"{label} emitted cancellation"
      getClosePage := fun _ _ => fail s!"{label} polled close history"
    }
    match ← replayUncertainStart (scope negativeService) validRequest with
    | .unresolved .invalidHistoryResponse => pure ()
    | .unresolved error =>
        fail s!"{label} changed Start-evidence error: {repr error}"
    | .absent => fail s!"{label} fabricated absence"
    | .confirmed _ => fail s!"{label} acquired ownership"
    expectEq (← negativeStarts.get) 1
      s!"{label} changed replay count"
    expectEq (← negativeDescriptions.get) 2
      s!"{label} bypassed one of the two Describe proofs"
    expectEq (← negativeHistories.get) 1
      s!"{label} changed Start-evidence count"

private def configuredProofService
    (evidence : Temporal.WorkflowClient.StartEvidence) : Service := {
  start := fun _ =>
    pure (.error (alreadyExists "configured exact replay reached a chain"))
  describe := fun _ => fail "configured proof used bare Describe"
  describeDetailed := fun request =>
    if request.execution.map (·.run_id) == some "" then
      pure (.ok currentDescription)
    else
      pure (.ok firstDescription)
  getStartEvidence := fun _ => pure (.ok evidence)
  requestCancel := fun _ => fail "configured proof emitted cancellation"
  getClosePage := fun _ _ => fail "configured proof polled close history"
}

private def expectConfiguredProof
    (request : StartRequest)
    (evidence : Temporal.WorkflowClient.StartEvidence)
    (shouldConfirm : Bool) (label : String) : IO Unit := do
  match ← replayUncertainStart (scope (configuredProofService evidence))
      request with
  | .confirmed _ =>
      unless shouldConfirm do fail s!"{label} acquired ownership"
  | .unresolved .invalidHistoryResponse =>
      if shouldConfirm then fail s!"{label} rejected matching evidence"
  | .unresolved error =>
      fail s!"{label} returned the wrong proof error: {repr error}"
  | .absent => fail s!"{label} fabricated absence"

/-!
Every immutable Start option exposed by the high-level Client participates in
post-ambiguity event-1 certification. Equivalent protobuf maps are compared
with deterministic encoding, independent of hash-map insertion order.
-/
private def testConfiguredStartRequiresCompleteEvidence : IO Unit := do
  let matching := evidenceForRequest richRequest
  expectConfiguredProof richRequest matching true "configured Start"
  let reorderedMaps := updateAttributes matching fun attributes =>
    let attributes := { attributes with memo := some {
      fields := (Std.HashMap.emptyWithCapacity 8)
        |>.insert "memo-extra" (richPayload "\"memo-extra\"")
        |>.insert "memo" (richPayload "\"memo\"")
    } }
    let attributes := { attributes with search_attributes := some {
      indexed_fields := (Std.HashMap.emptyWithCapacity 8)
        |>.insert "Region"
          (richSearchAttributePayload "\"region\"" "Keyword")
        |>.insert "Tenant"
          (richSearchAttributePayload "\"tenant\"" "Keyword")
    } }
    let attributes := { attributes with header := some {
      fields := (Std.HashMap.emptyWithCapacity 8)
        |>.insert "baggage" (richPayload "\"baggage\"")
        |>.insert "trace" (richPayload "\"trace\"")
    } }
    { attributes with completion_callbacks := #[{
      variant := some (.nexus {
        url := "https://callbacks.example.test/exact-start"
        header := (Std.HashMap.emptyWithCapacity 8)
          |>.insert "x-second" "second"
          |>.insert "x-first" "first"
      })
    }]
    }
  expectConfiguredProof richRequest reorderedMaps true
    "configured Start map insertion order"
  let keptMemo := richPayload "\"kept\""
  let searchValue := richPayload "\"tenant\""
  let typedSearchValue := { searchValue with
    metadata := searchValue.metadata.insert "type" "Keyword".toUTF8
  }
  let normalizedMapsRequest := { validRequest with
    memo := some {
      fields := (Std.HashMap.emptyWithCapacity 3)
        |>.insert "empty" { data := ByteArray.empty }
        |>.insert "empty-array" { data := "[]".toUTF8 }
        |>.insert "null" (richPayload "null")
        |>.insert "kept" keptMemo
    }
    search_attributes := some {
      indexed_fields := (Std.HashMap.emptyWithCapacity 2)
        |>.insert "empty" { data := ByteArray.empty }
        |>.insert "Tenant" typedSearchValue
    }
  }
  let normalizedMapsEvidence :=
    updateAttributes (evidenceForRequest normalizedMapsRequest) fun attributes =>
      { attributes with
        memo := some {
          fields := (Std.HashMap.emptyWithCapacity 1).insert "kept" keptMemo
        }
        search_attributes := some {
          indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
            "Tenant" typedSearchValue
        }
      }
  expectConfiguredProof normalizedMapsRequest normalizedMapsEvidence true
    "server-normalized Memo and Search Attributes"
  expectConfiguredProof normalizedMapsRequest
    (updateAttributes normalizedMapsEvidence fun attributes =>
      { attributes with search_attributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert "Tenant"
          { typedSearchValue with
            metadata := searchValue.metadata.insert "type" "Text".toUTF8
          }
      } })
    false "wrong canonical Search Attribute type"
  let emptyMapsRequest := { validRequest with
    memo := some {}
    search_attributes := some {}
  }
  let emptyMapsEvidence :=
    updateAttributes (evidenceForRequest emptyMapsRequest) fun attributes =>
      { attributes with memo := none, search_attributes := none }
  expectConfiguredProof emptyMapsRequest emptyMapsEvidence true
    "empty Memo and Search Attributes"
  let mismatches : Array
      (String × Temporal.WorkflowClient.StartEvidence) := #[
    ("execution timeout", updateAttributes matching fun attributes =>
      { attributes with workflow_execution_timeout := none }),
    ("run timeout", updateAttributes matching fun attributes =>
      { attributes with workflow_run_timeout := none }),
    ("task timeout", updateAttributes matching fun attributes =>
      { attributes with workflow_task_timeout := none }),
    ("RetryPolicy", updateAttributes matching fun attributes =>
      { attributes with retry_policy := none }),
    ("start delay", updateAttributes matching fun attributes =>
      { attributes with first_workflow_task_backoff := none }),
    ("Memo", updateAttributes matching fun attributes =>
      { attributes with memo := none }),
    ("Search Attributes", updateAttributes matching fun attributes =>
      { attributes with search_attributes := none }),
    ("Header", updateAttributes matching fun attributes =>
      { attributes with header := none }),
    ("completion callbacks", updateAttributes matching fun attributes =>
      { attributes with completion_callbacks := #[] }),
    ("user metadata", { matching with user_metadata := none }),
    ("Links", { matching with links := #[] }),
    ("versioning override", updateAttributes matching fun attributes =>
      { attributes with versioning_override := none }),
    ("Priority", updateAttributes matching fun attributes =>
      { attributes with priority := none })
  ]
  for (label, evidence) in mismatches do
    expectConfiguredProof richRequest evidence false label

  let cronRequest := {
    richRequest with
    workflow_start_delay := none
    cron_schedule := "0 12 * * *"
  }
  let cronEvidence := updateAttributes (evidenceForRequest cronRequest)
    fun attributes =>
      { attributes with first_workflow_task_backoff := some { seconds := 47 } }
  expectConfiguredProof cronRequest cronEvidence true "cron Start"
  expectConfiguredProof cronRequest
    (updateAttributes cronEvidence fun attributes =>
      { attributes with cron_schedule := "15 12 * * *" })
    false "cron schedule"

  let unexpectedDefaults : Array
      (String × Temporal.WorkflowClient.StartEvidence) := #[
    ("unexpected execution timeout",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with workflow_execution_timeout := some { seconds := 1 } }),
    ("unexpected run timeout",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with workflow_run_timeout := some { seconds := 1 } }),
    ("unexpected task timeout",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with workflow_task_timeout := some { seconds := 11 } }),
    ("unexpected RetryPolicy",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with retry_policy := some {
        initial_interval := some { seconds := 1 }
        backoff_coefficient := 2.0
        maximum_interval := some { seconds := 100 }
      } }),
    ("unexpected cron schedule",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with cron_schedule := "0 12 * * *" }),
    ("unexpected start delay",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with first_workflow_task_backoff := some { seconds := 1 } }),
    ("unexpected Memo", updateAttributes matchingEvidence fun attributes =>
      { attributes with memo := some {
        fields := (Std.HashMap.emptyWithCapacity 1).insert
          "unexpected" (richPayload "\"memo\"")
      } }),
    ("unexpected Search Attributes",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with search_attributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
          "Tenant" (richPayload "\"tenant\"")
      } }),
    ("unexpected Header", updateAttributes matchingEvidence fun attributes =>
      { attributes with header := some {
        fields := (Std.HashMap.emptyWithCapacity 1).insert
          "unexpected" (richPayload "\"header\"")
      } }),
    ("unexpected callback", updateAttributes matchingEvidence fun attributes =>
      { attributes with completion_callbacks := #[{
        variant := some (.nexus { url := "https://unexpected.test" })
      }] }),
    ("unexpected user metadata", { matchingEvidence with
      user_metadata := some {}
    }),
    ("unexpected Link", { matchingEvidence with
      links := #[{
        variant := some (.workflow {
          «namespace» := temporalNamespace
          workflow_id := "unexpected"
        })
      }]
    }),
    ("unexpected versioning override",
      updateAttributes matchingEvidence fun attributes =>
      { attributes with
        versioning_override := some { override := some (.auto_upgrade true) } }),
    ("unexpected Priority", updateAttributes matchingEvidence fun attributes =>
      { attributes with priority := some { priority_key := 1 } })
  ]
  for (label, evidence) in unexpectedDefaults do
    expectConfiguredProof validRequest evidence false label

/-!
`NOT_FOUND` means absence only after a valid immutable replay receives
`ALREADY_EXISTS`.  The same service cannot authorize absence for an invalid
request because preflight must stop before both RPCs.
-/
private def testExactReplayFenceCanProveAbsence : IO Unit := do
  let starts ← IO.mkRef (0 : Nat)
  let descriptions ← IO.mkRef (0 : Nat)
  let service : Service := {
    start := fun _ => do
      starts.modify (· + 1)
      pure (.error (alreadyExists "exact replay fenced workflow identity"))
    describe := fun _ => fail "absence proof used bare Describe"
    describeDetailed := fun _ => do
      descriptions.modify (· + 1)
      pure (.error (notFound "fenced workflow is absent"))
    requestCancel := fun _ => fail "absence proof emitted cancellation"
    getClosePage := fun _ _ => fail "absence proof polled close history"
  }
  match ← replayUncertainStart (scope service) validRequest with
  | .absent => pure ()
  | .confirmed _ => fail "NOT_FOUND fabricated confirmed ownership"
  | .unresolved error =>
      fail s!"fenced NOT_FOUND remained unresolved: {repr error}"
  expectEq (← starts.get) 1
    "absence fence did not issue exactly one replay"
  expectEq (← descriptions.get) 1
    "absence fence did not issue exactly one current Describe"

  let invalid := { validRequest with request_id := "" }
  expectInvalidReplay (← replayUncertainStart (scope service) invalid)
    "invalid request against absence-producing service"
  expectEq (← starts.get) 1
    "invalid request crossed the exact replay boundary"
  expectEq (← descriptions.get) 1
    "invalid request reused NOT_FOUND as absence evidence"

def main : IO Unit := do
  testMalformedOkRemainsUncertain
  testUnconsumedTaskStopsReplay
  testInvalidPreflightMakesNoRpc
  testUnsafeDescribedRunIdsRemainUnresolved
  testCancellationOnlyOnInitialAttempt
  testAcquisitionAlreadyExistsBoundaries
  testThrowingScopeIsFailClosed
  testAlreadyExistsRequiresCompleteProof
  testConfiguredStartRequiresCompleteEvidence
  testExactReplayFenceCanProveAbsence
  IO.println "Temporal exact-Start ownership tests passed"

end Temporal.Test.ExactStart

def main : IO Unit :=
  Temporal.Test.ExactStart.main
