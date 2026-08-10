import Temporal.Client.Client

namespace Temporal.Test.ClientFacade

open Temporal
open Temporal.Client

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private structure LaunchInput where
  name : String
  count : Int
deriving BEq, Repr

private structure RunResult where
  summary : String
deriving BEq, Repr

private def inputCodec : Temporal.Payloads.Codec LaunchInput := {
  encode := fun input => {
    payloads := #[
      Temporal.Payloads.stringPayload input.name,
      Temporal.Payloads.integerPayload input.count
    ]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 2 then
      throw (.payloadCount "Launch input" 2 payloads.payloads.size)
    pure {
      name := ← Temporal.Payloads.stringAt payloads.payloads 0 "name"
      count := ← Temporal.Payloads.integerAt payloads.payloads 1 "count"
    }
}

private def resultCodec : Temporal.Payloads.Codec RunResult := {
  encode := fun result => {
    payloads := #[Temporal.Payloads.stringPayload result.summary]
  }
  decode := fun payloads => do
    match ← Temporal.Payloads.singleDocumentValue payloads "Workflow result" with
    | .string summary => pure { summary }
    | _ => throw (.invalidResult "Workflow result")
}

private def workflow : Temporal.Workflow.Definition LaunchInput RunResult := {
  name := "ExampleWorkflow"
  inputCodec
  resultCodec
}

private def duration
    (seconds : Int64) (nanos : Int32 := 0) : Duration := {
  seconds
  nanos
}

private def configuredRetryPolicy : RetryPolicy := {
  initial_interval := some (duration 1 2)
  backoff_coefficient := 2.5
  maximum_interval := some (duration 5 6)
  maximum_attempts := 7
  non_retryable_error_types := #["Fatal"]
}

private def configuredHeader : Header := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "trace" (Temporal.Payloads.stringPayload "trace-value")
}

private def configuredMemo : Memo := {
  fields := (Std.HashMap.emptyWithCapacity 2)
    |>.insert "note" (Temporal.Payloads.stringPayload "memo-value")
    |>.insert "empty" { data := ByteArray.empty }
}

private def configuredSearchAttributePayload :=
  let payload := Temporal.Payloads.stringPayload "tenant-value"
  { payload with
    metadata := payload.metadata.insert "type" "Keyword".toUTF8
  }

private def configuredSearchAttributes : SearchAttributes := {
  indexed_fields := (Std.HashMap.emptyWithCapacity 2)
    |>.insert "Tenant" configuredSearchAttributePayload
    |>.insert "empty" { data := "[]".toUTF8 }
}

private def configuredCallbackLink : Link := {
  variant := some (.workflow {
    «namespace» := "payments"
    workflow_id := "callback-linked-workflow"
    run_id := "callback-linked-run"
    reason := "callback-origin"
  })
}

private def configuredCallback : Callback := {
  variant := some (.nexus {
    url := "https://callbacks.example.test/complete"
    header := (Std.HashMap.emptyWithCapacity 1).insert "X-Test" "callback"
  })
  links := #[configuredCallbackLink]
}

private def configuredLink : Link := {
  variant := some (.workflow {
    «namespace» := "payments"
    workflow_id := "linked-workflow"
    run_id := "linked-run"
    reason := "origin"
  })
}

private def configuredUserMetadata : UserMetadata := {
  summary := some (Temporal.Payloads.stringPayload "summary")
  details := some (Temporal.Payloads.stringPayload "details")
}

private def configuredVersioningOverride : VersioningOverride := {
  override := some (.auto_upgrade true)
}

private def configuredPriority : Priority := {
  priority_key := 2
  fairness_key := "tenant-a"
  fairness_weight := 1.5
}

private def configuredWorkflowOptions : WorkflowOptions := {
  workflowId := "workflow-configured"
  taskQueue := some "payments-configured"
  workflowExecutionTimeout := some (duration 60 1)
  workflowRunTimeout := some (duration 50 2)
  workflowTaskTimeout := some (duration 10 3)
  retryPolicy := some configuredRetryPolicy
  cronSchedule := "0 12 * * *"
  memo := some configuredMemo
  searchAttributes := some configuredSearchAttributes
  header := some configuredHeader
  completionCallbacks := #[configuredCallback]
  userMetadata := some configuredUserMetadata
  links := #[configuredCallbackLink, configuredLink]
  versioningOverride := some configuredVersioningOverride
  priority := some configuredPriority
}

private def config : Config := {
  temporalNamespace := "payments"
  defaultTaskQueue := "payments-default"
  identity := "lean-client@test"
}

private structure Captured where
  starts : Array StartRequest := #[]
  closeRequests : Array Temporal.WorkflowClient.HistoryRequest := #[]
  closeCancellations : Array Temporal.Cancellation := #[]
  signals : Array Temporal.WorkflowClient.SignalRequest := #[]
  cancelRequests : Array Temporal.WorkflowClient.CancelRequest := #[]

private structure Harness where
  captured : IO.Ref Captured
  startResults : IO.Ref
    (List (Except ClientError Temporal.WorkflowClient.StartOutcome))
  closePages : IO.Ref (List Temporal.WorkflowClient.ClosePage)

private def Harness.service (harness : Harness) : Service := {
  start := fun request => do
    harness.captured.modify fun captured =>
      { captured with starts := captured.starts.push request }
    match ← harness.startResults.get with
    | [] => fail "fake service ran out of Start results"
    | result :: rest =>
        harness.startResults.set rest
        pure result
  describe := fun _ => fail "unexpected Describe RPC"
  requestCancel := fun request => do
    harness.captured.modify fun captured =>
      { captured with
        cancelRequests := captured.cancelRequests.push request
      }
    pure (.ok ())
  signal := fun request => do
    harness.captured.modify fun captured =>
      { captured with signals := captured.signals.push request }
    pure (.ok ())
  getClosePage := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      closeRequests := captured.closeRequests.push request
      closeCancellations := captured.closeCancellations.push cancellation
    }
    match ← harness.closePages.get with
    | [] => fail "fake service ran out of close pages"
    | page :: rest =>
        harness.closePages.set rest
        pure (.ok page)
}

private def harness
    (startResults :
      List (Except ClientError Temporal.WorkflowClient.StartOutcome))
    (closePages : List Temporal.WorkflowClient.ClosePage := []) : IO Harness := do
  pure {
    captured := ← IO.mkRef {}
    startResults := ← IO.mkRef startResults
    closePages := ← IO.mkRef closePages
  }

private structure GeneratorHarness where
  generator : RequestIdGenerator
  calls : IO.Ref Nat

private def generator (values : List String) : IO GeneratorHarness := do
  let remaining ← IO.mkRef values
  let calls ← IO.mkRef 0
  pure {
    calls
    generator := {
      next := do
        calls.modify (· + 1)
        match ← remaining.get with
        | [] => fail "request-ID generator ran out of values"
        | value :: rest =>
            remaining.set rest
            pure value
    }
  }

private def effects (sleeps : IO.Ref Nat) (attempts : Nat := 3) :
    Temporal.ExactStart.Effects := {
  sleepMs := fun _ => sleeps.modify (· + 1)
  maximumAttempts := attempts
  retryDelayMs := 0
}

private def makeClient
    (harness : Harness) (ids : GeneratorHarness)
    (startEffects : Temporal.ExactStart.Effects) : IO Client :=
  match Client.ofService harness.service config ids.generator startEffects with
  | .ok client => pure client
  | .error error => fail s!"valid Client config failed: {repr error}"

private def started
    (runId : String)
    (workflowId : String := "workflow-1")
    (firstExecutionRunId : String := "") :
    Except ClientError Temporal.WorkflowClient.StartOutcome :=
  .ok {
    workflowId
    runId
    firstExecutionRunId
    disposition :=
      if firstExecutionRunId.isEmpty || firstExecutionRunId == runId then
        .freshlyStarted
      else
        .existingOrDeduplicated
  }

private def encodeStart (request : StartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
        request with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode captured Start request"

private def durationValue (value : Option Duration) : Option (Int64 × Int32) :=
  value.map fun duration => (duration.seconds, duration.nanos)

private def payloadString
    (payload : _root_.temporal.api.common.v1.Payload)
    (detail : String) : IO String :=
  match Temporal.Payloads.stringAt #[payload] 0 detail with
  | .ok value => pure value
  | .error error => fail s!"{detail} was invalid: {repr error}"

private def testRequestConstructionAndDefaults : IO Unit := do
  let h ← harness [
    started "run-1" "workflow-1" "run-first",
    started "run-2" "workflow-2",
    started "run-3" "workflow-3"
  ] [{
    event := some (.completed {
      result := resultCodec.encode { summary := "first-result" }
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let ids ← generator ["request-1", "request-2", "request-3"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let input : LaunchInput := { name := "batch", count := 41 }

  let firstHandle ← match ← client.startWorkflow workflow input {
      workflowId := "workflow-1"
    } with
    | .ok (.confirmed handle) => pure handle
    | .ok (.uncertain _) => fail "successful Start became uncertain"
    | .error error => fail s!"default Start failed: {repr error}"
  expect (firstHandle.identity.temporalNamespace == "payments" &&
      firstHandle.identity.workflowId == "workflow-1" &&
      firstHandle.identity.runId == "run-1")
    "confirmed Start constructed the wrong typed handle"
  match ← firstHandle.signal "started" "chain-signal-request"
      { summary := "chain signal" } resultCodec with
  | .ok () => pure ()
  | .error error => fail s!"confirmed Start handle Signal failed: {repr error}"
  match ← firstHandle.requestCancel "chain-cancel-request" with
  | .ok () => pure ()
  | .error error =>
      fail s!"confirmed Start handle cancellation failed: {repr error}"
  match ← firstHandle.result (← Temporal.Cancellation.create) with
  | .ok (.completed result) =>
      expect (result.summary == "first-result")
        "confirmed Start handle decoded the wrong result"
  | .ok _ => fail "confirmed Start handle returned the wrong result outcome"
  | .error error => fail s!"confirmed Start handle result failed: {repr error}"

  match ← client.startWorkflow workflow input {
      workflowId := "workflow-2"
      taskQueue := some "payments-priority"
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "override Start became uncertain"
  | .error error => fail s!"override Start failed: {repr error}"
  match ← client.startWorkflow workflow input {
      workflowId := "workflow-3"
      workflowExecutionTimeout := some (duration 5)
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "finite execution timeout became uncertain"
  | .error error => fail s!"finite execution timeout failed: {repr error}"

  let allCaptured ← h.captured.get
  let some chainSignal := allCaptured.signals[0]?
    | fail "confirmed Start handle did not retain the fake service"
  expect (chainSignal.workflow_execution.map (·.workflow_id) ==
        some "workflow-1" &&
      chainSignal.workflow_execution.map (·.run_id) == some "")
    "confirmed Start handle did not target the current Workflow run"
  let some chainCancel := allCaptured.cancelRequests[0]?
    | fail "confirmed Start handle did not issue its cancellation"
  expect (chainCancel.workflow_execution.map (·.run_id) == some "" &&
      chainCancel.first_execution_run_id == "run-first")
    "confirmed Start handle lost its current selector or first-run fence"
  let some chainResult := allCaptured.closeRequests[0]?
    | fail "confirmed Start handle did not poll its result"
  expect (chainResult.execution.map (·.run_id) == some "run-1")
    "confirmed Start handle did not anchor result polling to the acknowledged run"
  let captured := allCaptured.starts
  expect (captured.size == 3) "typed Client issued the wrong Start count"
  let first := captured[0]!
  expect (first.«namespace» == "payments" &&
      first.workflow_id == "workflow-1" &&
      first.identity == "lean-client@test" &&
      first.request_id == "request-1")
    "Client config was not applied to Start"
  expect (first.workflow_type.map (·.name) == some "ExampleWorkflow")
    "Start lost the typed Workflow name"
  match first.task_queue with
  | some taskQueue =>
      expect (taskQueue.name == "payments-default" &&
          taskQueue.normal_name.isEmpty &&
          taskQueue.kind == Temporal.Proto.taskQueueKindNormal)
        "Start did not apply the default normal task queue"
  | none => fail "Start omitted the default task queue"
  match first.input with
  | some payloads =>
      match inputCodec.decode payloads with
      | .ok decoded =>
          expect (decoded == input) "Start changed typed Workflow input"
      | .error error => fail s!"captured input did not decode: {repr error}"
  | none => fail "Start omitted typed Workflow input"
  expect (first.workflow_id_reuse_policy ==
      Temporal.Proto.workflowIdReuseRejectDuplicate &&
      first.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictFail &&
      !first.request_eager_execution)
    "Start did not pin exact-ownership-safe policies"
  expect (durationValue first.workflow_execution_timeout == some (0, 0) &&
      durationValue first.workflow_run_timeout == some (0, 0) &&
      durationValue first.workflow_task_timeout == some (10, 0) &&
      first.retry_policy.isNone &&
      first.cron_schedule.isEmpty && first.memo.isNone &&
      first.search_attributes.isNone &&
      first.header.map (·.fields.isEmpty) == some true &&
      durationValue first.workflow_start_delay == some (0, 0) &&
      first.completion_callbacks.isEmpty && first.user_metadata.isNone &&
      first.links.isEmpty && first.versioning_override.isNone &&
      first.priority.isNone && first.time_skipping_config.isNone)
    "default Start did not freeze its exact server defaults"

  let second := captured[1]!
  expect (second.task_queue.map (·.name) == some "payments-priority" &&
      second.task_queue.map (·.normal_name) == some "" &&
      second.request_id == "request-2" && !second.request_eager_execution)
    "Workflow options changed the task queue or enabled unowned eager work"
  let third := captured[2]!
  expect (durationValue third.workflow_execution_timeout == some (5, 0) &&
      durationValue third.workflow_run_timeout == some (5, 0) &&
      durationValue third.workflow_task_timeout == some (5, 0))
    "finite execution timeout defaults were not frozen before exact Start"
  expect ((← ids.calls.get) == 3 && (← sleeps.get) == 0)
    "successful Starts changed request-ID or retry effects"

private def testConfiguredWorkflowOptions : IO Unit := do
  let h ← harness [started "run-configured" "workflow-configured",
    started "run-delayed" "workflow-delayed",
    started "run-retry-defaults" "workflow-retry-defaults"]
  let ids ← generator
    ["configured-request", "delayed-request", "retry-defaults-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let input : LaunchInput := { name := "configured", count := 8 }

  match ← client.startWorkflow workflow input configuredWorkflowOptions with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "configured Start became uncertain"
  | .error error => fail s!"configured Start failed: {repr error}"
  match ← client.startWorkflow workflow input {
      workflowId := "workflow-delayed"
      workflowStartDelay := some (duration 9 4)
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "delayed Start became uncertain"
  | .error error => fail s!"delayed Start failed: {repr error}"
  match ← client.startWorkflow workflow input {
      workflowId := "workflow-retry-defaults"
      retryPolicy := some { maximum_attempts := 1 }
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "normalized RetryPolicy Start became uncertain"
  | .error error => fail s!"normalized RetryPolicy Start failed: {repr error}"

  let requests := (← h.captured.get).starts
  expect (requests.size == 3)
    "configured Workflow options issued the wrong Start count"
  let request := requests[0]!
  expect (durationValue request.workflow_execution_timeout == some (60, 1) &&
      durationValue request.workflow_run_timeout == some (50, 2) &&
      durationValue request.workflow_task_timeout == some (10, 3))
    "configured Workflow timeouts changed at the Start boundary"
  let some retry := request.retry_policy
    | fail "configured Start omitted its RetryPolicy"
  expect (durationValue retry.initial_interval == some (1, 2) &&
      durationValue retry.maximum_interval == some (5, 6) &&
      retry.backoff_coefficient == 2.5 && retry.maximum_attempts == 7 &&
      retry.non_retryable_error_types == #["Fatal"])
    "configured Start changed its RetryPolicy"
  expect (request.cron_schedule == "0 12 * * *" &&
      request.workflow_start_delay.isNone)
    "configured Start changed its cron or delay policy"

  let some header := request.header
    | fail "configured Start omitted its Header"
  let some trace := header.fields.get? "trace"
    | fail "configured Start omitted its Header value"
  expect ((← payloadString trace "Header value") == "trace-value")
    "configured Start changed its Header"
  let some memo := request.memo
    | fail "configured Start omitted its Memo"
  let some note := memo.fields.get? "note"
    | fail "configured Start omitted its Memo value"
  expect ((← payloadString note "Memo value") == "memo-value" &&
      memo.fields.size == 1)
    "configured Start changed its Memo"
  let some searchAttributes := request.search_attributes
    | fail "configured Start omitted its Search Attributes"
  let some tenant := searchAttributes.indexed_fields.get? "Tenant"
    | fail "configured Start omitted its Search Attribute value"
  let tenantValue := { tenant with
    metadata := tenant.metadata.erase "type"
  }
  expect ((← payloadString tenantValue "Search Attribute") == "tenant-value" &&
      tenant.metadata.get? "type" == some "Keyword".toUTF8 &&
      searchAttributes.indexed_fields.size == 1)
    "configured Start changed its Search Attributes"

  let some callback := request.completion_callbacks[0]?
    | fail "configured Start omitted its completion callback"
  match callback.variant with
  | some (.nexus nexus) =>
      expect (nexus.url == "https://callbacks.example.test/complete" &&
          nexus.header.get? "x-test" == some "callback" &&
          callback.links.size == 1)
        "configured Start changed its completion callback"
  | _ => fail "configured Start changed its completion callback family"
  match callback.links[0]!.variant with
  | some (.workflow linked) =>
      expect (linked.workflow_id == "callback-linked-workflow" &&
          linked.run_id == "callback-linked-run")
        "configured Start changed its callback Link"
  | _ => fail "configured Start changed its callback Link family"
  let some metadata := request.user_metadata
    | fail "configured Start omitted its user metadata"
  let some summary := metadata.summary
    | fail "configured Start omitted its user summary"
  let some details := metadata.details
    | fail "configured Start omitted its user details"
  expect ((← payloadString summary "user summary") == "summary" &&
      (← payloadString details "user details") == "details")
    "configured Start changed its user metadata"
  expect (request.links.size == 1)
    "configured Start retained a Link duplicated by its Nexus callback"
  let some link := request.links[0]?
    | fail "configured Start omitted its Link"
  match link.variant with
  | some (.workflow linked) =>
      expect (linked.«namespace» == "payments" &&
          linked.workflow_id == "linked-workflow" &&
          linked.run_id == "linked-run" && linked.reason == "origin")
        "configured Start changed its Link"
  | _ => fail "configured Start changed its Link family"
  let some versioning := request.versioning_override
    | fail "configured Start omitted its VersioningOverride"
  match versioning.override with
  | some (.auto_upgrade true) => pure ()
  | _ => fail "configured Start changed its VersioningOverride"
  let some priority := request.priority
    | fail "configured Start omitted its Priority"
  expect (priority.priority_key == 2 &&
      priority.fairness_key == "tenant-a" &&
      priority.fairness_weight == 1.5)
    "configured Start changed its Priority"
  expect request.time_skipping_config.isNone
    "configured Start enabled unsupported time skipping"

  let delayed := requests[1]!
  expect (durationValue delayed.workflow_start_delay == some (9, 4) &&
      delayed.cron_schedule.isEmpty)
    "Start Delay did not cross the typed Client boundary"
  let some normalizedRetry := requests[2]!.retry_policy
    | fail "RetryPolicy default normalization omitted the policy"
  expect (durationValue normalizedRetry.initial_interval == some (1, 0) &&
      durationValue normalizedRetry.maximum_interval == some (100, 0) &&
      normalizedRetry.backoff_coefficient == 2.0 &&
      normalizedRetry.maximum_attempts == 1)
    "RetryPolicy defaults were not frozen before exact Start"
  expect ((← ids.calls.get) == 3 && (← sleeps.get) == 0)
    "configured Starts changed request-ID or retry effects"

private def testTypedExecute : IO Unit := do
  let expected : RunResult := { summary := "processed-41" }
  let h ← harness [started "run-result" "workflow-result"] [{
    event := some (.completed {
      result := resultCodec.encode expected
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let ids ← generator ["execute-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let cancellation ← Temporal.Cancellation.create
  match ← client.executeWorkflow workflow { name := "batch", count := 41 } {
      workflowId := "workflow-result"
    } cancellation with
  | .ok (.finished (.completed actual)) =>
      expect (actual == expected) "executeWorkflow changed the typed result"
  | .ok (.finished _) => fail "executeWorkflow returned the wrong close outcome"
  | .ok (.uncertainStart _) => fail "successful execute became uncertain"
  | .error error => fail s!"typed execute failed: {repr error}"

  let captured ← h.captured.get
  expect (captured.starts.size == 1 && captured.closeRequests.size == 1)
    "executeWorkflow did not compose exactly one Start and result poll"
  match captured.closeRequests[0]!.execution with
  | some execution =>
      expect (execution.workflow_id == "workflow-result" &&
          execution.run_id == "run-result")
        "executeWorkflow polled a different execution than Start returned"
  | none => fail "executeWorkflow close poll omitted execution identity"
  let some observedCancellation := captured.closeCancellations[0]?
    | fail "executeWorkflow omitted result cancellation"
  expect (← Temporal.Cancellation.same observedCancellation cancellation)
    "executeWorkflow substituted the result cancellation capability"

private def testValidationBeforeEffects : IO Unit := do
  let h ← harness []
  let ids ← generator ["must-not-be-used"]
  let sleeps ← IO.mkRef 0
  match Client.ofService h.service
      { config with temporalNamespace := " " }
      ids.generator (effects sleeps) with
  | .error (.invalidField .temporalNamespace _) => pure ()
  | .error error => fail s!"invalid Config returned {repr error}"
  | .ok _ => fail "invalid Client Config was accepted"

  let client ← makeClient h ids (effects sleeps)
  let invalidDefinitions : Array
      (WorkflowDefinition LaunchInput RunResult × WorkflowOptions) := #[
    ({ workflow with name := "" }, { workflowId := "workflow-1" }),
    (workflow, { workflowId := "\u0000bad" }),
    (workflow, { workflowId := "workflow-1", taskQueue := some " " })
  ]
  for (definition, options) in invalidDefinitions do
    match ← client.startWorkflow definition { name := "x", count := 1 }
        options with
    | .error (.invalidField _ _) => pure ()
    | .error error => fail s!"invalid Workflow options returned {repr error}"
    | .ok _ => fail "invalid Workflow options reached exact Start"

  let invalidOptions : Array WorkflowOptions := #[
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration (-1)) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 0) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 3_153_600_001) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 3_153_600_000 1) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 10)
      workflowRunTimeout := some (duration 11) },
    { workflowId := "workflow-1"
      workflowRunTimeout := some (duration 10)
      workflowTaskTimeout := some (duration 11) },
    { workflowId := "workflow-1"
      workflowTaskTimeout := some (duration 120 1) },
    { workflowId := "workflow-1"
      workflowTaskTimeout := some (duration 121) },
    { workflowId := "workflow-1"
      retryPolicy := some { backoff_coefficient := 0.5 } },
    { workflowId := "workflow-1"
      retryPolicy := some { maximum_attempts := 0 } },
    { workflowId := "workflow-1"
      retryPolicy := some { maximum_attempts := -1 } },
    { workflowId := "workflow-1"
      retryPolicy := some {
        initial_interval := some (duration 5)
        maximum_interval := some (duration 4)
      } },
    { workflowId := "workflow-1"
      retryPolicy := some {
        maximum_interval := some (duration 0 500_000_000)
      } },
    { workflowId := "workflow-1"
      retryPolicy := some {
        initial_interval := some (duration (-1))
        backoff_coefficient := 0.5
        maximum_attempts := 1
      } },
    { workflowId := "workflow-1"
      retryPolicy := some {
        non_retryable_error_types := #["TemporalTimeout:bogus"]
      } },
    { workflowId := "workflow-1"
      cronSchedule := "0 12 * * *"
      workflowStartDelay := some (duration 1) },
    { workflowId := "workflow-1"
      priority := some { priority_key := -1 } },
    { workflowId := "workflow-1"
      priority := some {
        fairness_key := String.ofList (List.replicate 65 'a')
      } },
    { workflowId := "workflow-1"
      priority := some { fairness_weight := -1.0
      } },
    { workflowId := "workflow-1"
      completionCallbacks := #[{
        variant := some (.nexus {
          url := "https://callbacks.example.test/collision"
          header := (Std.HashMap.emptyWithCapacity 2)
            |>.insert "X-Test" "one"
            |>.insert "x-test" "two"
        })
      }] },
    { workflowId := "workflow-1"
      completionCallbacks := #[{}] },
    { workflowId := "workflow-1"
      searchAttributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
          "Tenant" (Temporal.Payloads.stringPayload "tenant-value")
      } },
    { workflowId := "workflow-1"
      searchAttributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert "Tenant" {
          configuredSearchAttributePayload with
          metadata := configuredSearchAttributePayload.metadata.insert
            "type" "Bogus".toUTF8
        }
      } },
    { workflowId := "workflow-1"
      versioningOverride := some {} },
    { workflowId := "workflow-1"
      versioningOverride := some {
        behavior := .VERSIONING_BEHAVIOR_PINNED
      } },
    { workflowId := "workflow-1"
      versioningOverride := some {
        override := some (.one_time {})
      } }
  ]
  for options in invalidOptions do
    match ← client.startWorkflow workflow { name := "x", count := 1 }
        options with
    | .error (.invalidWorkflowOptions _) => pure ()
    | .error error => fail s!"invalid typed Start returned {repr error}"
    | .ok _ => fail "invalid typed Start reached exact Start"
  let acceptedOptions : Array WorkflowOptions := #[
    { workflowId := "workflow-1"
      priority := some {
        fairness_key := "tab\tkey"
        fairness_weight := 1.0
      } },
    { workflowId := "workflow-1"
      retryPolicy := some {
        backoff_coefficient := 1.0
        maximum_attempts := 1
        non_retryable_error_types :=
          #["TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE"]
      } }
  ]
  for options in acceptedOptions do
    match options.validate with
    | .ok () => pure ()
    | .error error =>
        fail s!"valid Workflow options were rejected: {repr error}"
  expect ((← ids.calls.get) == 0 && (← h.captured.get).starts.isEmpty &&
      (← sleeps.get) == 0)
    "validation ran request-ID or service effects"

  let invalidIds ← generator ["bad\u0000request"]
  let invalidIdClient ← makeClient h invalidIds (effects sleeps)
  match ← invalidIdClient.startWorkflow workflow { name := "x", count := 1 } {
      workflowId := "workflow-1"
    } with
  | .error (.invalidField .requestId _) => pure ()
  | .error error => fail s!"unsafe request ID returned {repr error}"
  | .ok _ => fail "unsafe generated request ID reached exact Start"
  expect ((← h.captured.get).starts.isEmpty)
    "unsafe generated request ID issued an RPC"

private def unavailable : ClientError :=
  .transport (.rpc (Grpc.Status.error .unavailable "retry"))

private def testUncertainStartPropagation : IO Unit := do
  let h ← harness [.error unavailable, .error unavailable, .error unavailable]
  let ids ← generator ["stable-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps 3)
  let cancellation ← Temporal.Cancellation.create
  let retained ← match ← client.executeWorkflow workflow
      { name := "uncertain", count := 9 }
      { configuredWorkflowOptions with
        workflowId := "workflow-uncertain" } cancellation with
    | .ok (.uncertainStart request) => pure request
    | .ok (.finished _) => fail "ambiguous Start fabricated a Workflow result"
    | .error error => fail s!"ambiguous Start escaped as {repr error}"
  expect (retained.request_id == "stable-request" &&
      retained.workflow_id == "workflow-uncertain")
    "uncertain Start did not return immutable replay custody"
  let captured ← h.captured.get
  expect (captured.starts.size == 3 && captured.closeRequests.isEmpty)
    "uncertain execute polled a result or changed its retry bound"
  let expectedBytes ← encodeStart retained
  for request in captured.starts do
    expect ((← encodeStart request) == expectedBytes)
      "exact Start retry changed the immutable request"
  expect ((← ids.calls.get) == 1 && (← sleeps.get) == 2)
    "exact Start ambiguity regenerated the request ID or changed retry delays"

private def testExistingHandle : IO Unit := do
  let h ← harness []
  let ids ← generator ["unused"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let handle ← match client.getWorkflowHandle
      "workflow-existing" "run-existing" resultCodec with
    | .ok handle => pure handle
    | .error error => fail s!"existing handle failed: {repr error}"
  expect (handle.identity.temporalNamespace == "payments" &&
      handle.identity.workflowId == "workflow-existing" &&
      handle.identity.runId == "run-existing")
    "existing handle changed explicit identity"
  match ← handle.signal "poke" "existing-request"
      { summary := "payload" } resultCodec with
  | .ok () => pure ()
  | .error error => fail s!"existing handle Signal failed: {repr error}"
  let captured ← h.captured.get
  let some signal := captured.signals[0]?
    | fail "existing handle did not retain the fake service"
  expect (signal.«namespace» == "payments" &&
      signal.workflow_execution.map (·.workflow_id) ==
        some "workflow-existing" &&
      signal.workflow_execution.map (·.run_id) == some "run-existing" &&
      signal.identity == "lean-client@test" &&
      signal.request_id == "existing-request")
    "existing handle did not retain Client namespace/identity defaults"
  match client.getWorkflowHandle "workflow-existing" " " resultCodec with
  | .error (.handle (.invalidIdentity .runId _)) => pure ()
  | .error error => fail s!"invalid existing handle returned {repr error}"
  | .ok _ => fail "invalid explicit run identity produced a handle"
  expect ((← ids.calls.get) == 0 && (← sleeps.get) == 0 &&
      captured.starts.isEmpty)
    "existing handle construction invoked Start effects"

def run : IO Unit := do
  testRequestConstructionAndDefaults
  testConfiguredWorkflowOptions
  testTypedExecute
  testValidationBeforeEffects
  testUncertainStartPropagation
  testExistingHandle
  IO.println "Temporal high-level Client tests passed"

end Temporal.Test.ClientFacade

def main : IO Unit :=
  Temporal.Test.ClientFacade.run
