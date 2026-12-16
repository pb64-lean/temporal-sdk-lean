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

private structure WakeSignal where
  reason : String
  urgency : Int
deriving BEq, Repr

private structure AdjustInput where
  delta : Int
  reason : String
deriving BEq, Repr

private structure AdjustResult where
  total : Int
  receipt : String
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

private def wakeSignalCodec : Temporal.Payloads.Codec WakeSignal := {
  encode := fun signal => {
    payloads := #[
      Temporal.Payloads.stringPayload signal.reason,
      Temporal.Payloads.integerPayload signal.urgency
    ]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 2 then
      throw (.payloadCount "Wake signal" 2 payloads.payloads.size)
    pure {
      reason := ← Temporal.Payloads.stringAt payloads.payloads 0 "reason"
      urgency := ← Temporal.Payloads.integerAt payloads.payloads 1 "urgency"
    }
}

private def adjustInputCodec : Temporal.Payloads.Codec AdjustInput := {
  encode := fun input => {
    payloads := #[
      Temporal.Payloads.integerPayload input.delta,
      Temporal.Payloads.stringPayload input.reason
    ]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 2 then
      throw (.payloadCount "Adjust input" 2 payloads.payloads.size)
    pure {
      delta := ← Temporal.Payloads.integerAt payloads.payloads 0 "delta"
      reason := ← Temporal.Payloads.stringAt payloads.payloads 1 "reason"
    }
}

private def adjustResultCodec : Temporal.Payloads.Codec AdjustResult := {
  encode := fun result => {
    payloads := #[
      Temporal.Payloads.integerPayload result.total,
      Temporal.Payloads.stringPayload result.receipt
    ]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 2 then
      throw (.payloadCount "Adjust result" 2 payloads.payloads.size)
    pure {
      total := ← Temporal.Payloads.integerAt payloads.payloads 0 "total"
      receipt := ← Temporal.Payloads.stringAt payloads.payloads 1 "receipt"
    }
}

private def workflow : Temporal.Workflow.Definition LaunchInput RunResult := {
  name := "ExampleWorkflow"
  inputCodec
  resultCodec
}

private def workflowEnvelopeStage : Temporal.PayloadCodec.Stage := {
  name := "workflow-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "W".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "W".toUTF8 do
      throw "Workflow envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def encodedWorkflow :
    Temporal.Workflow.Definition LaunchInput RunResult := {
  workflow with
  payloadCodecs := match Temporal.PayloadCodec.Chain.create
      #[workflowEnvelopeStage] with
    | .ok chain => chain
    | .error _ => .empty
}

private def adjustUpdate :
    Temporal.WorkflowHandle.UpdateDefinition AdjustInput AdjustResult := {
  name := "AdjustBalance"
  inputCodec := adjustInputCodec
  outputCodec := adjustResultCodec
}

private def adjustUpdateOptions : Temporal.WorkflowHandle.UpdateOptions := {
  updateId := "adjust-update-1"
  requestId := "adjust-request-1"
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
    |>.insert "null" (Temporal.Payloads.jsonPayload "null")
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

private def configuredTimeSkipping : TimeSkippingConfig := {
  enabled := true
  fast_forward_config := some {
    id := "fast-forward-start"
    duration := some (duration 30 4)
  }
  disable_propagation := true
  max_session_skip_count := 5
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
  timeSkippingConfig := some configuredTimeSkipping
}

private def configuredSignalWithStartOptions : SignalWithStartOptions := {
  workflowId := "workflow-sws-configured"
  taskQueue := some "payments-sws-configured"
  workflowExecutionTimeout := some (duration 60 1)
  workflowRunTimeout := some (duration 50 2)
  workflowTaskTimeout := some (duration 10 3)
  retryPolicy := some configuredRetryPolicy
  cronSchedule := "0 12 * * *"
  memo := some configuredMemo
  searchAttributes := some configuredSearchAttributes
  header := some configuredHeader
  userMetadata := some configuredUserMetadata
  links := #[configuredCallbackLink, configuredLink]
  versioningOverride := some configuredVersioningOverride
  priority := some configuredPriority
  timeSkippingConfig := some configuredTimeSkipping
}

private def configuredUpdateWithStartOptions : UpdateWithStartOptions := {
  workflowId := "workflow-uws-existing"
  workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictUseExisting
  workflowIdReusePolicy := Temporal.Proto.workflowIdReuseAllowDuplicate
  taskQueue := some "payments-uws-configured"
  workflowExecutionTimeout := some (duration 60 1)
  workflowRunTimeout := some (duration 50 2)
  workflowTaskTimeout := some (duration 10 3)
  retryPolicy := some configuredRetryPolicy
  memo := some configuredMemo
  searchAttributes := some configuredSearchAttributes
  header := some configuredHeader
  completionCallbacks := #[configuredCallback]
  userMetadata := some configuredUserMetadata
  links := #[configuredCallbackLink, configuredLink]
  versioningOverride := some configuredVersioningOverride
  onConflictOptions := some {
    attach_request_id := true
    attach_completion_callbacks := true
    attach_links := true
  }
  priority := some configuredPriority
  timeSkippingConfig := some configuredTimeSkipping
}

private def config : Config := {
  temporalNamespace := "payments"
  defaultTaskQueue := "payments-default"
  identity := "lean-client@test"
}

private structure Captured where
  starts : Array StartRequest := #[]
  signalWithStarts : Array SignalWithStartRequest := #[]
  updates : Array Temporal.WorkflowClient.UpdateRequest := #[]
  updateWithStarts : Array UpdateWithStartRequest := #[]
  updateWithStartCancellations : Array Grpc.Cancellation := #[]
  pollUpdates : Array Temporal.WorkflowClient.PollUpdateRequest := #[]
  pollUpdateCancellations : Array Grpc.Cancellation := #[]
  closeRequests : Array Temporal.WorkflowClient.HistoryRequest := #[]
  closeCancellations : Array Grpc.Cancellation := #[]
  signals : Array Temporal.WorkflowClient.SignalRequest := #[]
  cancelRequests : Array Temporal.WorkflowClient.CancelRequest := #[]
  descriptions : Array Temporal.WorkflowClient.DescribeRequest := #[]
  createdDeployments : Array
    Temporal.WorkflowClient.CreateWorkerDeploymentRequest := #[]
  describedDeployments : Array
    Temporal.WorkflowClient.DescribeWorkerDeploymentRequest := #[]
  listedDeployments : Array
    Temporal.WorkflowClient.ListWorkerDeploymentsRequest := #[]
  currentVersions : Array
    Temporal.WorkflowClient.SetWorkerDeploymentCurrentVersionRequest := #[]
  rampingVersions : Array
    Temporal.WorkflowClient.SetWorkerDeploymentRampingVersionRequest := #[]
  createdVersions : Array
    Temporal.WorkflowClient.CreateWorkerDeploymentVersionRequest := #[]
  describedVersions : Array
    Temporal.WorkflowClient.DescribeWorkerDeploymentVersionRequest := #[]
  deletedVersions : Array
    Temporal.WorkflowClient.DeleteWorkerDeploymentVersionRequest := #[]
  deletedDeployments : Array
    Temporal.WorkflowClient.DeleteWorkerDeploymentRequest := #[]

private structure Harness where
  captured : IO.Ref Captured
  startResults : IO.Ref
    (List (Except ClientError Temporal.WorkflowClient.StartOutcome))
  signalWithStartResults : IO.Ref
    (List (Except ClientError Temporal.WorkflowClient.SignalWithStartOutcome))
  updateWithStartResults : IO.Ref
    (List (Except UpdateWithStartError
      Temporal.WorkflowClient.UpdateWithStartOutcome))
  pollUpdateResults : IO.Ref
    (List (Except Temporal.WorkflowClient.UpdateError
      Temporal.WorkflowClient.UpdateObservation))
  closePages : IO.Ref (List Temporal.WorkflowClient.ClosePage)
  descriptionResults : IO.Ref
    (List (Except ClientError Temporal.WorkflowClient.Description))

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
  describeDetailed := fun request => do
    harness.captured.modify fun captured =>
      { captured with descriptions := captured.descriptions.push request }
    match ← harness.descriptionResults.get with
    | [] => fail "fake service ran out of detailed Describe results"
    | result :: rest =>
        harness.descriptionResults.set rest
        pure result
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
  signalWithStart := fun request => do
    harness.captured.modify fun captured =>
      { captured with
        signalWithStarts := captured.signalWithStarts.push request
      }
    match ← harness.signalWithStartResults.get with
    | [] => fail "fake service ran out of Signal-With-Start results"
    | result :: rest =>
        harness.signalWithStartResults.set rest
        pure result
  createWorkerDeployment := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with createdDeployments := captured.createdDeployments.push request }
    pure (.ok { conflict_token := "create-token".toUTF8 })
  describeWorkerDeployment := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with describedDeployments := captured.describedDeployments.push request }
    pure (.ok { conflict_token := "describe-token".toUTF8 })
  listWorkerDeployments := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with listedDeployments := captured.listedDeployments.push request }
    pure (.ok { next_page_token := "next-token".toUTF8 })
  setWorkerDeploymentCurrentVersion := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with currentVersions := captured.currentVersions.push request }
    pure (.ok { conflict_token := "current-token".toUTF8 })
  setWorkerDeploymentRampingVersion := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with rampingVersions := captured.rampingVersions.push request }
    pure (.ok { conflict_token := "ramping-token".toUTF8 })
  createWorkerDeploymentVersion := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with createdVersions := captured.createdVersions.push request }
    pure (.ok ())
  describeWorkerDeploymentVersion := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with describedVersions := captured.describedVersions.push request }
    pure (.ok {})
  deleteWorkerDeploymentVersion := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with deletedVersions := captured.deletedVersions.push request }
    pure (.ok ())
  deleteWorkerDeployment := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with deletedDeployments := captured.deletedDeployments.push request }
    pure (.ok ())
  updateWorkflowExecution := fun _ request => do
    harness.captured.modify fun captured =>
      { captured with updates := captured.updates.push request }
    pure (.error (.client (.transport .channelClosed)))
  executeUpdateWithStart := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      updateWithStarts := captured.updateWithStarts.push request
      updateWithStartCancellations :=
        captured.updateWithStartCancellations.push cancellation
    }
    match ← harness.updateWithStartResults.get with
    | [] => fail "fake service ran out of Update-With-Start results"
    | result :: rest =>
        harness.updateWithStartResults.set rest
        pure result
  pollWorkflowExecutionUpdate := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      pollUpdates := captured.pollUpdates.push request
      pollUpdateCancellations :=
        captured.pollUpdateCancellations.push cancellation
    }
    match ← harness.pollUpdateResults.get with
    | [] => fail "fake service ran out of Poll Update results"
    | result :: rest =>
        harness.pollUpdateResults.set rest
        pure result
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
    (closePages : List Temporal.WorkflowClient.ClosePage := [])
    (signalWithStartResults :
      List (Except ClientError Temporal.WorkflowClient.SignalWithStartOutcome) :=
        [])
    (updateWithStartResults :
      List (Except UpdateWithStartError
        Temporal.WorkflowClient.UpdateWithStartOutcome) := [])
    (pollUpdateResults :
      List (Except Temporal.WorkflowClient.UpdateError
        Temporal.WorkflowClient.UpdateObservation) := [])
    (descriptionResults :
      List (Except ClientError Temporal.WorkflowClient.Description) := []) :
    IO Harness := do
  pure {
    captured := ← IO.mkRef {}
    startResults := ← IO.mkRef startResults
    signalWithStartResults := ← IO.mkRef signalWithStartResults
    updateWithStartResults := ← IO.mkRef updateWithStartResults
    pollUpdateResults := ← IO.mkRef pollUpdateResults
    closePages := ← IO.mkRef closePages
    descriptionResults := ← IO.mkRef descriptionResults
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

private def signalWithStartSucceeded
    (runId workflowId : String)
    (firstExecutionRunId : String := "")
    (disposition : Temporal.WorkflowClient.StartDisposition :=
      .freshlyStarted)
    (signalLink : Option Link := none) :
    Except ClientError Temporal.WorkflowClient.SignalWithStartOutcome :=
  .ok {
    workflowId
    runId
    firstExecutionRunId
    disposition
    signalLink
  }

private def updateWithStartSucceeded
    (workflowId runId updateId : String)
    (stage : Temporal.WorkflowClient.UpdateStage)
    (outcome : Option Temporal.WorkflowClient.UpdateOutcome := none)
    (firstExecutionRunId : String := "")
    (disposition : Temporal.WorkflowClient.StartDisposition :=
      .freshlyStarted)
    (status : Int32 :=
      Temporal.Proto.workflowExecutionStatusRunning.toInt32)
    (startLink : Option Link := none)
    (updateLink : Option Link := none) :
    Except UpdateWithStartError
      Temporal.WorkflowClient.UpdateWithStartOutcome :=
  .ok {
    start := {
      workflowId
      runId
      firstExecutionRunId
      disposition
      status
    }
    update := {
      reference := {
        execution := { workflowId, runId }
        updateId
      }
      stage
      outcome
    }
    startLink
    updateLink
  }

private def completedUpdateObservation
    (workflowId runId updateId : String) (result : AdjustResult) :
    Except Temporal.WorkflowClient.UpdateError
      Temporal.WorkflowClient.UpdateObservation :=
  .ok {
    reference := {
      execution := { workflowId, runId }
      updateId
    }
    stage := .completed
    outcome := some (.succeeded (adjustResultCodec.encode result))
  }

private def encodeStart (request : StartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
        request with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode captured Start request"

private def encodeSignalWithStart
    (request : SignalWithStartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest.encode
        request with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode captured Signal-With-Start request"

private def encodeUpdateWithStart
    (request : UpdateWithStartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.ExecuteMultiOperationRequest.encode
        request with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode captured Update-With-Start request"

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
  match ← firstHandle.result (← Grpc.Cancellation.create) with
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

private def testWorkflowPayloadCodecs : IO Unit := do
  let encodedResult ← match encodedWorkflow.resultConverter.encode {
      summary := "encoded-result"
    } with
  | .ok payloads => pure payloads
  | .error error => fail s!"Workflow test result encoding failed: {repr error}"
  let h ← harness [started "encoded-run" "encoded-workflow"] [{
    event := some (.completed {
      result := encodedResult
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let ids ← generator ["encoded-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let handle ← match ← client.startWorkflow encodedWorkflow {
      name := "encoded-input", count := 3
    } { workflowId := "encoded-workflow" } with
  | .ok (.confirmed handle) => pure handle
  | .ok (.uncertain _) => fail "payload-codec Start became uncertain"
  | .error error => fail s!"payload-codec Start failed: {repr error}"
  let captured ← h.captured.get
  let some request := captured.starts[0]?
    | fail "payload-codec Start was not issued"
  let some encodedInput := request.input
    | fail "payload-codec Start omitted input"
  expect (encodedInput.payloads.all fun payload =>
      payload.data.extract 0 1 == "W".toUTF8)
    "typed Workflow Start bypassed its payload-codec chain"
  match ← handle.result (← Grpc.Cancellation.create) with
  | .ok (.completed result) =>
      expect (result.summary == "encoded-result")
        "Workflow handle bypassed reverse payload-codec decoding"
  | .ok _ => fail "payload-codec Workflow returned the wrong outcome"
  | .error error => fail s!"payload-codec Workflow result failed: {repr error}"

private def testConfiguredWorkflowOptions : IO Unit := do
  let h ← harness [started "run-configured" "workflow-configured",
    started "run-delayed" "workflow-delayed",
    started "run-retry-defaults" "workflow-retry-defaults",
    started "run-long-retry-default" "workflow-long-retry-default"]
  let ids ← generator
    ["configured-request", "delayed-request", "retry-defaults-request",
      "long-retry-default-request"]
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
  match ← client.startWorkflow workflow input {
      workflowId := "workflow-long-retry-default"
      retryPolicy := some {
        initial_interval := some (duration 6_311_520_000)
        maximum_attempts := 1
      }
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "long RetryPolicy Start became uncertain"
  | .error error => fail s!"long RetryPolicy Start failed: {repr error}"

  let requests := (← h.captured.get).starts
  expect (requests.size == 4)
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
  let some timeSkipping := request.time_skipping_config
    | fail "configured Start omitted TimeSkippingConfig"
  let some fastForward := timeSkipping.fast_forward_config
    | fail "configured Start omitted FastForwardConfig"
  expect (timeSkipping.enabled && timeSkipping.disable_propagation &&
      timeSkipping.max_session_skip_count == 5 &&
      fastForward.id == "fast-forward-start" &&
      durationValue fastForward.duration == some (30, 4))
    "configured Start changed TimeSkippingConfig"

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
  let some longRetry := requests[3]!.retry_policy
    | fail "long RetryPolicy default normalization omitted the policy"
  expect (durationValue longRetry.initial_interval ==
        some (6_311_520_000, 0) &&
      durationValue longRetry.maximum_interval ==
        some (315_576_000_000, 0))
    "long RetryPolicy default maximum used a noncanonical duration cap"
  expect ((← ids.calls.get) == 4 && (← sleeps.get) == 0)
    "configured Starts changed request-ID or retry effects"

private def testSignalWithStartConstructionAndConfirmation : IO Unit := do
  let h ← harness [] (signalWithStartResults := [
    signalWithStartSucceeded
      "run-sws-fresh" "workflow-sws-configured" "run-sws-fresh"
      .freshlyStarted (some configuredLink),
    signalWithStartSucceeded
      "run-sws-existing" "workflow-sws-existing" "run-sws-first"
      .existingOrDeduplicated (some configuredCallbackLink)
  ])
  let ids ← generator ["sws-request-fresh", "sws-request-existing"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let workflowInput : LaunchInput := { name := "typed-workflow", count := 17 }
  let signalInput : WakeSignal := { reason := "release", urgency := 9 }

  let fresh ← match ← client.signalWithStartWorkflow workflow workflowInput
      "wake" signalInput wakeSignalCodec configuredSignalWithStartOptions with
    | .ok (.confirmed confirmation) => pure confirmation
    | .ok (.uncertain _) =>
        fail "successful fresh Signal-With-Start became uncertain"
    | .error error =>
        fail s!"configured fresh Signal-With-Start failed: {repr error}"
  let existing ← match ← client.signalWithStartWorkflow workflow
      { name := "existing-workflow", count := 4 }
      "wake-existing" { reason := "nudge", urgency := 2 } wakeSignalCodec {
        workflowId := "workflow-sws-existing"
        workflowStartDelay := some (duration 9 4)
      } with
    | .ok (.confirmed confirmation) => pure confirmation
    | .ok (.uncertain _) =>
        fail "successful existing Signal-With-Start became uncertain"
    | .error error =>
        fail s!"existing Signal-With-Start failed: {repr error}"

  expect (fresh.handle.identity.temporalNamespace == "payments" &&
      fresh.handle.identity.workflowId == "workflow-sws-configured" &&
      fresh.handle.identity.runId == "run-sws-fresh" &&
      fresh.disposition == .freshlyStarted &&
      fresh.firstExecutionRunId == "run-sws-fresh")
    "fresh Signal-With-Start changed its exact-run confirmation"
  expect (existing.handle.identity.temporalNamespace == "payments" &&
      existing.handle.identity.workflowId == "workflow-sws-existing" &&
      existing.handle.identity.runId == "run-sws-existing" &&
      existing.disposition == .existingOrDeduplicated &&
      existing.firstExecutionRunId == "run-sws-first")
    "existing Signal-With-Start changed its exact-run confirmation"
  match fresh.signalLink with
  | some link => match link.variant with
    | some (.workflow linked) =>
        expect (linked.workflow_id == "linked-workflow" &&
            linked.run_id == "linked-run")
          "fresh Signal-With-Start changed its signal backlink"
    | _ => fail "fresh Signal-With-Start changed its signal backlink family"
  | none => fail "fresh Signal-With-Start omitted its signal backlink"
  match existing.signalLink with
  | some link => match link.variant with
    | some (.workflow linked) =>
        expect (linked.workflow_id == "callback-linked-workflow" &&
            linked.run_id == "callback-linked-run")
          "existing Signal-With-Start changed its signal backlink"
    | _ => fail "existing Signal-With-Start changed its signal backlink family"
  | none => fail "existing Signal-With-Start omitted its signal backlink"

  let atomicCapture ← h.captured.get
  expect (atomicCapture.signalWithStarts.size == 2 &&
      atomicCapture.starts.isEmpty && atomicCapture.signals.isEmpty)
    "typed Signal-With-Start decomposed its atomic service operation"
  let configured := atomicCapture.signalWithStarts[0]!
  expect (configured.«namespace» == "payments" &&
      configured.workflow_id == "workflow-sws-configured" &&
      configured.workflow_type.map (·.name) == some "ExampleWorkflow" &&
      configured.identity == "lean-client@test" &&
      configured.request_id == "sws-request-fresh" &&
      configured.signal_name == "wake")
    "Signal-With-Start lost Client, Workflow, or Signal identity"
  match configured.task_queue with
  | some taskQueue =>
      expect (taskQueue.name == "payments-sws-configured" &&
          taskQueue.normal_name.isEmpty &&
          taskQueue.kind == Temporal.Proto.taskQueueKindNormal)
        "Signal-With-Start changed its configured normal task queue"
  | none => fail "Signal-With-Start omitted its configured task queue"
  match configured.input with
  | some payloads => match inputCodec.decode payloads with
    | .ok decoded =>
        expect (decoded == workflowInput)
          "Signal-With-Start changed typed Workflow input"
    | .error error =>
        fail s!"Signal-With-Start Workflow input did not decode: {repr error}"
  | none => fail "Signal-With-Start omitted typed Workflow input"
  match configured.signal_input with
  | some payloads => match wakeSignalCodec.decode payloads with
    | .ok decoded =>
        expect (decoded == signalInput)
          "Signal-With-Start changed independently typed Signal input"
    | .error error =>
        fail s!"Signal-With-Start Signal input did not decode: {repr error}"
  | none => fail "Signal-With-Start omitted typed Signal input"
  expect (configured.workflow_id_reuse_policy ==
        Temporal.Proto.workflowIdReuseAllowDuplicate &&
      configured.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictUseExisting)
    "Signal-With-Start did not pin atomic closed/running-ID policies"
  expect (durationValue configured.workflow_execution_timeout ==
        some (60, 1) &&
      durationValue configured.workflow_run_timeout == some (50, 2) &&
      durationValue configured.workflow_task_timeout == some (10, 3))
    "Signal-With-Start changed configured Workflow timeouts"
  let some retry := configured.retry_policy
    | fail "Signal-With-Start omitted its configured RetryPolicy"
  expect (durationValue retry.initial_interval == some (1, 2) &&
      durationValue retry.maximum_interval == some (5, 6) &&
      retry.backoff_coefficient == 2.5 && retry.maximum_attempts == 7 &&
      retry.non_retryable_error_types == #["Fatal"])
    "Signal-With-Start changed its configured RetryPolicy"
  expect (configured.cron_schedule == "0 12 * * *" &&
      configured.workflow_start_delay.isNone)
    "Signal-With-Start changed its cron or delay fields"
  let some header := configured.header
    | fail "Signal-With-Start omitted its configured Header"
  let some trace := header.fields.get? "trace"
    | fail "Signal-With-Start omitted its configured Header value"
  expect ((← payloadString trace "Signal-With-Start Header") == "trace-value")
    "Signal-With-Start changed its configured Header"
  let some memo := configured.memo
    | fail "Signal-With-Start omitted its configured Memo"
  let some note := memo.fields.get? "note"
    | fail "Signal-With-Start omitted its configured Memo value"
  expect ((← payloadString note "Signal-With-Start Memo") == "memo-value" &&
      memo.fields.size == 1)
    "Signal-With-Start changed or failed to filter its configured Memo"
  let some searchAttributes := configured.search_attributes
    | fail "Signal-With-Start omitted its configured Search Attributes"
  expect (searchAttributes.indexed_fields.size == 1 &&
      searchAttributes.indexed_fields.contains "Tenant")
    "Signal-With-Start changed or failed to filter Search Attributes"
  let some metadata := configured.user_metadata
    | fail "Signal-With-Start omitted its configured user metadata"
  let some summary := metadata.summary
    | fail "Signal-With-Start omitted its configured user summary"
  expect ((← payloadString summary "Signal-With-Start summary") == "summary")
    "Signal-With-Start changed its configured user metadata"
  expect (configured.links.size == 2)
    "Signal-With-Start dropped a configured start-and-signal Link"
  let some versioning := configured.versioning_override
    | fail "Signal-With-Start omitted its VersioningOverride"
  match versioning.override with
  | some (.auto_upgrade true) => pure ()
  | _ => fail "Signal-With-Start changed its VersioningOverride"
  let some priority := configured.priority
    | fail "Signal-With-Start omitted its configured Priority"
  expect (priority.priority_key == 2 && priority.fairness_key == "tenant-a" &&
      priority.fairness_weight == 1.5)
    "Signal-With-Start changed Priority"
  let some timeSkipping := configured.time_skipping_config
    | fail "Signal-With-Start omitted TimeSkippingConfig"
  let some fastForward := timeSkipping.fast_forward_config
    | fail "Signal-With-Start omitted FastForwardConfig"
  expect (timeSkipping.enabled && timeSkipping.disable_propagation &&
      timeSkipping.max_session_skip_count == 5 &&
      fastForward.id == "fast-forward-start" &&
      durationValue fastForward.duration == some (30, 4))
    "Signal-With-Start changed TimeSkippingConfig"

  let existingRequest := atomicCapture.signalWithStarts[1]!
  expect (existingRequest.workflow_id == "workflow-sws-existing" &&
      existingRequest.request_id == "sws-request-existing" &&
      existingRequest.signal_name == "wake-existing" &&
      existingRequest.task_queue.map (·.name) == some "payments-default" &&
      durationValue existingRequest.workflow_start_delay == some (9, 4) &&
      existingRequest.workflow_id_reuse_policy ==
        Temporal.Proto.workflowIdReuseAllowDuplicate &&
      existingRequest.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictUseExisting)
    "existing-run Signal-With-Start changed defaults or atomic policies"

  match ← fresh.handle.signal "after-fresh" "after-fresh-request"
      { reason := "confirm", urgency := 1 } wakeSignalCodec with
  | .ok () => pure ()
  | .error error =>
      fail s!"fresh Signal-With-Start handle Signal failed: {repr error}"
  match ← existing.handle.signal "after-existing" "after-existing-request"
      { reason := "confirm", urgency := 2 } wakeSignalCodec with
  | .ok () => pure ()
  | .error error =>
      fail s!"existing Signal-With-Start handle Signal failed: {repr error}"
  let handleCapture ← h.captured.get
  expect (handleCapture.signals.size == 2 &&
      handleCapture.signals[0]!.workflow_execution.map (·.run_id) ==
        some "run-sws-fresh" &&
      handleCapture.signals[1]!.workflow_execution.map (·.run_id) ==
        some "run-sws-existing")
    "Signal-With-Start confirmations did not return exact-run handles"
  expect ((← ids.calls.get) == 2 && (← sleeps.get) == 0)
    "Signal-With-Start regenerated IDs or invoked Start retry effects"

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
  let cancellation ← Grpc.Cancellation.create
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
  expect (← Grpc.Cancellation.same observedCancellation cancellation)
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

  match (WorkflowOptions.validate {
      workflowId := "workflow-1"
      retryPolicy := some { maximum_attempts := 0 }
    }) with
  | .ok () => pure ()
  | .error error =>
      fail s!"unlimited Workflow retry policy was rejected: {repr error}"
  for timeout in #[
      duration 3_153_600_001,
      duration 3_153_600_000 1,
      duration 315_576_000_000 999_999_999] do
    match (WorkflowOptions.validate {
        workflowId := "workflow-1"
        workflowExecutionTimeout := some timeout
      }) with
    | .ok () => pure ()
    | .error error =>
        fail s!"canonical long Workflow duration was rejected: {repr error}"

  let invalidOptions : Array WorkflowOptions := #[
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration (-1)) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 0) },
    { workflowId := "workflow-1"
      workflowExecutionTimeout := some (duration 315_576_000_001) },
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
      } },
    { workflowId := "workflow-1"
      versioningOverride := some {
        override := some (.pinned {})
      } },
    { workflowId := "workflow-1"
      versioningOverride := some {
        override := some (.auto_upgrade false)
      } },
    { workflowId := "workflow-1"
      timeSkippingConfig := some { max_session_skip_count := -1 } },
    { workflowId := "workflow-1"
      timeSkippingConfig := some {
        enabled := true
        fast_forward_config := some {
          id := " "
          duration := some (duration 1)
        }
      } },
    { workflowId := "workflow-1"
      timeSkippingConfig := some {
        enabled := false
        fast_forward_config := some {
          id := "fast-forward"
          duration := some (duration 1)
        }
      } },
    { workflowId := "workflow-1"
      timeSkippingConfig := some {
        enabled := true
        fast_forward_config := some {
          id := "fast-forward"
          duration := some (duration 0)
        }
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
      } },
    { workflowId := "workflow-1"
      versioningOverride := some {
        override := some (.one_time {
          target_deployment_version := some {
            deployment_name := "payments"
            build_id := "2026-08-11"
          }
        })
      } }
  ]
  for options in acceptedOptions do
    match options.validate with
    | .ok () => pure ()
    | .error error =>
        fail s!"valid Workflow options were rejected: {repr error}"
  let invalidSignalWithStarts : Array
      (WorkflowDefinition LaunchInput RunResult × String ×
        SignalWithStartOptions) := #[
    ({ workflow with name := "" }, "wake", {
      workflowId := "workflow-sws"
    }),
    (workflow, "", { workflowId := "workflow-sws" }),
    (workflow, "wake", { workflowId := "\u0000bad" }),
    (workflow, "wake", {
      workflowId := "workflow-sws"
      taskQueue := some " "
    }),
    (workflow, "wake", {
      workflowId := "workflow-sws"
      workflowExecutionTimeout := some (duration 0)
    })
  ]
  for (definition, signalName, options) in invalidSignalWithStarts do
    match ← client.signalWithStartWorkflow definition
        { name := "invalid", count := 1 } signalName
        { reason := "invalid", urgency := 1 } wakeSignalCodec options with
    | .error (.invalidField _ _) => pure ()
    | .error (.invalidWorkflowOptions _) => pure ()
    | .error error =>
        fail s!"invalid typed Signal-With-Start returned {repr error}"
    | .ok _ => fail "invalid typed Signal-With-Start reached the service"
  let cancellation ← Grpc.Cancellation.create
  match ← client.startUpdateWithStartWorkflow cancellation workflow
      { name := "invalid", count := 1 } adjustUpdate
      { delta := 1, reason := "invalid" } adjustUpdateOptions {
        workflowId := "workflow-uws-invalid-conflict"
        workflowIdConflictPolicy :=
          _root_.temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED
      } with
  | .error (.invalidUpdateWithStartOptions
      (.unsupportedConflictPolicy 0)) => pure ()
  | .error error =>
      fail s!"invalid Update-With-Start conflict policy returned {repr error}"
  | .ok _ => fail "invalid Update-With-Start conflict policy reached the service"
  match ← client.startUpdateWithStartWorkflow cancellation workflow
      { name := "invalid", count := 1 } adjustUpdate
      { delta := 1, reason := "invalid" } adjustUpdateOptions {
        workflowId := "workflow-uws-invalid-reuse"
        workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
        workflowIdReusePolicy :=
          _root_.temporal.api.enums.v1.WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED
      } with
  | .error (.invalidUpdateWithStartOptions
      (.unsupportedReusePolicy 0)) => pure ()
  | .error error =>
      fail s!"invalid Update-With-Start reuse policy returned {repr error}"
  | .ok _ => fail "invalid Update-With-Start reuse policy reached the service"
  match ← client.startUpdateWithStartWorkflow cancellation workflow
      { name := "invalid", count := 1 } adjustUpdate
      { delta := 1, reason := "invalid" } adjustUpdateOptions {
        workflowId := "workflow-uws-invalid-on-conflict"
        workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
        onConflictOptions := some {}
      } with
  | .error (.invalidUpdateWithStartOptions
      .onConflictOptionsRequireUseExisting) => pure ()
  | .error error =>
      fail s!"invalid Update-With-Start on-conflict options returned {repr error}"
  | .ok _ => fail "invalid Update-With-Start on-conflict options reached the service"
  let validatedCapture ← h.captured.get
  expect ((← ids.calls.get) == 0 && validatedCapture.starts.isEmpty &&
      validatedCapture.signalWithStarts.isEmpty &&
      validatedCapture.updateWithStarts.isEmpty && (← sleeps.get) == 0)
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

  let invalidSignalIds ← generator ["bad\u0000signal-request"]
  let invalidSignalClient ← makeClient h invalidSignalIds (effects sleeps)
  match ← invalidSignalClient.signalWithStartWorkflow workflow
      { name := "x", count := 1 } "wake"
      { reason := "x", urgency := 1 } wakeSignalCodec {
        workflowId := "workflow-sws"
      } with
  | .error (.invalidField .requestId _) => pure ()
  | .error error =>
      fail s!"unsafe Signal-With-Start request ID returned {repr error}"
  | .ok _ =>
      fail "unsafe generated request ID reached Signal-With-Start"
  expect ((← invalidSignalIds.calls.get) == 1 &&
      (← h.captured.get).signalWithStarts.isEmpty)
    "unsafe Signal-With-Start request ID issued an RPC"

private def unavailable : ClientError :=
  .transport (.rpc (Grpc.Status.error .unavailable "retry"))

private def alreadyExists : ClientError :=
  .transport (.rpc (Grpc.Status.error .alreadyExists "existing"))

private def notFound : ClientError :=
  .transport (.rpc (Grpc.Status.error .notFound "not found"))

private def invalidArgument : ClientError :=
  .transport (.rpc (Grpc.Status.error .invalidArgument "definitive"))

private def testUpdateWithStartConstructionAndHandles : IO Unit := do
  let workflowInput : LaunchInput := { name := "compound", count := 17 }
  let updateInput : AdjustInput := { delta := 9, reason := "reconcile" }
  let polledResult : AdjustResult := { total := 109, receipt := "poll-ok" }
  let immediateResult : AdjustResult := {
    total := 209
    receipt := "response-ok"
  }
  let updateOptions : Temporal.WorkflowHandle.UpdateOptions := {
    adjustUpdateOptions with
    header := some configuredHeader
    completionCallbacks := #[configuredCallback]
    links := #[configuredCallbackLink, configuredLink]
  }
  let h ← harness [] (updateWithStartResults := [
    updateWithStartSucceeded "workflow-uws-existing" "run-uws-existing"
      adjustUpdateOptions.updateId .accepted
      (firstExecutionRunId := "run-uws-first")
      (disposition := .existingOrDeduplicated)
      (status := 2)
      (startLink := some configuredCallbackLink)
      (updateLink := some configuredLink),
    updateWithStartSucceeded "workflow-uws-fail" "run-uws-fail"
      adjustUpdateOptions.updateId .completed
      (some (.succeeded (adjustResultCodec.encode immediateResult))),
    updateWithStartSucceeded "workflow-uws-terminate" "run-uws-terminate"
      adjustUpdateOptions.updateId .accepted
  ]) (pollUpdateResults := [
    completedUpdateObservation "workflow-uws-existing" "run-uws-existing"
      adjustUpdateOptions.updateId polledResult
  ])
  let ids ← generator ["start-id-existing", "start-id-fail",
    "start-id-terminate"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let startCancellation ← Grpc.Cancellation.create

  let accepted ← match ← client.startUpdateWithStartWorkflow
      startCancellation workflow workflowInput adjustUpdate updateInput
      updateOptions configuredUpdateWithStartOptions with
    | .ok (.confirmed confirmation) => pure confirmation
    | .ok (.pending _) =>
        fail "accepted Update-With-Start was reported pending"
    | .ok (.committedUnrefined _) =>
        fail "accepted Update-With-Start could not refine its handles"
    | .ok (.uncertain _) =>
        fail "accepted Update-With-Start became uncertain"
    | .error error =>
        fail s!"accepted Update-With-Start failed: {repr error}"
  expect (accepted.workflowHandle.identity.temporalNamespace == "payments" &&
      accepted.workflowHandle.identity.workflowId ==
        "workflow-uws-existing" &&
      accepted.workflowHandle.identity.runId == "run-uws-existing" &&
      accepted.update.handle.identity == accepted.workflowHandle.identity &&
      accepted.update.handle.updateId == adjustUpdateOptions.updateId)
    "Update-With-Start did not construct same-run Workflow and Update handles"
  expect (accepted.update.observation.stage == .accepted &&
      accepted.update.observation.outcome.isNone &&
      accepted.disposition == .existingOrDeduplicated &&
      accepted.status == 2 &&
      accepted.firstExecutionRunId == "run-uws-first" &&
      accepted.startLink.isSome && accepted.updateLink.isSome)
    "accepted Update-With-Start lost typed observation or Start evidence"

  let pollCancellation ← Grpc.Cancellation.create
  match ← accepted.update.handle.poll pollCancellation (some .completed) with
  | .ok observation =>
      expect (observation.stage == .completed)
        "same-run Update poll returned the wrong lifecycle stage"
      match observation.outcome with
      | some (.succeeded result) =>
          expect (result == polledResult)
            "same-run Update poll used the wrong output codec"
      | some (.failed _) => fail "same-run Update poll fabricated a failure"
      | none => fail "completed same-run Update poll omitted its result"
  | .error error => fail s!"same-run Update poll failed: {repr error}"

  let failOptions : UpdateWithStartOptions := {
    configuredUpdateWithStartOptions with
    workflowId := "workflow-uws-fail"
    workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
    workflowIdReusePolicy := Temporal.Proto.workflowIdReuseRejectDuplicate
    onConflictOptions := none
  }
  let completed ← match ← client.startUpdateWithStartWorkflow
      startCancellation workflow workflowInput adjustUpdate updateInput
      updateOptions failOptions .completed with
    | .ok (.confirmed confirmation) => pure confirmation
    | .ok (.pending _) =>
        fail "completed Update-With-Start was reported pending"
    | .ok (.committedUnrefined _) =>
        fail "completed Update-With-Start could not refine its result"
    | .ok (.uncertain _) =>
        fail "completed Update-With-Start became uncertain"
    | .error error =>
        fail s!"completed Update-With-Start failed: {repr error}"
  expect (completed.workflowHandle.identity.runId == "run-uws-fail" &&
      completed.update.handle.identity == completed.workflowHandle.identity)
    "completed Update-With-Start split its exact-run capabilities"
  match completed.update.observation.outcome with
  | some (.succeeded result) =>
      expect (result == immediateResult)
        "completed Update-With-Start used the wrong output codec"
  | some (.failed _) => fail "completed Update-With-Start fabricated a failure"
  | none => fail "completed Update-With-Start omitted its typed result"

  let terminateOptions : UpdateWithStartOptions := {
    configuredUpdateWithStartOptions with
    workflowId := "workflow-uws-terminate"
    workflowIdConflictPolicy :=
      Temporal.Proto.workflowIdConflictTerminateExisting
    workflowIdReusePolicy :=
      Temporal.Proto.workflowIdReuseAllowDuplicateFailedOnly
    onConflictOptions := none
  }
  let pending ← match ← client.startUpdateWithStartWorkflow
      startCancellation workflow
      workflowInput adjustUpdate updateInput updateOptions
      terminateOptions .completed with
    | .ok (.pending evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "completed-wait Update-With-Start confirmed an accepted response"
    | .ok (.uncertain _) =>
        fail "terminate-existing Update-With-Start became uncertain"
    | .ok (.committedUnrefined _) =>
        fail "terminate-existing Update-With-Start could not refine its handles"
    | .error error =>
        fail s!"terminate-existing Update-With-Start failed: {repr error}"
  expect (pending.confirmation.update.observation.stage == .accepted &&
      pending.confirmation.update.handle.identity ==
        pending.confirmation.workflowHandle.identity &&
      pending.confirmation.workflowHandle.identity.runId ==
        "run-uws-terminate" &&
      pending.outcome.update.stage == .accepted &&
      pending.request.resource_id == "workflow-uws-terminate")
    "pending Update-With-Start lost accepted evidence or same-run capabilities"

  let captured ← h.captured.get
  expect (captured.updateWithStarts.size == 3 && captured.starts.isEmpty &&
      captured.updates.isEmpty && captured.signalWithStarts.isEmpty)
    "Update-With-Start decomposed or multiplied the compound RPC"
  expect (captured.updateWithStartCancellations.size == 3)
    "Update-With-Start lost a compound-RPC cancellation"
  for observed in captured.updateWithStartCancellations do
    expect (← Grpc.Cancellation.same observed startCancellation)
      "Update-With-Start substituted the caller cancellation"

  let request := captured.updateWithStarts[0]!
  expect (request.«namespace» == "payments" &&
      request.resource_id == "workflow-uws-existing" &&
      request.operations.size == 2)
    "Update-With-Start changed its canonical outer request"
  let some startOperation := request.operations[0]?
    | fail "Update-With-Start omitted its first operation"
  let some (.start_workflow startRequest) := startOperation.operation
    | fail "Update-With-Start did not put Start first"
  expect (startRequest.«namespace» == "payments" &&
      startRequest.workflow_id == "workflow-uws-existing" &&
      startRequest.workflow_type.map (·.name) == some "ExampleWorkflow" &&
      startRequest.task_queue.map (·.name) ==
        some "payments-uws-configured" &&
      startRequest.identity == "lean-client@test" &&
      startRequest.request_id == "start-id-existing" &&
      startRequest.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictUseExisting &&
      startRequest.workflow_id_reuse_policy ==
        Temporal.Proto.workflowIdReuseAllowDuplicate)
    "Update-With-Start changed canonical embedded Start identity or policy"
  expect (startRequest.cron_schedule.isEmpty &&
      !startRequest.request_eager_execution &&
      startRequest.workflow_start_delay.isNone &&
      startRequest.on_conflict_options.map (·.attach_request_id) == some true &&
      startRequest.on_conflict_options.map
        (·.attach_completion_callbacks) == some true &&
      startRequest.on_conflict_options.map (·.attach_links) == some true)
    "Update-With-Start populated a forbidden Start field or lost conflict options"
  expect (startRequest.completion_callbacks.size == 1 &&
      startRequest.links.size == 1 && startRequest.memo.isSome &&
      startRequest.search_attributes.isSome && startRequest.header.isSome &&
      startRequest.user_metadata.isSome &&
      startRequest.versioning_override.isSome && startRequest.priority.isSome &&
      startRequest.time_skipping_config.isSome)
    "Update-With-Start dropped configured canonical Start fields"
  let some encodedWorkflowInput := startRequest.input
    | fail "Update-With-Start omitted Workflow input"
  match inputCodec.decode encodedWorkflowInput with
  | .ok decoded =>
      expect (decoded == workflowInput)
        "Update-With-Start used the wrong Workflow input codec"
  | .error error =>
      fail s!"Update-With-Start Workflow input did not decode: {repr error}"

  let some updateOperation := request.operations[1]?
    | fail "Update-With-Start omitted its second operation"
  let some (.update_workflow updateRequest) := updateOperation.operation
    | fail "Update-With-Start did not put Update second"
  expect (updateRequest.«namespace» == "payments" &&
      updateRequest.workflow_execution.map (·.workflow_id) ==
        some "workflow-uws-existing" &&
      updateRequest.workflow_execution.map (·.run_id) == some "" &&
      updateRequest.first_execution_run_id.isEmpty &&
      updateRequest.wait_policy.map (·.lifecycle_stage) ==
        some Temporal.Proto.updateLifecycleStageAccepted)
    "Update-With-Start changed canonical embedded Update targeting or wait policy"
  let some updateBody := updateRequest.request
    | fail "Update-With-Start omitted the Update body"
  expect (updateBody.«meta».map (·.update_id) ==
        some updateOptions.updateId &&
      updateBody.«meta».map (·.identity) == some "lean-client@test" &&
      updateBody.request_id == updateOptions.requestId &&
      updateBody.input.map (·.name) == some "AdjustBalance" &&
      (updateBody.input.bind (·.header)).isSome &&
      updateBody.completion_callbacks.size == 1 &&
      updateBody.links.size == 2)
    "Update-With-Start changed caller-owned Update identity"
  let some encodedUpdateInput := updateBody.input.bind (·.args)
    | fail "Update-With-Start omitted typed Update arguments"
  match adjustInputCodec.decode encodedUpdateInput with
  | .ok decoded =>
      expect (decoded == updateInput)
        "Update-With-Start used the Workflow codec for Update input"
  | .error error =>
      fail s!"Update-With-Start Update input did not decode: {repr error}"

  let some secondStartOperation :=
      captured.updateWithStarts[1]!.operations[0]?
    | fail "fail-policy request omitted Start"
  let some (.start_workflow secondStart) := secondStartOperation.operation
    | fail "fail-policy request changed operation order"
  let some thirdStartOperation :=
      captured.updateWithStarts[2]!.operations[0]?
    | fail "terminate-policy request omitted Start"
  let some (.start_workflow thirdStart) := thirdStartOperation.operation
    | fail "terminate-policy request changed operation order"
  let some thirdUpdateOperation :=
      captured.updateWithStarts[2]!.operations[1]?
    | fail "terminate-policy request omitted Update"
  let some (.update_workflow thirdUpdate) := thirdUpdateOperation.operation
    | fail "terminate-policy request changed Update operation order"
  expect (secondStart.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictFail &&
      secondStart.workflow_id_reuse_policy ==
        Temporal.Proto.workflowIdReuseRejectDuplicate &&
      secondStart.on_conflict_options.isNone &&
      thirdStart.workflow_id_conflict_policy ==
        Temporal.Proto.workflowIdConflictTerminateExisting &&
      thirdStart.workflow_id_reuse_policy ==
        Temporal.Proto.workflowIdReuseAllowDuplicateFailedOnly &&
      thirdStart.on_conflict_options.isNone &&
      secondStart.request_id == "start-id-fail" &&
      thirdStart.request_id == "start-id-terminate" &&
      thirdUpdate.wait_policy.map (·.lifecycle_stage) ==
        some Temporal.Proto.updateLifecycleStageCompleted)
    "Update-With-Start did not preserve all supported conflict/reuse policies"
  expect ((← encodeUpdateWithStart pending.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[2]!))
    "pending Update-With-Start changed frozen request evidence"

  expect (captured.pollUpdates.size == 1 &&
      captured.pollUpdateCancellations.size == 1)
    "same-run Update handle issued the wrong Poll count"
  let poll := captured.pollUpdates[0]!
  expect (poll.«namespace» == "payments" &&
      poll.identity == "lean-client@test" &&
      (poll.update_ref.bind (·.workflow_execution)).map (·.workflow_id) ==
        some "workflow-uws-existing" &&
      (poll.update_ref.bind (·.workflow_execution)).map (·.run_id) ==
        some "run-uws-existing" &&
      poll.update_ref.map (·.update_id) == some adjustUpdateOptions.updateId &&
      poll.wait_policy.map (·.lifecycle_stage) ==
        some Temporal.Proto.updateLifecycleStageCompleted)
    "same-run Update handle Poll changed exact reference or requested stage"
  let some observedPollCancellation := captured.pollUpdateCancellations[0]?
    | fail "same-run Update handle Poll omitted cancellation"
  expect (← Grpc.Cancellation.same
      observedPollCancellation pollCancellation)
    "same-run Update handle substituted Poll cancellation"
  expect ((← ids.calls.get) == 3 && (← sleeps.get) == 0)
    "Update-With-Start regenerated Start IDs or used exact-Start retries"

private def testUpdateWithStartUncertaintyAndErrors : IO Unit := do
  let malformed : Except UpdateWithStartError
      Temporal.WorkflowClient.UpdateWithStartOutcome := .ok {
    start := {
      workflowId := "workflow-uws-malformed"
      runId := "run-uws-malformed"
    }
    update := {
      reference := {
        execution := {
          workflowId := "workflow-uws-malformed"
          runId := "run-uws-other"
        }
        updateId := adjustUpdateOptions.updateId
      }
      stage := .accepted
      outcome := none
    }
  }
  let undecodable := updateWithStartSucceeded "workflow-uws-undecodable"
    "run-uws-undecodable" adjustUpdateOptions.updateId .completed
    (some (.succeeded {
      payloads := #[Temporal.Payloads.stringPayload "missing-total"]
    }))
  let definitiveStatus := Grpc.Status.error .invalidArgument
    "definitive compound failure"
  let h ← harness [] (updateWithStartResults := [
    .error (.update (.client unavailable)),
    updateWithStartSucceeded "workflow-uws-invalid-run" " "
      adjustUpdateOptions.updateId .accepted,
    malformed,
    updateWithStartSucceeded "workflow-uws-admitted" "run-uws-admitted"
      adjustUpdateOptions.updateId .admitted,
    undecodable,
    .error (.operationFailure definitiveStatus {})
  ])
  let ids ← generator ["start-id-ambiguous", "start-id-invalid-run",
    "start-id-malformed", "start-id-admitted", "start-id-undecodable",
    "start-id-definitive"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let cancellation ← Grpc.Cancellation.create
  let workflowInput : LaunchInput := { name := "uncertain", count := 3 }
  let updateInput : AdjustInput := { delta := 1, reason := "uncertain" }

  let ambiguous ← match ← client.startUpdateWithStartWorkflow
      cancellation workflow workflowInput adjustUpdate updateInput
      adjustUpdateOptions {
        workflowId := "workflow-uws-ambiguous"
        workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
      } with
    | .ok (.uncertain evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "ambiguous Update-With-Start fabricated exact-run handles"
    | .ok (.pending _) =>
        fail "ambiguous Update-With-Start fabricated pending handles"
    | .ok (.committedUnrefined _) =>
        fail "ambiguous Update-With-Start fabricated committed response evidence"
    | .error error =>
        fail s!"ambiguous Update-With-Start escaped as {repr error}"
  let identityEvidence ← match ← client.startUpdateWithStartWorkflow
      cancellation workflow workflowInput adjustUpdate updateInput
      adjustUpdateOptions {
        workflowId := "workflow-uws-invalid-run"
        workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
      } with
    | .ok (.committedUnrefined evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "invalid-run Update-With-Start fabricated refined handles"
    | .ok (.pending _) =>
        fail "invalid-run Update-With-Start fabricated pending handles"
    | .ok (.uncertain _) =>
        fail "invalid-run committed response lost its raw outcome"
    | .error error =>
        fail s!"invalid-run committed response escaped as {repr error}"
  let malformedEvidence ← match ← client.startUpdateWithStartWorkflow
      cancellation workflow workflowInput adjustUpdate updateInput
      adjustUpdateOptions {
        workflowId := "workflow-uws-malformed"
        workflowIdConflictPolicy :=
          Temporal.Proto.workflowIdConflictUseExisting
      } with
    | .ok (.committedUnrefined evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "mismatched Update-With-Start fabricated same-run handles"
    | .ok (.pending _) =>
        fail "mismatched Update-With-Start fabricated pending handles"
    | .ok (.uncertain _) =>
        fail "definitely committed mismatch lost its raw response"
    | .error error =>
        fail s!"mismatched Update-With-Start escaped as {repr error}"
  let admitted ← match ← client.startUpdateWithStartWorkflow
      cancellation workflow workflowInput adjustUpdate updateInput
      adjustUpdateOptions {
        workflowId := "workflow-uws-admitted"
        workflowIdConflictPolicy :=
          Temporal.Proto.workflowIdConflictTerminateExisting
      } with
    | .ok (.pending evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "nonaccepted Update-With-Start fabricated durable admission"
    | .ok (.committedUnrefined _) =>
        fail "correlated nonaccepted Update-With-Start lost exact handles"
    | .ok (.uncertain _) =>
        fail "correlated nonaccepted Update-With-Start became uncertain"
    | .error error =>
        fail s!"nonaccepted Update-With-Start escaped as {repr error}"

  let undecodableEvidence ← match ←
      client.startUpdateWithStartWorkflow cancellation workflow workflowInput
        adjustUpdate updateInput adjustUpdateOptions {
          workflowId := "workflow-uws-undecodable"
          workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
        } .completed with
    | .ok (.committedUnrefined evidence) => pure evidence
    | .ok (.confirmed _) =>
        fail "undecodable completed Update-With-Start fabricated typed output"
    | .ok (.pending _) =>
        fail "undecodable completed Update-With-Start became pending"
    | .ok (.uncertain _) =>
        fail "undecodable committed response lost exact evidence"
    | .error error =>
        fail s!"undecodable committed response escaped as {repr error}"

  match ← client.startUpdateWithStartWorkflow cancellation workflow
      workflowInput adjustUpdate updateInput adjustUpdateOptions {
        workflowId := "workflow-uws-definitive"
        workflowIdConflictPolicy := Temporal.Proto.workflowIdConflictFail
      } with
  | .error (.updateWithStart (.operationFailure status _)) =>
      expect (status.code == .invalidArgument)
        "definitive Update-With-Start changed peer status"
  | .error error =>
      fail s!"definitive Update-With-Start returned {repr error}"
  | .ok _ =>
      fail "definitive Update-With-Start returned reconciliation custody"

  match ambiguous.error with
  | .update (.client (.transport (.rpc status _))) =>
      expect (status.code == .unavailable)
        "ambiguous Update-With-Start lost its transport error"
  | error =>
      fail s!"ambiguous Update-With-Start retained {repr error}"
  expect (identityEvidence.workflowHandle.isNone &&
      identityEvidence.updateHandle.isNone &&
      identityEvidence.outcome.start.runId == " " &&
      identityEvidence.outcome.update.reference.execution.runId == " ")
    "identity refinement failure discarded raw correlated outcome"
  match identityEvidence.error with
  | .invalidIdentity .runId " " => pure ()
  | error => fail s!"identity refinement retained {repr error}"
  expect (malformedEvidence.workflowHandle.isSome &&
      malformedEvidence.updateHandle.isNone &&
      malformedEvidence.outcome.update.reference.execution.runId ==
        "run-uws-other")
    "committed mismatch did not retain raw response and safe Workflow handle"
  match malformedEvidence.error with
  | .updateClient .referenceMismatch => pure ()
  | error => fail s!"committed mismatch retained {repr error}"
  expect (admitted.confirmation.workflowHandle.identity.runId ==
        "run-uws-admitted" &&
      admitted.confirmation.update.handle.identity ==
        admitted.confirmation.workflowHandle.identity &&
      admitted.confirmation.update.observation.stage == .admitted &&
      admitted.confirmation.update.observation.outcome.isNone &&
      admitted.outcome.update.stage == .admitted &&
      admitted.request.resource_id == "workflow-uws-admitted")
    "pending Update-With-Start lost raw or typed correlated observation"
  expect (undecodableEvidence.workflowHandle.map (·.identity.runId) ==
        some "run-uws-undecodable" &&
      undecodableEvidence.updateHandle.map (·.identity.runId) ==
        some "run-uws-undecodable" &&
      undecodableEvidence.outcome.update.stage == .completed &&
      undecodableEvidence.outcome.update.outcome.isSome)
    "decode failure discarded raw outcome or safely-refined capabilities"
  match undecodableEvidence.error with
  | .updateDecoding _ => pure ()
  | error => fail s!"committed decode failure retained {repr error}"

  let captured ← h.captured.get
  expect (captured.updateWithStarts.size == 6 && captured.starts.isEmpty &&
      captured.updates.isEmpty && captured.pollUpdates.isEmpty)
    "Update-With-Start error handling retried, decomposed, or polled"
  expect (ambiguous.request.resource_id == "workflow-uws-ambiguous" &&
      identityEvidence.request.resource_id == "workflow-uws-invalid-run" &&
      malformedEvidence.request.resource_id == "workflow-uws-malformed" &&
      undecodableEvidence.request.resource_id == "workflow-uws-undecodable" &&
      captured.updateWithStarts[3]!.resource_id == "workflow-uws-admitted")
    "Update-With-Start custody lost resource identity"
  expect ((← encodeUpdateWithStart ambiguous.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[0]!))
    "ambiguous Update-With-Start changed retained request evidence"
  expect ((← encodeUpdateWithStart identityEvidence.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[1]!))
    "identity-refinement failure changed retained request evidence"
  expect ((← encodeUpdateWithStart malformedEvidence.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[2]!))
    "malformed Update-With-Start changed retained request evidence"
  expect ((← encodeUpdateWithStart admitted.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[3]!))
    "pending Update-With-Start changed retained request evidence"
  expect ((← encodeUpdateWithStart undecodableEvidence.request) ==
      (← encodeUpdateWithStart captured.updateWithStarts[4]!))
    "undecodable Update-With-Start changed retained request evidence"
  expect ((← ids.calls.get) == 6 && (← sleeps.get) == 0)
    "Update-With-Start uncertainty regenerated IDs or used Start retries"

private def testUncertainStartPropagation : IO Unit := do
  let h ← harness [.error unavailable, .error unavailable, .error unavailable]
  let ids ← generator ["stable-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps 3)
  let cancellation ← Grpc.Cancellation.create
  let retained ← match ← client.executeWorkflow workflow
      { name := "uncertain", count := 9 }
      { configuredWorkflowOptions with
        workflowId := "workflow-uncertain" } cancellation with
    | .ok (.uncertainStart request) => pure request
    | .ok (.finished _) => fail "ambiguous Start fabricated a Workflow result"
    | .error error => fail s!"ambiguous Start escaped as {repr error}"
  expect (retained.requestId == "stable-request" &&
      retained.workflowId == "workflow-uncertain")
    "uncertain Start did not return immutable replay custody"
  let captured ← h.captured.get
  expect (captured.starts.size == 3 && captured.closeRequests.isEmpty)
    "uncertain execute polled a result or changed its retry bound"
  let expectedBytes ← encodeStart captured.starts[0]!
  for request in captured.starts do
    expect ((← encodeStart request) == expectedBytes)
      "exact Start retry changed the immutable request"
  expect ((← ids.calls.get) == 1 && (← sleeps.get) == 2)
    "exact Start ambiguity regenerated the request ID or changed retry delays"

private def testPreparedWorkflowStart : IO Unit := do
  let preparingHarness ← harness []
  let preparingIds ← generator ["prepared-request"]
  let preparingClient ← makeClient preparingHarness preparingIds
    (effects (← IO.mkRef 0) 1)
  let original : LaunchInput := { name := "durable", count := 42 }
  let prepared ← match ← preparingClient.prepareWorkflowStart workflow original {
      workflowId := "workflow-prepared"
    } with
    | .ok prepared => pure prepared
    | .error error => fail s!"prepared Start construction failed: {repr error}"
  expect ((← preparingIds.calls.get) == 1 &&
      (← preparingHarness.captured.get).starts.isEmpty)
    "preparing a Start issued an RPC or allocated the request ID more than once"
  expect (prepared.input == original &&
      prepared.workflowId == "workflow-prepared" &&
      prepared.requestId == "prepared-request")
    "prepared Start lost its typed input or durable identity"
  let encoded ← match prepared.encode with
    | .ok encoded => pure encoded
    | .error error => fail s!"prepared Start encoding failed: {repr error}"
  match prepared.encode with
  | .ok encodedAgain =>
      expect (encodedAgain == encoded)
        "prepared Start encoding was not deterministic"
  | .error error => fail s!"second prepared Start encoding failed: {repr error}"

  let recoveringHarness ← harness [
    started "run-prepared" "workflow-prepared" "run-prepared"
  ]
  let recoveringIds ← generator []
  let recoveringClient ← match Client.ofService recoveringHarness.service
      { config with
        defaultTaskQueue := "recovery-private-queue"
        identity := "recovery-client@test"
      } recoveringIds.generator with
    | .ok client => pure client
    | .error error => fail s!"recovery Client construction failed: {repr error}"
  let restored ← match recoveringClient.restoreWorkflowStart workflow encoded
      encoded.size with
    | .ok restored => pure restored
    | .error error => fail s!"prepared Start restoration failed: {repr error}"
  expect (restored.input == original)
    "prepared Start restoration changed its typed input"
  let handle ← match ← recoveringClient.startPreparedWorkflow restored with
    | .ok (.confirmed handle) => pure handle
    | .ok .uncertain => fail "successful prepared Start became uncertain"
    | .error error => fail s!"prepared Start submission failed: {repr error}"
  expect (handle.identity.runId == "run-prepared" &&
      handle.firstRunId == some "run-prepared")
    "prepared Start confirmation lost its exact chain evidence"
  let captured ← recoveringHarness.captured.get
  let some submitted := captured.starts[0]?
    | fail "prepared Start did not reach the service"
  expect (submitted.identity == "lean-client@test" &&
      submitted.task_queue.any (·.name == "payments-default") &&
      (← encodeStart submitted) == encoded)
    "restoration rebuilt the request with the recovery Client defaults"
  expect ((← recoveringIds.calls.get) == 0)
    "restoration or submission allocated a new request ID"
  match recoveringClient.restoreWorkflowStart workflow encoded (encoded.size - 1) with
  | .error (.preparedStartTooLarge _ _) => pure ()
  | .error error => fail s!"oversized restore returned {repr error}"
  | .ok _ => fail "oversized prepared Start was restored"
  let decoded ← match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode
        encoded with
    | .ok request => pure request
    | .error _ => fail "canonical prepared bytes did not decode"
  let encodeMutated : StartRequest → IO ByteArray := fun request => do
    match
        _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encodeWithOptions
          Protobuf.Encoding.EncodeOptions.withDeterministic request with
    | .ok bytes => pure bytes
    | .error _ => fail "mutated prepared request did not encode"
  let wrongNamespace ← encodeMutated { decoded with «namespace» := "other" }
  match recoveringClient.restoreWorkflowStart workflow wrongNamespace
      wrongNamespace.size with
  | .error .preparedStartNamespaceMismatch => pure ()
  | .error error => fail s!"namespace mismatch returned {repr error}"
  | .ok _ => fail "prepared Start crossed namespaces"
  let eager ← encodeMutated { decoded with request_eager_execution := true }
  match recoveringClient.restoreWorkflowStart workflow eager eager.size with
  | .error (.exactStart .invalidStartResponse) => pure ()
  | .error error => fail s!"eager prepared restore returned {repr error}"
  | .ok _ => fail "ordinary prepared Start accepted eager execution"
  match recoveringClient.restoreWorkflowStart
      { workflow with name := "DifferentWorkflow" } encoded encoded.size with
  | .error .preparedStartWorkflowTypeMismatch => pure ()
  | .error error => fail s!"workflow-type mismatch returned {repr error}"
  | .ok _ => fail "prepared Start was restored under another Workflow type"
  let storage ← match Temporal.ExternalStorage.Config.create #[] with
    | .ok storage => pure storage
    | .error error => fail s!"empty external storage failed: {repr error}"
  let storageIds ← generator ["must-not-be-allocated"]
  let storageClient ← match Client.ofService preparingHarness.service
      { config with externalStorage := some storage } storageIds.generator with
    | .ok client => pure client
    | .error error => fail s!"external-storage Client failed: {repr error}"
  let checkStorage := fun (client : Client) => do
    let .error .preparedStartExternalStorageUnsupported ←
        client.prepareWorkflowStart workflow original { workflowId := "workflow-storage" }
      | fail "prepared Start accepted per-attempt external storage"
    let .error .preparedStartExternalStorageUnsupported :=
        client.restoreWorkflowStart workflow encoded encoded.size
      | fail "restoration accepted per-attempt external storage"
    let .error .preparedStartExternalStorageUnsupported ← client.startPreparedWorkflow prepared
      | fail "submission accepted per-attempt external storage"
    let .error .preparedStartExternalStorageUnsupported ← client.replayPreparedWorkflowStart prepared
      | fail "replay accepted per-attempt external storage"
    pure ()
  checkStorage storageClient
  let raw := Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun _ _ _ _ _ _ => fail "unsupported prepared Start reached the wire"
  }
  let .ok decorated := raw.withExternalStorage storage {}
    | fail "could not decorate the wire client"
  let .ok () ← decorated.withRpcRetryPolicy.withGeneration fun pinned => do
      let .ok client ← Client.createWithNamespaceProbe pinned config storageIds.generator
          (fun _ => pure (.ok "namespace-id"))
        | fail "could not create a client over an existing storage decorator"
      checkStorage client
    | fail "could not pin the decorated client"
  expect ((← storageIds.calls.get) == 0)
    "unsupported prepared external storage allocated a request ID"

private def testPreparedWorkflowReplay : IO Unit := do
  let h ← harness [
    .error unavailable,
    started "run-prepared-replay" "workflow-prepared-replay"
      "run-prepared-replay"
  ]
  let ids ← generator ["prepared-replay-request"]
  let client ← makeClient h ids (effects (← IO.mkRef 0) 1)
  let prepared ← match ← client.prepareWorkflowStart workflow
      { name := "replay", count := 3 }
      { workflowId := "workflow-prepared-replay" } with
    | .ok prepared => pure prepared
    | .error error => fail s!"prepared replay construction failed: {repr error}"
  match ← client.startPreparedWorkflow prepared with
  | .ok .uncertain => pure ()
  | .ok (.confirmed _) => fail "ambiguous prepared Start fabricated a handle"
  | .error error => fail s!"ambiguous prepared Start escaped as {repr error}"
  let handle ← match ← client.replayPreparedWorkflowStart prepared with
    | .ok (.confirmed handle) => pure handle
    | .ok .notRecoverableNow => fail "prepared replay fabricated absence"
    | .error error => fail s!"prepared replay failed: {repr error}"
  expect (handle.identity.runId == "run-prepared-replay")
    "prepared replay returned the wrong handle"
  let captured ← h.captured.get
  expect (captured.starts.size == 2 &&
      (← encodeStart captured.starts[0]!) ==
        (← encodeStart captured.starts[1]!) &&
      (← ids.calls.get) == 1)
    "prepared replay changed the frozen bytes or regenerated identity"

/-- Capture bytes below the production namespace scope and payload traversal. -/
private def startWireClient
    (ids : GeneratorHarness)
    (respond : Grpc.MethodName → ByteArray → IO (Except Grpc.CallError ByteArray))
    (attempts : Nat := 1) :
    IO Client := do
  let wire := Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun method encode decode _ _ request => do
      let .ok bytes := encode request | return .error .requestEncoding
      match ← respond method bytes with
      | .error error => pure (.error error)
      | .ok bytes => pure <| decode bytes |>.mapError fun _ => .responseDecoding
  }
  match ← Client.createWithNamespaceProbe wire config ids.generator
      (fun _ => pure (.ok "namespace-id")) (effects (← IO.mkRef 0) attempts) with
  | .ok client => pure client
  | .error error => fail s!"wire Client construction failed: {repr error}"

private def namespaceBytes : Except Grpc.CallError ByteArray :=
  _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
    namespace_info := some { name := config.temporalNamespace, id := "namespace-id" }
  } |>.mapError fun _ => .responseDecoding

private def confirmedBytes : Except Grpc.CallError ByteArray :=
  _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
    started := true, run_id := "run-wire"
  } |>.mapError fun _ => .responseDecoding

private def testPreparedWireBytes : IO Unit := do
  let starts ← IO.mkRef (#[] : Array ByteArray)
  let ids ← generator ["prepared-wire-request"]
  let client ← startWireClient ids fun method bytes => do
    if method == Temporal.Proto.describeNamespaceMethod then return namespaceBytes
    unless method == Temporal.Proto.startWorkflowExecutionMethod do
      return .error .actionFailed
    starts.modify (·.push bytes)
    if (← starts.get).size == 1 then return .error .localDeadlineExceeded
    return confirmedBytes
  let richPayload := fun value =>
    let payload := Temporal.Payloads.stringPayload value
    { payload with
      metadata := payload.metadata
        |>.insert "zeta" "last".toUTF8
        |>.insert "alpha" "first".toUTF8
        |>.insert "version" "1".toUTF8 }
  let richWorkflow : Temporal.Workflow.Definition RunResult RunResult := {
    name := "PreparedWireWorkflow"
    inputCodec := { resultCodec with
      encode := fun input => {
        payloads := #[richPayload input.summary]
        «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 99
          #[Protobuf.Encoding.ProtoVal.LEN (ByteSlice.ofByteArray "future-field".toUTF8)]
      } }
    resultCodec
  }
  let header : Header := {
    fields := (Std.HashMap.emptyWithCapacity 3)
      |>.insert "trace" (richPayload "trace-value")
      |>.insert "baggage" (richPayload "baggage-value")
      |>.insert "origin" (richPayload "origin-value")
  }
  let prepared ← match ← client.prepareWorkflowStart richWorkflow
      { summary := "wire-input" } { configuredWorkflowOptions with header := some header } with
    | .ok prepared => pure prepared
    | .error error => fail s!"wire preparation failed: {repr error}"
  let .ok persisted := prepared.encode | fail "could not persist prepared Start"
  let .ok decoded :=
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.decode persisted
    | fail "could not decode the persisted Start"
  let .ok canonical :=
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic decoded
    | fail "could not re-encode the persisted Start"
  expect (canonical == persisted && decoded.headerD.fields.size == 3 &&
      decoded.inputD.«Unknown.Fields».contains 99 &&
      decoded.inputD.payloads[0]?.any (·.metadata.size == 4))
    "prepared Start lost canonical header, input metadata or unknown Payloads fields"
  match ← client.startPreparedWorkflow prepared with
  | .ok .uncertain => pure ()
  | _ => fail "lost Start acknowledgement did not retain prepared custody"
  let restored ← match client.restoreWorkflowStart richWorkflow persisted persisted.size with
    | .ok restored => pure restored
    | .error error => fail s!"wire restoration failed: {repr error}"
  match ← client.replayPreparedWorkflowStart restored with
  | .ok (.confirmed handle) =>
      expect (handle.identity.runId == "run-wire") "wrong prepared replay run"
  | _ => fail "restored prepared Start did not confirm"
  expect ((← starts.get) == #[persisted, persisted] && (← ids.calls.get) == 1)
    "prepared Start bytes changed between persistence, submission and replay"

private def testReplayNamespaceFailure : IO Unit := do
  let .ok missing := _root_.temporal.api.errordetails.v1.NamespaceNotFoundFailure.encode {
      «namespace» := config.temporalNamespace
    } | fail "could not encode missing namespace"
  let .ok details := _root_.google.rpc.Status.encode {
      code := 5
      details := #[{
        type_url := "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"
        value := missing
      }]
    } | fail "could not encode Describe status"
  let probes ← IO.mkRef 0
  let starts ← IO.mkRef 0
  let descriptions ← IO.mkRef 0
  let ids ← generator ["namespace-replay"]
  let client ← startWireClient ids fun method _ => do
    if method == Temporal.Proto.describeNamespaceMethod then
      probes.modify (· + 1)
      match ← probes.get with
      -- Validation before the fenced Describe, then before the next Start.
      | 3 => return .error (.rpc (Grpc.Status.error .notFound "namespace absent"))
      | 4 => return .error (.rpc (Grpc.Status.error .alreadyExists "namespace collision"))
      | _ => return namespaceBytes
    if method == Temporal.Proto.startWorkflowExecutionMethod then
      starts.modify (· + 1)
      match ← starts.get with
      | 1 => return .error .localDeadlineExceeded
      | 2 | 3 => return .error (.rpc (Grpc.Status.error .alreadyExists "workflow exists"))
      | _ => return confirmedBytes
    if method == Temporal.Proto.describeWorkflowExecutionMethod then
      descriptions.modify (· + 1)
      return .error (.rpc (Grpc.Status.error .notFound "not found") (some details))
    return .error .actionFailed
  let retained ← match ← client.startWorkflow workflow
      { name := "namespace", count := 1 } { workflowId := "workflow-scoped" } with
    | .ok (.uncertain evidence) => pure evidence
    | _ => fail "lost Start acknowledgement did not retain evidence"
  for code in #[Grpc.Code.notFound, Grpc.Code.alreadyExists] do
    match ← retained.replay with
    | .error (.exactStart (.transport (.rpc status _))) =>
        expect (status.code == code) "namespace validation status changed"
    | _ => fail "a namespace error consumed Start recovery evidence"
    expect ((← starts.get) == 2 && (← descriptions.get) == 0)
      "a namespace error crossed the workflow RPC boundary"
  -- The namespace probe succeeds, then Describe itself loses the namespace.
  match ← retained.replay with
  | .error (.exactStart (.transport (.rpc status observed))) =>
      expect (status.code == .notFound && observed == some details &&
          (← descriptions.get) == 1) "Describe lost its typed namespace error"
  | _ => fail "Describe treated a missing namespace as a missing workflow"
  match ← retained.replay with
  | .ok (.confirmed handle) =>
      expect (handle.identity.runId == "run-wire" && (← starts.get) == 4 &&
          (← ids.calls.get) == 1) "recovered Start lost its identity"
  | _ => fail "recovery evidence was unusable when namespace validation recovered"

private def testProductionHandleNamespaceScope : IO Unit := do
  let observedIdentity ← IO.mkRef "namespace-id"
  let probes ← IO.mkRef 0
  let signals ← IO.mkRef 0
  let wire := Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun method _ decode _ _ _ => do
      let response ←
        if method == Temporal.Proto.describeNamespaceMethod then do
          probes.modify (· + 1)
          pure <| _root_.temporal.api.workflowservice.v1.DescribeNamespaceResponse.encode {
            namespace_info := some {
              name := "payments"
              id := ← observedIdentity.get
            }
          } |>.mapError fun _ => Grpc.CallError.responseDecoding
        else if method == Temporal.Proto.signalWorkflowExecutionMethod then do
          signals.modify (· + 1)
          pure <| _root_.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse.encode {}
            |>.mapError fun _ => Grpc.CallError.responseDecoding
        else
          pure (.error Grpc.CallError.actionFailed)
      match response with
      | .error error => pure (.error error)
      | .ok bytes => pure <| decode bytes |>.mapError fun _ => .responseDecoding
  }
  let ids ← generator []
  let client ← match ← Client.createWithNamespaceProbe wire config ids.generator
      (fun _ => pure (.ok "namespace-id")) with
    | .ok client => pure client
    | .error error => fail s!"production-scoped Client failed: {repr error}"
  let handle ← match client.getWorkflowHandle "scope-workflow" "scope-run"
      resultCodec with
    | .ok handle => pure handle
    | .error error => fail s!"production-scoped handle failed: {repr error}"
  match ← handle.signal "scope-signal" "scope-request-1"
      { summary := "first" } resultCodec with
  | .ok () => pure ()
  | .error error => fail s!"namespace-scoped Signal failed: {repr error}"
  expect ((← probes.get) == 1 && (← signals.get) == 1)
    "handle Signal did not probe once before its mutation"
  observedIdentity.set "drifted-namespace-id"
  match ← handle.signal "scope-signal" "scope-request-2"
      { summary := "second" } resultCodec with
  | .error (.client .invalidNamespaceResponse) => pure ()
  | .error error => fail s!"namespace drift returned {repr error}"
  | .ok () => fail "namespace drift admitted a handle mutation"
  expect ((← probes.get) == 2 && (← signals.get) == 1)
    "namespace drift was detected after the mutation boundary"

private def testReplayWorkflowStart : IO Unit := do
  let h ← harness [
    .error unavailable,
    .error unavailable,
    started "run-replayed" "workflow-replayed" "run-replayed"
  ] [{
    event := some (.completed {
      result := resultCodec.encode { summary := "replayed-result" }
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let ids ← generator ["replay-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps 1)
  let retained ← match ← client.startWorkflow workflow
      { name := "replay", count := 7 }
      { configuredWorkflowOptions with
        workflowId := "workflow-replayed" } with
    | .ok (.uncertain request) => pure request
    | .ok (.confirmed _) => fail "ambiguous Start fabricated a confirmation"
    | .error error => fail s!"ambiguous Start escaped as {repr error}"

  expect (retained.requestId == "replay-request" &&
      retained.workflowId == "workflow-replayed")
    "uncertain Start lost its correlation identity"
  expect ((← h.captured.get).starts.size == 1)
    "uncertain Start changed its initial call count"

  match ← retained.replay with
  | .error (.exactStart (.transport (.rpc status _))) =>
      expect (status.code == .unavailable)
        "unresolved replay changed its transport status"
  | .error error => fail s!"unresolved replay returned {repr error}"
  | .ok _ => fail "unresolved replay fabricated a terminal observation"

  let handle ← match ← retained.replay with
    | .ok (.confirmed handle) => pure handle
    | .ok .notRecoverableNow =>
        fail "successful replay fabricated non-recoverability"
    | .error error => fail s!"successful replay failed: {repr error}"
  expect (handle.identity.temporalNamespace == "payments" &&
      handle.identity.workflowId == "workflow-replayed" &&
      handle.identity.runId == "run-replayed")
    "replayed Start constructed the wrong typed handle identity"
  match ← handle.result (← Grpc.Cancellation.create) with
  | .ok (.completed { summary := "replayed-result" }) => pure ()
  | .ok _ => fail "replayed handle returned the wrong typed close outcome"
  | .error error => fail s!"replayed handle result failed: {repr error}"

  let captured ← h.captured.get
  expect (captured.starts.size == 3 && captured.descriptions.isEmpty &&
      captured.closeRequests.size == 1)
    "successful replay changed reconciliation or result-poll call counts"
  let initialBytes ← encodeStart captured.starts[0]!
  expect (captured.starts.all fun request =>
      match
          _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
            request with
      | .ok bytes => bytes == initialBytes
      | .error _ => false)
    "replay did not reuse the immutable retained Start request"
  match ← retained.replay with
  | .error .workflowStartReconciliationComplete => pure ()
  | .error error => fail s!"terminal replay returned {repr error}"
  | .ok _ => fail "terminal reconciliation capability was reusable"
  expect ((← h.captured.get).starts.size == 3)
    "terminal replay crossed the Start transport boundary"
  expect ((← ids.calls.get) == 1 && (← sleeps.get) == 0)
    "replay regenerated request identity or entered ordinary retry backoff"

private def testReplayWorkflowStartNotRecoverable : IO Unit := do
  let h ← harness [.error unavailable, .error alreadyExists]
    (descriptionResults := [.error notFound])
  let ids ← generator ["not-recoverable-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps 1)
  let retained ← match ← client.startWorkflow workflow
      { name := "not-recoverable", count := 1 }
      { configuredWorkflowOptions with
        workflowId := "workflow-not-recoverable" } with
    | .ok (.uncertain evidence) => pure evidence
    | .ok (.confirmed _) => fail "ambiguous Start fabricated a confirmation"
    | .error error => fail s!"ambiguous Start escaped as {repr error}"
  match ← retained.replay with
  | .ok .notRecoverableNow => pure ()
  | .ok (.confirmed _) => fail "NOT_FOUND fabricated a confirmed handle"
  | .error error => fail s!"fenced NOT_FOUND returned {repr error}"
  match ← retained.replay with
  | .error .workflowStartReconciliationComplete => pure ()
  | .error error => fail s!"consumed non-recoverability returned {repr error}"
  | .ok _ => fail "non-recoverability left a mutating replay capability"
  let captured ← h.captured.get
  expect (captured.starts.size == 2 && captured.descriptions.size == 1)
    "fenced non-recoverability changed Start or Describe call counts"
  let firstBytes ← encodeStart captured.starts[0]!
  expect ((← encodeStart captured.starts[1]!) == firstBytes)
    "non-recoverability replay changed the retained Start request"
  expect ((← ids.calls.get) == 1 && (← sleeps.get) == 0)
    "non-recoverability regenerated identity or entered retry backoff"

private def testSignalWithStartErrorCustody : IO Unit := do
  let h ← harness [] (signalWithStartResults := [
    .error unavailable,
    .error invalidArgument
  ])
  let ids ← generator ["sws-stable-request", "sws-definitive-request"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let retained ← match ← client.signalWithStartWorkflow workflow
      { name := "uncertain", count := 9 }
      "wake" { reason := "uncertain", urgency := 4 } wakeSignalCodec
      { configuredSignalWithStartOptions with
        workflowId := "workflow-sws-uncertain" } with
    | .ok (.uncertain request) => pure request
    | .ok (.confirmed _) =>
        fail "ambiguous Signal-With-Start fabricated a confirmation"
    | .error error =>
        fail s!"ambiguous Signal-With-Start escaped as {repr error}"
  expect (retained.request_id == "sws-stable-request" &&
      retained.workflow_id == "workflow-sws-uncertain" &&
      retained.signal_name == "wake")
    "ambiguous Signal-With-Start did not retain reconciliation evidence"

  match ← client.signalWithStartWorkflow workflow
      { name := "definitive", count := 3 }
      "wake" { reason := "definitive", urgency := 1 } wakeSignalCodec {
        workflowId := "workflow-sws-definitive"
      } with
  | .error (.signalWithStart (.transport (.rpc status _))) =>
      expect (status.code == .invalidArgument)
        "definitive Signal-With-Start changed the peer status"
  | .error error =>
      fail s!"definitive Signal-With-Start returned {repr error}"
  | .ok _ => fail "definitive Signal-With-Start error returned request custody"

  let captured ← h.captured.get
  expect (captured.signalWithStarts.size == 2 && captured.starts.isEmpty &&
      captured.signals.isEmpty && captured.closeRequests.isEmpty)
    "Signal-With-Start error handling retried or decomposed the atomic RPC"
  expect (captured.signalWithStarts[0]!.request_id == "sws-stable-request" &&
      captured.signalWithStarts[1]!.request_id == "sws-definitive-request")
    "Signal-With-Start error handling changed generated request IDs"
  expect ((← encodeSignalWithStart captured.signalWithStarts[0]!) ==
      (← encodeSignalWithStart retained))
    "ambiguous Signal-With-Start evidence changed the canonical request"
  expect ((← ids.calls.get) == 2 && (← sleeps.get) == 0)
    "Signal-With-Start error handling regenerated IDs or used Start retries"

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

private def testCurrentWorkflowHandle : IO Unit := do
  let h ← harness [] [{
    event := some (.completed {
      result := resultCodec.encode { summary := "current-result" }
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }] [] [] [] [
    .ok {
      execution := {
        workflowId := "workflow-current"
        runId := "run-current"
      }
      firstRunId := "run-first"
      status := Temporal.Proto.workflowExecutionStatusRunning.toInt32
    },
    .ok {
      execution := {
        workflowId := "workflow-current"
        runId := "run-current"
      }
      firstRunId := "run-first"
      status := Temporal.Proto.workflowExecutionStatusRunning.toInt32
    },
  ]
  let ids ← generator ["unused"]
  let sleeps ← IO.mkRef 0
  let client ← makeClient h ids (effects sleeps)
  let handle ← match ← client.getCurrentWorkflowHandle
      "workflow-current" resultCodec with
    | .ok handle => pure handle
    | .error error => fail s!"current Workflow handle failed: {repr error}"
  expect (handle.identity.workflowId == "workflow-current" &&
      handle.identity.runId == "run-current")
    "current Workflow handle lost its resolved exact identity"
  match ← handle.signal "poke" "current-signal"
      { summary := "payload" } resultCodec with
  | .ok () => pure ()
  | .error error => fail s!"current Workflow handle Signal failed: {repr error}"
  match ← handle.requestCancel "current-cancel" "cancel current" with
  | .ok () => pure ()
  | .error error => fail s!"current Workflow handle cancellation failed: {repr error}"
  match ← handle.result (← Grpc.Cancellation.create) with
  | .ok (.completed { summary := "current-result" }) => pure ()
  | .ok _ => fail "current Workflow handle returned the wrong result"
  | .error error => fail s!"current Workflow handle result failed: {repr error}"

  let converterHandle ← match ← client.getCurrentWorkflowHandleWithConverter
      "workflow-current" { payloadConverter := resultCodec } with
    | .ok handle => pure handle
    | .error error => fail s!"current converter handle failed: {repr error}"
  expect (converterHandle.identity.runId == "run-current")
    "current converter handle lost the resolved run"

  let captured ← h.captured.get
  expect (captured.descriptions.size == 2 &&
      captured.descriptions.all fun request =>
        request.«namespace» == "payments" &&
          request.execution.any fun execution =>
            execution.workflow_id == "workflow-current" &&
              execution.run_id.isEmpty)
    "current handle acquisition changed its Describe selector"
  let some signal := captured.signals[0]?
    | fail "current handle Signal was not captured"
  expect (signal.workflow_execution.any fun execution =>
      execution.workflow_id == "workflow-current" && execution.run_id.isEmpty)
    "current handle lifecycle call did not retain current-run routing"
  let some cancel := captured.cancelRequests[0]?
    | fail "current handle cancellation was not captured"
  expect (cancel.workflow_execution.any (·.run_id.isEmpty) &&
      cancel.first_execution_run_id == "run-first")
    "current handle mutation lost current routing or first-run fencing"
  let some history := captured.closeRequests[0]?
    | fail "current handle result History was not captured"
  expect (history.execution.any fun execution =>
      execution.workflow_id == "workflow-current" &&
        execution.run_id == "run-current")
    "current handle result was not anchored to the resolved exact run"
  expect ((← ids.calls.get) == 0 && (← sleeps.get) == 0 &&
      captured.starts.isEmpty)
    "current handle acquisition invoked Start effects"

  let invalid ← harness []
  let invalidClient ← makeClient invalid (← generator ["unused"])
    (effects (← IO.mkRef 0))
  match ← invalidClient.getCurrentWorkflowHandle " " resultCodec with
  | .error (.invalidField .workflowId _) => pure ()
  | .error error => fail s!"invalid current Workflow ID returned {repr error}"
  | .ok _ => fail "invalid current Workflow ID produced a handle"
  expect ((← invalid.captured.get).descriptions.isEmpty)
    "invalid current Workflow ID issued Describe"

  let rejected ← harness [] [] [] [] [] [
    .error (.transport .channelClosed)
  ]
  let rejectedClient ← makeClient rejected (← generator ["unused"])
    (effects (← IO.mkRef 0))
  match ← rejectedClient.getCurrentWorkflowHandle
      "workflow-current" resultCodec with
  | .error (.handle (.client (.transport .channelClosed))) => pure ()
  | .error error => fail s!"current Describe error changed: {repr error}"
  | .ok _ => fail "failed current Describe produced a handle"

private def testWorkerDeploymentManagement : IO Unit := do
  let h ← harness []
  let ids ← generator ["deployment-request", "version-request"]
  let client ← makeClient h ids (effects (← IO.mkRef 0))
  let cancellation ← Grpc.Cancellation.create
  match ← client.createWorkerDeployment cancellation "payments-workers" with
  | .ok response =>
      expect (response.conflict_token == "create-token".toUTF8)
        "Worker Deployment create lost its conflict token"
  | .error error => fail s!"Worker Deployment create failed: {repr error}"
  match ← client.describeWorkerDeployment cancellation "payments-workers" with
  | .ok response =>
      expect (response.conflict_token == "describe-token".toUTF8)
        "Worker Deployment describe lost its conflict token"
  | .error error => fail s!"Worker Deployment describe failed: {repr error}"
  match ← client.listWorkerDeploymentsPage cancellation 25 "page-token".toUTF8 with
  | .ok response =>
      expect (response.next_page_token == "next-token".toUTF8)
        "Worker Deployment list lost its next-page token"
  | .error error => fail s!"Worker Deployment list failed: {repr error}"
  match ← client.setWorkerDeploymentCurrentVersion cancellation
      "payments-workers" "build-2" "describe-token".toUTF8 true true with
  | .ok token =>
      expect (token == "current-token".toUTF8)
        "current Worker Deployment version lost its conflict token"
  | .error error => fail s!"setting current Worker Deployment failed: {repr error}"
  match ← client.setWorkerDeploymentRampingVersion cancellation
      "payments-workers" "build-3" 12.5 "current-token".toUTF8 true with
  | .ok token =>
      expect (token == "ramping-token".toUTF8)
        "ramping Worker Deployment version lost its conflict token"
  | .error error => fail s!"setting ramping Worker Deployment failed: {repr error}"
  match ← client.createWorkerDeploymentVersion cancellation
      "payments-workers" "build-4" with
  | .ok () => pure ()
  | .error error => fail s!"Worker Deployment version create failed: {repr error}"
  match ← client.describeWorkerDeploymentVersion cancellation
      "payments-workers" "build-4" true with
  | .ok _ => pure ()
  | .error error => fail s!"Worker Deployment version describe failed: {repr error}"
  match ← client.deleteWorkerDeploymentVersion cancellation
      "payments-workers" "build-4" true with
  | .ok () => pure ()
  | .error error => fail s!"Worker Deployment version delete failed: {repr error}"
  match ← client.deleteWorkerDeployment cancellation "payments-workers" with
  | .ok () => pure ()
  | .error error => fail s!"Worker Deployment delete failed: {repr error}"
  let captured ← h.captured.get
  expect (captured.createdDeployments[0]?.any fun request =>
      request.«namespace» == "payments" &&
      request.deployment_name == "payments-workers" &&
      request.identity == "lean-client@test" &&
      request.request_id == "deployment-request")
    "Worker Deployment create changed its authority or request ID"
  expect (captured.listedDeployments[0]?.any fun request =>
      request.page_size == 25 && request.next_page_token == "page-token".toUTF8)
    "Worker Deployment list changed its pagination"
  expect (captured.currentVersions[0]?.any fun request =>
      request.build_id == "build-2" && request.ignore_missing_task_queues &&
      request.allow_no_pollers && request.conflict_token == "describe-token".toUTF8)
    "current Worker Deployment update changed its routing fence"
  expect (captured.rampingVersions[0]?.any fun request =>
      request.build_id == "build-3" &&
      request.percentage == (12.5 : Float32) &&
      request.conflict_token == "current-token".toUTF8)
    "ramping Worker Deployment update changed its percentage or fence"
  expect (captured.createdVersions[0]?.any fun request =>
      request.request_id == "version-request" &&
      request.deployment_version.any fun version =>
        version.deployment_name == "payments-workers" &&
          version.build_id == "build-4")
    "Worker Deployment version create changed its identity or request ID"
  expect (captured.describedVersions.size == 1 &&
      captured.deletedVersions.size == 1 &&
      captured.deletedDeployments.size == 1)
    "Worker Deployment lifecycle calls were not issued exactly once"
  match ← client.setWorkerDeploymentRampingVersion cancellation
      "payments-workers" "build-3" 101.0 ByteArray.empty with
  | .error (.workerDeployment .invalidWorkerDeploymentRequest) => pure ()
  | .error error => fail s!"invalid ramp percentage returned {repr error}"
  | .ok _ => fail "invalid ramp percentage issued an RPC"
  expect ((← h.captured.get).rampingVersions.size == 1)
    "invalid ramp percentage reached the service"

private def testEagerWorkflowStartHandoff : IO Unit := do
  let eagerTask : EagerWorkflowTask := {
    task_token := "eager-workflow-token".toUTF8
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := "run-eager"
    }
  }
  let outcome : Temporal.WorkflowClient.StartOutcome := {
    workflowId := "workflow-1"
    runId := "run-eager"
    firstExecutionRunId := "run-eager"
    eagerWorkflowTask := some eagerTask
  }
  let h ← harness [.ok outcome]
  let ids ← generator ["eager-request"]
  let client ← makeClient h ids (effects (← IO.mkRef 0))
  let accepted ← IO.mkRef (#[] : Array ByteArray)
  let contained ← IO.mkRef (#[] : Array ByteArray)
  let handoff : EagerWorkflowTaskHandoff := {
    temporalNamespace := "payments"
    taskQueue := "payments-default"
    accept := fun task => do
      accepted.modify (·.push task.task_token)
      pure (.ok ())
    contain := fun task _ => do
      contained.modify (·.push task.task_token)
      pure (.ok ())
  }
  match ← client.startWorkflowEager workflow { name := "eager", count := 1 }
      { workflowId := "workflow-1" } handoff with
  | .ok (.confirmed confirmation) =>
      expect (confirmation.handle.identity.runId == "run-eager" &&
          confirmation.taskTransferred)
        "eager Start lost its exact handle or transfer evidence"
  | .ok (.uncertain _) => fail "successful eager Start became uncertain"
  | .error error => fail s!"eager Start failed: {repr error}"
  expect ((← accepted.get) == #["eager-workflow-token".toUTF8] &&
      (← contained.get).isEmpty)
    "eager Start did not transfer its exact task token once"
  let captured ← h.captured.get
  expect (captured.starts[0]?.any fun request =>
      request.request_eager_execution && request.request_id == "eager-request")
    "eager Start did not freeze its request flag and idempotency key"

  let rejectedHarness ← harness [.ok outcome]
  let rejectedClient ← makeClient rejectedHarness (← generator ["contained-request"])
    (effects (← IO.mkRef 0))
  let rejectedAccepted ← IO.mkRef 0
  let rejectedContained ← IO.mkRef 0
  let rejecting : EagerWorkflowTaskHandoff := {
    temporalNamespace := "payments"
    taskQueue := "payments-default"
    accept := fun _ => do
      rejectedAccepted.modify (· + 1)
      pure (.error "capacity disappeared")
    contain := fun task detail => do
      expect (task.task_token == "eager-workflow-token".toUTF8 &&
          detail == "capacity disappeared")
        "eager containment lost token or rejection provenance"
      rejectedContained.modify (· + 1)
      pure (.ok ())
  }
  match ← rejectedClient.startWorkflowEager workflow
      { name := "contained", count := 1 }
      { workflowId := "workflow-1" } rejecting with
  | .ok (.confirmed confirmation) =>
      expect confirmation.taskTransferred
        "contained eager task was not reported as transferred custody"
  | .ok (.uncertain _) => fail "contained eager Start became uncertain"
  | .error error => fail s!"contained eager Start failed: {repr error}"
  expect ((← rejectedAccepted.get) == 1 && (← rejectedContained.get) == 1)
    "rejected eager task did not run its containment path exactly once"

  let ambiguous : Except ClientError Temporal.WorkflowClient.StartOutcome :=
    .error (.transport .localDeadlineExceeded)
  let replayHarness ← harness [ambiguous, ambiguous, ambiguous, .ok outcome]
  let replayClient ← makeClient replayHarness (← generator ["replay-request"])
    (effects (← IO.mkRef 0))
  let replayedTokens ← IO.mkRef (#[] : Array ByteArray)
  let replayHandoff : EagerWorkflowTaskHandoff := {
    handoff with
    accept := fun task => do
      replayedTokens.modify (·.push task.task_token)
      pure (.ok ())
  }
  let retained ← match ← replayClient.startWorkflowEager workflow
      { name := "replay", count := 1 }
      { workflowId := "workflow-1" } replayHandoff with
    | .ok (.uncertain request) => pure request
    | .ok (.confirmed _) => fail "ambiguous eager Start was falsely confirmed"
    | .error error => fail s!"ambiguous eager Start escaped custody: {repr error}"
  match ← replayClient.replayWorkflowEager workflow retained replayHandoff with
  | .ok (.confirmed confirmation) =>
      expect (confirmation.handle.identity.runId == "run-eager" &&
          confirmation.taskTransferred)
        "eager replay lost its exact handle or task transfer"
  | .ok (.uncertain _) => fail "successful eager replay remained uncertain"
  | .error error => fail s!"eager replay failed: {repr error}"
  expect ((← replayedTokens.get) == #["eager-workflow-token".toUTF8])
    "eager replay did not transfer the returned token exactly once"

  let failedHarness ← harness [.ok outcome]
  let failedClient ← makeClient failedHarness (← generator []) (effects (← IO.mkRef 0))
  let unsettled ← IO.mkRef (#[] : Array ByteArray)
  let failedHandoff : EagerWorkflowTaskHandoff := {
    rejecting with
    contain := fun task _ => do
      unsettled.modify (·.push task.task_token)
      pure (.error "settlement failed")
  }
  match ← failedClient.replayWorkflowEager workflow retained failedHandoff with
  | .error (.exactStart (.eagerTaskHandoff detail)) =>
      expect (detail ==
          "eager Workflow Task handoff failed and containment was rejected: settlement failed")
        "eager replay lost the containment diagnostic"
  | _ => fail "eager replay hid a failed task containment"
  expect ((← unsettled.get) == #[eagerTask.task_token] &&
      (← failedHarness.captured.get).starts.size == 1)
    "failed containment retried Start or lost the unsettled token"

private inductive EagerRetrievalFailure where
  | afterAmbiguity (sdkMetadata : Bool)
  | missingToken
  | mismatchedWorkflowId

private def testContainedEagerStartEvidence (scenario : EagerRetrievalFailure)
    (conflictingFirstRun : Bool := false) : IO Unit := do
  let .ok reference := Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:missing"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 | fail "could not encode the eager input reference"
  let task : EagerWorkflowTask := {
    task_token := "transfer".toUTF8
    workflow_execution := some { workflow_id := "workflow-1", run_id := "run-eager" }
    history := some { events := #[{
      event_id := 1
      event_type := Temporal.Proto.eventWorkflowExecutionStarted
      attributes := some (.workflow_execution_started_event_attributes {
        input := some { payloads := #[reference] }
      })
    }] }
  }
  let (task, freshAttempt, sdkMetadata) := match scenario with
    | .afterAmbiguity supported => (task, 2, supported)
    | .missingToken => ({ task with task_token := ByteArray.empty }, 1, true)
    | .mismatchedWorkflowId =>
        ({ task with workflow_execution := some {
          workflow_id := "returned-workflow", run_id := "run-eager" } }, 1, true)
  let starts ← IO.mkRef (#[] : Array ByteArray)
  let settled ← IO.mkRef (#[] : Array (ByteArray × String))
  let probes ← IO.mkRef 0
  let ids ← generator ["eager-storage"]
  let client ← startWireClient ids (attempts := 3) fun method bytes => do
    if method == Temporal.Proto.describeNamespaceMethod then return namespaceBytes
    if method == Temporal.Proto.getSystemInfoMethod then
      probes.modify (· + 1)
      return _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.encode {
        capabilities := some { sdk_metadata := sdkMetadata }
      } |>.mapError fun _ => .responseDecoding
    if method == Temporal.Proto.respondWorkflowTaskFailedMethod then
      let .ok failed :=
          _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.decode bytes
        | return .error .requestEncoding
      let expectedCause := if conflictingFirstRun then
          Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
        else .WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE
      unless failed.cause == expectedCause do
        return .error .requestEncoding
      settled.modify (·.push (failed.task_token, failed.resource_id))
      return .ok ByteArray.empty
    unless method == Temporal.Proto.startWorkflowExecutionMethod do
      return .error .actionFailed
    starts.modify (·.push bytes)
    let attempt := (← starts.get).size
    if attempt < freshAttempt then return .error .localDeadlineExceeded
    -- Only the fresh response transfers a task and carries the backlink.
    return _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
      run_id := "run-eager"
      started := attempt == freshAttempt
      first_execution_run_id := if conflictingFirstRun && attempt == freshAttempt then
          "conflicting-first-run" else ""
      eager_workflow_task := if attempt == freshAttempt then some task else none
      link := if attempt == freshAttempt then some configuredLink else none
    } |>.mapError fun _ => .responseDecoding
  let handoff : EagerWorkflowTaskHandoff := {
    temporalNamespace := config.temporalNamespace
    taskQueue := "payments-default"
    accept := fun _ => fail "unrestored eager task reached the Worker"
    contain := fun _ _ => fail "already settled eager task reached containment twice"
  }
  let result ← client.startWorkflowEager workflow
      { name := "storage", count := 1 } { workflowId := "workflow-1" } handoff
  unless scenario matches .afterAmbiguity _ do
    expect ((← starts.get).size == 1) "a malformed eager task triggered a Start retry"
    let .error (.exactStart (.eagerTaskHandoff _)) := result
      | fail "a malformed eager task lost its handoff failure during retrieval"
    if task.task_token.isEmpty then
      expect ((← probes.get) == 0 && (← settled.get).isEmpty)
        "a tokenless task triggered settlement"
    else
      expect ((← probes.get) == 1 && (← settled.get) == #[(task.task_token, "returned-workflow")])
        "settlement did not use the returned task's exact token and Workflow ID"
    return
  expect ((← probes.get) == 1) "failed retrieval did not verify SDK metadata exactly once"
  let #[first, second] ← starts.get | fail "a validated Start was replayed after containment"
  expect (first == second && (← ids.calls.get) == 1) "eager retry changed the frozen Start"
  unless sdkMetadata do
    let .error (.exactStart (.eagerTaskHandoff _)) := result
      | fail "unsupported eager settlement did not fail closed after an ambiguous Start"
    expect (← settled.get).isEmpty "an unsupported generation received the eager token"
    return
  let .ok (.confirmed confirmation) := result
    | fail "a confirmed and contained eager Start became ambiguous"
  expect (confirmation.handle.identity.runId == "run-eager" && confirmation.taskTransferred)
    "containment lost the exact execution or transfer evidence"
  let some (.workflow link) := confirmation.link.bind (·.variant)
    | fail "containment lost the original Start link"
  expect (link.workflow_id == "linked-workflow" && link.run_id == "linked-run" &&
      link.reason == "origin") "containment changed the Start link"
  expect ((← settled.get) == #[(task.task_token, "workflow-1")])
    "the transferred lease was not settled once"

private def testEagerReplayCollision : IO Unit := do
  let current : Temporal.WorkflowClient.Description := {
    execution := { workflowId := "workflow-eager", runId := "run-current" }
    firstRunId := "run-first"
    status := Temporal.Proto.workflowExecutionStatusRunning.toInt32
  }
  let first : Temporal.WorkflowClient.Description := {
    current with
    execution := { current.execution with runId := "run-first" }
    status := Temporal.Proto.workflowExecutionStatusCompleted.toInt32
    requestIds := [("eager-request", {
      eventType := Temporal.Proto.eventWorkflowExecutionStarted.toInt32
      eventId := 1
      buffered := false
    })]
  }
  let h ← harness [.error unavailable, .error alreadyExists, .error alreadyExists]
    (descriptionResults := [.ok current, .ok first, .ok current, .ok first])
  let histories ← IO.mkRef (#[] : Array (Option String))
  let service : Service := {
    h.service with
    getStartEvidence := fun request => do
      histories.modify (·.push (request.execution.map (·.run_id)))
      let original := (← h.captured.get).starts[0]!
      let identity := if (← histories.get).size == 1 then "foreign" else original.identity
      pure (.ok {
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
        attributes := some (.workflow_execution_started_event_attributes {
          workflow_type := original.workflow_type
          task_queue := original.task_queue
          input := original.input
          workflow_execution_timeout := original.workflow_execution_timeout
          workflow_run_timeout := original.workflow_run_timeout
          workflow_task_timeout := original.workflow_task_timeout
          first_workflow_task_backoff := original.workflow_start_delay
          header := original.header
          identity
          original_execution_run_id := "run-first"
          first_execution_run_id := "run-first"
          attempt := 1
        })
      })
  }
  let ids ← generator ["eager-request"]
  let client ← match Client.ofService service config ids.generator
      (effects (← IO.mkRef 0) 1) with
    | .ok client => pure client
    | .error error => fail s!"eager Client construction failed: {repr error}"
  let handoff : EagerWorkflowTaskHandoff := {
    temporalNamespace := config.temporalNamespace
    taskQueue := config.defaultTaskQueue
    accept := fun _ => fail "collision fabricated an eager task"
    contain := fun _ _ => fail "collision fabricated a rejected task"
  }
  let retained ← match ← client.startWorkflowEager workflow
      { name := "eager-collision", count := 1 } { workflowId := "workflow-eager" } handoff with
    | .ok (.uncertain request) => pure request
    | _ => fail "lost eager Start acknowledgement did not retain evidence"
  let retained ← match ← client.replayWorkflowEager workflow retained handoff with
    | .ok (.uncertain request) => pure request
    | _ => fail "eager collision with foreign event 1 did not preserve ambiguity"
  match ← client.replayWorkflowEager workflow retained handoff with
  | .ok (.confirmed confirmation) =>
      expect (confirmation.handle.identity.runId == "run-current" &&
          confirmation.handle.firstRunId == some "run-first" &&
          !confirmation.taskTransferred && confirmation.link.isNone)
        "eager certification changed the chain or fabricated a task transfer"
  | _ => fail "eager replay collision did not certify matching event 1"
  let captured ← h.captured.get
  expect (captured.starts.size == 3 && (← ids.calls.get) == 1 &&
      (captured.descriptions.map fun request => request.execution.map (·.run_id)) ==
        #[some "", some "run-first", some "", some "run-first"] &&
      (← histories.get) == #[some "run-first", some "run-first"])
    "eager replay did not certify the first run after each collision"
  let initial ← encodeStart captured.starts[0]!
  for request in captured.starts do
    expect ((← encodeStart request) == initial) "eager collision changed the retained request"

private def testStandaloneActivityLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let starts ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.StartActivityExecutionRequest)
  let descriptions ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.DescribeActivityExecutionRequest)
  let polls ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.PollActivityExecutionRequest)
  let cancels ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.RequestCancelActivityExecutionRequest)
  let terminations ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.TerminateActivityExecutionRequest)
  let deletions ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.DeleteActivityExecutionRequest)
  let pauses ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.PauseActivityExecutionRequest)
  let unpauses ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.UnpauseActivityExecutionRequest)
  let resets ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.ResetActivityExecutionRequest)
  let optionUpdates ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.UpdateActivityExecutionOptionsRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let service : Service := {
    h.service with
    startActivityExecution := fun _ request => do
      starts.modify (·.push request)
      pure (.ok {
        run_id := "activity-run-1"
        started := true
        link := some configuredLink
      })
    describeActivityExecution := fun _ request => do
      descriptions.modify (·.push request)
      pure (.ok {
        run_id := "activity-run-1"
        info := some {
          activity_id := "activity-1"
          run_id := "activity-run-1"
          activity_type := some { name := "ExampleActivity" }
        }
      })
    pollActivityExecution := fun _ request => do
      polls.modify (·.push request)
      pure (.ok {
        run_id := "activity-run-1"
        outcome := some {
          value := some (.result (resultCodec.encode { summary := "done" }))
        }
      })
    requestCancelActivityExecution := fun _ request => do
      cancels.modify (·.push request); pure (.ok ())
    terminateActivityExecution := fun _ request => do
      terminations.modify (·.push request); pure (.ok ())
    deleteActivityExecution := fun _ request => do
      deletions.modify (·.push request); pure (.ok ())
    pauseActivityExecution := fun _ request => do
      pauses.modify (·.push request); pure (.ok ())
    unpauseActivityExecution := fun _ request => do
      unpauses.modify (·.push request); pure (.ok ())
    resetActivityExecution := fun _ request => do
      resets.modify (·.push request); pure (.ok ())
    updateActivityExecutionOptions := fun _ request => do
      optionUpdates.modify (·.push request)
      pure (.ok { activity_options := some (request.activity_options.getD {}) })
    listActivityExecutions := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      if page == 0 then
        pure (.ok {
          executions := #[{ activity_id := "activity-1", run_id := "run-a" }]
          next_page_token := "next-activity-page".toUTF8
        })
      else
        pure (.ok {
          executions := #[{ activity_id := "activity-2", run_id := "run-b" }]
        })
    countActivityExecutions := fun _ request => do
      expect (request.«namespace» == "payments" && request.query == "Running")
        "standalone Activity count changed its scope or query"
      pure (.ok { count := 2 })
  }
  let ids ← generator [
    "activity-start", "activity-cancel", "activity-terminate",
    "activity-pause", "activity-unpause", "activity-reset",
    "activity-update", "activity-restore"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"standalone Activity client failed: {repr error}"
  let definition : Temporal.Activity.Definition LaunchInput RunResult := {
    name := "ExampleActivity"
    inputCodec
    outputCodec := resultCodec
  }
  let cancellation ← Grpc.Cancellation.create
  let handle ← match ← client.startStandaloneActivity cancellation definition
      { name := "activity", count := 3 } {
        activityId := "activity-1"
        scheduleToCloseTimeout := some (duration 60)
        heartbeatTimeout := some (duration 10)
        header := some configuredHeader
        searchAttributes := some configuredSearchAttributes
        completionCallbacks := #[configuredCallback]
        links := #[configuredLink]
        priority := some configuredPriority
      } with
    | .ok (.confirmed confirmation) =>
        expect (confirmation.started && confirmation.link.isSome)
          "standalone Activity Start lost disposition or link"
        pure confirmation.handle
    | .ok (.uncertain _) => fail "successful standalone Activity Start was uncertain"
    | .error error => fail s!"standalone Activity Start failed: {repr error}"
  let startLog ← starts.get
  expect (startLog.size == 1 && startLog[0]!.request_id == "activity-start" &&
      startLog[0]!.activity_id == "activity-1" &&
      startLog[0]!.task_queue.any (·.name == "payments-default") &&
      startLog[0]!.input.isSome && startLog[0]!.header.isSome &&
      startLog[0]!.completion_callbacks.size == 1)
    "typed standalone Activity Start lost canonical configuration"
  match ← handle.describe cancellation (includeInput := true)
      (includeHeartbeatDetails := true) with
  | .ok response =>
      expect (response.info.any (·.activity_id == "activity-1"))
        "standalone Activity Describe lost exact identity"
  | .error error => fail s!"standalone Activity Describe failed: {repr error}"
  match ← handle.result cancellation with
  | .ok (.completed result) =>
      expect (result == { summary := "done" })
        "standalone Activity result did not use its typed converter"
  | .ok (.failed _ _) => fail "successful standalone Activity result became failure"
  | .error error => fail s!"standalone Activity result failed: {repr error}"
  match ← handle.requestCancel cancellation "stop" with
  | .ok () => pure () | .error error => fail s!"Activity cancel failed: {repr error}"
  match ← handle.terminate cancellation "force" with
  | .ok () => pure () | .error error => fail s!"Activity terminate failed: {repr error}"
  match ← handle.delete cancellation with
  | .ok () => pure () | .error error => fail s!"Activity delete failed: {repr error}"
  match ← handle.pause cancellation "maintenance" with
  | .ok () => pure () | .error error => fail s!"Activity pause failed: {repr error}"
  match ← handle.unpause cancellation { jitter := some {} } with
  | .error (.invalidActivityOptions "invalid Activity jitter") => pure ()
  | .error error =>
      fail s!"invalid Activity unpause jitter changed error family: {repr error}"
  | .ok () => fail "invalid Activity unpause jitter reached transport"
  match ← handle.reset cancellation { jitter := some {} } with
  | .error (.invalidActivityOptions "invalid Activity jitter") => pure ()
  | .error error =>
      fail s!"invalid Activity reset jitter changed error family: {repr error}"
  | .ok () => fail "invalid Activity reset jitter reached transport"
  match ← handle.unpause cancellation {
      reason := "resume", jitter := some (duration 3) } with
  | .ok () => pure () | .error error => fail s!"Activity unpause failed: {repr error}"
  match ← handle.reset cancellation {
      keepPaused := true
      jitter := some (duration 4)
      restoreOriginalOptions := true
      resetHeartbeat := true
    } with
  | .ok () => pure () | .error error => fail s!"Activity reset failed: {repr error}"
  let changedOptions : ActivityExecutionOptions := {
    heartbeat_timeout := some (duration 12)
    priority := some configuredPriority
  }
  match ← handle.updateExecutionOptions cancellation
      (.set changedOptions #[.heartbeatTimeout, .priority]) with
  | .ok response =>
      expect response.activity_options.isSome
        "Activity options update lost canonical response options"
  | .error error => fail s!"Activity options update failed: {repr error}"
  match ← handle.updateExecutionOptions cancellation .restoreOriginal with
  | .ok _ => pure ()
  | .error error => fail s!"Activity options restoration failed: {repr error}"
  match ← handle.updateExecutionOptions cancellation
      (.set changedOptions #[.priority, .priority]) with
  | .error (.invalidActivityOptions _) => pure ()
  | .error error => fail s!"duplicate Activity options mask returned {repr error}"
  | .ok _ => fail "duplicate Activity options mask reached transport"
  match ← handle.updateExecutionOptions cancellation (.set {
      schedule_to_close_timeout := some {}
    } #[.scheduleToCloseTimeout]) with
  | .error (.invalidActivityOptions
      "invalid Activity schedule-to-close timeout") => pure ()
  | .error error =>
      fail s!"invalid Activity options timeout changed error family: {repr error}"
  | .ok _ => fail "invalid Activity options timeout reached transport"
  expect ((← ids.calls.get) == 8 && (← optionUpdates.get).size == 2)
    "invalid Activity options update consumed an ID or reached transport"
  expect ((← cancels.get)[0]?.any fun request =>
      request.run_id == "activity-run-1" && request.request_id == "activity-cancel")
    "standalone Activity cancellation was not exact-run/idempotent"
  expect ((← terminations.get)[0]?.any fun request =>
      request.run_id == "activity-run-1" && request.request_id == "activity-terminate")
    "standalone Activity termination was not exact-run/idempotent"
  expect ((← deletions.get)[0]?.any (·.run_id == "activity-run-1"))
    "standalone Activity deletion was not exact-run"
  let pauseLog ← pauses.get
  expect (pauseLog[0]?.any fun request =>
      request.run_id == "activity-run-1" &&
      request.request_id == "activity-pause" &&
      request.resource_id == "activity:activity-1" &&
      request.workflow_id.isEmpty && request.reason == "maintenance")
    "standalone Activity pause lost exact routing or idempotency"
  let unpauseLog ← unpauses.get
  expect (unpauseLog[0]?.any fun request =>
      request.run_id == "activity-run-1" &&
      request.request_id == "activity-unpause" &&
      request.jitter.any (·.seconds == 3))
    "standalone Activity unpause lost exact routing or jitter"
  let resetLog ← resets.get
  expect (resetLog[0]?.any fun request =>
      request.request_id == "activity-reset" && request.keep_paused &&
      request.reset_heartbeat && request.restore_original_options &&
      request.jitter.any (·.seconds == 4))
    "standalone Activity reset lost canonical controls"
  let updateLog ← optionUpdates.get
  expect (updateLog.size == 2 &&
      updateLog[0]!.request_id == "activity-update" &&
      updateLog[0]!.update_mask.any (·.paths ==
        #["heartbeat_timeout", "priority"]) &&
      !updateLog[0]!.restore_original &&
      updateLog[1]!.request_id == "activity-restore" &&
      updateLog[1]!.restore_original &&
      updateLog[1]!.activity_options.isNone &&
      updateLog[1]!.update_mask.isNone)
    "standalone Activity option mutation changed mask or restore semantics"
  match ← client.listActivityExecutions cancellation {
      query := "ActivityType = 'ExampleActivity'", maximumPages := 2 } with
  | .ok executions =>
      expect (executions.size == 2)
        "standalone Activity bounded listing lost a page"
  | .error error => fail s!"standalone Activity listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-activity-page".toUTF8])
    "standalone Activity listing changed its opaque cursor"
  match ← client.countActivityExecutions cancellation "Running" with
  | .ok response =>
      expect (response.count == 2) "Activity count changed"
  | .error error => fail s!"standalone Activity count failed: {repr error}"

  let ambiguousService : Service := {
    h.service with
    startActivityExecution := fun _ _ =>
      pure (.error (.transport .localDeadlineExceeded))
  }
  let ambiguousClient ← match Client.ofService ambiguousService config
      (← generator ["activity-ambiguous"]).generator with
    | .ok client => pure client
    | .error error => fail s!"ambiguous Activity client failed: {repr error}"
  match ← ambiguousClient.startStandaloneActivity cancellation definition
      { name := "uncertain", count := 1 } {
        activityId := "activity-uncertain"
        startToCloseTimeout := some (duration 10)
      } with
  | .ok (.uncertain request) =>
      expect (request.request_id == "activity-ambiguous" &&
          request.activity_id == "activity-uncertain")
        "ambiguous Activity Start did not retain its immutable request"
  | .ok (.confirmed _) => fail "ambiguous Activity Start was falsely confirmed"
  | .error error => fail s!"ambiguous Activity Start lost custody: {repr error}"

private def testStandaloneActivitySearchAttributeValidation : IO Unit := do
  let h ← harness [started "unused"]
  let starts ← IO.mkRef 0
  let service : Service := {
    h.service with
    startActivityExecution := fun _ _ => do
      starts.modify (· + 1)
      pure (.ok { run_id := "must-not-start", started := true })
  }
  let ids ← generator ["must-not-consume"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error =>
        fail s!"standalone Activity validation client failed: {repr error}"
  let definition : Temporal.Activity.Definition LaunchInput RunResult := {
    name := "ExampleActivity"
    inputCodec
    outputCodec := resultCodec
  }
  let baseOptions : StandaloneActivityOptions := {
    activityId := "invalid-options"
    scheduleToCloseTimeout := some (duration 10)
  }
  match ({ baseOptions with retryPolicy := some {} }).validate with
  | .ok () => pure ()
  | .error error =>
      fail s!"unlimited Activity retry policy was rejected: {repr error}"
  let invalidOptions : Array (String × StandaloneActivityOptions) := #[
    ("duration", { baseOptions with scheduleToCloseTimeout := some {} }),
    ("retry policy", {
      baseOptions with retryPolicy := some { maximum_attempts := -1 }
    }),
    ("priority", { baseOptions with priority := some { priority_key := -1 } }),
    ("completion callback", {
      baseOptions with completionCallbacks := #[{}]
    })
  ]
  for (detail, options) in invalidOptions do
    match options.validate with
    | .error (.invalidActivityOptions _) => pure ()
    | .error error =>
        fail s!"invalid Activity {detail} changed error family: {repr error}"
    | .ok () => fail s!"invalid Activity {detail} was accepted"
  let invalidPayload := {
    configuredSearchAttributePayload with
    metadata := configuredSearchAttributePayload.metadata.erase "type"
  }
  let invalidSearchAttributes : SearchAttributes := {
    indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
      "Tenant" invalidPayload
  }
  let cancellation ← Grpc.Cancellation.create
  match ← client.startStandaloneActivity cancellation definition
      { name := "invalid", count := 1 } {
        baseOptions with scheduleToCloseTimeout := some {}
      } with
  | .error (.invalidActivityOptions _) => pure ()
  | .error error =>
      fail s!"invalid Activity duration changed error family: {repr error}"
  | .ok _ => fail "invalid Activity duration was accepted"
  match ← client.startStandaloneActivity cancellation definition
      { name := "invalid", count := 1 } {
        activityId := "invalid-search-attributes"
        scheduleToCloseTimeout := some (duration 10)
        searchAttributes := some invalidSearchAttributes
      } with
  | .error (.invalidActivityOptions "invalid Activity search attributes") =>
      pure ()
  | .error error =>
      fail s!"invalid Activity Search Attributes changed error family: {repr error}"
  | .ok _ => fail "invalid Activity Search Attributes were accepted"
  expect ((← starts.get) == 0 && (← ids.calls.get) == 0)
    "invalid Activity Search Attributes reached transport or consumed an ID"

private def testStandaloneNexusOperationLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let starts ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.StartNexusOperationExecutionRequest)
  let descriptions ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.DescribeNexusOperationExecutionRequest)
  let polls ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.PollNexusOperationExecutionRequest)
  let cancels ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.RequestCancelNexusOperationExecutionRequest)
  let terminations ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.TerminateNexusOperationExecutionRequest)
  let deletions ← IO.mkRef (#[] : Array
    Temporal.WorkflowClient.DeleteNexusOperationExecutionRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let service : Service := {
    h.service with
    startNexusOperationExecution := fun _ request => do
      starts.modify (·.push request)
      pure (.ok { run_id := "nexus-run-1", started := true })
    describeNexusOperationExecution := fun _ request => do
      descriptions.modify (·.push request)
      pure (.ok {
        run_id := "nexus-run-1"
        info := some { operation_id := "operation-1", run_id := "nexus-run-1" }
      })
    pollNexusOperationExecution := fun _ request => do
      polls.modify (·.push request)
      pure (.ok {
        run_id := "nexus-run-1"
        wait_stage := .NEXUS_OPERATION_WAIT_STAGE_CLOSED
        outcome := some (.result (resultCodec.encode { summary := "nexus-done" }).payloads[0]!)
      })
    requestCancelNexusOperationExecution := fun _ request => do
      cancels.modify (·.push request); pure (.ok ())
    terminateNexusOperationExecution := fun _ request => do
      terminations.modify (·.push request); pure (.ok ())
    deleteNexusOperationExecution := fun _ request => do
      deletions.modify (·.push request); pure (.ok ())
    listNexusOperationExecutions := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      if page == 0 then pure (.ok {
        operations := #[{ operation_id := "operation-1", run_id := "run-a" }]
        next_page_token := "next-nexus-page".toUTF8
      }) else pure (.ok {
        operations := #[{ operation_id := "operation-2", run_id := "run-b" }]
      })
    countNexusOperationExecutions := fun _ request => do
      expect (request.«namespace» == "payments" && request.query == "Running")
        "Nexus operation count changed its scope or query"
      pure (.ok { count := 2 })
  }
  let ids ← generator ["nexus-start", "nexus-cancel", "nexus-terminate"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Nexus operation client failed: {repr error}"
  let nexusInputCodec : Temporal.Payloads.Codec String := {
    encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
    decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "input"
  }
  let definition : Temporal.Nexus.Definition String RunResult := {
    service := "Payments"
    operation := "Charge"
    inputCodec := nexusInputCodec
    outputCodec := resultCodec
  }
  let cancellation ← Grpc.Cancellation.create
  let handle ← match ← client.startStandaloneNexusOperation cancellation definition
      "charge" {
        operationId := "operation-1"
        endpoint := "payments-endpoint"
        scheduleToCloseTimeout := duration 60
        scheduleToStartTimeout := some (duration 10)
        startToCloseTimeout := some (duration 30)
        nexusHeader := ({} : Std.HashMap String String).insert "traceparent" "trace"
      } with
    | .ok (.confirmed start) =>
        expect start.started "Nexus operation Start lost disposition"
        pure start.handle
    | .ok (.uncertain _) => fail "successful Nexus operation Start was uncertain"
    | .error error => fail s!"Nexus operation Start failed: {repr error}"
  let startLog ← starts.get
  expect (startLog.size == 1 && startLog[0]!.request_id == "nexus-start" &&
      startLog[0]!.operation_id == "operation-1" &&
      startLog[0]!.service == "Payments" && startLog[0]!.operation == "Charge" &&
      startLog[0]!.input.isSome && startLog[0]!.nexus_header.contains "traceparent")
    "typed Nexus operation Start lost canonical configuration"
  match ← handle.describe cancellation (includeInput := true) with
  | .ok response => expect response.info.isSome "Nexus Describe lost info"
  | .error error => fail s!"Nexus Describe failed: {repr error}"
  match ← handle.result cancellation with
  | .ok (.completed result) =>
      expect (result == { summary := "nexus-done" }) "Nexus result decoding changed"
  | .ok (.failed _) => fail "successful Nexus operation became failure"
  | .error error => fail s!"Nexus result failed: {repr error}"
  match ← handle.requestCancel cancellation "stop" with
  | .ok () => pure () | .error error => fail s!"Nexus cancel failed: {repr error}"
  match ← handle.terminate cancellation "force" with
  | .ok () => pure () | .error error => fail s!"Nexus terminate failed: {repr error}"
  match ← handle.delete cancellation with
  | .ok () => pure () | .error error => fail s!"Nexus delete failed: {repr error}"
  expect ((← descriptions.get)[0]?.any (·.run_id == "nexus-run-1") &&
      (← polls.get)[0]?.any fun request =>
        request.run_id == "nexus-run-1" &&
          request.wait_stage == .NEXUS_OPERATION_WAIT_STAGE_CLOSED)
    "Nexus exact-run Describe/result routing changed"
  expect ((← cancels.get)[0]?.any fun request =>
      request.run_id == "nexus-run-1" && request.request_id == "nexus-cancel")
    "Nexus cancellation was not exact-run/idempotent"
  expect ((← terminations.get)[0]?.any fun request =>
      request.run_id == "nexus-run-1" && request.request_id == "nexus-terminate")
    "Nexus termination was not exact-run/idempotent"
  expect ((← deletions.get)[0]?.any (·.run_id == "nexus-run-1"))
    "Nexus deletion was not exact-run"
  match ← client.listNexusOperationExecutions cancellation {
      query := "Service = 'Payments'", maximumPages := 2 } with
  | .ok operations => expect (operations.size == 2) "Nexus listing lost a page"
  | .error error => fail s!"Nexus listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-nexus-page".toUTF8])
    "Nexus listing changed its opaque cursor"
  match ← client.countNexusOperationExecutions cancellation "Running" with
  | .ok response => expect (response.count == 2) "Nexus count changed"
  | .error error => fail s!"Nexus count failed: {repr error}"
  let invalidDefinition : Temporal.Nexus.Definition LaunchInput RunResult := {
    service := "Payments", operation := "Charge", inputCodec
    outputCodec := resultCodec
  }
  match ← client.startStandaloneNexusOperation cancellation invalidDefinition
      { name := "invalid", count := 1 } {
        operationId := "invalid-operation"
        endpoint := "payments-endpoint"
        scheduleToCloseTimeout := duration 10
      } with
  | .error (.invalidNexusOperationOptions _) => pure ()
  | .error error => fail s!"multi-payload Nexus input returned {repr error}"
  | .ok _ => fail "multi-payload Nexus input reached transport"
  expect ((← ids.calls.get) == 3 && (← starts.get).size == 1)
    "invalid Nexus input consumed a request ID or reached transport"

  let ambiguousService : Service := {
    h.service with
    startNexusOperationExecution := fun _ _ =>
      pure (.error (.transport .localDeadlineExceeded))
  }
  let ambiguousClient ← match Client.ofService ambiguousService config
      (← generator ["nexus-ambiguous"]).generator with
    | .ok client => pure client
    | .error error => fail s!"ambiguous Nexus client failed: {repr error}"
  match ← ambiguousClient.startStandaloneNexusOperation cancellation definition
      "charge" {
        operationId := "operation-uncertain"
        endpoint := "payments-endpoint"
        scheduleToCloseTimeout := duration 10
      } with
  | .ok (.uncertain request) =>
      expect (request.request_id == "nexus-ambiguous" &&
          request.operation_id == "operation-uncertain" &&
          request.service == "Payments" && request.operation == "Charge")
        "ambiguous Nexus Start did not retain its exact request"
  | .ok (.confirmed _) => fail "ambiguous Nexus Start was falsely confirmed"
  | .error error => fail s!"ambiguous Nexus Start lost custody: {repr error}"

private def testStandaloneNexusSearchAttributeValidation : IO Unit := do
  let h ← harness [started "unused"]
  let starts ← IO.mkRef 0
  let service : Service := {
    h.service with
    startNexusOperationExecution := fun _ _ => do
      starts.modify (· + 1)
      pure (.ok { run_id := "must-not-start", started := true })
  }
  let ids ← generator ["must-not-consume"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error =>
        fail s!"Nexus validation client failed: {repr error}"
  let inputCodec : Temporal.Payloads.Codec String := {
    encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
    decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "input"
  }
  let definition : Temporal.Nexus.Definition String RunResult := {
    service := "Payments"
    operation := "Charge"
    inputCodec
    outputCodec := resultCodec
  }
  let invalidPayload := {
    configuredSearchAttributePayload with
    metadata := configuredSearchAttributePayload.metadata.erase "type"
  }
  let invalidSearchAttributes : SearchAttributes := {
    indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
      "Tenant" invalidPayload
  }
  let cancellation ← Grpc.Cancellation.create
  match ← client.startStandaloneNexusOperation cancellation definition "charge" {
      operationId := "invalid-search-attributes"
      endpoint := "payments-endpoint"
      scheduleToCloseTimeout := duration 10
      searchAttributes := some invalidSearchAttributes
    } with
  | .error (.invalidNexusOperationOptions "invalid Nexus search attributes") =>
      pure ()
  | .error error =>
      fail s!"invalid Nexus Search Attributes changed error family: {repr error}"
  | .ok _ => fail "invalid Nexus Search Attributes were accepted"
  expect ((← starts.get) == 0 && (← ids.calls.get) == 0)
    "invalid Nexus Search Attributes reached transport or consumed an ID"

private def testBatchOperationLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let starts ← IO.mkRef (#[] : Array Temporal.WorkflowClient.StartBatchOperationRequest)
  let stops ← IO.mkRef (#[] : Array Temporal.WorkflowClient.StopBatchOperationRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let service : Service := {
    h.service with
    startBatchOperation := fun _ request => do
      starts.modify (·.push request)
      pure (.ok ())
    stopBatchOperation := fun _ request => do
      stops.modify (·.push request)
      pure (.ok ())
    describeBatchOperation := fun _ request => pure (.ok {
      job_id := request.job_id, total_operation_count := 5,
      complete_operation_count := 3 })
    listBatchOperations := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      if page == 0 then pure (.ok {
        operation_info := #[{ job_id := "batch-1" }]
        next_page_token := "next-batch-page".toUTF8
      }) else pure (.ok { operation_info := #[{ job_id := "batch-2" }] })
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Batch client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  let handle ← match ← client.startBatchOperation cancellation {
      jobId := "batch-1"
      reason := "notify running workflows"
      target := .visibilityQuery "ExecutionStatus = 'Running'"
      operation := .signalWorkflows {
        signal := "refresh"
        input := some (inputCodec.encode { name := "batch", count := 1 })
        identity := "caller-must-not-control-this"
      }
      maxOperationsPerSecond := 25.0
    } with
  | .ok handle => pure handle
  | .error error => fail s!"Batch Start failed: {repr error}"
  let startLog ← starts.get
  expect (startLog.size == 1 && startLog[0]!.job_id == "batch-1" &&
      startLog[0]!.visibility_query == "ExecutionStatus = 'Running'" &&
      startLog[0]!.target_executions.isEmpty &&
      startLog[0]!.max_operations_per_second == 25.0 &&
      startLog[0]!.operation.any (fun
        | .signal_operation signal =>
            signal.signal == "refresh" && signal.identity == "lean-client@test"
        | _ => false))
    "typed Batch Start lost selector, rate, operation, or SDK identity"
  match ← handle.describe cancellation with
  | .ok response =>
      expect (response.job_id == "batch-1" && response.total_operation_count == 5)
        "Batch Describe lost exact job progress"
  | .error error => fail s!"Batch Describe failed: {repr error}"
  match ← handle.stop cancellation "operator stop" with
  | .ok () => pure ()
  | .error error => fail s!"Batch Stop failed: {repr error}"
  expect ((← stops.get)[0]?.any fun request =>
      request.job_id == "batch-1" && request.identity == "lean-client@test" &&
        request.reason == "operator stop")
    "Batch Stop lost durable job identity or operator identity"
  match ← client.listBatchOperations cancellation { maximumPages := 2 } with
  | .ok operations => expect (operations.size == 2) "Batch listing lost a page"
  | .error error => fail s!"Batch listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-batch-page".toUTF8])
    "Batch listing changed its opaque cursor"
  match ← client.startBatchOperation cancellation {
      jobId := "invalid-batch", reason := "reason"
      target := .executions #[]
      operation := .cancelWorkflows
    } with
  | .error (.invalidBatchOperationOptions _) => pure ()
  | .error error => fail s!"empty Batch target returned {repr error}"
  | .ok _ => fail "empty Batch target reached transport"
  expect ((← starts.get).size == 1 && (← ids.calls.get) == 0)
    "invalid Batch Start reached transport or consumed a request ID"

private def testWorkflowRuleLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let creates ← IO.mkRef (#[] : Array Temporal.WorkflowClient.CreateWorkflowRuleRequest)
  let triggers ← IO.mkRef (#[] : Array Temporal.WorkflowClient.TriggerWorkflowRuleRequest)
  let deletions ← IO.mkRef (#[] : Array Temporal.WorkflowClient.DeleteWorkflowRuleRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let spec : WorkflowRuleSpec := {
    id := "pause-expensive-activities"
    trigger := some (.activity_start { predicate := "ActivityAttempt >= 3" })
    visibility_query := "ExecutionStatus = 'Running'"
    actions := #[{ variant := some (.activity_pause {}) }]
  }
  let service : Service := {
    h.service with
    createWorkflowRule := fun _ request => do
      creates.modify (·.push request)
      pure (.ok { rule := some {
        spec := request.spec, created_by_identity := request.identity,
        description := request.description }, job_id := "force-scan-job" })
    describeWorkflowRule := fun _ request => pure (.ok {
      rule := some { spec := some { spec with id := request.rule_id } }
    })
    deleteWorkflowRule := fun _ request => do
      deletions.modify (·.push request)
      pure (.ok ())
    triggerWorkflowRule := fun _ request => do
      triggers.modify (·.push request)
      pure (.ok { applied := true })
    listWorkflowRules := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      if page == 0 then pure (.ok {
        rules := #[{ spec := some spec }]
        next_page_token := "next-rule-page".toUTF8
      }) else pure (.ok { rules := #[{ spec := some { spec with id := "rule-2" } }] })
  }
  let ids ← generator ["rule-create"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Workflow Rule client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  let created ← match ← client.createWorkflowRule cancellation {
      spec, description := "pause repeatedly failing Activities", forceScan := true } with
    | .ok created => pure created
    | .error error => fail s!"Workflow Rule Create failed: {repr error}"
  expect (created.handle.ruleId == spec.id &&
      created.batchJobId == some "force-scan-job")
    "Workflow Rule Create lost handle or force-scan job"
  let createLog ← creates.get
  expect (createLog[0]?.any fun request =>
      request.request_id == "rule-create" && request.identity == "lean-client@test" &&
        request.force_scan && request.spec.any (·.id == spec.id))
    "Workflow Rule Create lost idempotency, identity, or generated spec"
  match ← created.handle.describe cancellation with
  | .ok rule => expect (rule.spec.any (·.id == spec.id)) "Rule Describe changed ID"
  | .error error => fail s!"Workflow Rule Describe failed: {repr error}"
  match ← created.handle.trigger cancellation { workflow_id := "workflow-1", run_id := "run-1" } with
  | .ok applied => expect applied "stored Workflow Rule was not applied"
  | .error error => fail s!"stored Workflow Rule Trigger failed: {repr error}"
  match ← client.triggerWorkflowRuleSpec cancellation
      { workflow_id := "workflow-2" } { spec with id := "" } with
  | .ok applied => expect applied "inline Workflow Rule was not applied"
  | .error error => fail s!"inline Workflow Rule Trigger failed: {repr error}"
  let triggerLog ← triggers.get
  expect (triggerLog.size == 2 && triggerLog.all (·.identity == "lean-client@test") &&
      triggerLog[0]!.rule.any (fun | .id id => id == spec.id | _ => false) &&
      triggerLog[1]!.rule.any (fun | .spec value => value.id.isEmpty | _ => false))
    "Workflow Rule Trigger lost stored/inline selection or Client identity"
  match ← created.handle.delete cancellation with
  | .ok () => pure ()
  | .error error => fail s!"Workflow Rule Delete failed: {repr error}"
  expect ((← deletions.get)[0]?.any (·.rule_id == spec.id))
    "Workflow Rule Delete changed durable identity"
  match ← client.listWorkflowRules cancellation { maximumPages := 2 } with
  | .ok rules => expect (rules.size == 2) "Workflow Rule listing lost a page"
  | .error error => fail s!"Workflow Rule listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-rule-page".toUTF8])
    "Workflow Rule listing changed its opaque cursor"

private def testWorkerVisibilityLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let heartbeats ← IO.mkRef (#[] : Array Temporal.WorkflowClient.RecordWorkerHeartbeatRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let service : Service := {
    h.service with
    recordWorkerHeartbeat := fun _ request => do
      heartbeats.modify (·.push request)
      pure (.ok ())
    listWorkers := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      if page == 0 then pure (.ok {
        workers := #[{ worker_instance_key := "worker-1" }]
        next_page_token := "next-worker-page".toUTF8
      }) else pure (.ok { workers := #[{ worker_instance_key := "worker-2" }] })
    describeWorker := fun _ request =>
      let heartbeat : WorkerHeartbeat := {
        worker_instance_key := request.worker_instance_key
        worker_identity := "worker@test"
        task_queue := "payments-default"
      }
      pure (.ok { worker_info := some { worker_heartbeat := some heartbeat } })
    countWorkers := fun _ request => do
      expect (request.«namespace» == "payments" && request.query == "Running" &&
        request.include_system_workers) "Worker Count lost namespace or filters"
      pure (.ok { count := 2 })
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Worker visibility client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  let heartbeat : WorkerHeartbeat := {
    worker_instance_key := "worker-1"
    worker_identity := "worker@test"
    task_queue := "payments-default"
  }
  match ← client.recordWorkerHeartbeat cancellation "grouping-1" #[heartbeat] with
  | .ok () => pure ()
  | .error error => fail s!"Worker heartbeat failed: {repr error}"
  expect ((← heartbeats.get)[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.resource_id == "grouping-1" && request.worker_heartbeat.size == 1)
    "Worker heartbeat lost namespace, SDK identity, grouping, or snapshot"
  match ← client.describeWorker cancellation "worker-1" with
  | .ok info => expect (info.worker_heartbeat.any
      (·.worker_instance_key == "worker-1")) "Worker Describe changed instance identity"
  | .error error => fail s!"Worker Describe failed: {repr error}"
  match ← client.listWorkers cancellation {
      query := "Running", includeSystemWorkers := true, maximumPages := 2 } with
  | .ok workers => expect (workers.size == 2) "Worker listing lost a page"
  | .error error => fail s!"Worker listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-worker-page".toUTF8])
    "Worker listing changed its opaque cursor"
  match ← client.countWorkers cancellation "Running" true with
  | .ok response => expect (response.count == 2) "Worker Count changed result"
  | .error error => fail s!"Worker Count failed: {repr error}"
  match ← client.recordWorkerHeartbeat cancellation "grouping-1" #[] with
  | .error (.invalidWorkerHeartbeat _) => pure ()
  | .error error => fail s!"empty Worker heartbeat returned {repr error}"
  | .ok () => fail "empty Worker heartbeat reached transport"
  expect ((← heartbeats.get).size == 1 && (← ids.calls.get) == 0)
    "invalid Worker heartbeat reached transport or consumed a request ID"

private def testNamespaceManagementLifecycle : IO Unit := do
  let h ← harness [started "unused"]
  let registrations ← IO.mkRef (#[] : Array Temporal.WorkflowClient.RegisterNamespaceRequest)
  let descriptions ← IO.mkRef (#[] : Array Temporal.WorkflowClient.DescribeNamespaceRequest)
  let listTokens ← IO.mkRef (#[] : Array ByteArray)
  let listPage ← IO.mkRef 0
  let updates ← IO.mkRef (#[] : Array Temporal.WorkflowClient.UpdateNamespaceRequest)
  let deprecations ← IO.mkRef (#[] : Array Temporal.WorkflowClient.DeprecateNamespaceRequest)
  let service : Service := {
    h.service with
    registerNamespace := fun _ request => do
      registrations.modify (·.push request)
      pure (.ok ())
    describeNamespace := fun _ request => do
      descriptions.modify (·.push request)
      let name := if request.«namespace».isEmpty then "payments" else request.«namespace»
      let id := if request.id.isEmpty then "namespace-id" else request.id
      pure (.ok { namespace_info := some { name, id } })
    listNamespaces := fun _ request => do
      listTokens.modify (·.push request.next_page_token)
      let page ← listPage.get
      listPage.set (page + 1)
      let name := if page == 0 then "payments" else "billing"
      let id := if page == 0 then "namespace-id" else "billing-id"
      let description : NamespaceDescription := {
        namespace_info := some { name, id }
      }
      if page == 0 then pure (.ok {
        namespaces := #[description]
        next_page_token := "next-namespace-page".toUTF8
      }) else pure (.ok { namespaces := #[description] })
    updateNamespace := fun _ request => do
      updates.modify (·.push request)
      pure (.ok { namespace_info := some { name := request.«namespace» } })
    deprecateNamespace := fun _ request => do
      deprecations.modify (·.push request)
      pure (.ok ())
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Namespace management client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  match ← client.registerNamespace cancellation {
      «namespace» := "analytics", description := "analytics workflows" } with
  | .ok () => pure ()
  | .error error => fail s!"Namespace Register failed: {repr error}"
  expect ((← registrations.get)[0]?.any fun request =>
      request.«namespace» == "analytics" && request.description == "analytics workflows")
    "Namespace Register changed the generated request"
  match ← client.describeNamespace cancellation "payments" true with
  | .ok response => do
      expect (response.namespace_info.any
        (fun info => info.name == "payments" && info.id == "namespace-id"))
        "Namespace Describe changed identity"
  | .error error => fail s!"Namespace Describe failed: {repr error}"
  match ← client.describeNamespaceById cancellation "namespace-id" with
  | .ok _ => pure ()
  | .error error => fail s!"Namespace Describe-by-ID failed: {repr error}"
  expect ((← descriptions.get).size == 2 &&
      (← descriptions.get)[0]!.weak_consistency &&
      (← descriptions.get)[1]!.id == "namespace-id")
    "Namespace Describe lost selector or consistency mode"
  match ← client.listNamespaces cancellation { maximumPages := 2 } with
  | .ok namespaces => expect (namespaces.size == 2) "Namespace listing lost a page"
  | .error error => fail s!"Namespace listing failed: {repr error}"
  expect ((← listTokens.get) == #[ByteArray.empty, "next-namespace-page".toUTF8])
    "Namespace listing changed its opaque cursor"
  match ← client.updateNamespace cancellation { «namespace» := "payments" } with
  | .ok response => do
      expect (response.namespace_info.any (·.name == "payments"))
        "Namespace Update changed response"
  | .error error => fail s!"Namespace Update failed: {repr error}"
  match ← client.deprecateNamespace cancellation "payments" "admin-token" with
  | .ok () => pure ()
  | .error error => fail s!"Namespace Deprecate failed: {repr error}"
  expect ((← updates.get).size == 1 && (← deprecations.get)[0]!.security_token == "admin-token")
    "Namespace mutation changed the generated request"
  match ← client.registerNamespace cancellation { «namespace» := " " } with
  | .error (.invalidNamespaceManagementRequest _) => pure ()
  | .error error => fail s!"invalid Namespace Register returned {repr error}"
  | .ok () => fail "invalid Namespace Register reached transport"
  expect ((← registrations.get).size == 1 && (← ids.calls.get) == 0)
    "invalid Namespace request reached transport or consumed a request ID"

private def testTaskQueueManagement : IO Unit := do
  let h ← harness [started "unused"]
  let descriptions ← IO.mkRef (#[] : Array Temporal.WorkflowClient.DescribeTaskQueueRequest)
  let partitions ← IO.mkRef (#[] : Array Temporal.WorkflowClient.ListTaskQueuePartitionsRequest)
  let updates ← IO.mkRef (#[] : Array Temporal.WorkflowClient.UpdateTaskQueueConfigRequest)
  let service : Service := {
    h.service with
    describeTaskQueue := fun _ request => do
      descriptions.modify (·.push request)
      pure (.ok { stats := some { approximate_backlog_count := 3 } })
    listTaskQueuePartitions := fun _ request => do
      partitions.modify (·.push request)
      pure (.ok {
        workflow_task_queue_partitions := #[{ key := "0", owner_host_name := "host-a" }]
      })
    updateTaskQueueConfig := fun _ request => do
      updates.modify (·.push request)
      pure (.ok {})
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Task Queue management client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  match ← client.describeTaskQueue cancellation "payments-default"
      Temporal.Proto.taskQueueTypeActivity true true with
  | .ok response => do
      expect (response.stats.any (·.approximate_backlog_count == 3))
        "Task Queue Describe changed stats"
  | .error error => fail s!"Task Queue Describe failed: {repr error}"
  let describeLog ← descriptions.get
  expect (describeLog[0]?.any fun request =>
      request.«namespace» == "payments" && request.report_stats && request.report_config &&
        request.task_queue.any (·.name == "payments-default") &&
        request.task_queue_type == Temporal.Proto.taskQueueTypeActivity)
    "Task Queue Describe lost namespace, type, or reporting flags"
  match ← client.listTaskQueuePartitions cancellation "payments-default" with
  | .ok response => do
      expect (response.workflow_task_queue_partitions.size == 1)
        "Task Queue partition listing lost metadata"
  | .error error => fail s!"Task Queue partitions failed: {repr error}"
  expect ((← partitions.get)[0]?.any fun request =>
      request.«namespace» == "payments" &&
        request.task_queue.any (·.name == "payments-default"))
    "Task Queue partition listing lost namespace or queue"
  match ← client.updateTaskQueueConfig cancellation {
      «namespace» := "caller-must-not-control-this"
      identity := "caller-must-not-control-this"
      task_queue := "payments-default"
      task_queue_type := Temporal.Proto.taskQueueTypeActivity
      unset_fairness_weight_overrides := #["tenant-a"]
    } with
  | .ok _ => pure ()
  | .error error => fail s!"Task Queue config update failed: {repr error}"
  expect ((← updates.get)[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.task_queue == "payments-default" &&
        request.unset_fairness_weight_overrides == #["tenant-a"])
    "Task Queue config update lost SDK ownership or generated mutation fields"
  match ← client.describeTaskQueue cancellation " " with
  | .error (.invalidTaskQueueOptions _) => pure ()
  | .error error => fail s!"invalid Task Queue Describe returned {repr error}"
  | .ok _ => fail "invalid Task Queue Describe reached transport"
  expect ((← descriptions.get).size == 1 && (← ids.calls.get) == 0)
    "invalid Task Queue request reached transport or consumed a request ID"

private def testWorkerConfigManagement : IO Unit := do
  let h ← harness [started "unused"]
  let fetches ← IO.mkRef (#[] : Array Temporal.WorkflowClient.FetchWorkerConfigRequest)
  let updates ← IO.mkRef (#[] : Array Temporal.WorkflowClient.UpdateWorkerConfigRequest)
  let current : WorkerConfig := {
    workflow_cache_size := 128
    poller_behavior := some (.autoscaling_poller_behavior {
      min_pollers := 1, max_pollers := 8, initial_pollers := 2 })
  }
  let service : Service := {
    h.service with
    fetchWorkerConfig := fun _ request => do
      fetches.modify (·.push request)
      pure (.ok { worker_config := some current })
    updateWorkerConfig := fun _ request => do
      updates.modify (·.push request)
      let response := request.worker_config.map (fun config => .worker_config config)
      pure (.ok { response })
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"Worker config client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  match ← client.fetchWorkerConfig cancellation "worker-1" "grouping-1" "inspect" with
  | .ok observed => do
      expect (observed.workflow_cache_size == 128)
        "Worker config Fetch changed configuration"
  | .error error => fail s!"Worker config Fetch failed: {repr error}"
  let fetchLog ← fetches.get
  expect (fetchLog[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.reason == "inspect" && request.resource_id == "grouping-1" &&
        request.selector.any (fun selector => selector.selector.any
          (fun | .worker_instance_key key => key == "worker-1")))
    "Worker config Fetch lost SDK ownership or exact selector"
  let desired : WorkerConfig := { current with workflow_cache_size := 256 }
  match ← client.updateWorkerConfig cancellation "worker-1" "grouping-1" "resize"
      desired #["workflow_cache_size"] with
  | .ok observed => do
      expect (observed.workflow_cache_size == 256)
        "Worker config Update changed configuration"
  | .error error => fail s!"Worker config Update failed: {repr error}"
  let updateLog ← updates.get
  expect (updateLog[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.reason == "resize" && request.resource_id == "grouping-1" &&
        request.update_mask.any (·.paths == #["workflow_cache_size"]) &&
        request.worker_config.any (·.workflow_cache_size == 256))
    "Worker config Update lost SDK ownership, mask, or configuration"
  let invalid : WorkerConfig := {
    poller_behavior := some (.autoscaling_poller_behavior {
      min_pollers := 4, max_pollers := 2, initial_pollers := 3 })
  }
  match ← client.updateWorkerConfig cancellation "worker-1" "grouping-1" "resize"
      invalid #["poller_behavior"] with
  | .error (.invalidWorkerConfigOptions _) => pure ()
  | .error error => fail s!"invalid Worker config returned {repr error}"
  | .ok _ => fail "invalid Worker config reached transport"
  expect ((← updates.get).size == 1 && (← ids.calls.get) == 0)
    "invalid Worker config reached transport or consumed a request ID"

private def testWorkerDeploymentAdvancedManagement : IO Unit := do
  let h ← harness [started "unused"]
  let managers ← IO.mkRef (#[] : Array Temporal.WorkflowClient.SetWorkerDeploymentManagerRequest)
  let metadata ← IO.mkRef (#[] : Array Temporal.WorkflowClient.UpdateWorkerDeploymentVersionMetadataRequest)
  let computeUpdates ← IO.mkRef (#[] : Array Temporal.WorkflowClient.UpdateWorkerDeploymentVersionComputeConfigRequest)
  let computeValidations ← IO.mkRef (#[] : Array Temporal.WorkflowClient.ValidateWorkerDeploymentVersionComputeConfigRequest)
  let service : Service := {
    h.service with
    setWorkerDeploymentManager := fun _ request => do
      managers.modify (·.push request)
      pure (.ok { conflict_token := "manager-token".toUTF8 })
    updateWorkerDeploymentVersionMetadata := fun _ request => do
      metadata.modify (·.push request)
      pure (.ok { metadata := some {} })
    updateWorkerDeploymentVersionComputeConfig := fun _ request => do
      computeUpdates.modify (·.push request)
      pure (.ok ())
    validateWorkerDeploymentVersionComputeConfig := fun _ request => do
      computeValidations.modify (·.push request)
      pure (.ok ())
  }
  let ids ← generator ["compute-request"]
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"advanced Worker Deployment client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  match ← client.setWorkerDeploymentManager cancellation
      "payments-workers" (some "release-controller") "describe-token".toUTF8 with
  | .ok token => do
      expect (token == "manager-token".toUTF8)
        "Worker Deployment manager lost conflict token"
  | .error error => fail s!"Worker Deployment manager failed: {repr error}"
  expect ((← managers.get)[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.conflict_token == "describe-token".toUTF8 &&
        request.new_manager_identity.any (fun
          | .manager_identity identity => identity == "release-controller"
          | _ => false))
    "Worker Deployment manager lost authority, fence, or selection"
  match ← client.updateWorkerDeploymentVersionMetadata cancellation
      "payments-workers" "build-1" { remove_entries := #["retired"] } with
  | .ok _ => pure ()
  | .error error => fail s!"Worker Deployment metadata update failed: {repr error}"
  expect ((← metadata.get)[0]?.any fun request =>
      request.«namespace» == "payments" && request.identity == "lean-client@test" &&
        request.remove_entries == #["retired"] &&
        request.deployment_version.any (fun version =>
          version.deployment_name == "payments-workers" && version.build_id == "build-1"))
    "Worker Deployment metadata update lost version or generated mutation"
  let compute : WorkerDeploymentVersionComputeConfigUpdate := {
    remove_compute_config_scaling_groups := #["legacy"]
  }
  match ← client.validateWorkerDeploymentVersionComputeConfig cancellation
      "payments-workers" "build-1" compute with
  | .ok () => pure ()
  | .error error => fail s!"Worker Deployment compute validation failed: {repr error}"
  expect ((← computeValidations.get)[0]?.any fun request =>
      request.identity == "lean-client@test" &&
        request.remove_compute_config_scaling_groups == #["legacy"])
    "Worker Deployment compute validation changed generated configuration"
  match ← client.updateWorkerDeploymentVersionComputeConfig cancellation
      "payments-workers" "build-1" compute with
  | .ok () => pure ()
  | .error error => fail s!"Worker Deployment compute update failed: {repr error}"
  expect ((← computeUpdates.get)[0]?.any fun request =>
      request.identity == "lean-client@test" && request.request_id == "compute-request" &&
        request.remove_compute_config_scaling_groups == #["legacy"])
    "Worker Deployment compute update lost identity, idempotency, or configuration"
  expect ((← ids.calls.get) == 1)
    "compute validation consumed an ID or update did not consume exactly one"

private def testClusterMetadataDiscovery : IO Unit := do
  let h ← harness [started "unused"]
  let calls ← IO.mkRef (#[] : Array String)
  let service : Service := {
    h.service with
    getClusterInfo := fun _ => do
      calls.modify (·.push "cluster")
      pure (.ok {
        server_version := "1.31.1"
        cluster_id := "cluster-id"
        cluster_name := "primary"
        persistence_store := "postgres"
      })
    getSystemInfo := fun _ => do
      calls.modify (·.push "system")
      pure (.ok {
        server_version := "1.31.1"
        capabilities := some { nexus := true, server_scaled_deployments := true }
      })
    getSearchAttributes := fun _ => do
      calls.modify (·.push "search-attributes")
      pure (.ok { keys := Std.HashMap.ofList [
        ("Tenant", .INDEXED_VALUE_TYPE_KEYWORD)
      ] })
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"cluster metadata client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  match ← client.getClusterInfo cancellation with
  | .ok info => do
      expect (info.cluster_id == "cluster-id" && info.persistence_store == "postgres")
        "Cluster Info changed generated fields"
  | .error error => fail s!"Cluster Info failed: {repr error}"
  match ← client.getSystemInfo cancellation with
  | .ok info => do
      expect (info.capabilities.any fun capabilities =>
        capabilities.nexus && capabilities.server_scaled_deployments)
        "System Info changed capability flags"
  | .error error => fail s!"System Info failed: {repr error}"
  match ← client.getSearchAttributes cancellation with
  | .ok catalog => do
      expect (catalog.keys.contains "Tenant")
        "Search Attribute catalog changed generated keys"
  | .error error => fail s!"Search Attribute catalog failed: {repr error}"
  expect ((← calls.get) == #["cluster", "system", "search-attributes"] &&
      (← ids.calls.get) == 0)
    "cluster metadata discovery changed call order or consumed a request ID"

private def testArchivedWorkflowVisibility : IO Unit := do
  let h ← harness [started "unused"]
  let requests ← IO.mkRef (#[] : Array Temporal.WorkflowClient.ListArchivedRequest)
  let page ← IO.mkRef 0
  let service : Service := {
    h.service with
    listArchivedWorkflowExecutions := fun _ request => do
      requests.modify (·.push request)
      let current ← page.get
      page.set (current + 1)
      if current == 0 then
        pure (.ok {
          executions := #[{ execution := some {
            workflow_id := "archived-1", run_id := "run-1" } }]
          next_page_token := "next-archive-page".toUTF8
        })
      else
        pure (.ok {
          executions := #[{ execution := some {
            workflow_id := "archived-2", run_id := "run-2" } }]
        })
  }
  let ids ← generator []
  let client ← match Client.ofService service config ids.generator with
    | .ok client => pure client
    | .error error => fail s!"archived visibility client failed: {repr error}"
  let cancellation ← Grpc.Cancellation.create
  let executions ← match ← client.listArchivedWorkflowExecutions cancellation {
      query := "ExecutionStatus = 'Completed'", pageSize := 11, maximumPages := 2
    } with
    | .ok executions => pure executions
    | .error error => fail s!"archived visibility List failed: {repr error}"
  expect (executions.size == 2 &&
      executions[0]?.any (fun info =>
        info.execution.any (·.workflow_id == "archived-1")) &&
      executions[1]?.any (fun info =>
        info.execution.any (·.workflow_id == "archived-2")))
    "archived visibility pagination changed generated executions"
  let sent ← requests.get
  expect (sent.size == 2 && sent[0]!.«namespace» == "payments" &&
      sent[0]!.page_size == 11 &&
      sent[0]!.query == "ExecutionStatus = 'Completed'" &&
      sent[0]!.next_page_token.isEmpty &&
      sent[1]!.next_page_token == "next-archive-page".toUTF8)
    "archived visibility pagination changed scope, query, or opaque token"
  match ← client.listArchivedWorkflowExecutions cancellation { maximumPages := 0 } with
  | .error (.invalidVisibilityPageLimit 0) => pure ()
  | _ => fail "invalid archived visibility page limit was accepted"
  expect ((← requests.get).size == 2 && (← ids.calls.get) == 0)
    "invalid archived visibility List reached transport or consumed an ID"

def run : IO Unit := do
  testRequestConstructionAndDefaults
  testWorkflowPayloadCodecs
  testConfiguredWorkflowOptions
  testSignalWithStartConstructionAndConfirmation
  testTypedExecute
  testValidationBeforeEffects
  testUpdateWithStartConstructionAndHandles
  testUpdateWithStartUncertaintyAndErrors
  testUncertainStartPropagation
  testPreparedWorkflowStart
  testPreparedWorkflowReplay
  testPreparedWireBytes
  testReplayNamespaceFailure
  testProductionHandleNamespaceScope
  testReplayWorkflowStart
  testReplayWorkflowStartNotRecoverable
  testSignalWithStartErrorCustody
  testExistingHandle
  testCurrentWorkflowHandle
  testWorkerDeploymentManagement
  testEagerWorkflowStartHandoff
  testContainedEagerStartEvidence .missingToken
  testContainedEagerStartEvidence .mismatchedWorkflowId
  testContainedEagerStartEvidence .missingToken (conflictingFirstRun := true)
  testContainedEagerStartEvidence .mismatchedWorkflowId (conflictingFirstRun := true)
  testContainedEagerStartEvidence (.afterAmbiguity true)
  testContainedEagerStartEvidence (.afterAmbiguity false)
  testEagerReplayCollision
  testStandaloneActivityLifecycle
  testStandaloneActivitySearchAttributeValidation
  testStandaloneNexusOperationLifecycle
  testStandaloneNexusSearchAttributeValidation
  testBatchOperationLifecycle
  testWorkflowRuleLifecycle
  testWorkerVisibilityLifecycle
  testNamespaceManagementLifecycle
  testTaskQueueManagement
  testWorkerConfigManagement
  testWorkerDeploymentAdvancedManagement
  testClusterMetadataDiscovery
  testArchivedWorkflowVisibility
  IO.println "Temporal high-level Client tests passed"

end Temporal.Test.ClientFacade

def main : IO Unit :=
  Temporal.Test.ClientFacade.run
