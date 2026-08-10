import Temporal.Client.WorkflowHandle

namespace Temporal.Test.WorkflowUpdate

open Temporal

private abbrev WireClient := Temporal.WorkflowClient.Client
private abbrev WireError := Temporal.WorkflowClient.UpdateError
private abbrev UpdateRequest := Temporal.WorkflowClient.UpdateRequest
private abbrev UpdateResponse := Temporal.WorkflowClient.UpdateResponse
private abbrev PollRequest := Temporal.WorkflowClient.PollUpdateRequest
private abbrev PollResponse := Temporal.WorkflowClient.PollUpdateResponse

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Temporal.Payloads.stringPayload value]
  }
  decode := fun payloads => do
    let value ← Temporal.Payloads.singleDocumentValue payloads "Workflow Update"
    match value with
    | .string text => pure text
    | _ => throw (.invalidResult "Workflow Update")
}

private def wireReference
    (workflowId : String := "workflow-1")
    (runId : String := "run-1")
    (updateId : String := "update-1") :
    _root_.temporal.api.update.v1.UpdateRef := {
  workflow_execution := some {
    workflow_id := workflowId
    run_id := runId
  }
  update_id := updateId
}

private def wireOutcome (value : String) :
    _root_.temporal.api.update.v1.Outcome := {
  value := some (.success (stringCodec.encode value))
}

private def updateResponse
    (stage : Temporal.WorkflowClient.UpdateStage)
    (outcome : Option _root_.temporal.api.update.v1.Outcome := none)
    (reference : _root_.temporal.api.update.v1.UpdateRef := wireReference) :
    UpdateResponse := {
  update_ref := some reference
  stage := stage.toWire
  outcome
}

private def pollResponse
    (stage : Temporal.WorkflowClient.UpdateStage)
    (outcome : Option _root_.temporal.api.update.v1.Outcome := none)
    (reference : _root_.temporal.api.update.v1.UpdateRef := wireReference) :
    PollResponse := {
  update_ref := some reference
  stage := stage.toWire
  outcome
}

private def request : UpdateRequest := {
  «namespace» := "default"
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  wait_policy := some {
    lifecycle_stage := Temporal.WorkflowClient.UpdateStage.accepted.toWire
  }
  request := some {
    «meta» := some {
      update_id := "update-1"
      identity := "lean-client@test"
    }
    input := some {
      name := "set-value"
      args := some (stringCodec.encode "input")
    }
    request_id := ""
  }
}

private def pollRequest : PollRequest := {
  «namespace» := "default"
  update_ref := some wireReference
  identity := "lean-client@test"
  wait_policy := some {
    lifecycle_stage := Temporal.WorkflowClient.UpdateStage.completed.toWire
  }
}

private structure CallShape where
  path : String
  deadlineSeconds : Option Nat
  cancellation : Bool
deriving BEq, Repr

private structure Captured where
  calls : Array CallShape := #[]
  updates : Array UpdateRequest := #[]
  polls : Array PollRequest := #[]
  cancellations : Array Temporal.Cancellation := #[]

private structure Harness where
  captured : IO.Ref Captured
  updateResponses : IO.Ref (List UpdateResponse)
  pollResponses : IO.Ref (List PollResponse)

private def Harness.client (harness : Harness) : WireClient :=
  Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun method encode decode deadline cancellation value => do
      harness.captured.modify fun captured => {
        captured with
        calls := captured.calls.push {
          path := method.path
          deadlineSeconds := deadline.map (·.seconds)
          cancellation := cancellation.isSome
        }
        cancellations := match cancellation with
          | some cancellation => captured.cancellations.push cancellation
          | none => captured.cancellations
      }
      let encoded ← match encode value with
        | .ok encoded => pure encoded
        | .error _ => return .error .requestEncoding
      let response ←
        if method == Temporal.Proto.updateWorkflowExecutionMethod then
          match _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest.decode
              encoded with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              harness.captured.modify fun captured =>
                { captured with updates := captured.updates.push decoded }
              match ← harness.updateResponses.get with
              | [] => pure (Except.error .actionFailed)
              | response :: rest =>
                  harness.updateResponses.set rest
                  pure <|
                    (_root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionResponse.encode
                      response).mapError fun _ => .responseDecoding
        else if method == Temporal.Proto.pollWorkflowExecutionUpdateMethod then
          match _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest.decode
              encoded with
          | .error _ => pure (Except.error .requestEncoding)
          | .ok decoded => do
              harness.captured.modify fun captured =>
                { captured with polls := captured.polls.push decoded }
              match ← harness.pollResponses.get with
              | [] => pure (Except.error .actionFailed)
              | response :: rest =>
                  harness.pollResponses.set rest
                  pure <|
                    (_root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateResponse.encode
                      response).mapError fun _ => .responseDecoding
        else
          pure (Except.error .actionFailed)
      match response with
      | .error error => pure (.error error)
      | .ok bytes => pure <| (decode bytes).mapError fun _ => .responseDecoding
  }

private def harness
    (updates : List UpdateResponse := [])
    (polls : List PollResponse := []) : IO Harness := do
  pure {
    captured := ← IO.mkRef {}
    updateResponses := ← IO.mkRef updates
    pollResponses := ← IO.mkRef polls
  }

private def encodeUpdate (value : UpdateRequest) : IO ByteArray :=
  match _root_.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest.encode
      value with
  | .ok encoded => pure encoded
  | .error _ => fail "could not encode UpdateWorkflowExecutionRequest"

private def encodePoll (value : PollRequest) : IO ByteArray :=
  match _root_.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest.encode
      value with
  | .ok encoded => pure encoded
  | .error _ => fail "could not encode PollWorkflowExecutionUpdateRequest"

private def testLowLevelMethodsAndCorrelation : IO Unit := do
  let harness ← harness
    [updateResponse .accepted]
    [pollResponse .completed (some (wireOutcome "done"))]
  let client := harness.client
  let cancellation ← Temporal.Cancellation.create
  let started ← match ← Temporal.WorkflowClient.updateWorkflowExecution
      client cancellation request with
    | .ok observation => pure observation
    | .error error => fail s!"UpdateWorkflowExecution failed: {repr error}"
  expectEq started.reference {
      execution := { workflowId := "workflow-1", runId := "run-1" }
      updateId := "update-1"
    } "Update response lost its exact reference"
  expectEq started.stage .accepted "Update response lost its lifecycle stage"
  expect started.outcome.isNone "accepted Update fabricated a terminal outcome"

  let completed ← match ← Temporal.WorkflowClient.pollWorkflowExecutionUpdate
      client cancellation pollRequest with
    | .ok observation => pure observation
    | .error error => fail s!"PollWorkflowExecutionUpdate failed: {repr error}"
  expectEq completed.reference started.reference
    "Poll response changed the exact Update reference"
  expectEq completed.stage .completed "Poll response lost completed stage"
  match completed.outcome with
  | some (.succeeded result) =>
      match stringCodec.decode result with
      | .ok value =>
          expectEq value "done" "Poll response lost its success payload"
      | .error error =>
          fail s!"Poll response success payload did not decode: {repr error}"
  | _ => fail "completed Poll did not return the success outcome"

  let captured ← harness.captured.get
  expectEq captured.calls #[
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecution"
      deadlineSeconds := some 70
      cancellation := true
    },
    {
      path :=
        "/temporal.api.workflowservice.v1.WorkflowService/PollWorkflowExecutionUpdate"
      deadlineSeconds := some 70
      cancellation := true
    }
  ] "Update RPC method, deadline, or cancellation policy changed"
  expectEq captured.updates.size 1 "Update request was not captured once"
  expectEq captured.polls.size 1 "Poll Update request was not captured once"
  expect ((← encodeUpdate captured.updates[0]!) == (← encodeUpdate request))
    "Update request changed across the typed invoker"
  expect ((← encodePoll captured.polls[0]!) == (← encodePoll pollRequest))
    "Poll Update request changed across the typed invoker"
  expectEq captured.cancellations.size 2
    "Update calls did not retain both cancellation capabilities"
  for observed in captured.cancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "an Update call received a different cancellation capability"

private def testCurrentRunUpdateCorrelation : IO Unit := do
  let currentRequest : UpdateRequest := {
    request with
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := ""
    }
  }
  let currentRun := "run-current"
  let harness ← harness [updateResponse .accepted none
    (wireReference (runId := currentRun))]
  let observation ← match ← Temporal.WorkflowClient.updateWorkflowExecution
      harness.client (← Temporal.Cancellation.create) currentRequest with
    | .ok observation => pure observation
    | .error error => fail s!"current-run Update failed: {repr error}"
  expectEq observation.reference {
      execution := { workflowId := "workflow-1", runId := currentRun }
      updateId := "update-1"
    } "current-run Update did not retain the server-resolved exact run"
  let captured ← harness.captured.get
  expectEq captured.updates.size 1
    "current-run Update did not issue exactly one request"
  let some execution := captured.updates[0]!.workflow_execution
    | fail "current-run Update omitted its Workflow execution"
  expect execution.run_id.isEmpty
    "current-run Update changed its empty requested Run ID"

private def expectUpdateError
    (actual : IO (Except WireError Temporal.WorkflowClient.UpdateObservation))
    (expected : WireError)
    (detail : String) : IO Unit := do
  match ← actual with
  | .error error =>
      match error, expected with
      | .invalidRequest, .invalidRequest
      | .invalidResponse, .invalidResponse
      | .referenceMismatch, .referenceMismatch => pure ()
      | .invalidStage actual, .invalidStage expected =>
          expectEq actual expected detail
      | _, _ => fail s!"{detail}: got {repr error}, expected {repr expected}"
  | .ok _ => fail s!"{detail}: malformed Update value was accepted"

private def testLowLevelValidation : IO Unit := do
  let invalidRequest := { request with workflow_execution := none }
  let noCall ← harness
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution noCall.client
      (← Temporal.Cancellation.create) invalidRequest)
    .invalidRequest "invalid Update request"
  expectEq (← noCall.captured.get).calls.size 0
    "invalid Update request reached the transport"

  let invalidWait := { request with wait_policy := some {} }
  let noWaitCall ← harness
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution noWaitCall.client
      (← Temporal.Cancellation.create) invalidWait)
    .invalidRequest "unspecified Update wait stage"
  expectEq (← noWaitCall.captured.get).calls.size 0
    "unspecified Update wait stage reached the transport"

  let invalidPollWait := { pollRequest with wait_policy := some {} }
  let noPollWaitCall ← harness
  expectUpdateError
    (Temporal.WorkflowClient.pollWorkflowExecutionUpdate noPollWaitCall.client
      (← Temporal.Cancellation.create) invalidPollWait)
    .invalidRequest "unspecified Poll Update wait stage"
  expectEq (← noPollWaitCall.captured.get).calls.size 0
    "unspecified Poll Update wait stage reached the transport"

  let missingReference ← harness [{
    stage := Temporal.WorkflowClient.UpdateStage.accepted.toWire
  }]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution missingReference.client
      (← Temporal.Cancellation.create) request)
    .invalidResponse "missing Update reference"

  let mismatched ← harness [updateResponse .accepted none
    (wireReference (updateId := "other-update"))]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution mismatched.client
      (← Temporal.Cancellation.create) request)
    .referenceMismatch "mismatched Update ID"

  let mismatchedWorkflow ← harness [updateResponse .accepted none
    (wireReference (workflowId := "other-workflow"))]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution mismatchedWorkflow.client
      (← Temporal.Cancellation.create) {
        request with
        workflow_execution := some {
          workflow_id := "workflow-1"
          run_id := ""
        }
      })
    .referenceMismatch "current-run Update changed Workflow ID"

  let unresolvedRun ← harness [updateResponse .accepted none
    (wireReference (runId := ""))]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution unresolvedRun.client
      (← Temporal.Cancellation.create) {
        request with
        workflow_execution := some {
          workflow_id := "workflow-1"
          run_id := ""
        }
      })
    .invalidResponse "current-run Update response omitted exact Run ID"

  let mismatchedRun ← harness [updateResponse .accepted none
    (wireReference (runId := "other-run"))]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution mismatchedRun.client
      (← Temporal.Cancellation.create) request)
    .referenceMismatch "exact-run Update response changed Run ID"

  let prematureOutcome ← harness [updateResponse .accepted
    (some (wireOutcome "too-early"))]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution prematureOutcome.client
      (← Temporal.Cancellation.create) request)
    .invalidResponse "outcome before completion"

  let absentOutcome ← harness [updateResponse .completed]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution absentOutcome.client
      (← Temporal.Cancellation.create) request)
    .invalidResponse "completion without outcome"

  let emptyOutcome : _root_.temporal.api.update.v1.Outcome := {}
  let malformedOutcome ← harness [updateResponse .completed (some emptyOutcome)]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution malformedOutcome.client
      (← Temporal.Cancellation.create) request)
    .invalidResponse "empty terminal outcome"

  let unknownStage ← harness [{
    update_ref := some wireReference
    stage := .«Unknown.Value» 91
  }]
  expectUpdateError
    (Temporal.WorkflowClient.updateWorkflowExecution unknownStage.client
      (← Temporal.Cancellation.create) request)
    (.invalidStage 91) "unknown Update lifecycle stage"

  let mismatchedPoll ← harness [] [pollResponse .accepted none
    (wireReference (runId := "other-run"))]
  expectUpdateError
    (Temporal.WorkflowClient.pollWorkflowExecutionUpdate mismatchedPoll.client
      (← Temporal.Cancellation.create) pollRequest)
    .referenceMismatch "Poll response retargeted the exact run"

private def handle (harness : Harness) : IO (Temporal.WorkflowHandle.Handle String) := do
  let identity ← match Temporal.WorkflowHandle.Identity.create
      "default" "workflow-1" "run-1" with
    | .ok identity => pure identity
    | .error error => fail s!"could not refine test Workflow identity: {repr error}"
  pure <| Temporal.WorkflowHandle.Handle.ofClient harness.client identity
    stringCodec "lean-client@test"

private def currentHandle
    (harness : Harness) : IO (Temporal.WorkflowHandle.Handle String) := do
  let identity ← match Temporal.WorkflowHandle.Identity.create
      "default" "workflow-1" "run-result-origin" with
    | .ok identity => pure identity
    | .error error =>
        fail s!"could not refine current-chain identity: {repr error}"
  match Temporal.WorkflowHandle.Handle.ofServiceForChain
      harness.client.service identity "run-first" stringCodec
      "lean-client@test" with
  | .ok handle => pure handle
  | .error error => fail s!"could not build current-chain handle: {repr error}"

private def definition : Temporal.WorkflowHandle.UpdateDefinition String String := {
  name := "set-value"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def options : Temporal.WorkflowHandle.UpdateOptions := {
  updateId := "update-1"
  requestId := "request-1"
  header := some {}
  completionCallbacks := #[{}]
  links := #[{}]
}

private def testTypedStartAndPoll : IO Unit := do
  let harness ← harness
    [updateResponse .accepted]
    [pollResponse .completed (some (wireOutcome "typed-result"))]
  let workflow ← handle harness
  let cancellation ← Temporal.Cancellation.create
  let started ← match ← workflow.startUpdate cancellation definition "typed-input"
      options with
    | .ok started => pure started
    | .error error => fail s!"typed Update start failed: {repr error}"
  expectEq started.observation.stage .accepted
    "typed Update start lost accepted stage"
  expect started.observation.outcome.isNone
    "typed Update start fabricated a terminal result"
  expectEq started.handle.updateId "update-1"
    "typed Update handle lost its Update ID"

  let observation ← match ← started.handle.poll cancellation with
    | .ok observation => pure observation
    | .error error => fail s!"typed Update poll failed: {repr error}"
  expectEq observation.stage .completed
    "typed Update poll lost completed stage"
  match observation.outcome with
  | some (.succeeded result) =>
      expectEq result "typed-result" "typed Update result was not decoded"
  | _ => fail "typed Update poll did not return success"

  let captured ← harness.captured.get
  let some update := captured.updates[0]?
    | fail "typed Update start did not issue an Update request"
  expectEq update.«namespace» "default" "typed Update changed namespace"
  let some execution := update.workflow_execution
    | fail "typed Update omitted its exact Workflow execution"
  expectEq execution.workflow_id "workflow-1"
    "typed Update changed Workflow ID"
  expectEq execution.run_id "run-1" "typed Update changed exact Run ID"
  let some updateRequest := update.request
    | fail "typed Update omitted its request envelope"
  let some metadata := updateRequest.meta
    | fail "typed Update omitted its metadata"
  expectEq metadata.update_id "update-1" "typed Update changed Update ID"
  expectEq metadata.identity "lean-client@test"
    "typed Update changed client identity"
  expectEq updateRequest.request_id "request-1"
    "typed Update changed request ID"
  let some input := updateRequest.input
    | fail "typed Update omitted its input"
  expect input.header.isSome "typed Update omitted its Header"
  expectEq input.name "set-value" "typed Update changed handler name"
  let some arguments := input.args
    | fail "typed Update omitted encoded arguments"
  match stringCodec.decode arguments with
  | .ok value =>
      expectEq value "typed-input" "typed Update input codec was bypassed"
  | .error error =>
      fail s!"typed Update input did not decode: {repr error}"
  expectEq updateRequest.completion_callbacks.size 1
    "typed Update omitted its completion callback"
  expectEq updateRequest.links.size 1
    "typed Update omitted its Link"
  let some waitPolicy := update.wait_policy
    | fail "typed Update start omitted its wait policy"
  expect (waitPolicy.lifecycle_stage ==
      Temporal.Proto.updateLifecycleStageAccepted)
    "typed Update start requested the wrong lifecycle stage"

  let some poll := captured.polls[0]?
    | fail "typed Update handle did not issue a Poll request"
  let some reference := poll.update_ref
    | fail "typed Update Poll omitted its reference"
  expectEq reference.update_id "update-1"
    "typed Update Poll changed Update ID"
  let some polledExecution := reference.workflow_execution
    | fail "typed Update Poll omitted its exact execution"
  expectEq polledExecution.run_id "run-1"
    "typed Update Poll changed exact Run ID"
  expectEq poll.identity "lean-client@test"
    "typed Update Poll changed client identity"
  let some pollWait := poll.wait_policy
    | fail "typed Update Poll omitted its wait policy"
  expect (pollWait.lifecycle_stage ==
      Temporal.Proto.updateLifecycleStageCompleted)
    "typed Update Poll did not wait for completion"

private def testTypedCurrentRunStartResolvesExactPoll : IO Unit := do
  let resolvedReference := wireReference (runId := "run-current")
  let harness ← harness
    [updateResponse .accepted none resolvedReference]
    [pollResponse .completed (some (wireOutcome "current-result"))
      resolvedReference]
  let workflow ← currentHandle harness
  let cancellation ← Temporal.Cancellation.create
  let started ← match ← workflow.startUpdate cancellation definition
      "current-input" options with
    | .ok started => pure started
    | .error error => fail s!"current-run typed Update failed: {repr error}"
  let completed ← match ← started.handle.poll cancellation with
    | .ok completed => pure completed
    | .error error => fail s!"current-run typed Update Poll failed: {repr error}"
  match completed.outcome with
  | some (.succeeded "current-result") => pure ()
  | some (.succeeded value) =>
      fail s!"current-run typed Update returned {value}"
  | _ => fail "current-run typed Update did not complete successfully"

  let captured ← harness.captured.get
  let some update := captured.updates[0]?
    | fail "current-run typed Update was not issued"
  let some execution := update.workflow_execution
    | fail "current-run typed Update omitted Workflow execution"
  expect (execution.workflow_id == "workflow-1" && execution.run_id.isEmpty)
    "current-run typed Update did not use an empty Run ID"
  expectEq update.first_execution_run_id "run-first"
    "current-run typed Update lost its first-run fence"
  let some poll := captured.polls[0]?
    | fail "current-run typed Update did not issue its Poll"
  let some reference := poll.update_ref
    | fail "current-run typed Update Poll omitted its reference"
  let some polledExecution := reference.workflow_execution
    | fail "current-run typed Update Poll omitted its exact execution"
  expectEq polledExecution.run_id "run-current"
    "current-run typed Update Poll did not pin the resolved run"

  match workflow.updateHandle "update-1" stringCodec with
  | .error .currentRunUpdateRequiresExactReference => pure ()
  | .error error =>
      fail s!"current-run Update recovery returned {repr error}"
  | .ok _ => fail "current-run Update recovery fabricated an exact reference"
  let pinnedRecovery ← match workflow.pinToResultRun.updateHandle
      "update-1" stringCodec with
    | .ok handle => pure handle
    | .error error =>
        fail s!"result-run-pinned Update recovery failed: {repr error}"
  expectEq pinnedRecovery.identity.runId "run-result-origin"
    "result-run pin did not recover against the exact result origin"
  expectEq (← harness.captured.get).calls.size 2
    "current-run Update recovery reached the transport"

private def testRecoveredUpdateHandle : IO Unit := do
  let recoveryHarness ← harness []
    [pollResponse .completed (some (wireOutcome "recovered-result"))]
  let workflow ← handle recoveryHarness

  match workflow.updateHandle "" stringCodec with
  | .error (.invalidRequest .updateId _) => pure ()
  | .error error =>
      fail s!"invalid recovered Update ID returned {repr error}"
  | .ok _ => fail "invalid recovered Update ID was accepted"
  expectEq (← recoveryHarness.captured.get).calls.size 0
    "invalid recovered Update handle reached the transport"

  let recovered ← match workflow.updateHandle "update-1" stringCodec with
    | .ok recovered => pure recovered
    | .error error => fail s!"could not recover Update handle: {repr error}"
  let observation ← match ← recovered.poll (← Temporal.Cancellation.create) with
    | .ok observation => pure observation
    | .error error => fail s!"recovered Update poll failed: {repr error}"
  match observation.outcome with
  | some (.succeeded result) =>
      expectEq result "recovered-result"
        "recovered Update handle did not decode its result"
  | _ => fail "recovered Update handle did not return success"

  let captured ← recoveryHarness.captured.get
  expectEq captured.updates.size 0
    "recovered Update handle reissued the initiating request"
  expectEq captured.polls.size 1
    "recovered Update handle did not issue exactly one Poll"
  let some poll := captured.polls[0]?
    | fail "recovered Update Poll was not captured"
  expectEq poll.«namespace» "default"
    "recovered Update Poll changed namespace"
  let some reference := poll.update_ref
    | fail "recovered Update Poll omitted its reference"
  expectEq reference.update_id "update-1"
    "recovered Update Poll changed Update ID"
  let some execution := reference.workflow_execution
    | fail "recovered Update Poll omitted its exact execution"
  expectEq execution.workflow_id "workflow-1"
    "recovered Update Poll changed Workflow ID"
  expectEq execution.run_id "run-1"
    "recovered Update Poll changed exact Run ID"

private def testTypedExecuteRepollsAndConvertsFailure : IO Unit := do
  let executeHarness ← harness
    [updateResponse .unspecified]
    [pollResponse .accepted,
      pollResponse .completed (some (wireOutcome "eventual-result"))]
  let cancellation ← Temporal.Cancellation.create
  let result ← match ← (← handle executeHarness).executeUpdate cancellation
      definition "input" options with
    | .ok result => pure result
    | .error error => fail s!"typed Update execute failed: {repr error}"
  match result with
  | .succeeded result =>
      expectEq result "eventual-result"
        "typed Update execute lost its eventual result"
  | .failed _ => fail "typed successful Update was mapped to failure"
  let captured ← executeHarness.captured.get
  expectEq captured.updates.size 1
    "typed Update execute reissued the initiating request"
  let some executeRequest := captured.updates[0]?
    | fail "typed Update execute lost its initiating request"
  let some executeWait := executeRequest.wait_policy
    | fail "typed Update execute omitted its completion wait policy"
  expect (executeWait.lifecycle_stage ==
      Temporal.Proto.updateLifecycleStageCompleted)
    "typed Update execute did not initially wait for completion"
  expectEq captured.polls.size 2
    "typed Update execute did not repoll until completion"
  expectEq captured.cancellations.size 3
    "typed Update execute changed cancellation ownership"
  for observed in captured.cancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "typed Update execute used a different cancellation capability"

  let wireFailure : _root_.temporal.api.failure.v1.Failure := {
    «message» := "validation rejected"
    failure_info := some (.application_failure_info {
      «type» := "ValidationError"
      non_retryable := true
    })
  }
  let failedHarness ← harness [updateResponse .completed (some {
    value := some (.failure wireFailure)
  })]
  let failure ← match ← (← handle failedHarness).executeUpdate
      (← Temporal.Cancellation.create) definition "input" options with
    | .ok (.failed failure) => pure failure
    | .ok (.succeeded _) => fail "failed Update was mapped to success"
    | .error error => fail s!"typed Update failure conversion failed: {repr error}"
  expectEq failure.«message» "validation rejected"
    "typed Update failure lost its message"
  match failure.info with
  | .application info =>
      expectEq info.typeName "ValidationError"
        "typed Update failure lost application type"
      expect info.nonRetryable
        "typed Update failure lost non-retryability"
  | _ => fail "typed Update failure lost application failure info"

private def testTypedValidationAndDecoding : IO Unit := do
  let noCall ← harness
  let workflow ← handle noCall
  match ← workflow.startUpdate (← Temporal.Cancellation.create) definition "input"
      { options with updateId := "" } with
  | .error (.invalidRequest .updateId _) => pure ()
  | .error error => fail s!"invalid Update ID returned {repr error}"
  | .ok _ => fail "invalid Update ID reached the service"
  expectEq (← noCall.captured.get).calls.size 0
    "invalid typed Update reached the transport"

  let malformed ← harness [updateResponse .completed (some {
    value := some (.success {
      payloads := #[Temporal.Payloads.integerPayload 7]
    })
  })]
  match ← (← handle malformed).executeUpdate (← Temporal.Cancellation.create)
      definition "input" options with
  | .error (.updateDecoding _) => pure ()
  | .error error => fail s!"malformed Update result returned {repr error}"
  | .ok _ => fail "malformed Update result bypassed the output codec"

def run : IO Unit := do
  testLowLevelMethodsAndCorrelation
  testCurrentRunUpdateCorrelation
  testLowLevelValidation
  testTypedStartAndPoll
  testTypedCurrentRunStartResolvesExactPoll
  testRecoveredUpdateHandle
  testTypedExecuteRepollsAndConvertsFailure
  testTypedValidationAndDecoding
  IO.println "Temporal Workflow Update client tests passed"

end Temporal.Test.WorkflowUpdate

def main : IO Unit :=
  Temporal.Test.WorkflowUpdate.run
