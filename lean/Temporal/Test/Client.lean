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
  requestCancel := fun _ => fail "unexpected Cancel RPC"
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
    (workflowId : String := "workflow-1") :
    Except ClientError Temporal.WorkflowClient.StartOutcome :=
  .ok { workflowId, runId }

private def encodeStart (request : StartRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest.encode
        request with
  | .ok bytes => pure bytes
  | .error _ => fail "could not encode captured Start request"

private def testRequestConstructionAndDefaults : IO Unit := do
  let h ← harness [started "run-1", started "run-2" "workflow-2"]
  let ids ← generator ["request-1", "request-2"]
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

  match ← client.startWorkflow workflow input {
      workflowId := "workflow-2"
      taskQueue := some "payments-priority"
    } with
  | .ok (.confirmed _) => pure ()
  | .ok (.uncertain _) => fail "override Start became uncertain"
  | .error error => fail s!"override Start failed: {repr error}"

  let captured := (← h.captured.get).starts
  expect (captured.size == 2) "typed Client issued the wrong Start count"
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

  let second := captured[1]!
  expect (second.task_queue.map (·.name) == some "payments-priority" &&
      second.task_queue.map (·.normal_name) == some "" &&
      second.request_id == "request-2" && !second.request_eager_execution)
    "Workflow options changed the task queue or enabled unowned eager work"
  expect ((← ids.calls.get) == 2 && (← sleeps.get) == 0)
    "successful Starts changed request-ID or retry effects"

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
      { workflowId := "workflow-uncertain" } cancellation with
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
  testTypedExecute
  testValidationBeforeEffects
  testUncertainStartPropagation
  testExistingHandle
  IO.println "Temporal high-level Client tests passed"

end Temporal.Test.ClientFacade

def main : IO Unit :=
  Temporal.Test.ClientFacade.run
