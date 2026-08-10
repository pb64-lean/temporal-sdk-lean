import Temporal.Workflow.API

namespace Temporal.Test.EngineNexus

open Temporal.Workflow

private abbrev Event := History.Event
private abbrev WorkflowTask := History.WorkflowTask
private abbrev Payload := _root_.temporal.api.common.v1.Payload

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk [Repr ε] (detail : String) : Except ε α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def event
    (eventId : Int64)
    (eventType : _root_.temporal.api.enums.v1.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "NexusWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {
    attempt := 1
  })
}

private def workflowTaskStarted
    (eventId scheduledEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000 + eventId }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def operationInput : Payload := {
  data := "request-body".toUTF8
}

private def operationResult : Payload := {
  data := "result-body".toUTF8
}

private def nexusScheduled
    (eventId workflowTaskCompletedEventId : Int64)
    (requestId : String := "request-1") : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
  attributes := some (.nexus_operation_scheduled_event_attributes {
    endpoint := "payments-endpoint"
    service := "payments.Service"
    operation := "charge"
    input := some operationInput
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    request_id := requestId
    endpoint_id := "endpoint-id-1"
  })
}

private def nexusStarted
    (eventId scheduledEventId : Int64)
    (requestId : String := "request-1") : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_STARTED with
  attributes := some (.nexus_operation_started_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    operation_token := "operation-token-1"
  })
}

private def nexusCompleted
    (eventId scheduledEventId : Int64)
    (requestId : String := "request-1") : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_COMPLETED with
  attributes := some (.nexus_operation_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    result := some operationResult
  })
}

private def nexusFailed
    (eventId scheduledEventId : Int64)
    (requestId : String := "request-1") : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_FAILED with
  attributes := some (.nexus_operation_failed_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    failure := some {
      «message» := "Nexus start rejected"
      source := "nexus-handler"
      failure_info := some (.application_failure_info {
        «type» := "StartRejected"
        non_retryable := true
      })
    }
  })
}

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) : WorkflowTask := {
  task_token := bytes #[0x01, 0x02]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "NexusWorkflow" }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def unitCodec : Temporal.Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then pure ()
    else throw (.payloadCount "workflow input" 0 payloads.payloads.size)
}

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Temporal.Payloads.stringPayload value]
  }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "workflow result" 1 payloads.payloads.size)
    Temporal.Payloads.stringAt payloads.payloads 0 "workflow result"
}

private def startLabel (resolution : Nexus.StartResolution) : String :=
  match resolution.status with
  | some (.operation_token token) => s!"async:{token}"
  | some (.started_sync true) => "sync"
  | some (.started_sync false) => "invalid-sync"
  | some (.failed failure) => s!"failed:{failure.«message»}"
  | none => "missing-start"

private def resultLabel (resolution : Nexus.Resolution) : String :=
  match resolution.result with
  | none => "missing-result"
  | some result =>
      match result.status with
      | some (.completed payload) =>
          String.fromUTF8? payload.data |>.getD "invalid-result"
      | some (.failed failure) => s!"failed:{failure.«message»}"
      | some (.cancelled failure) => s!"cancelled:{failure.«message»}"
      | some (.timed_out failure) => s!"timed-out:{failure.«message»}"
      | none => "missing-result-status"

private def registration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => do
    let handle ← Nexus.start {
      endpoint := "payments-endpoint"
      service := "payments.Service"
      operation := "charge"
      input := some operationInput
    }
    match ← Nexus.awaitStarted handle with
    | .error failure => pure s!"failed-start:{failure.«message»}"
    | .ok started =>
        let completed ← Nexus.awaitResult started
        pure s!"{startLabel started.resolution}:{resultLabel completed}"
}

private def completedValue
    (completion : Engine.ValidatedCompletion) : IO String := do
  expect (completion.intents.size == 1 && completion.commands.size == 1)
    "Nexus Workflow completion did not contain exactly one command"
  let some intent := completion.intents[0]?
    | fail "Nexus Workflow completion omitted its intent"
  let payloads ← match intent with
    | .completeWorkflow attributes =>
        match attributes.result with
        | some result => pure result
        | none => fail "Nexus Workflow completion omitted its result"
    | _ => fail "Nexus Workflow emitted a non-completion terminal command"
  getOk "decoding Nexus Workflow result" (stringCodec.decode payloads)

private def expectScheduleCompletion
    (completion : Engine.ValidatedCompletion) : IO Unit := do
  expect (completion.intents.size == 1 && completion.commands.size == 1)
    "initial Nexus Workflow Task did not emit exactly one command"
  let some intent := completion.intents[0]?
    | fail "initial Nexus Workflow Task omitted its schedule intent"
  match intent with
  | .scheduleNexusOperation attributes =>
      expect (attributes.endpoint == "payments-endpoint" &&
          attributes.service == "payments.Service" &&
          attributes.operation == "charge" &&
          attributes.input.map (·.data) == some operationInput.data)
        "public Nexus API changed the schedule attributes"
  | _ => fail "initial Nexus Workflow Task emitted the wrong intent"
  let some command := completion.commands[0]?
    | fail "initial Nexus Workflow Task omitted its wire command"
  expect (command.command_type == .COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION)
    "Nexus schedule intent encoded as the wrong command type"

private def initialHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2
]

private def asyncStartedDelta : Array Event := #[
  workflowTaskCompleted 4 2 3,
  nexusScheduled 5 4,
  nexusStarted 6 5,
  workflowTaskScheduled 7,
  workflowTaskStarted 8 7
]

private def asyncCompletedDelta : Array Event := #[
  workflowTaskCompleted 9 7 8,
  nexusCompleted 10 5,
  workflowTaskScheduled 11,
  workflowTaskStarted 12 11
]

private def asyncHistory : Array Event :=
  initialHistory ++ asyncStartedDelta ++ asyncCompletedDelta

private def synchronousHistory : Array Event :=
  initialHistory ++ #[
    workflowTaskCompleted 4 2 3,
    nexusScheduled 5 4,
    nexusCompleted 6 5,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7
  ]

private def failedStartHistory : Array Event :=
  initialHistory ++ #[
    workflowTaskCompleted 4 2 3,
    nexusScheduled 5 4,
    nexusFailed 6 5,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7
  ]

private def testFullHistoryAsyncLifecycle : IO Unit := do
  let result ← getOk "full-history async Nexus execution failed" <|
    Engine.run "default" registration.frontend (task asyncHistory 8 12)
  expect (result.activationCount == 3)
    "async Nexus history did not form three Workflow activations"
  expect (result.matchedCommands.map (·.eventId) == #[5] &&
      result.matchedCommands.map (·.kind) == #[.scheduleNexusOperation])
    "async Nexus schedule was not replay-matched exactly once"
  let value ← completedValue result.completion
  expect (value == "async:operation-token-1:result-body")
    "async Nexus start token or completion payload changed end-to-end"
  let some entry := result.finalStore.nexusOperations[0]?
    | fail "async Nexus operation was not retained in the machine store"
  expect (entry.machine.state == .closed .completed &&
      entry.machine.operationToken == "operation-token-1" &&
      entry.machine.startResolutionSettled &&
      entry.machine.resultResolutionSettled)
    "async Nexus machine did not close after both scheduler waits settled"

private def testSynchronousCompletion : IO Unit := do
  let result ← getOk "synchronous Nexus execution failed" <|
    Engine.run "default" registration.frontend
      (task synchronousHistory 3 8)
  expect (result.activationCount == 2 &&
      result.matchedCommands.map (·.eventId) == #[5])
    "synchronous Nexus history changed activation or replay matching"
  let value ← completedValue result.completion
  expect (value == "sync:result-body")
    "one Nexus completion event did not deliver ordered start/result jobs"
  let some entry := result.finalStore.nexusOperations[0]?
    | fail "synchronous Nexus operation was not retained"
  expect (entry.machine.state == .closed .completed &&
      entry.machine.operationToken.isEmpty)
    "synchronous Nexus completion did not close without an async token"

private def testFailedStartCompletesWithoutResultWait : IO Unit := do
  let result ← getOk "failed-start Nexus execution failed" <|
    Engine.run "default" registration.frontend
      (task failedStartHistory 3 8)
  expect (result.activationCount == 2 &&
      result.matchedCommands.map (·.eventId) == #[5])
    "failed-start Nexus history changed activation or replay matching"
  let value ← completedValue result.completion
  expect (value == "failed-start:Nexus start rejected")
    "failed Nexus start did not return its canonical Failure"
  let some entry := result.finalStore.nexusOperations[0]?
    | fail "failed-start Nexus operation was not retained"
  expect (entry.machine.state == .closed .failed &&
      entry.machine.startResolutionSettled &&
      entry.machine.resultResolutionSettled)
    "failed Nexus start did not close without a result activation job"

private def testRetainedAsyncLifecycleMatchesReplay : IO Unit := do
  let started ← getOk "retained Nexus session start failed" <|
    registration.startSession "default" (task initialHistory 0 3)
  expectScheduleCompletion started.completion
  let some initialEntry := started.finalStore.nexusOperations[0]?
    | fail "retained Nexus session omitted its scheduled machine"
  expect (initialEntry.machine.state == .scheduleCommandPending)
    "retained Nexus session did not preserve its pending schedule"

  let begun ← getOk "retained Nexus start advance failed" <|
    Registered.advanceSession "default" started.session
      (task asyncStartedDelta 3 8)
  expect (begun.activationCount == 1 &&
      begun.matchedCommands.map (·.eventId) == #[5] &&
      begun.completion.intents.isEmpty && begun.completion.commands.isEmpty)
    "retained Nexus start did not settle the prior schedule quietly"
  let some begunEntry := begun.finalStore.nexusOperations[0]?
    | fail "retained Nexus start lost its machine"
  expect (begunEntry.machine.state == .started &&
      begunEntry.machine.operationToken == "operation-token-1" &&
      begunEntry.machine.startResolutionSettled &&
      !begunEntry.machine.resultResolutionSettled)
    "retained Nexus start did not preserve its token and pending result"

  let completed ← getOk "retained Nexus completion advance failed" <|
    Registered.advanceSession "default" begun.session
      (task asyncCompletedDelta 8 12)
  let retainedValue ← completedValue completed.completion
  expect (completed.activationCount == 1 &&
      completed.matchedCommands.isEmpty &&
      retainedValue == "async:operation-token-1:result-body")
    "retained Nexus completion diverged from async execution"

  let replayed ← getOk "fresh async Nexus replay failed" <|
    Engine.run "default" registration.frontend (task asyncHistory 8 12)
  let replayedValue ← completedValue replayed.completion
  expect (replayedValue == retainedValue &&
      replayed.matchedCommands.map (·.eventId) == #[5] &&
      replayed.finalStore.nexusOperations.size ==
        completed.finalStore.nexusOperations.size)
    "retained Nexus execution diverged from full-history replay"

def run : IO Unit := do
  testFullHistoryAsyncLifecycle
  testSynchronousCompletion
  testFailedStartCompletesWithoutResultWait
  testRetainedAsyncLifecycleMatchesReplay
  IO.println "Temporal Workflow Engine Nexus integration tests passed"

end Temporal.Test.EngineNexus

def main : IO Unit :=
  Temporal.Test.EngineNexus.run
