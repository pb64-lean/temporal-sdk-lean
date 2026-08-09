import Temporal.Api.History.V1.message
import Temporal.Workflow.ProtoReplay

namespace Temporal.Test.ProtoReplay

open Temporal.Workflow
open Temporal.Workflow.Engine

private abbrev Event := History.Event

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "ProtoReplayWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled : Event := {
  event 2 Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 })
}

private def workflowTaskStarted : Event := {
  event 3 Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000, nanos := 123 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := 2
  })
}

private def workflowTaskCompleted : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
  })
}

private def workflowCompleted : Event := {
  event 5 Temporal.Proto.eventWorkflowExecutionCompleted with
  attributes := some (.workflow_execution_completed_event_attributes {
    workflow_task_completed_event_id := 4
  })
}

private def closedHistory : WireHistory := {
  events := #[
    workflowStarted,
    workflowTaskScheduled,
    workflowTaskStarted,
    workflowTaskCompleted,
    workflowCompleted
  ]
}

private def openHistory : WireHistory := {
  events := #[workflowStarted, workflowTaskScheduled, workflowTaskStarted]
}

private def execution : Activation.WorkflowExecution := {
  workflow_id := "workflow-1"
  run_id := "run-1"
}

private def workflowType : WireWorkflowType := {
  name := "ProtoReplayWorkflow"
}

private def frontend : Frontend Nat String := {
  initial := 0
  activate := fun state store _ => do
    let store ← match Machine.Store.selectTerminal store (.completeWorkflow {}) with
      | .ok store => pure store
      | .error error => throw s!"terminal selection failed: {repr error}"
    pure { state := state + 1, store }
}

private def encodeHistory (history : WireHistory) : IO ByteArray :=
  match _root_.temporal.api.history.v1.History.encode history with
  | .ok encoded => pure encoded
  | .error error => fail s!"canonical History encoding failed: {error}"

private def limitsFor (encoded : ByteArray) : ClosedProtoLimits := {
  maxMessageBytes := encoded.size
  maxRecursionDepth := 64
}

private def testCanonicalProtoReplay : IO Unit := do
  let encoded ← encodeHistory closedHistory
  let result ← match replayClosedProto "payments" frontend execution
      workflowType encoded (limitsFor encoded) with
    | .ok result => pure result
    | .error error => fail s!"canonical protobuf replay failed: {repr error}"
  expect (result.finalState == 1 && result.activationCount == 1)
    "protobuf replay did not use the production frontend exactly once"
  expect (result.terminalEventId == 5)
    "protobuf replay changed the terminal Event ID"
  expect (result.matchedCommands.map (·.eventId) == #[5])
    "protobuf replay did not match the terminal command"

private def testDecodeErrorsRetainGeneratedDetail : IO Unit := do
  let encoded ← encodeHistory closedHistory
  let tooSmall := encoded.size - 1
  match replayClosedProto "payments" frontend execution workflowType encoded {
      maxMessageBytes := tooSmall
      maxRecursionDepth := 64
    } with
  | .error (.decode (.messageTooLarge actual maximum)) =>
      expect (actual == encoded.size && maximum == tooSmall)
        "protobuf size-limit detail changed"
  | .error error => fail s!"size-limit error changed: {repr error}"
  | .ok _ => fail "oversized protobuf History was replayed"

  match replayClosedProto "payments" frontend execution workflowType encoded {
      maxMessageBytes := encoded.size
      maxRecursionDepth := 0
    } with
  | .error (.decode (.recursionLimitExceeded depth maximum)) =>
      expect (depth == 1 && maximum == 0)
        "protobuf recursion-limit detail changed"
  | .error error => fail s!"recursion-limit error changed: {repr error}"
  | .ok _ => fail "over-depth protobuf History was replayed"

  let truncated := ByteArray.mk #[0x0a]
  match replayClosedProto "payments" frontend execution workflowType truncated {
      maxMessageBytes := truncated.size
      maxRecursionDepth := 64
    } with
  | .error (.decode .truncated) => pure ()
  | .error error => fail s!"truncated protobuf error changed: {repr error}"
  | .ok _ => fail "truncated protobuf History was replayed"

private def testReplayErrorsRemainDistinct : IO Unit := do
  let encoded ← encodeHistory openHistory
  match replayClosedProto "payments" frontend execution workflowType encoded
      (limitsFor encoded) with
  | .error (.replay (.history .historyNotClosed)) => pure ()
  | .error error => fail s!"open-history replay error changed: {repr error}"
  | .ok _ => fail "open protobuf History passed closed replay"

def runTests : IO Unit := do
  testCanonicalProtoReplay
  testDecodeErrorsRetainGeneratedDetail
  testReplayErrorsRemainDistinct
  IO.println "Temporal canonical protobuf replay tests passed"

end Temporal.Test.ProtoReplay

def main : IO Unit :=
  Temporal.Test.ProtoReplay.runTests
