import Temporal.Workflow.API

namespace Temporal.Test.RegisteredReplay

open Temporal.Workflow

private abbrev WireHistory :=
  _root_.temporal.api.history.v1.History

private abbrev Event :=
  _root_.temporal.api.history.v1.HistoryEvent

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then
      pure ()
    else
      throw (.payloadCount "workflow value" 0 payloads.payloads.size)
}

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def closedHistory (workflowType : String) : WireHistory := {
  events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        workflow_type := some { name := workflowType }
        original_execution_run_id := "run-1"
        first_execution_run_id := "run-1"
        attempt := 1
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000, nanos := 123 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    },
    {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
      })
    },
    {
      event 5 Temporal.Proto.eventWorkflowExecutionCompleted with
      attributes := some (.workflow_execution_completed_event_attributes {
        workflow_task_completed_event_id := 4
      })
    }
  ]
}

private def execution : Activation.WorkflowExecution := {
  workflow_id := "registered-replay-workflow"
  run_id := "run-1"
}

private def closed (workflowType : String) : Engine.ClosedHistory := {
  execution
  workflowType := { name := workflowType }
  history := closedHistory workflowType
}

private def statelessRegistration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => Workflow.pure ()
}

private def statefulRegistration : StatefulRegistered Unit Nat Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow := fun _ => {
    state := 7
    workflow := do
      WorkflowState.modify (· + 5)
  }
}

private def testRegisteredClosedReplay : IO Unit := do
  let result ← match statelessRegistration.replayClosed "default"
      (closed "RegisteredReplayWorkflow") with
    | .ok result => pure result
    | .error error =>
        fail s!"registered closed replay failed: {repr error}"
  expect (result.activationCount == 1 && result.terminalEventId == 5)
    "registered replay changed its activation or terminal boundary"
  expect (result.matchedCommands.map (·.eventId) == #[5])
    "registered replay did not match Workflow completion"

private def encodeHistory (history : WireHistory) : IO ByteArray :=
  match _root_.temporal.api.history.v1.History.encode history with
  | .ok encoded => pure encoded
  | .error error => fail s!"canonical History encoding failed: {error}"

private def testRegisteredBoundedProtoReplay : IO Unit := do
  let history := closedHistory "RegisteredReplayWorkflow"
  let encoded ← encodeHistory history
  let result ← match statelessRegistration.replayClosedProto "default"
      execution { name := "RegisteredReplayWorkflow" } encoded {
        maxMessageBytes := encoded.size
        maxRecursionDepth := 64
      } with
    | .ok result => pure result
    | .error error =>
        fail s!"registered bounded protobuf replay failed: {repr error}"
  expect (result.activationCount == 1 && result.terminalEventId == 5)
    "bounded protobuf replay did not preserve registered replay output"

private def testStatefulRegisteredClosedReplay : IO Unit := do
  let result ← match statefulRegistration.replayClosed "default"
      (closed "StatefulRegisteredReplayWorkflow") with
    | .ok result => pure result
    | .error error =>
        fail s!"stateful registered closed replay failed: {repr error}"
  expect (result.finalState.shared == some 12)
    "stateful registered replay did not retain its typed state mutation"
  expect (result.activationCount == 1 && result.matchedCommands.size == 1)
    "stateful registered replay changed its production replay path"

def runTests : IO Unit := do
  testRegisteredClosedReplay
  testRegisteredBoundedProtoReplay
  testStatefulRegisteredClosedReplay
  IO.println "Temporal registered Workflow replay tests passed"

end Temporal.Test.RegisteredReplay

def main : IO Unit :=
  Temporal.Test.RegisteredReplay.runTests
