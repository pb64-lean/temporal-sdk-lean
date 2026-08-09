import Temporal.Workflow.API

/-!
# Replay progress across empty successful Workflow Tasks

An explicit `Workflow.quiesce` requests another Workflow Task without emitting
a command.  Each successful empty task must remain a replay activation or a
non-sticky reconstruction cannot advance past repeated quiescence points.
-/

namespace Temporal.Test.WorkflowProgress

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then pure ()
    else throw (.payloadCount "workflow value" 0 payloads.payloads.size)
}

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) : History.Event := {
  event_id := eventId
  event_type := eventType
}

private def scheduled (eventId : Int64) : History.Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {
    attempt := 1
  })
}

private def started
    (eventId scheduledEventId : Int64) : History.Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000 + eventId }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def completed
    (eventId scheduledEventId startedEventId : Int64) : History.Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def task : Engine.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "progress-workflow"
    run_id := "progress-run"
  }
  workflow_type := some { name := "ProgressWorkflow" }
  previous_started_event_id := 6
  started_event_id := 9
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        workflow_type := some { name := "ProgressWorkflow" }
        original_execution_run_id := "progress-run"
        first_execution_run_id := "progress-run"
        attempt := 1
      })
    },
    scheduled 2,
    started 3 2,
    completed 4 2 3,
    scheduled 5,
    started 6 5,
    completed 7 5 6,
    scheduled 8,
    started 9 8
  ] }
}

private def workflow (_ : Unit) : Workflow Unit := do
  Workflow.quiesce
  Workflow.quiesce

private def registration : Registered Unit Unit := {
  inputCodec := unitCodec
  resultCodec := unitCodec
  workflow
}

def run : IO Unit := do
  let result ← match Engine.run "default" registration.frontend task with
    | .ok result => pure result
    | .error error =>
        fail s!"repeated empty Workflow Tasks failed replay: {repr error}"
  unless result.activationCount == 3 do
    fail "empty successful Workflow Tasks were not replayed individually"
  unless result.completion.intents.size == 1 do
    fail "replayed quiescence did not reach Workflow completion"
  match result.completion.intents[0]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "replayed quiescence produced the wrong terminal command"
  IO.println "Temporal empty Workflow Task progress tests passed"

end Temporal.Test.WorkflowProgress

def main : IO Unit :=
  Temporal.Test.WorkflowProgress.run
