import Temporal.Worker.WorkflowEngine

namespace Temporal.Test.WorkflowEngineAdapter

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def event (eventId : Int64) (eventType : Int32) :
    History.Event := {
  event_id := eventId
  event_type := eventType
}

private def currentTask : History.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "AdapterWorkflow" }
  started_event_id := 3
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      workflow_execution_started_event_attributes := some { attempt := 1 }
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      workflow_task_scheduled_event_attributes := some { attempt := 1 }
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      workflow_task_started_event_attributes := some {
        scheduled_event_id := 2
      }
    }
  ] }
}

private def frontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => pure { state := (), store }
}

private def testSuccessfulAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  match ← installed.handle currentTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.queryResults.isEmpty do
        fail "empty Engine completion changed at the Worker seam"
  | .error _ => fail "valid Engine task failed"

private def testTypedFailureAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let malformed := { currentTask with history := some { events := #[] } }
  match ← installed.handle malformed with
  | .error (.taskFailure failure) =>
      unless failure.kind == .malformedHistory &&
          failure.cause ==
            Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure do
        fail "Engine validation lost its typed Workflow Task classification"
  | .error _ => fail "Engine failure changed its Worker seam"
  | .ok _ => fail "malformed Engine task produced a completion"

def run : IO Unit := do
  testSuccessfulAdaptation
  testTypedFailureAdaptation
  IO.println "Temporal live Workflow Engine adapter tests passed"

end Temporal.Test.WorkflowEngineAdapter

def main : IO Unit :=
  Temporal.Test.WorkflowEngineAdapter.run
