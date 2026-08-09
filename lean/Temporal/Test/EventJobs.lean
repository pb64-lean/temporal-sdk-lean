import Temporal.Workflow.EventJobs

namespace Temporal.Test.EventJobs

open Temporal.Workflow.Activation
open Temporal.Workflow.EventJobs

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def event
    (eventId : Int64)
    (eventType : Temporal.Workflow.History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def start (eventId : Int64 := 1) (attempt : Int32 := 2) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    input := some { payloads := #[] }
    header := some {}
    original_execution_run_id := "original-run"
    first_execution_run_id := "first-run"
    continued_execution_run_id := "previous-run"
    attempt
  })
}

private def signal (eventId : Int64 := 4) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
    input := some { payloads := #[] }
    header := some {}
    identity := "sender"
    external_workflow_execution := some {
      workflow_id := "source-workflow"
      run_id := "source-run"
    }
  })
}

private def cancelRequested (eventId : Int64 := 5) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCancelRequested with
  attributes := some (.workflow_execution_cancel_requested_event_attributes {
    cause := "operator request"
    identity := "operator"
  })
}

private def testOrderedProjection : IO Unit := do
  let jobs ← match collect #[
      start,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      signal,
      cancelRequested
    ] with
    | .ok jobs => pure jobs
    | .error error => fail s!"valid direct jobs failed: {repr error}"
  expectEq jobs.size 3 "direct event projection changed its size"
  expectEq (jobs.map fun job => job.sourceEventId.map EventId.toInt64)
    #[some 1, some 4, some 5]
    "direct event projection changed History order"
  let some first := jobs[0]?
    | fail "direct jobs omitted Workflow start"
  match first.variant with
  | .startWorkflow value =>
      expectEq value.attempt 2 "start attempt was not copied"
      expectEq value.originalExecutionRunId "original-run"
        "original run ID was not copied"
      expectEq value.continuedExecutionRunId "previous-run"
        "continued run ID was not copied"
  | _ => fail "Workflow start became another job family"
  let some second := jobs[1]?
    | fail "direct jobs omitted Workflow signal"
  match second.variant with
  | .signalWorkflow value =>
      expectEq value.name "ready" "signal name was not copied"
      expectEq value.identity "sender" "signal identity was not copied"
  | _ => fail "Workflow signal became another job family"
  let some third := jobs[2]?
    | fail "direct jobs omitted Workflow cancellation"
  match third.variant with
  | .cancelWorkflow value =>
      expectEq value.reason "operator request"
        "cancellation cause was not copied"
  | _ => fail "Workflow cancellation became another job family"

private def testMalformedDirectEvents : IO Unit := do
  match fromEvent (start 0) with
  | .error actual =>
      expectEq actual (.invalidEventId .workflowStarted 0)
        "nonpositive direct event ID produced the wrong error"
  | .ok _ => fail "nonpositive direct event ID was accepted"
  match fromEvent (start 1 0) with
  | .error actual =>
      expectEq actual (.invalidAttempt 1 0)
        "zero Workflow attempt produced the wrong error"
  | .ok _ => fail "zero Workflow attempt was accepted"
  match fromEvent (event 4 Temporal.Proto.eventWorkflowExecutionSignaled) with
  | .error actual =>
      expectEq actual (.missingAttributes .workflowSignaled 4)
        "missing signal attributes produced the wrong error"
  | .ok _ => fail "signal without attributes was accepted"
  match fromEvent (event 8 Temporal.Proto.eventTimerFired) with
  | .ok none => pure ()
  | _ => fail "machine-owned event was treated as a direct job"

def run : IO Unit := do
  testOrderedProjection
  testMalformedDirectEvents
  IO.println "Temporal direct History job tests passed"

end Temporal.Test.EventJobs

def main : IO Unit :=
  Temporal.Test.EventJobs.run
