import Temporal.Workflow.Engine

namespace Temporal.Test.ClosedReplay

open Temporal.Workflow
open Temporal.Workflow.Engine

private abbrev Event :=
  _root_.temporal.api.history.v1.HistoryEvent

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk
    (detail : String) : Except (Engine.Error String) α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def fromStore
    (detail : String) : Except Machine.Store.Error α → Except String α
  | .ok value => pure value
  | .error error => throw s!"{detail}: {repr error}"

private def event
    (eventId : Int64)
    (eventType : _root_.temporal.api.enums.v1.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted
    (workflowType : String := "ClosedTimerWorkflow") : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := workflowType }
    task_queue := some {
      name := "closed-workflow-queue"
      kind := Temporal.Proto.taskQueueKindNormal
    }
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
    (eventId scheduledEventId seconds : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 123 }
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

private def timerStarted
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := "wake"
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (eventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := "wake"
    started_event_id := startedEventId
  })
}

private def workflowCompleted
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCompleted with
  attributes := some (.workflow_execution_completed_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def workflowTerminated (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionTerminated with
  attributes := some (.workflow_execution_terminated_event_attributes {})
}

private def closedHistory
    (events : Array Event)
    (workflowType : String := "ClosedTimerWorkflow")
    (workflowId : String := "workflow-1")
    (runId : String := "run-1") : Engine.ClosedHistory := {
  execution := {
    workflow_id := workflowId
    run_id := runId
  }
  workflowType := { name := workflowType }
  history := { events }
}

private def validHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 1_700_000_000,
  workflowTaskCompleted 4 2 3,
  timerStarted 5 4,
  timerFired 6 5,
  workflowTaskScheduled 7,
  workflowTaskStarted 8 7 1_700_000_100,
  workflowTaskCompleted 9 7 8,
  workflowCompleted 10 9
]

private structure TimerState where
  phase : Nat := 0
  timerSeq : Option Activation.OperationSeq := none
  startedEventIds : Array Int64 := #[]
  timerResolved : Bool := false

private def onlyJob
    (activation : Activation.WorkflowActivation) : Except String Activation.Job := do
  unless activation.jobs.size == 1 do
    throw s!"expected one activation job, got {activation.jobs.size}"
  let some job := activation.jobs[0]?
    | throw "activation job disappeared"
  pure job

private def timerFrontend : Frontend TimerState String := {
  initial := {}
  activate := fun state store activation => do
    unless activation.metadata.replaying do
      throw "closed replay produced a current activation"
    unless activation.metadata.workflowTaskQueue == "closed-workflow-queue" do
      throw "closed replay lost the Workflow start Task Queue"
    let startedEventId :=
      activation.metadata.workflowTaskStartedEventId.map (·.toInt64) |>.getD 0
    let job ← onlyJob activation
    match state.phase with
    | 0 =>
        unless startedEventId == 3 do
          throw s!"first replay boundary changed to {startedEventId}"
        match job.variant with
        | .startWorkflow _ => pure ()
        | _ => throw "first replay activation omitted Workflow start"
        let allocation ← fromStore "Timer allocation failed" <|
          Machine.Store.createTimer store {
            timer_id := "wake"
            start_to_fire_timeout := some { seconds := 5 }
          }
        pure {
          state := {
            phase := 1
            timerSeq := some allocation.seq
            startedEventIds := state.startedEventIds.push startedEventId
          }
          store := allocation.store
        }
    | 1 =>
        unless startedEventId == 8 do
          throw s!"second replay boundary changed to {startedEventId}"
        let some expectedSeq := state.timerSeq
          | throw "Timer sequence was not retained"
        match job.variant with
        | .resolveTimer resolution =>
            unless resolution.seq == expectedSeq &&
                resolution.resolution == .fired do
              throw "Timer resolution identity changed"
        | _ => throw "Timer machine did not route the fired resolution"
        let store ← fromStore "Workflow completion selection failed" <|
          Machine.Store.selectTerminal store (.completeWorkflow {})
        pure {
          state := {
            state with
            phase := 2
            startedEventIds := state.startedEventIds.push startedEventId
            timerResolved := true
          }
          store
        }
    | phase => throw s!"unexpected replay activation in phase {phase}"
}

private def testProductionClosedReplay : IO Unit := do
  let result ← getOk "valid production closed replay failed" <|
    Engine.replayClosed "payments" timerFrontend (closedHistory validHistory)
  expect (result.activationCount == 2 && result.terminalEventId == 10)
    "closed replay boundaries or terminal identity changed"
  expect (result.finalState.phase == 2 &&
      result.finalState.startedEventIds == #[3, 8] &&
      result.finalState.timerResolved)
    "closed replay did not execute the Timer workflow through Machine.Store"
  expect (result.matchedCommands.map (fun matched => matched.eventId) == #[5, 10] &&
      result.matchedCommands.map (fun matched => matched.kind) ==
        #[.startTimer, .completeWorkflow])
    "closed replay did not match the Timer and terminal commands"

private def changedFrontend : Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let startedEventId :=
      activation.metadata.workflowTaskStartedEventId.map (·.toInt64) |>.getD 0
    unless startedEventId == 3 do
      throw "changed Workflow reached a later replay activation"
    let allocation ← fromStore "changed Activity allocation failed" <|
      Machine.Store.createActivity store .TRY_CANCEL {
        activity_id := "changed"
        activity_type := some { name := "ChangedActivity" }
      }
    pure { state := (), store := allocation.store }
}

private def testChangedWorkflowNondeterminism : IO Unit := do
  match Engine.replayClosed "payments" changedFrontend
      (closedHistory validHistory) with
  | .error (.commandReplay (.commandKindMismatch
      5 0 .scheduleActivity .startTimer)) => pure ()
  | .error error => fail s!"changed Workflow error changed: {repr error}"
  | .ok _ => fail "a changed Workflow replayed against recorded Timer History"

private def testMalformedTimerReference : IO Unit := do
  let malformed := validHistory.set! 5 (timerFired 6 999)
  match Engine.replayClosed "payments" timerFrontend
      (closedHistory malformed) with
  | .error (.machineHistory (.unroutableKnownMachineEvent 6 eventType)) =>
      expect (eventType == Temporal.Proto.eventTimerFired.toInt32)
        "malformed Timer reference reported the wrong event type"
  | .error error => fail s!"malformed Timer error changed: {repr error}"
  | .ok _ => fail "a malformed Timer started-event reference replayed"

private def testWorkflowTypeMismatch : IO Unit := do
  match Engine.replayClosed "payments" timerFrontend
      (closedHistory validHistory "ChangedWorkflow") with
  | .error (.replayWorkflowTypeMismatch
      "ChangedWorkflow" "ClosedTimerWorkflow") => pure ()
  | .error error => fail s!"Workflow type mismatch error changed: {repr error}"
  | .ok _ => fail "a mismatched Workflow type replayed"

private def testClosedHistoryShapeValidation : IO Unit := do
  match Engine.replayClosed "payments" timerFrontend
      (closedHistory #[workflowStarted]) with
  | .error (.history .historyNotClosed) => pure ()
  | .error error => fail s!"open History error changed: {repr error}"
  | .ok _ => fail "an open History was accepted as closed"
  match Engine.replayClosed "payments" timerFrontend
      (closedHistory #[workflowStarted, workflowTerminated 3]) with
  | .error (.history (.noncontiguousEventId 2 3)) => pure ()
  | .error error => fail s!"noncontiguous History error changed: {repr error}"
  | .ok _ => fail "a noncontiguous closed History replayed"

private def noActivationFrontend : Frontend Unit String := {
  initial := ()
  activate := fun _ _ _ => throw "abrupt History unexpectedly ran Workflow code"
}

private def testAbruptCloseWithoutActivation : IO Unit := do
  let abrupt := #[workflowStarted, workflowTerminated 2]
  let result ← getOk "abrupt zero-activation replay failed" <|
    Engine.replayClosed "payments" noActivationFrontend (closedHistory abrupt)
  expect (result.activationCount == 0 &&
      result.matchedCommands.isEmpty && result.terminalEventId == 2)
    "abrupt externally terminated History produced a Workflow activation"
  match Engine.replayClosed "payments" noActivationFrontend
      (closedHistory abrupt (runId := "")) with
  | .error (.activationBuilder (.missingIdentity .runId)) => pure ()
  | .error error => fail s!"zero-activation identity error changed: {repr error}"
  | .ok _ => fail "zero-activation replay skipped run identity validation"

def runTests : IO Unit := do
  testProductionClosedReplay
  testChangedWorkflowNondeterminism
  testMalformedTimerReference
  testWorkflowTypeMismatch
  testClosedHistoryShapeValidation
  testAbruptCloseWithoutActivation
  IO.println "Temporal production closed-History replay tests passed"

end Temporal.Test.ClosedReplay

def main : IO Unit :=
  Temporal.Test.ClosedReplay.runTests
