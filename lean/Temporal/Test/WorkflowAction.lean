import Temporal.Workflow.Action

namespace Temporal.Test.WorkflowAction

open Temporal.Workflow
open Temporal.Workflow.Action

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getStoreOk
    (detail : String) : Except Machine.Store.Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def seq (value : Nat) : Activation.OperationSeq :=
  Activation.OperationSeq.ofNat value

private def activity : Command.ScheduleActivityAttributes := {
  activity_id := "activity-1"
  activity_type := some { name := "Charge" }
}

private def timer : Command.StartTimerAttributes := {
  timer_id := "timer-1"
  start_to_fire_timeout := some { seconds := 1 }
}

private def child : Command.StartChildWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "child-1"
  workflow_type := some { name := "Child" }
}

private def signal : Command.SignalExternalWorkflowAttributes := {
  «namespace» := "payments"
  execution := some { workflow_id := "external-1" }
  signal_name := "ready"
}

private def cancellation : Command.RequestCancelExternalWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "external-2"
}

private def localActivity : Workflow.LocalActivity.Request := {
  activity_id := "local-1"
  activity_type := "example.Local"
  cancellation_type := .WAIT_CANCELLATION_COMPLETED
}

private inductive Kind where
  | activity
  | child
  | signal
  | cancellation
  | marker
  | terminal
  | other
deriving BEq, DecidableEq, Repr

private def kind : Command.Intent → Kind
  | .scheduleActivity _ => .activity
  | .startChildWorkflow _ => .child
  | .signalExternalWorkflow _ => .signal
  | .requestCancelExternalWorkflow _ => .cancellation
  | .recordMarker _ => .marker
  | .completeWorkflow _ => .terminal
  | _ => .other

private def testOrderedInterpretationAndElision : IO Unit := do
  let store ← getOk "scheduler actions failed" <| applyAll
    Machine.Store.empty #[
      .createActivity (seq 1) .tryCancel activity,
      .createTimer (seq 2) timer,
      .createChild (seq 3) child,
      .createExternalSignal (seq 4) signal,
      .createExternalCancellation (seq 5) cancellation,
      .cancelTimer (seq 2),
      .emitImmediate (.recordMarker { marker_name := "checkpoint" }),
      .selectTerminal (.completeWorkflow {})
    ]
  let finalized ← match Machine.Store.finalizeCommands store with
    | .ok value => pure value
    | .error error => fail s!"action finalization failed: {repr error}"
  expect (finalized.commands.map kind == #[
      .activity, .child, .signal, .cancellation, .marker, .terminal
    ]) "action interpretation changed FIFO order or failed Timer elision"
  let drained := Machine.Store.drainJobs finalized.store
  expect (drained.jobs.size == 1)
    "same-turn Timer cancellation did not retain its local resolution"
  match drained.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveTimer resolution =>
          expect (resolution.seq == seq 2)
            "Timer cancellation resolved the wrong scheduler operation"
      | _ => fail "Timer cancellation produced the wrong local job"
  | none => fail "Timer cancellation omitted its local job"

private def testSequenceMismatchFailsClosed : IO Unit := do
  match apply Machine.Store.empty (.createActivity (seq 9) .tryCancel activity) with
  | .error (.operationSequenceMismatch .activity expected actual) =>
      expect (expected == seq 9 && actual == seq 1)
        "sequence mismatch lost its exact allocation evidence"
  | .error error => fail s!"sequence mismatch changed error: {repr error}"
  | .ok _ => fail "scheduler/store operation-sequence drift was accepted"

private def testLocalActivityCancellationAction : IO Unit := do
  let opened ← getStoreOk "open Local Activity activation" <|
    Machine.Store.beginLocalActivityActivation Machine.Store.empty false
  let store ← getOk "apply Local Activity cancellation actions" <|
    applyAll opened #[
      .createLocalActivity (seq 1) localActivity,
      .cancelLocalActivity (seq 1),
      .cancelLocalActivity (seq 1)
    ]
  let drained ← getStoreOk "drain Local Activity cancellation action" <|
    Machine.Store.drainLocalActivityWork store
  expect (drained.work.size == 1)
    "Local Activity cancellation action queued duplicate work"
  match drained.work[0]? with
  | some (Workflow.LocalActivity.Work.cancelBeforeStart request) =>
      expect (request.seq == 1 &&
          request.cancellation_type == .WAIT_CANCELLATION_COMPLETED)
        "Local Activity cancellation action changed its request policy"
  | _ => fail "Local Activity cancellation action did not reach the Store"

def run : IO Unit := do
  testOrderedInterpretationAndElision
  testSequenceMismatchFailsClosed
  testLocalActivityCancellationAction
  IO.println "Temporal Workflow scheduler-action tests passed"

end Temporal.Test.WorkflowAction

def main : IO Unit :=
  Temporal.Test.WorkflowAction.run
