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

private def nexus : Command.ScheduleNexusOperationAttributes := {
  endpoint := "billing-endpoint"
  service := "payments"
  operation := "charge"
  input := some { data := ByteArray.mk #[0x01] }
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
  | timer
  | child
  | nexus
  | signal
  | cancellation
  | marker
  | terminal
  | other
deriving BEq, DecidableEq, Repr

private def kind : Command.Intent → Kind
  | .withUserMetadata _ intent => kind intent
  | .scheduleActivity _ => .activity
  | .startTimer _ => .timer
  | .startChildWorkflow _ => .child
  | .scheduleNexusOperation _ => .nexus
  | .signalExternalWorkflow _ => .signal
  | .requestCancelExternalWorkflow _ => .cancellation
  | .recordMarker _ => .marker
  | .completeWorkflow _ => .terminal
  | _ => .other

private def testOrderedInterpretationAndElision : IO Unit := do
  let store ← getOk "scheduler actions failed" <| applyAll
    Machine.Store.empty #[
      .createActivity (seq 1) .TRY_CANCEL activity,
      .createTimer (seq 2) timer,
      .createChild (seq 3) child .detached .TRY_CANCEL,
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
  match finalized.store.children[0]? with
  | some entry =>
      expect (entry.machine.cancellationType == .TRY_CANCEL &&
          entry.cancellationScope == .detached)
        "Child action lost its cancellation policy or scope"
  | none => fail "Child action was not retained"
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
  match apply Machine.Store.empty (.createActivity (seq 9) .TRY_CANCEL activity) with
  | .error (.operationSequenceMismatch .activity expected actual) =>
      expect (expected == seq 9 && actual == seq 1)
        "sequence mismatch lost its exact allocation evidence"
  | .error error => fail s!"sequence mismatch changed error: {repr error}"
  | .ok _ => fail "scheduler/store operation-sequence drift was accepted"

private def testRootCancellationScopePlumbing : IO Unit := do
  let detached ← getOk "detached Activity action failed" <|
    apply Machine.Store.empty
      (.createActivity (seq 1) .TRY_CANCEL activity .detached)
  let canceled ← getStoreOk "root cancellation failed" <|
    Machine.Store.cancelRootOperations detached { reason := "requested" }
  let store ← getOk "late inherited Timer action failed" <|
    apply canceled (.createTimer (seq 2) timer)
  let finalized ← getStoreOk "root cancellation action finalization failed" <|
    Machine.Store.finalizeCommands store
  expect (finalized.commands.map kind == #[.activity])
    "root cancellation did not shield the detached action"
  let drained := Machine.Store.drainJobs finalized.store
  match drained.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveTimer resolution =>
          expect (resolution.seq == seq 2 && resolution.resolution == .canceled)
            "late inherited action did not resolve from retained cancellation"
      | _ => fail "late inherited action produced the wrong resolution family"
  | none => fail "late inherited action omitted its cancellation resolution"
  match finalized.store.activities[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached)
        "Action.apply lost the detached cancellation scope"
  | none => fail "detached Activity action was not retained"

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

  let opened ← getStoreOk "open scoped Local Activity activation" <|
    Machine.Store.beginLocalActivityActivation Machine.Store.empty false
  let canceled ← getStoreOk "cancel scoped Local Activity activation" <|
    Machine.Store.cancelRootOperations opened { reason := "requested" }
  let scopedStore ← getOk "apply scoped Local Activity actions" <| applyAll canceled #[
    .createLocalActivity (seq 1) localActivity .detached,
    .createLocalActivity (seq 2)
      { localActivity with activity_id := "local-2" }
  ]
  match scopedStore.localActivities[0]?, scopedStore.localActivities[1]? with
  | some detached, some inherited =>
      expect (detached.cancellationScope == .detached &&
          detached.machine.state == .queued &&
          inherited.cancellationScope == .inherit &&
          inherited.machine.state == .cancellationQueued)
        "root cancellation did not distinguish scoped Local Activities"
  | _, _ => fail "scoped Local Activity actions were not retained"

private def testNexusActions : IO Unit := do
  let retained ← getOk "create scoped Nexus action" <|
    apply Machine.Store.empty
      (.createNexus (seq 1) nexus .detached .TRY_CANCEL)
  match retained.nexusOperations[0]? with
  | some entry =>
      expect (entry.cancellationScope == .detached &&
          entry.machine.cancellationType == .TRY_CANCEL)
        "Nexus action lost its cancellation scope or generated policy"
  | none => fail "Nexus action did not retain its machine"
  let scheduled ← getStoreOk "finalize scoped Nexus action" <|
    Machine.Store.finalizeCommands retained
  expect (scheduled.commands.map kind == #[.nexus])
    "Nexus action did not materialize its canonical schedule command"

  let canceled ← getOk "cancel buffered Nexus action" <| applyAll
    Machine.Store.empty #[
      .createNexus (seq 1) nexus,
      .cancelNexus (seq 1)
    ]
  let finalized ← getStoreOk "finalize canceled Nexus action" <|
    Machine.Store.finalizeCommands canceled
  expect finalized.commands.isEmpty
    "same-turn Nexus cancellation did not elide its schedule command"
  let drained := Machine.Store.drainJobs finalized.store
  match drained.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveNexusStart resolution =>
          expect (resolution.seq == 1)
            "Nexus cancellation resolved the wrong scheduler operation"
          match resolution.status with
          | some (.failed failure) =>
              match failure.failure_info with
              | some (.nexus_operation_execution_failure_info _) => pure ()
              | _ =>
                  fail "Nexus cancellation lost its canonical failure provenance"
          | _ => fail "Nexus cancellation did not produce a failed start status"
      | _ => fail "Nexus cancellation produced the wrong resolution family"
  | none => fail "Nexus cancellation omitted its canonical start resolution"

private def testOperationMetadataActions : IO Unit := do
  let metadata : Command.UserMetadata := {
    summary := some (Payloads.stringPayload "operation summary")
  }
  let store ← getOk "create metadata actions" <| applyAll
    Machine.Store.empty #[
      .createActivityWithMetadata (seq 1) .TRY_CANCEL activity metadata,
      .createTimerWithMetadata (seq 2) timer metadata,
      .createChildWithMetadata (seq 3) child metadata,
      .createNexusWithMetadata (seq 4) nexus metadata
    ]
  let finalized ← getStoreOk "finalize metadata actions" <|
    Machine.Store.finalizeCommands store
  expect (finalized.commands.map kind ==
      #[.activity, .timer, .child, .nexus])
    "metadata changed operation command order or kinds"
  for command in finalized.commands do
    match command with
    | .withUserMetadata actual _ =>
        expect actual.summary.isSome "operation summary was omitted"
    | _ => fail "operation command omitted its metadata envelope"
  let canceled ← getOk "cancel metadata timer" <| applyAll
    Machine.Store.empty #[
      .createTimerWithMetadata (seq 1) timer metadata,
      .cancelTimer (seq 1)
    ]
  let canceled ← getStoreOk "finalize canceled metadata timer" <|
    Machine.Store.finalizeCommands canceled
  expect canceled.commands.isEmpty
    "metadata prevented cancellation-before-start command elision"

def run : IO Unit := do
  testOrderedInterpretationAndElision
  testSequenceMismatchFailsClosed
  testRootCancellationScopePlumbing
  testLocalActivityCancellationAction
  testNexusActions
  testOperationMetadataActions
  IO.println "Temporal Workflow scheduler-action tests passed"

end Temporal.Test.WorkflowAction

def main : IO Unit :=
  Temporal.Test.WorkflowAction.run
