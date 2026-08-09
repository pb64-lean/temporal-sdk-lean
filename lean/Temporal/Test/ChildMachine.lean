import Temporal.Workflow.Machine.Child

namespace Temporal.Test.ChildMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.Child

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: invalid child transition was accepted"

private def startAttributes
    (workflowId : String := "child-1")
    (workflowType : String := "ChildWorkflow") : StartAttributes := {
  «namespace» := "payments"
  workflow_id := workflowId
  workflow_type := some { name := workflowType }
  input := some { payloads := #[{ data := "input".toUTF8 }] }
}

private def baseEvent
    (id : Int64) (eventType : _root_.temporal.api.enums.v1.EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def initiatedEvent
    (eventId : Int64 := 5) (workflowTaskCompletedEventId : Int64 := 4)
    (workflowId : String := "child-1")
    (workflowType : String := "ChildWorkflow") : Event := {
  baseEvent eventId Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def startFailedEvent
    (eventId : Int64 := 6) (initiatedEventId : Int64 := 5)
    (workflowTaskCompletedEventId : Int64 := 4)
    (workflowId : String := "child-1")
    (workflowType : String := "ChildWorkflow") : Event := {
  baseEvent eventId Temporal.Proto.eventStartChildWorkflowExecutionFailed with
  attributes := some (.start_child_workflow_execution_failed_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    cause :=
      .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS
    initiated_event_id := initiatedEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def startedEvent
    (eventId : Int64 := 6) (initiatedEventId : Int64 := 5)
    (workflowId : String := "child-1")
    (workflowType : String := "ChildWorkflow")
    (runId : String := "child-run") : Event := {
  baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionStarted with
  attributes := some (.child_workflow_execution_started_event_attributes {
    «namespace» := "payments"
    initiated_event_id := initiatedEventId
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    workflow_type := some { name := workflowType }
  })
}

private def terminalEvent
    (kind : TerminalKind) (eventId : Int64 := 7)
    (initiatedEventId : Int64 := 5) (startedEventId : Int64 := 6)
    (workflowId : String := "child-1")
    (workflowType : String := "ChildWorkflow")
    (runId : String := "child-run") : Event :=
  let execution := some {
    workflow_id := workflowId
    run_id := runId
  }
  let childType := some { name := workflowType }
  match kind with
  | .completed => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionCompleted with
      attributes := some (.child_workflow_execution_completed_event_attributes {
        result := some { payloads := #[{ data := "result".toUTF8 }] }
        «namespace» := "payments"
        workflow_execution := execution
        workflow_type := childType
        initiated_event_id := initiatedEventId
        started_event_id := startedEventId
      })
    }
  | .failed => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionFailed with
      attributes := some (.child_workflow_execution_failed_event_attributes {
        failure := some { «message» := "child failed" }
        «namespace» := "payments"
        workflow_execution := execution
        workflow_type := childType
        initiated_event_id := initiatedEventId
        started_event_id := startedEventId
        retry_state := .RETRY_STATE_NON_RETRYABLE_FAILURE
      })
    }
  | .timedOut => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionTimedOut with
      attributes := some (.child_workflow_execution_timed_out_event_attributes {
        «namespace» := "payments"
        workflow_execution := execution
        workflow_type := childType
        initiated_event_id := initiatedEventId
        started_event_id := startedEventId
        retry_state := .RETRY_STATE_TIMEOUT
      })
    }
  | .canceled => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionCanceled with
      attributes := some (.child_workflow_execution_canceled_event_attributes {
        details := some { payloads := #[{ data := "cancel-details".toUTF8 }] }
        «namespace» := "payments"
        workflow_execution := execution
        workflow_type := childType
        initiated_event_id := initiatedEventId
        started_event_id := startedEventId
      })
    }
  | .terminated => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionTerminated with
      attributes := some (.child_workflow_execution_terminated_event_attributes {
        «namespace» := "payments"
        workflow_execution := execution
        workflow_type := childType
        initiated_event_id := initiatedEventId
        started_event_id := startedEventId
      })
    }

private def terminalKinds : Array TerminalKind := #[
  .completed, .failed, .timedOut, .canceled, .terminated
]

private def fresh : IO Machine :=
  getOk "valid child creation failed" (create (.ofNat 12) startAttributes)

private def pending : IO Machine := do
  let machine ← fresh
  let transition ← getOk "preparing child start failed" (prepareStart machine)
  pure transition.machine

private def initiated : IO Machine := do
  let machine ← pending
  let transition ← getOk "applying child initiation failed"
    (applyEvent machine initiatedEvent)
  pure transition.machine

private def started : IO Machine := do
  let machine ← initiated
  let transition ← getOk "applying child start failed"
    (applyEvent machine startedEvent)
  pure transition.machine

private def expectSource
    (job : Activation.Job) (expected : Option Int64) (detail : String) : IO Unit :=
  expect (job.sourceEventId.map (·.toInt64) == expected)
    s!"{detail}: wrong source event"

private def checkStartJob
    (job : Activation.Job) (expected : String)
    (sourceEventId : Option Int64) : IO Unit := do
  expectSource job sourceEventId expected
  match job.variant with
  | .resolveChildStart resolution =>
      expect (resolution.seq == .ofNat 12) s!"{expected}: wrong sequence"
      match expected, resolution.resolution with
      | "started", .started runId =>
          expect (runId == "child-run") "child start returned the wrong run ID"
      | "failed", .failed _ => pure ()
      | "canceled", .canceled _ => pure ()
      | _, _ => fail s!"{expected}: wrong child-start resolution"
  | _ => fail s!"{expected}: wrong activation job variant"

private def checkFailureIdentity
    (failure : Activation.Failure) (detail : String)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run") : IO Unit := do
  let some (.child_workflow_execution_failure_info info) := failure.failure_info
    | fail s!"{detail}: missing child failure identity"
  expect (info.initiated_event_id == 5 &&
      info.started_event_id == expectedStartedEventId)
    s!"{detail}: child failure lost event references"
  let some execution := info.workflow_execution
    | fail s!"{detail}: child failure lost execution identity"
  expect (execution.workflow_id == "child-1" &&
      execution.run_id == expectedRunId)
    s!"{detail}: child failure used the wrong execution"

private def checkResultJob
    (job : Activation.Job) (kind : TerminalKind)
    (sourceEventId : Option Int64 := some 7)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run") : IO Unit := do
  expectSource job sourceEventId s!"{repr kind} result"
  match job.variant with
  | .resolveChild resolution =>
      expect (resolution.seq == .ofNat 12)
        s!"{repr kind}: wrong operation sequence"
      match kind, resolution.resolution with
      | .completed, .completed result =>
          expect result.isSome "completed child lost its result"
      | .failed, .failed failure =>
          checkFailureIdentity failure "failed child"
            expectedStartedEventId expectedRunId
      | .timedOut, .timedOut failure =>
          checkFailureIdentity failure "timed-out child"
            expectedStartedEventId expectedRunId
      | .canceled, .canceled failure =>
          checkFailureIdentity failure "canceled child"
            expectedStartedEventId expectedRunId
      | .terminated, .terminated failure =>
          checkFailureIdentity failure "terminated child"
            expectedStartedEventId expectedRunId
      | _, _ => fail s!"{repr kind}: wrong child-result family"
  | _ => fail s!"{repr kind}: wrong activation job variant"

private def testStartLifecycle : IO Unit := do
  expectError
    (create (.ofNat 12) (startAttributes (workflowId := " ")))
    (.invalidCommand (.invalidIdentity .workflowId " "))
    "unsafe child Workflow ID"

  let machine ← fresh
  expect (machine.state == .created) "child did not begin in created"
  let prepared ← getOk "valid child start command failed"
    (prepareStart machine)
  expect (prepared.machine.state == .startCommandPending)
    "child did not enter start-command pending"
  expect (prepared.commands.size == 1) "child start emitted no command"
  match (prepared.commands[0]? : Option Command.Intent) with
  | some (.startChildWorkflow attributes) =>
      expect (attributes.workflow_id == "child-1")
        "child start changed Workflow ID"
      expect (attributes.workflow_type.map (·.name) == some "ChildWorkflow")
        "child start changed Workflow type"
  | _ => fail "child start emitted the wrong command"

  let acknowledged ← getOk "valid child initiation failed"
    (applyEvent prepared.machine initiatedEvent)
  expect (acknowledged.machine.state == .initiated)
    "initiation did not enter initiated"
  expect (acknowledged.machine.initiatedEventId.map (·.toInt64) == some 5)
    "initiation event ID was not retained"
  expect (acknowledged.machine.originatingWorkflowTaskCompletedEventId.map
      (·.toInt64) == some 4)
    "initiation lost its Workflow Task reference"
  expect acknowledged.jobs.isEmpty "initiation resolved child start too early"

  let failed ← getOk "valid child start failure failed"
    (applyEvent acknowledged.machine startFailedEvent)
  expect (failed.machine.state == .startFailed)
    "child start failure did not become terminal"
  expect (isEventTerminal failed.machine)
    "child start failure was not event-terminal"
  match failed.jobs[0]? with
  | some job => checkStartJob job "failed" (some 6)
  | none => fail "child start failure emitted no resolution"

  let initiatedMachine ← initiated
  let childStarted ← getOk "valid child start event failed"
    (applyEvent initiatedMachine startedEvent)
  expect (childStarted.machine.state == .started)
    "child start event did not enter started"
  expect (childStarted.machine.startedEventId.map (·.toInt64) == some 6)
    "child start event ID was not retained"
  expect (childStarted.machine.runId == "child-run")
    "child start did not retain run ID"
  match childStarted.jobs[0]? with
  | some job => checkStartJob job "started" (some 6)
  | none => fail "child start event emitted no resolution"

private def testEveryTerminalFamily : IO Unit := do
  for kind in terminalKinds do
    let machine ← started
    let transition ← getOk s!"valid {repr kind} child event failed"
      (applyEvent machine (terminalEvent kind))
    expect (transition.machine.state == .closed kind)
      s!"{repr kind} did not close the child machine"
    expect (isEventTerminal transition.machine)
      s!"{repr kind} was not event-terminal"
    expect (transition.machine.initiatedEventId.map (·.toInt64) == some 5 &&
        transition.machine.startedEventId.map (·.toInt64) == some 6)
      s!"{repr kind} discarded durable event references"
    match transition.jobs[0]? with
    | some job => checkResultJob job kind
    | none => fail s!"{repr kind} emitted no child-result job"

private def testOrderingAndReferences : IO Unit := do
  let created ← fresh
  expectError
    (applyEvent created initiatedEvent)
    (.nondeterminism (.illegalEvent .created 5 .startInitiated))
    "initiation preceded the start command"

  let startPending ← pending
  expectError
    (applyEvent startPending startedEvent)
    (.nondeterminism (.illegalEvent .startCommandPending 6 .childStarted))
    "child start preceded initiation"

  let initiatedMachine ← initiated
  expectError
    (applyEvent initiatedMachine (terminalEvent .completed))
    (.nondeterminism (.illegalEvent .initiated 7 .completed))
    "child completion preceded child start"
  expectError
    (applyEvent initiatedMachine (startedEvent (initiatedEventId := 99)))
    (.malformedReference (.mismatch 6 .initiatedEventId 5 99))
    "child start accepted a foreign initiation"
  expectError
    (applyEvent initiatedMachine (startFailedEvent (initiatedEventId := 99)))
    (.malformedReference (.mismatch 6 .initiatedEventId 5 99))
    "child start failure accepted a foreign initiation"
  expectError
    (applyEvent initiatedMachine
      (startFailedEvent (workflowTaskCompletedEventId := 99)))
    (.malformedReference (.mismatch 6
      .workflowTaskCompletedEventId 4 99))
    "child start failure accepted a foreign Workflow Task"

  let startedMachine ← started
  for kind in terminalKinds do
    expectError
      (applyEvent startedMachine
        (terminalEvent kind (startedEventId := 99)))
      (.malformedReference (.mismatch 7 .startedEventId 6 99))
      s!"{repr kind} accepted a foreign child start"
  expectError
    (applyEvent startedMachine
      (terminalEvent .completed (initiatedEventId := 99)))
    (.malformedReference (.mismatch 7 .initiatedEventId 5 99))
    "child terminal event accepted a foreign initiation"
  expectError
    (applyEvent startedMachine (terminalEvent .completed (eventId := 0)))
    (.malformedReference (.nonpositive 0 .eventId 0))
    "nonpositive child terminal event ID"

private def testMalformedVersusNondeterministic : IO Unit := do
  let startPending ← pending
  expectError
    (applyEvent startPending (initiatedEvent (workflowId := "other")))
    (.nondeterminism (.workflowIdMismatch 5 "child-1" "other"))
    "initiation Workflow ID drift"
  expectError
    (applyEvent startPending
      (initiatedEvent (workflowType := "OtherChild")))
    (.nondeterminism (.workflowTypeMismatch 5
      "ChildWorkflow" "OtherChild"))
    "initiation Workflow type drift"
  expectError
    (applyEvent startPending (initiatedEvent
      (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive 5
      .workflowTaskCompletedEventId 0))
    "nonpositive initiating Workflow Task reference"

  let initiatedMachine ← initiated
  expectError
    (applyEvent initiatedMachine (startedEvent (workflowId := "other")))
    (.nondeterminism (.workflowIdMismatch 6 "child-1" "other"))
    "child start Workflow ID drift"
  expectError
    (applyEvent initiatedMachine (startedEvent (runId := "")))
    (.malformedEvent 6 .childStarted .runId)
    "child start omitted run ID"

  let startedMachine ← started
  expectError
    (applyEvent startedMachine (terminalEvent .completed (runId := "other")))
    (.nondeterminism (.runIdMismatch 7 "child-run" "other"))
    "child terminal run ID drift"
  expectError
    (applyEvent startedMachine {
      event_id := 7
      event_type := Temporal.Proto.eventChildWorkflowExecutionCompleted
    })
    (.malformedEvent 7 .completed .attributes)
    "child completion omitted attributes"

private def testCancellationAndRaces : IO Unit := do
  let startPending ← pending
  let localCancel ← getOk "cancel before initiation failed"
    (cancel startPending "not needed")
  expect (localCancel.machine.state == .canceledBeforeStart &&
      isEventTerminal localCancel.machine)
    "pre-initiation cancellation did not become terminal"
  expect localCancel.elidePendingStart
    "pre-initiation cancellation did not elide the start command"
  expect localCancel.commands.isEmpty
    "pre-initiation cancellation emitted a service command"
  match localCancel.jobs[0]? with
  | some job => checkStartJob job "canceled" none
  | none => fail "pre-initiation cancellation emitted no start resolution"

  let initiatedMachine ← initiated
  let canceledInitiated ← getOk "cancel after initiation failed"
    (cancel initiatedMachine "parent canceled")
  expect (canceledInitiated.machine.state == .initiated &&
      canceledInitiated.machine.cancellationRequested)
    "post-initiation cancellation discarded event-consumption state"
  expect (canceledInitiated.commands.size == 1 &&
      canceledInitiated.jobs.size == 2)
    "post-initiation cancellation effects changed"
  match (canceledInitiated.commands[0]? : Option Command.Intent) with
  | some (.requestCancelExternalWorkflow attributes) =>
      expect (attributes.«namespace» == "payments" &&
          attributes.workflow_id == "child-1" && attributes.run_id.isEmpty &&
          attributes.child_workflow_only &&
          attributes.reason == "parent canceled")
        "post-initiation cancellation used the wrong child identity"
  | _ => fail "post-initiation cancellation emitted the wrong command"
  match canceledInitiated.jobs[0]? with
  | some job => checkStartJob job "canceled" none
  | none => fail "post-initiation cancellation did not settle child start"
  match canceledInitiated.jobs[1]? with
  | some job => checkResultJob job .canceled none 0 ""
  | none => fail "post-initiation cancellation emitted no result resolution"

  let racedStart ← getOk "child start after cancellation failed"
    (applyEvent canceledInitiated.machine startedEvent)
  expect (racedStart.machine.state == .started && racedStart.jobs.isEmpty)
    "racing child start repeated or lost cancellation resolution"
  let racedCompletion ← getOk "child completion after cancellation failed"
    (applyEvent racedStart.machine (terminalEvent .completed))
  expect (racedCompletion.machine.state == .closed .completed &&
      racedCompletion.jobs.isEmpty)
    "racing completion was not consumed exactly once"

  let initiatedAgain ← initiated
  let cancellation ← getOk "second initiated cancellation failed"
    (cancel initiatedAgain "parent canceled")
  let racedFailure ← getOk "start failure after cancellation failed"
    (applyEvent cancellation.machine startFailedEvent)
  expect (racedFailure.machine.state == .startFailed &&
      racedFailure.jobs.isEmpty)
    "racing start failure repeated a settled resolution"

  let startedMachine ← started
  let canceledStarted ← getOk "cancel after child start failed"
    (cancel startedMachine "stop child")
  match (canceledStarted.commands[0]? : Option Command.Intent) with
  | some (.requestCancelExternalWorkflow attributes) =>
      expect (attributes.run_id == "child-run" &&
          attributes.child_workflow_only)
        "started-child cancellation lost its run identity"
  | _ => fail "started-child cancellation emitted the wrong command"
  let recordedCancel ← getOk "recorded child cancellation failed"
    (applyEvent canceledStarted.machine (terminalEvent .canceled))
  expect (recordedCancel.machine.state == .closed .canceled &&
      recordedCancel.jobs.isEmpty)
    "recorded cancellation repeated the local resolution"

  let completionWinner ← started
  let completed ← getOk "completion-first race failed"
    (applyEvent completionWinner (terminalEvent .completed))
  let lateCancel ← getOk "late cancellation was not idempotent"
    (cancel completed.machine "too late")
  expect (lateCancel.machine.state == .closed .completed &&
      lateCancel.commands.isEmpty && lateCancel.jobs.isEmpty)
    "late cancellation overwrote completed child evidence"

def run : IO Unit := do
  testStartLifecycle
  testEveryTerminalFamily
  testOrderingAndReferences
  testMalformedVersusNondeterministic
  testCancellationAndRaces
  IO.println "Temporal Child Workflow machine tests passed"

end Temporal.Test.ChildMachine

def main : IO Unit :=
  Temporal.Test.ChildMachine.run
