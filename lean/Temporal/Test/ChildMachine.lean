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
    (workflowType : String := "ChildWorkflow")
    (cause : _root_.temporal.api.enums.v1.StartChildWorkflowExecutionFailedCause :=
      .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS) : Event := {
  baseEvent eventId Temporal.Proto.eventStartChildWorkflowExecutionFailed with
  attributes := some (.start_child_workflow_execution_failed_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    cause := cause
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
    (runId : String := "child-run")
    (completedResult : Option Payloads := some {
      payloads := #[{ data := "result".toUTF8 }]
    }) : Event :=
  let execution := some {
    workflow_id := workflowId
    run_id := runId
  }
  let childType := some { name := workflowType }
  match kind with
  | .completed => {
      baseEvent eventId Temporal.Proto.eventChildWorkflowExecutionCompleted with
      attributes := some (.child_workflow_execution_completed_event_attributes {
        result := completedResult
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

private def cancellationPolicies : Array (String × CancellationType) := #[
  ("abandon", .ABANDON),
  ("try cancel", .TRY_CANCEL),
  ("wait completed", .WAIT_CANCELLATION_COMPLETED),
  ("wait requested", .WAIT_CANCELLATION_REQUESTED)
]

private def eventId (value : Int64) : Activation.EventId :=
  (Activation.EventId.ofInt64? value).getD default

private def fresh
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    IO Machine :=
  getOk "valid child creation failed"
    (create (.ofNat 12) startAttributes cancellationType)

private def pending
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    IO Machine := do
  let machine ← fresh cancellationType
  let transition ← getOk "preparing child start failed" (prepareStart machine)
  pure transition.machine

private def initiated
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    IO Machine := do
  let machine ← pending cancellationType
  let transition ← getOk "applying child initiation failed"
    (applyEvent machine initiatedEvent)
  pure transition.machine

private def started
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    IO Machine := do
  let machine ← initiated cancellationType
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
      expect (resolution.seq == 12) s!"{expected}: wrong sequence"
      match expected, resolution.status with
      | "started", some (.succeeded success) =>
          expect (success.run_id == "child-run")
            "child start returned the wrong run ID"
      | "failed", some (.failed failure) =>
          expect (failure.workflow_id == "child-1" &&
              failure.workflow_type == "ChildWorkflow" &&
              failure.cause ==
                .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS)
            "child start failure lost its canonical identity or cause"
      | "canceled", some (.cancelled cancellation) =>
          expect cancellation.failure.isSome
            "child start cancellation omitted its canonical Failure"
      | _, _ => fail s!"{expected}: wrong child-start resolution"
  | _ => fail s!"{expected}: wrong activation job variant"

private def checkFailureIdentity
    (failure : Activation.Failure) (detail : String)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run")
    (expectedInitiatedEventId : Int64 := 5) : IO Unit := do
  let some (.child_workflow_execution_failure_info info) := failure.failure_info
    | fail s!"{detail}: missing child failure identity"
  expect (info.initiated_event_id == expectedInitiatedEventId &&
      info.started_event_id == expectedStartedEventId)
    s!"{detail}: child failure lost event references"
  let some execution := info.workflow_execution
    | fail s!"{detail}: child failure lost execution identity"
  expect (execution.workflow_id == "child-1" &&
      execution.run_id == expectedRunId)
    s!"{detail}: child failure used the wrong execution"

private def firstDetailData
    (details : Option Payloads) : Option ByteArray :=
  details.bind fun payloads => payloads.payloads[0]?.map (·.data)

private def checkCanceledFailure
    (failure : Activation.Failure) (detail : String)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run")
    (expectedInitiatedEventId : Int64 := 5)
    (expectedDetail : Option ByteArray := none) : IO Unit := do
  checkFailureIdentity failure detail expectedStartedEventId expectedRunId
    expectedInitiatedEventId
  let some (.child_workflow_execution_failure_info info) := failure.failure_info
    | fail s!"{detail}: missing outer Child failure"
  expect (info.retry_state == .RETRY_STATE_NON_RETRYABLE_FAILURE)
    s!"{detail}: synthetic cancellation used the wrong retry state"
  let some cause := failure.cause
    | fail s!"{detail}: missing nested cancellation cause"
  let some (.canceled_failure_info canceled) := cause.failure_info
    | fail s!"{detail}: missing canceled_failure_info"
  expect (firstDetailData canceled.details == expectedDetail)
    s!"{detail}: cancellation details changed"

private def checkResultJob
    (job : Activation.Job) (kind : TerminalKind)
    (sourceEventId : Option Int64 := some 7)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run") : IO Unit := do
  expectSource job sourceEventId s!"{repr kind} result"
  match job.variant with
  | .resolveChild resolution =>
      expect (resolution.seq == 12)
        s!"{repr kind}: wrong operation sequence"
      let some result := resolution.result
        | fail s!"{repr kind}: missing canonical Child result"
      match kind, result.status with
      | .completed, some (.completed success) =>
          expect (success.result.map (·.data) == some "result".toUTF8)
            "completed child lost or changed its result"
      | .failed, some (.failed failureResult) =>
          let some failure := failureResult.failure
            | fail "failed child omitted its canonical Failure"
          checkFailureIdentity failure "failed child"
            expectedStartedEventId expectedRunId
          expect (failure.cause.map (·.«message») == some "child failed")
            "failed child lost its recorded cause"
      | .timedOut, some (.failed failureResult) =>
          let some failure := failureResult.failure
            | fail "timed-out child omitted its canonical Failure"
          checkFailureIdentity failure "timed-out child"
            expectedStartedEventId expectedRunId
          let some cause := failure.cause
            | fail "timed-out child omitted its timeout cause"
          let some (.timeout_failure_info _) := cause.failure_info
            | fail "timed-out child used the wrong nested failure family"
      | .canceled, some (.cancelled cancellation) =>
          let some failure := cancellation.failure
            | fail "canceled child omitted its canonical Failure"
          checkFailureIdentity failure "canceled child"
            expectedStartedEventId expectedRunId
      | .terminated, some (.failed failureResult) =>
          let some failure := failureResult.failure
            | fail "terminated child omitted its canonical Failure"
          checkFailureIdentity failure "terminated child"
            expectedStartedEventId expectedRunId
          let some cause := failure.cause
            | fail "terminated child omitted its termination cause"
          let some (.terminated_failure_info _) := cause.failure_info
            | fail "terminated child used the wrong nested failure family"
      | _, _ => fail s!"{repr kind}: wrong child-result family"
  | _ => fail s!"{repr kind}: wrong activation job variant"

private def checkCanceledResultJob
    (job : Activation.Job) (sourceEventId : Option Int64)
    (expectedStartedEventId : Int64 := 6)
    (expectedRunId : String := "child-run")
    (expectedDetail : Option ByteArray := none) : IO Unit := do
  checkResultJob job .canceled sourceEventId expectedStartedEventId expectedRunId
  match job.variant with
  | .resolveChild resolution =>
      match resolution.result.bind (·.status) with
      | some (.cancelled cancellation) =>
          let some failure := cancellation.failure
            | fail "canceled Child result omitted its canonical Failure"
          checkCanceledFailure failure "canceled Child result"
            expectedStartedEventId expectedRunId 5 expectedDetail
      | _ => fail "canceled Child result used the wrong resolution"
  | _ => fail "canceled Child result used the wrong job family"

private def testStartLifecycle : IO Unit := do
  expectError
    (create (.ofNat 0) startAttributes)
    (.invalidSequence 0)
    "zero Child operation sequence"
  expectError
    (create (.ofNat 4_294_967_296) startAttributes)
    (.invalidSequence 4_294_967_296)
    "Child operation sequence larger than the SDK Core UInt32 wire field"
  expectError
    (create (.ofNat 12) (startAttributes (workflowId := " ")))
    (.invalidCommand (.invalidIdentity .workflowId " "))
    "unsafe child Workflow ID"
  expectError
    (create (.ofNat 12) startAttributes (.«Unknown.Value» 99))
    (.invalidCancellationType 99)
    "unknown Child cancellation policy"

  let machine ← fresh
  expect (machine.state == .created &&
      machine.cancellationType == .WAIT_CANCELLATION_COMPLETED &&
      machine.wireSeq == 12)
    "child did not begin with the language cancellation default"
  let maximum ← getOk "maximum SDK Core Child sequence was rejected"
    (create (.ofNat 4_294_967_295) startAttributes)
  expect (maximum.wireSeq == 4_294_967_295)
    "maximum SDK Core Child sequence was truncated"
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

  let asyncFailure ← getOk "asynchronous child start failure rejected"
    (applyEvent acknowledged.machine (startFailedEvent (workflowTaskCompletedEventId := 0)))
  expect (asyncFailure.machine.state == .startFailed && asyncFailure.jobs.size == 1)
    "asynchronous child failure did not resolve the start"
  let some resolution := asyncFailure.jobs[0]? | fail "missing asynchronous failure"
  checkStartJob resolution "failed" (some 6)
  let failed ← getOk "valid child start failure failed"
    (applyEvent acknowledged.machine startFailedEvent)
  expect (failed.machine.state == .startFailed)
    "child start failure did not become terminal"
  expect (isEventTerminal failed.machine)
    "child start failure was not event-terminal"
  match failed.jobs[0]? with
  | some job => checkStartJob job "failed" (some 6)
  | none => fail "child start failure emitted no resolution"

  let unknownCause :
      _root_.temporal.api.enums.v1.StartChildWorkflowExecutionFailedCause :=
    .«Unknown.Value» 77
  expectError
    (applyEvent acknowledged.machine (startFailedEvent (cause := unknownCause)))
    (.malformedEvent 6 .startFailed .cause)
    "unknown API Child start-failure cause"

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
  expectError
    (applyEvent startedMachine
      (terminalEvent .completed (completedResult := some { payloads := #[] })))
    (.malformedEvent 7 .completed .result)
    "child completion accepted a present empty payload collection"
  expectError
    (applyEvent startedMachine
      (terminalEvent .completed (completedResult := some {
        payloads := #[{ data := "first".toUTF8 }, { data := "second".toUTF8 }]
      })))
    (.malformedEvent 7 .completed .result)
    "child completion accepted multiple payloads in the SDK Core single-result field"

private def testCancellationAndRaces : IO Unit := do
  for (label, policy) in cancellationPolicies do
    let startPending ← pending policy
    let localCancel ← getOk s!"{label} cancel before initiation failed"
      (cancel startPending "not needed")
    expect (localCancel.machine.state == .canceledBeforeStart &&
        isEventTerminal localCancel.machine)
      s!"{label}: pre-initiation cancellation did not become terminal"
    expect (localCancel.elidePendingStart && localCancel.commands.isEmpty &&
        localCancel.jobs.size == 1)
      s!"{label}: pre-initiation cancellation effects changed"
    match localCancel.jobs[0]? with
    | some job =>
        checkStartJob job "canceled" none
        match job.variant with
        | .resolveChildStart resolution =>
            match resolution.status with
            | some (.cancelled cancellation) =>
                let some failure := cancellation.failure
                  | fail s!"{label}: pre-initiation cancellation omitted its Failure"
                checkCanceledFailure failure "pre-initiation cancellation"
                  0 "" 0
            | _ => fail s!"{label}: pre-initiation result was not canceled"
        | _ => fail s!"{label}: pre-initiation result used the wrong job"
    | none => fail s!"{label}: pre-initiation cancellation emitted no start resolution"
    let repeated ← getOk s!"{label} repeated local cancel failed"
      (cancel localCancel.machine "again")
    expect (repeated.commands.isEmpty && repeated.jobs.isEmpty)
      s!"{label}: repeated pre-initiation cancellation was not idempotent"

  for (label, policy) in cancellationPolicies do
    let initiatedMachine ← initiated policy
    let canceledInitiated ← getOk s!"{label} cancel after initiation failed"
      (cancel initiatedMachine "parent canceled")
    let sendsRequest := policy != .ABANDON
    let resolvesImmediately := policy == .ABANDON || policy == .TRY_CANCEL
    expect (canceledInitiated.machine.state == .initiated &&
        canceledInitiated.machine.cancellationRequested &&
        canceledInitiated.machine.startResolutionSettled == resolvesImmediately &&
        canceledInitiated.commands.size == (if sendsRequest then 1 else 0) &&
        canceledInitiated.jobs.size == (if resolvesImmediately then 1 else 0))
      s!"{label}: post-initiation cancellation used the wrong policy effects"
    if sendsRequest then
      match (canceledInitiated.commands[0]? : Option Command.Intent) with
      | some (.requestCancelExternalWorkflow attributes) =>
          expect (attributes.«namespace» == "payments" &&
              attributes.workflow_id == "child-1" &&
              attributes.run_id.isEmpty && attributes.child_workflow_only &&
              attributes.reason == "parent canceled")
            s!"{label}: cancellation used the wrong Child identity"
      | _ => fail s!"{label}: cancellation emitted the wrong command"
    if resolvesImmediately then
      match canceledInitiated.jobs[0]? with
      | some job =>
          checkCanceledResultJob job none 0 ""
      | none => fail s!"{label}: immediate cancellation omitted its result"
    let repeated ← getOk s!"{label} repeated initiated cancel failed"
      (cancel canceledInitiated.machine "replacement")
    expect (repeated.commands.isEmpty && repeated.jobs.isEmpty)
      s!"{label}: repeated cancellation was not idempotent"
    let racedStart ← getOk s!"{label} child start after cancellation failed"
      (applyEvent repeated.machine startedEvent)
    expect (racedStart.machine.state == .started &&
        racedStart.jobs.size == (if resolvesImmediately then 0 else 1))
      s!"{label}: racing Child start changed the selected cancellation branch"
    if !resolvesImmediately then
      match racedStart.jobs[0]? with
      | some job => checkStartJob job "started" (some 6)
      | none => fail s!"{label}: waiting policy omitted its start resolution"
    let racedCompletion ← getOk s!"{label} completion race failed"
      (applyEvent racedStart.machine (terminalEvent .completed))
    expect (racedCompletion.machine.state == .closed .completed &&
        racedCompletion.jobs.size == (if resolvesImmediately then 0 else 1))
      s!"{label}: terminal race did not honor the cancellation policy"
    if !resolvesImmediately then
      match racedCompletion.jobs[0]? with
      | some job => checkResultJob job .completed
      | none => fail s!"{label}: waiting policy omitted the actual result"

  for (label, policy) in cancellationPolicies do
    let startedMachine ← started policy
    let canceledStarted ← getOk s!"{label} cancel after Child start failed"
      (cancel startedMachine "stop child")
    let sendsRequest := policy != .ABANDON
    let resolvesImmediately := policy == .ABANDON || policy == .TRY_CANCEL
    expect (canceledStarted.commands.size == (if sendsRequest then 1 else 0) &&
        canceledStarted.jobs.size == (if resolvesImmediately then 1 else 0))
      s!"{label}: started cancellation used the wrong policy effects"
    if sendsRequest then
      match (canceledStarted.commands[0]? : Option Command.Intent) with
      | some (.requestCancelExternalWorkflow attributes) =>
          expect (attributes.run_id == "child-run" &&
              attributes.child_workflow_only)
            s!"{label}: started cancellation lost its run identity"
      | _ => fail s!"{label}: started cancellation emitted the wrong command"
    if resolvesImmediately then
      match canceledStarted.jobs[0]? with
      | some job => checkCanceledResultJob job none
      | none => fail s!"{label}: started immediate cancellation omitted its result"

  let requestedMachine ← initiated .WAIT_CANCELLATION_REQUESTED
  let requested ← getOk "wait-requested cancellation failed"
    (cancel requestedMachine "parent canceled")
  let acknowledged ← getOk "wait-requested acknowledgment failed"
    (applyCancellationRequestResolution requested.machine (some (eventId 8))
      .succeeded)
  expect (acknowledged.machine.resultResolutionSettled &&
      acknowledged.jobs.size == 1)
    "wait-requested did not resolve on the positive acknowledgment"
  match acknowledged.jobs[0]? with
  | some job =>
      checkCanceledResultJob job (some 8) 0 ""
  | none => fail "wait-requested acknowledgment omitted its result"
  let duplicateAck ← getOk "duplicate wait-requested acknowledgment failed"
    (applyCancellationRequestResolution acknowledged.machine (some (eventId 8))
      .succeeded)
  expect duplicateAck.jobs.isEmpty
    "wait-requested acknowledgment resolved the Child twice"
  let startedAfterAck ← getOk "Child start after acknowledgment failed"
    (applyEvent duplicateAck.machine (startedEvent (eventId := 9)))
  let terminalAfterAck ← getOk "Child terminal after acknowledgment failed"
    (applyEvent startedAfterAck.machine
      (terminalEvent .completed (eventId := 10) (startedEventId := 9)))
  expect (startedAfterAck.jobs.isEmpty && terminalAfterAck.jobs.isEmpty)
    "acknowledgment-first race published an unreachable second resolution"

  let terminalWinnerMachine ← initiated .WAIT_CANCELLATION_REQUESTED
  let terminalWinner ← getOk "terminal-winner cancellation failed"
    (cancel terminalWinnerMachine "parent canceled")
  let terminalWinnerStarted ← getOk "terminal-winner start failed"
    (applyEvent terminalWinner.machine startedEvent)
  let terminalWon ← getOk "terminal-winner completion failed"
    (applyEvent terminalWinnerStarted.machine (terminalEvent .completed))
  let lateAck ← getOk "late cancellation acknowledgment failed"
    (applyCancellationRequestResolution terminalWon.machine (some (eventId 8))
      .succeeded)
  expect (terminalWon.jobs.size == 1 && lateAck.jobs.isEmpty)
    "terminal-first wait-requested race resolved twice"
  match terminalWon.jobs[0]? with
  | some job => checkResultJob job .completed
  | none => fail "terminal-first race omitted the actual result"

  let failedRequestMachine ← initiated .WAIT_CANCELLATION_REQUESTED
  let failedRequestCancel ← getOk "failed-request cancellation failed"
    (cancel failedRequestMachine "parent canceled")
  let failedRequest ← getOk "failed cancellation request was rejected"
    (applyCancellationRequestResolution failedRequestCancel.machine
      (some (eventId 8)) (.failed { «message» := "request failed" }))
  expect (!failedRequest.machine.resultResolutionSettled &&
      failedRequest.jobs.isEmpty)
    "failed cancellation request incorrectly acknowledged delivery"
  let failedRequestStarted ← getOk "start after failed request failed"
    (applyEvent failedRequest.machine (startedEvent (eventId := 9)))
  let resultAfterFailure ← getOk "terminal after failed request failed"
    (applyEvent failedRequestStarted.machine
      (terminalEvent .completed (eventId := 10) (startedEventId := 9)))
  expect (resultAfterFailure.jobs.size == 1)
    "failed cancellation request suppressed the actual Child result"
  match resultAfterFailure.jobs[0]? with
  | some job => checkResultJob job .completed (some 10) 9
  | none => fail "failed cancellation request omitted the actual result"

  let waitCompletedMachine ← initiated .WAIT_CANCELLATION_COMPLETED
  let waitCompletedCancel ← getOk "wait-completed cancellation failed"
    (cancel waitCompletedMachine "parent canceled")
  let waitCompletedAck ← getOk "wait-completed acknowledgment failed"
    (applyCancellationRequestResolution waitCompletedCancel.machine
      (some (eventId 8)) .succeeded)
  expect (!waitCompletedAck.machine.resultResolutionSettled &&
      waitCompletedAck.jobs.isEmpty)
    "wait-completed resolved on request acknowledgment"
  let waitCompletedStarted ← getOk "wait-completed start after ack failed"
    (applyEvent waitCompletedAck.machine (startedEvent (eventId := 9)))
  let waitCompletedTerminal ← getOk "wait-completed terminal failed"
    (applyEvent waitCompletedStarted.machine
      (terminalEvent .canceled (eventId := 10) (startedEventId := 9)))
  match waitCompletedTerminal.jobs[0]? with
  | some job =>
      checkCanceledResultJob job (some 10) 9 "child-run"
  | none => fail "wait-completed omitted its recorded cancellation"

  let startedRequestedMachine ← started .WAIT_CANCELLATION_REQUESTED
  let startedRequested ← getOk "started wait-requested cancellation failed"
    (cancel startedRequestedMachine "parent canceled")
  let startedAcknowledged ← getOk "started wait-requested ack failed"
    (applyCancellationRequestResolution startedRequested.machine
      (some (eventId 8)) .succeeded)
  match startedAcknowledged.jobs[0]? with
  | some job =>
      checkCanceledResultJob job (some 8) 6 "child-run"
  | none => fail "started wait-requested acknowledgment omitted its result"

  let initiatedAgain ← initiated .TRY_CANCEL
  let cancellation ← getOk "initiated try-cancel failed"
    (cancel initiatedAgain "parent canceled")
  let tryAck ← getOk "TRY_CANCEL acknowledgment failed"
    (applyCancellationRequestResolution cancellation.machine
      (some (eventId 8)) .succeeded)
  expect tryAck.jobs.isEmpty
    "TRY_CANCEL acknowledgment repeated its immediate result"
  let racedFailure ← getOk "start failure after cancellation failed"
    (applyEvent tryAck.machine startFailedEvent)
  expect (racedFailure.machine.state == .startFailed &&
      racedFailure.jobs.isEmpty)
    "late start failure repeated an immediately resolved cancellation"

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
