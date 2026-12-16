import Temporal.Workflow.Machine.External

namespace Temporal.Test.ExternalMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.External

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
  | .ok _ => fail s!"{detail}: transition unexpectedly succeeded"

private def execution
    (workflowId : String := "target-workflow")
    (runId : String := "target-run") :
    _root_.temporal.api.common.v1.WorkflowExecution := {
  workflow_id := workflowId
  run_id := runId
}

private def signalAttributes
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (signalName : String := "refresh")
    (commandId : String := "signal-command-41") :
    Command.SignalExternalWorkflowAttributes := {
  «namespace» := temporalNamespace
  execution := some (execution workflowId runId)
  signal_name := signalName
  control := commandId
}

private def signalInitiated
    (eventId : Int64 := 10) (workflowTaskCompletedEventId : Int64 := 9)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (signalName : String := "refresh")
    (commandId : String := "signal-command-41")
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated
  attributes := some (.signal_external_workflow_execution_initiated_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := temporalNamespace
    workflow_execution :=
      if hasTarget then some (execution workflowId runId) else none
    signal_name := signalName
    control := commandId
  })
}

private def signalSucceeded
    (eventId : Int64 := 11) (initiatedEventId : Int64 := 10)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (commandId : String := "signal-command-41")
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventExternalWorkflowExecutionSignaled
  attributes := some (.external_workflow_execution_signaled_event_attributes {
    initiated_event_id := initiatedEventId
    «namespace» := temporalNamespace
    workflow_execution :=
      if hasTarget then some (execution workflowId runId) else none
    control := commandId
  })
}

private def signalFailed
    (eventId : Int64 := 11) (initiatedEventId : Int64 := 10)
    (workflowTaskCompletedEventId : Int64 := 9)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (commandId : String := "signal-command-41")
    (cause : _root_.temporal.api.enums.v1.SignalExternalWorkflowExecutionFailedCause :=
      .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventSignalExternalWorkflowExecutionFailed
  attributes := some (.signal_external_workflow_execution_failed_event_attributes {
    cause
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := temporalNamespace
    workflow_execution :=
      if hasTarget then some (execution workflowId runId) else none
    initiated_event_id := initiatedEventId
    control := commandId
  })
}

private def cancelAttributes
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (commandId : String := "cancel-command-42") :
    Command.RequestCancelExternalWorkflowAttributes := {
  «namespace» := temporalNamespace
  workflow_id := workflowId
  run_id := runId
  control := commandId
  reason := "superseded"
}

private def cancelInitiated
    (eventId : Int64 := 20) (workflowTaskCompletedEventId : Int64 := 19)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (commandId : String := "cancel-command-42")
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type :=
    Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated
  attributes := some
    (.request_cancel_external_workflow_execution_initiated_event_attributes {
      workflow_task_completed_event_id := workflowTaskCompletedEventId
      «namespace» := temporalNamespace
      workflow_execution :=
        if hasTarget then some (execution workflowId runId) else none
      control := commandId
      reason := "server-normalized reason"
    })
}

private def cancelRequested
    (eventId : Int64 := 21) (initiatedEventId : Int64 := 20)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventExternalWorkflowExecutionCancelRequested
  attributes := some (.external_workflow_execution_cancel_requested_event_attributes {
    initiated_event_id := initiatedEventId
    «namespace» := temporalNamespace
    workflow_execution :=
      if hasTarget then some (execution workflowId runId) else none
  })
}

private def cancelFailed
    (eventId : Int64 := 21) (initiatedEventId : Int64 := 20)
    (workflowTaskCompletedEventId : Int64 := 19)
    (temporalNamespace : String := "payments")
    (workflowId : String := "target-workflow")
    (runId : String := "target-run")
    (commandId : String := "cancel-command-42")
    (cause : _root_.temporal.api.enums.v1.CancelExternalWorkflowExecutionFailedCause :=
      .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
    (hasTarget : Bool := true) : Event := {
  event_id := eventId
  event_type :=
    Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed
  attributes := some (.request_cancel_external_workflow_execution_failed_event_attributes {
    cause
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := temporalNamespace
    workflow_execution :=
      if hasTarget then some (execution workflowId runId) else none
    initiated_event_id := initiatedEventId
    control := commandId
  })
}

private def freshSignal : IO Signal.Machine :=
  getOk "valid external Signal creation failed"
    (Signal.create (.ofNat 41) signalAttributes)

private def pendingSignal : IO Signal.Machine := do
  let machine ← freshSignal
  let step ← getOk "valid external Signal preparation failed"
    (Signal.prepare machine)
  pure step.machine

private def initiatedSignal : IO Signal.Machine := do
  let machine ← pendingSignal
  let step ← getOk "valid external Signal initiation failed"
    (Signal.applyEvent machine signalInitiated)
  pure step.machine

private def freshCancel : IO CancelRequest.Machine :=
  getOk "valid external cancellation creation failed"
    (CancelRequest.create (.ofNat 42) cancelAttributes)

private def pendingCancel : IO CancelRequest.Machine := do
  let machine ← freshCancel
  let step ← getOk "valid external cancellation preparation failed"
    (CancelRequest.prepare machine)
  pure step.machine

private def initiatedCancel : IO CancelRequest.Machine := do
  let machine ← pendingCancel
  let step ← getOk "valid external cancellation initiation failed"
    (CancelRequest.applyEvent machine cancelInitiated)
  pure step.machine

inductive ExpectedResolution where
  | succeeded
  | failed
  | canceled

private def checkResolution
    (resolution : Activation.ExternalResolution)
    (expected : ExpectedResolution) (detail : String) : IO Unit :=
  match resolution, expected with
  | .succeeded, .succeeded => pure ()
  | .failed failure, .failed => do
      expect (!failure.«message».isEmpty) s!"{detail}: empty failure message"
      match failure.failure_info with
      | some (.application_failure_info _) => pure ()
      | _ => fail s!"{detail}: missing application failure details"
  | .canceled failure, .canceled =>
      match failure.failure_info with
      | some (.canceled_failure_info _) => pure ()
      | _ => fail s!"{detail}: missing canceled failure details"
  | _, _ => fail s!"{detail}: wrong external resolution"

private def checkSignalJob
    (job : Activation.Job) (expected : ExpectedResolution)
    (expectedSource : Option Int64) (detail : String) : IO Unit := do
  expect (job.sourceEventId.map (·.toInt64) == expectedSource)
    s!"{detail}: wrong source Event ID"
  match job.variant with
  | .resolveExternalSignal resolution =>
      expect (resolution.seq == .ofNat 41)
        s!"{detail}: wrong operation sequence"
      checkResolution resolution.resolution expected detail
  | _ => fail s!"{detail}: wrong activation job variant"

private def checkCancelJob
    (job : Activation.Job) (expected : ExpectedResolution)
    (expectedSource : Option Int64) (detail : String) : IO Unit := do
  expect (job.sourceEventId.map (·.toInt64) == expectedSource)
    s!"{detail}: wrong source Event ID"
  match job.variant with
  | .resolveExternalCancellation resolution =>
      expect (resolution.seq == .ofNat 42)
        s!"{detail}: wrong operation sequence"
      checkResolution resolution.resolution expected detail
  | _ => fail s!"{detail}: wrong activation job variant"

private def testSignalLifecycle : IO Unit := do
  let created ← freshSignal
  expect (created.state == .created) "Signal did not begin in created"
  expect (created.commandId == "signal-command-41")
    "Signal did not retain its command ID"
  expect (created.target == {
      «namespace» := "payments"
      workflowId := "target-workflow"
      runId := "target-run"
    }) "Signal did not retain its target identity"

  let pending ← getOk "Signal prepare failed" (Signal.prepare created)
  expect (pending.machine.state == .commandPending)
    "Signal did not enter command-pending"
  expect (pending.commands.size == 1) "Signal did not emit one command"
  match (pending.commands[0]? : Option Command.Intent) with
  | some (.signalExternalWorkflow attributes) =>
      expect (attributes.control == "signal-command-41")
        "Signal command changed command ID"
      expect (attributes.execution.map (·.workflow_id) ==
        some "target-workflow") "Signal command changed its target"
  | _ => fail "Signal emitted the wrong command intent"

  let initiated ← getOk "Signal initiated transition failed"
    (Signal.applyEvent pending.machine signalInitiated)
  expect (initiated.machine.state == .initiated)
    "Signal did not enter initiated"
  expect (initiated.machine.initiatedEventId.map (·.toInt64) == some 10)
    "Signal did not retain its initiated Event ID"
  expect (initiated.machine.workflowTaskCompletedEventId.map (·.toInt64) ==
    some 9) "Signal did not retain its Workflow Task completion reference"
  expect (initiated.jobs.isEmpty && initiated.commands.isEmpty)
    "Signal initiation produced a premature resolution"

  let succeeded ← getOk "Signal success transition failed"
    (Signal.applyEvent initiated.machine signalSucceeded)
  expect (succeeded.machine.state == .signaled &&
      Signal.isTerminal succeeded.machine)
    "Signal success was not terminal"
  expect (succeeded.jobs.size == 1)
    "Signal success did not emit exactly one resolution"
  match succeeded.jobs[0]? with
  | some job => checkSignalJob job .succeeded (some 11) "Signal success"
  | none => fail "Signal success omitted its resolution"

  let asyncFailure ← getOk "asynchronous signal failure rejected"
    (Signal.applyEvent initiated.machine
      (signalFailed (workflowTaskCompletedEventId := 0)))
  expect (asyncFailure.machine.state == .failed && asyncFailure.jobs.size == 1)
    "asynchronous signal failure did not resolve"
  let some resolution := asyncFailure.jobs[0]? | fail "missing asynchronous failure"
  checkSignalJob resolution .failed (some 11) "asynchronous signal"
  let failed ← getOk "Signal failure transition failed"
    (Signal.applyEvent initiated.machine (signalFailed
      (cause :=
        .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_SIGNAL_COUNT_LIMIT_EXCEEDED)))
  expect (failed.machine.state == .failed && Signal.isTerminal failed.machine)
    "Signal failure was not terminal"
  expect (failed.jobs.size == 1)
    "Signal failure did not emit exactly one resolution"
  match failed.jobs[0]? with
  | some job => checkSignalJob job .failed (some 11) "Signal failure"
  | none => fail "Signal failure omitted its resolution"

private def testSignalCancellationRace : IO Unit := do
  let created ← freshSignal
  let canceledCreated ← getOk "canceling a created Signal failed"
    (Signal.cancel created)
  expect (canceledCreated.machine.state == .canceled)
    "created Signal cancellation did not become terminal"
  expect (!canceledCreated.elidePendingCommand &&
      canceledCreated.commands.isEmpty && canceledCreated.jobs.size == 1)
    "created Signal cancellation emitted wrong effects"
  match canceledCreated.jobs[0]? with
  | some job => checkSignalJob job .canceled none "created Signal cancellation"
  | none => fail "created Signal cancellation omitted its resolution"

  let pending ← pendingSignal
  let canceledPending ← getOk "cancel-before-send failed"
    (Signal.cancel pending)
  expect (canceledPending.machine.state == .canceled &&
      canceledPending.elidePendingCommand && canceledPending.commands.isEmpty &&
      canceledPending.jobs.size == 1)
    "cancel-before-send did not elide and resolve exactly once"
  match canceledPending.jobs[0]? with
  | some job => checkSignalJob job .canceled none "cancel-before-send"
  | none => fail "cancel-before-send omitted its resolution"

  let initiated ← initiatedSignal
  let raced ← getOk "post-initiation cancellation failed"
    (Signal.cancel initiated)
  expect (raced.machine.state == .initiated && raced.commands.isEmpty &&
      raced.jobs.isEmpty && !raced.elidePendingCommand)
    "post-initiation cancellation did not let the server operation win"
  let resolved ← getOk "Signal race did not accept later success"
    (Signal.applyEvent raced.machine signalSucceeded)
  expect (resolved.machine.state == .signaled)
    "Signal race did not resolve from its durable result"

  let terminal ← getOk "terminal Signal cancellation failed"
    (Signal.cancel resolved.machine)
  expect (terminal.machine.state == .signaled && terminal.jobs.isEmpty &&
      terminal.commands.isEmpty) "terminal Signal cancellation was not a no-op"
  let canceledAgain ← getOk "duplicate canceled-state cancellation failed"
    (Signal.cancel canceledPending.machine)
  expect (canceledAgain.machine.state == .canceled &&
      canceledAgain.jobs.isEmpty && canceledAgain.commands.isEmpty)
    "duplicate canceled-state cancellation repeated effects"

private def testSignalServerResolvedTarget : IO Unit := do
  let created ← getOk "wildcard Signal creation failed"
    (Signal.create (.ofNat 41) (signalAttributes
      (temporalNamespace := "") (runId := "")))
  let pending ← getOk "wildcard Signal prepare failed"
    (Signal.prepare created)
  let initiated ← getOk "server-resolved Signal target was rejected"
    (Signal.applyEvent pending.machine (signalInitiated
      (temporalNamespace := "default") (runId := "resolved-run")))
  let succeeded ← getOk "stable resolved Signal target was rejected"
    (Signal.applyEvent initiated.machine (signalSucceeded
      (temporalNamespace := "default") (runId := "resolved-run")))
  expect (succeeded.machine.state == .signaled)
    "server-resolved Signal did not complete"
  expectError
    (Signal.applyEvent initiated.machine (signalSucceeded
      (temporalNamespace := "default") (runId := "different-run")))
    (.nondeterminism (.identityMismatch .signal 11 .runId
      "resolved-run" "different-run"))
    "resolved Signal run identity drift"

private def testCancelLifecycle : IO Unit := do
  let created ← freshCancel
  expect (created.state == .created) "cancel request did not begin in created"
  expect (created.commandId == "cancel-command-42")
    "cancel request did not retain its command ID"
  let pending ← getOk "cancel request prepare failed"
    (CancelRequest.prepare created)
  expect (pending.machine.state == .commandPending &&
      pending.commands.size == 1)
    "cancel request did not enter command-pending with one intent"
  match (pending.commands[0]? : Option Command.Intent) with
  | some (.requestCancelExternalWorkflow attributes) =>
      expect (attributes.control == "cancel-command-42")
        "cancel request changed command ID"
      expect (attributes.workflow_id == "target-workflow")
        "cancel request changed target identity"
  | _ => fail "cancel request emitted the wrong command intent"

  let initiated ← getOk "cancel-request initiation failed"
    (CancelRequest.applyEvent pending.machine cancelInitiated)
  expect (initiated.machine.state == .initiated)
    "cancel request did not enter initiated"
  expect (initiated.machine.initiatedEventId.map (·.toInt64) == some 20)
    "cancel request did not retain initiated Event ID"
  expect (initiated.machine.workflowTaskCompletedEventId.map (·.toInt64) ==
    some 19) "cancel request lost its Workflow Task completion reference"

  let requested ← getOk "external cancellation success failed"
    (CancelRequest.applyEvent initiated.machine cancelRequested)
  expect (requested.machine.state == .requested &&
      CancelRequest.isTerminal requested.machine)
    "external cancellation success was not terminal"
  expect (requested.jobs.size == 1)
    "external cancellation success did not resolve exactly once"
  match requested.jobs[0]? with
  | some job =>
      checkCancelJob job .succeeded (some 21) "external cancellation success"
  | none => fail "external cancellation success omitted its resolution"

  let asyncFailure ← getOk "asynchronous cancel failure rejected"
    (CancelRequest.applyEvent initiated.machine
      (cancelFailed (workflowTaskCompletedEventId := 0) (commandId := "")))
  expect (asyncFailure.machine.state == .failed && asyncFailure.jobs.size == 1)
    "asynchronous cancel failure did not resolve"
  let some resolution := asyncFailure.jobs[0]? | fail "missing asynchronous failure"
  checkCancelJob resolution .failed (some 21) "asynchronous cancel"
  let failed ← getOk "external cancellation failure failed"
    (CancelRequest.applyEvent initiated.machine (cancelFailed
      (cause :=
        .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_NAMESPACE_NOT_FOUND)))
  expect (failed.machine.state == .failed &&
      CancelRequest.isTerminal failed.machine)
    "external cancellation failure was not terminal"
  expect (failed.jobs.size == 1)
    "external cancellation failure did not resolve exactly once"
  match failed.jobs[0]? with
  | some job =>
      checkCancelJob job .failed (some 21) "external cancellation failure"
  | none => fail "external cancellation failure omitted its resolution"

private def expectSignalIllegal
    (machine : Signal.Machine) (event : Event) (detail : String) : IO Unit :=
  expectError (Signal.applyEvent machine event)
    (.nondeterminism (.illegalEvent .signal machine.state.kind event.event_id
      (kindOfEvent event.event_type.toInt32))) detail

private def expectCancelIllegal
    (machine : CancelRequest.Machine) (event : Event)
    (detail : String) : IO Unit :=
  expectError (CancelRequest.applyEvent machine event)
    (.nondeterminism (.illegalEvent .cancelRequest machine.state.kind
      event.event_id (kindOfEvent event.event_type.toInt32))) detail

private def testSignalTransitionMatrix : IO Unit := do
  let created ← freshSignal
  let pending ← pendingSignal
  let initiated ← initiatedSignal
  let signaled ← getOk "matrix Signal success failed"
    (Signal.applyEvent initiated signalSucceeded)
  let failed ← getOk "matrix Signal failure failed"
    (Signal.applyEvent initiated signalFailed)
  let canceled ← getOk "matrix Signal cancellation failed"
    (Signal.cancel pending)
  let events := #[signalInitiated, signalSucceeded, signalFailed]

  for event in events do
    expectSignalIllegal created event "Signal event from created"
  expectSignalIllegal pending signalSucceeded
    "Signal success before initiation"
  expectSignalIllegal pending signalFailed
    "Signal failure before initiation"
  expectSignalIllegal initiated signalInitiated
    "duplicate Signal initiation"
  for event in events do
    expectSignalIllegal signaled.machine event
      "Signal event after success"
    expectSignalIllegal failed.machine event
      "Signal event after failure"
    expectSignalIllegal canceled.machine event
      "Signal event after local cancellation"
  expectSignalIllegal initiated cancelInitiated
    "cancel-request event routed to Signal machine"
  expectError (Signal.prepare pending)
    (.nondeterminism (.illegalAction .signal .commandPending .prepareCommand))
    "duplicate Signal command preparation"

private def testCancelTransitionMatrix : IO Unit := do
  let created ← freshCancel
  let pending ← pendingCancel
  let initiated ← initiatedCancel
  let requested ← getOk "matrix cancellation success failed"
    (CancelRequest.applyEvent initiated cancelRequested)
  let failed ← getOk "matrix cancellation failure failed"
    (CancelRequest.applyEvent initiated cancelFailed)
  let events := #[cancelInitiated, cancelRequested, cancelFailed]

  for event in events do
    expectCancelIllegal created event "cancel-request event from created"
  expectCancelIllegal pending cancelRequested
    "external cancellation success before initiation"
  expectCancelIllegal pending cancelFailed
    "external cancellation failure before initiation"
  expectCancelIllegal initiated cancelInitiated
    "duplicate cancel-request initiation"
  for event in events do
    expectCancelIllegal requested.machine event
      "cancel-request event after success"
    expectCancelIllegal failed.machine event
      "cancel-request event after failure"
  expectCancelIllegal initiated signalInitiated
    "Signal event routed to cancel-request machine"
  expectError (CancelRequest.prepare pending)
    (.nondeterminism (.illegalAction .cancelRequest .commandPending
      .prepareCommand))
    "duplicate cancel-request command preparation"

private def testIdentityMismatches : IO Unit := do
  expectError
    (Signal.create (.ofNat 41) (signalAttributes (workflowId := "")))
    (.invalidCommand .signal (.missingIdentity .workflowId))
    "Signal with missing target Workflow ID"
  expectError
    (CancelRequest.create (.ofNat 42) (cancelAttributes (workflowId := " ")))
    (.invalidCommand .cancelRequest
      (.invalidIdentity .workflowId " "))
    "cancel request with unsafe target Workflow ID"

  let signalPending ← pendingSignal
  expectError
    (Signal.applyEvent signalPending
      (signalInitiated (commandId := "other-command")))
    (.nondeterminism (.identityMismatch .signal 10 .commandId
      "signal-command-41" "other-command"))
    "Signal initiated command ID mismatch"
  expectError
    (Signal.applyEvent signalPending
      (signalInitiated (temporalNamespace := "other")))
    (.nondeterminism (.identityMismatch .signal 10 .temporalNamespace
      "payments" "other"))
    "Signal initiated namespace mismatch"
  expectError
    (Signal.applyEvent signalPending
      (signalInitiated (workflowId := "other")))
    (.nondeterminism (.identityMismatch .signal 10 .workflowId
      "target-workflow" "other"))
    "Signal initiated Workflow ID mismatch"
  expectError
    (Signal.applyEvent signalPending (signalInitiated (runId := "other")))
    (.nondeterminism (.identityMismatch .signal 10 .runId
      "target-run" "other"))
    "Signal initiated run ID mismatch"
  expectError
    (Signal.applyEvent signalPending
      (signalInitiated (signalName := "other")))
    (.nondeterminism (.identityMismatch .signal 10 .signalName
      "refresh" "other"))
    "Signal initiated name mismatch"

  let signalRecorded ← initiatedSignal
  expectError
    (Signal.applyEvent signalRecorded
      (signalSucceeded (commandId := "other-command")))
    (.nondeterminism (.identityMismatch .signal 11 .commandId
      "signal-command-41" "other-command"))
    "Signal success command ID mismatch"
  expectError
    (Signal.applyEvent signalRecorded
      (signalFailed (workflowId := "other")))
    (.nondeterminism (.identityMismatch .signal 11 .workflowId
      "target-workflow" "other"))
    "Signal failure target mismatch"

  let cancelPending ← pendingCancel
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (commandId := "other-command")))
    (.nondeterminism (.identityMismatch .cancelRequest 20 .commandId
      "cancel-command-42" "other-command"))
    "cancel initiation command ID mismatch"
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (temporalNamespace := "other")))
    (.nondeterminism (.identityMismatch .cancelRequest 20 .temporalNamespace
      "payments" "other"))
    "cancel initiation namespace mismatch"
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (workflowId := "other")))
    (.nondeterminism (.identityMismatch .cancelRequest 20 .workflowId
      "target-workflow" "other"))
    "cancel initiation Workflow ID mismatch"
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (runId := "other")))
    (.nondeterminism (.identityMismatch .cancelRequest 20 .runId
      "target-run" "other"))
    "cancel initiation run ID mismatch"

  let cancelRecorded ← initiatedCancel
  expectError
    (CancelRequest.applyEvent cancelRecorded
      (cancelRequested (workflowId := "other")))
    (.nondeterminism (.identityMismatch .cancelRequest 21 .workflowId
      "target-workflow" "other"))
    "cancel success target mismatch"
  expectError
    (CancelRequest.applyEvent cancelRecorded
      (cancelFailed (commandId := "other-command")))
    (.nondeterminism (.identityMismatch .cancelRequest 21 .commandId
      "cancel-command-42" "other-command"))
    "cancel failure command ID mismatch"

private def testMalformedReferences : IO Unit := do
  let signalPending ← pendingSignal
  expectError
    (Signal.applyEvent signalPending (signalInitiated (eventId := 0)))
    (.malformedReference (.nonpositive .signal 0 .eventId 0))
    "Signal initiated nonpositive event ID"
  expectError
    (Signal.applyEvent signalPending
      (signalInitiated (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive .signal 10
      .workflowTaskCompletedEventId 0))
    "Signal initiated nonpositive completion reference"
  expectError
    (Signal.applyEvent signalPending (signalInitiated (hasTarget := false)))
    (.malformedEvent .signal 10 .signalInitiated)
    "Signal initiated missing target"
  expectError
    (Signal.applyEvent signalPending {
      event_id := 10
      event_type := Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated
    })
    (.malformedEvent .signal 10 .signalInitiated)
    "Signal initiated missing attributes"

  let signalRecorded ← initiatedSignal
  expectError
    (Signal.applyEvent signalRecorded
      (signalSucceeded (initiatedEventId := 0)))
    (.malformedReference (.nonpositive .signal 11 .initiatedEventId 0))
    "Signal success nonpositive initiated reference"
  expectError
    (Signal.applyEvent signalRecorded
      (signalSucceeded (initiatedEventId := 8)))
    (.malformedReference (.mismatch .signal 11 .initiatedEventId 10 8))
    "Signal success initiated reference mismatch"
  expectError
    (Signal.applyEvent signalRecorded
      (signalFailed (workflowTaskCompletedEventId := 8)))
    (.malformedReference (.mismatch .signal 11
      .workflowTaskCompletedEventId 9 8))
    "Signal failure completion reference mismatch"
  expectError
    (Signal.applyEvent signalRecorded (signalFailed (hasTarget := false)))
    (.malformedEvent .signal 11 .signalFailed)
    "Signal failure missing target"
  expectError
    (Signal.applyEvent signalRecorded {
      event_id := 11
      event_type := Temporal.Proto.eventExternalWorkflowExecutionSignaled
    })
    (.malformedEvent .signal 11 .signalSucceeded)
    "Signal success missing attributes"

  let cancelPending ← pendingCancel
  expectError
    (CancelRequest.applyEvent cancelPending (cancelInitiated (eventId := 0)))
    (.malformedReference (.nonpositive .cancelRequest 0 .eventId 0))
    "cancel initiation nonpositive event ID"
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive .cancelRequest 20
      .workflowTaskCompletedEventId 0))
    "cancel initiation nonpositive completion reference"
  expectError
    (CancelRequest.applyEvent cancelPending
      (cancelInitiated (hasTarget := false)))
    (.malformedEvent .cancelRequest 20 .cancelInitiated)
    "cancel initiation missing target"

  let cancelRecorded ← initiatedCancel
  expectError
    (CancelRequest.applyEvent cancelRecorded
      (cancelRequested (initiatedEventId := 18)))
    (.malformedReference (.mismatch .cancelRequest 21
      .initiatedEventId 20 18))
    "cancel success initiated reference mismatch"
  expectError
    (CancelRequest.applyEvent cancelRecorded
      (cancelFailed (workflowTaskCompletedEventId := 18)))
    (.malformedReference (.mismatch .cancelRequest 21
      .workflowTaskCompletedEventId 19 18))
    "cancel failure completion reference mismatch"
  expectError
    (CancelRequest.applyEvent cancelRecorded (cancelRequested (hasTarget := false)))
    (.malformedEvent .cancelRequest 21 .cancelRequested)
    "cancel success missing target"
  expectError
    (CancelRequest.applyEvent cancelRecorded {
      event_id := 21
      event_type :=
        Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed
    })
    (.malformedEvent .cancelRequest 21 .cancelFailed)
    "cancel failure missing attributes"

def main : IO Unit := do
  testSignalLifecycle
  testSignalCancellationRace
  testSignalServerResolvedTarget
  testCancelLifecycle
  testSignalTransitionMatrix
  testCancelTransitionMatrix
  testIdentityMismatches
  testMalformedReferences
  IO.println "Temporal external operation machine tests passed"

end Temporal.Test.ExternalMachine

def main : IO Unit :=
  Temporal.Test.ExternalMachine.main
