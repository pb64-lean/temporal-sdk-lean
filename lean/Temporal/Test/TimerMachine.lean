import Temporal.Workflow.Machine.Timer

namespace Temporal.Test.TimerMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.Timer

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

private def startAttributes
    (timerId : String := "timer-1") (seconds : Int64 := 10) :
    Command.StartTimerAttributes := {
  timer_id := timerId
  start_to_fire_timeout := some { seconds }
}

private def timerStarted
    (eventId : Int64 := 5) (timerId : String := "timer-1")
    (seconds : Int64 := 10) (workflowTaskCompletedEventId : Int64 := 4) :
    Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventTimerStarted
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    start_to_fire_timeout := some { seconds }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (eventId : Int64 := 6) (timerId : String := "timer-1")
    (startedEventId : Int64 := 5) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventTimerFired
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def timerCanceled
    (eventId : Int64 := 7) (timerId : String := "timer-1")
    (startedEventId : Int64 := 5)
    (workflowTaskCompletedEventId : Int64 := 6) : Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventTimerCanceled
  attributes := some (.timer_canceled_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def fresh : IO Machine :=
  getOk "valid timer creation failed"
    (create (.ofNat 9) (startAttributes))

private def pending : IO Machine := do
  let machine ← fresh
  let transition ← getOk "valid timer start failed" (prepareStart machine)
  pure transition.machine

private def started : IO Machine := do
  let machine ← pending
  let transition ← getOk "valid TimerStarted failed"
    (applyEvent machine (timerStarted))
  pure transition.machine

private def checkResolution
    (job : Activation.Job) (expected : Activation.TimerResolution)
    (expectedSource : Option Int64) (detail : String) : IO Unit := do
  let actualSource := job.sourceEventId.map (·.toInt64)
  expect (actualSource == expectedSource) s!"{detail}: wrong source event"
  match job.variant with
  | .resolveTimer resolution =>
      expect (resolution.seq == .ofNat 9) s!"{detail}: wrong operation sequence"
      expect (resolution.resolution == expected) s!"{detail}: wrong resolution"
  | _ => fail s!"{detail}: wrong activation job variant"

private def testStartAndReplayIdentity : IO Unit := do
  let machine ← fresh
  expect (machine.state == .created) "timer did not begin in created"
  expect (machine.timerId == "timer-1") "timer did not retain its stable ID"
  let transition ← getOk "preparing timer start failed" (prepareStart machine)
  expect (transition.machine.state == .startCommandPending)
    "timer did not enter start-command pending"
  expect (transition.commands.size == 1) "start did not emit one command"
  match (transition.commands[0]? : Option Command.Intent) with
  | some (.startTimer attributes) =>
      expect (attributes.timer_id == "timer-1") "start changed timer identity"
      match attributes.start_to_fire_timeout with
      | some duration =>
          expect (duration.seconds == 10) "start changed timer duration"
      | none => fail "start discarded timer duration"
  | _ => fail "start emitted the wrong command"

  -- Duration is deliberately not part of replay identity.
  let acknowledged ← getOk "duration drift rejected timer identity"
    (applyEvent transition.machine (timerStarted (seconds := 99)))
  expect (acknowledged.machine.state == .started)
    "TimerStarted did not enter started"
  expect (acknowledged.machine.timerId == "timer-1")
    "TimerStarted changed the stable timer ID"
  expect (acknowledged.machine.startedEventId.map (·.toInt64) == some 5)
    "TimerStarted did not retain its event ID"

private def testCancellationMatrix : IO Unit := do
  let created ← fresh
  let canceledCreated ← getOk "canceling a created timer failed"
    (cancel created)
  expect (canceledCreated.machine.state == .canceled)
    "created cancellation did not become terminal"
  expect canceledCreated.commands.isEmpty
    "created cancellation emitted a command"
  expect (canceledCreated.jobs.size == 1)
    "created cancellation did not emit exactly one resolution"
  expect (!canceledCreated.elidePendingStart)
    "created cancellation claimed to elide a buffered command"
  match canceledCreated.jobs[0]? with
  | some job => checkResolution job .canceled none "created cancellation"
  | none => fail "created cancellation did not resolve locally"

  let startPending ← pending
  let canceledPending ← getOk "cancel-before-send failed"
    (cancel startPending)
  expect (canceledPending.machine.state == .canceled)
    "cancel-before-send did not become terminal"
  expect canceledPending.commands.isEmpty
    "cancel-before-send emitted a cancel command"
  expect (canceledPending.jobs.size == 1)
    "cancel-before-send did not emit exactly one resolution"
  expect canceledPending.elidePendingStart
    "cancel-before-send did not elide the buffered start"
  match canceledPending.jobs[0]? with
  | some job => checkResolution job .canceled none "cancel-before-send"
  | none => fail "cancel-before-send did not resolve locally"

  let acknowledged ← started
  let cancelPending ← getOk "cancel-after-start failed"
    (cancel acknowledged)
  expect (cancelPending.machine.state == .cancelCommandPending)
    "cancel-after-start did not enter cancel-command pending"
  expect (!cancelPending.elidePendingStart)
    "cancel-after-start tried to elide an acknowledged start"
  expect (cancelPending.commands.size == 1 && cancelPending.jobs.size == 1)
    "cancel-after-start did not emit exactly one command and resolution"
  match (cancelPending.commands[0]? : Option Command.Intent) with
  | some (.cancelTimer attributes) =>
      expect (attributes.timer_id == "timer-1")
        "cancel-after-start changed timer identity"
  | _ => fail "cancel-after-start did not emit CancelTimer"
  match cancelPending.jobs[0]? with
  | some job => checkResolution job .canceled none "cancel-after-start"
  | none => fail "cancel-after-start did not resolve locally"

  let duplicateCancel ← getOk "duplicate local cancellation failed"
    (cancel cancelPending.machine)
  expect (duplicateCancel.machine.state == .cancelCommandPending)
    "duplicate cancellation changed pending state"
  expect (duplicateCancel.commands.isEmpty && duplicateCancel.jobs.isEmpty)
    "duplicate cancellation repeated effects"

  let confirmed ← getOk "TimerCanceled confirmation failed"
    (applyEvent cancelPending.machine (timerCanceled))
  expect (confirmed.machine.state == .canceled)
    "TimerCanceled did not become terminal"
  expect (isTerminal confirmed.machine)
    "TimerCanceled was not recognized as terminal"
  expect (confirmed.jobs.isEmpty && confirmed.commands.isEmpty)
    "TimerCanceled repeated local cancellation effects"
  expect (confirmed.machine.startedEventId.map (·.toInt64) == some 5)
    "TimerCanceled discarded the stable started event ID"

  let terminal ← getOk "terminal cancel was not a no-op"
    (cancel confirmed.machine)
  expect (terminal.machine.state == .canceled && terminal.commands.isEmpty &&
      terminal.jobs.isEmpty && !terminal.elidePendingStart)
    "canceled-state cancellation was not a no-op"

private def testFiring : IO Unit := do
  let acknowledged ← started
  let transition ← getOk "TimerFired transition failed"
    (applyEvent acknowledged (timerFired))
  expect (transition.machine.state == .fired)
    "TimerFired did not become terminal"
  expect (isTerminal transition.machine)
    "TimerFired was not recognized as terminal"
  expect (transition.jobs.size == 1)
    "TimerFired did not emit exactly one resolution"
  expect (transition.machine.startedEventId.map (·.toInt64) == some 5)
    "TimerFired discarded the stable started event ID"
  match transition.jobs[0]? with
  | some job => checkResolution job .fired (some 6) "TimerFired"
  | none => fail "TimerFired did not resolve the timer"
  let terminal ← getOk "fired-state cancellation failed"
    (cancel transition.machine)
  expect (terminal.machine.state == .fired && terminal.commands.isEmpty &&
      terminal.jobs.isEmpty)
    "fired-state cancellation was not a no-op"

private def testNondeterminism : IO Unit := do
  expectError
    (create (.ofNat 9) (startAttributes (timerId := " ")))
    (.invalidCommand (.invalidIdentity .timerId " "))
    "unsafe timer ID"

  let created ← fresh
  expectError
    (applyEvent created (timerStarted))
    (.nondeterminism (.illegalEvent .created 5 .timerStarted))
    "TimerStarted before a start command"
  expectError
    (applyEvent created (timerFired))
    (.nondeterminism (.illegalEvent .created 6 .timerFired))
    "TimerFired from created"
  expectError
    (applyEvent created (timerCanceled))
    (.nondeterminism (.illegalEvent .created 7 .timerCanceled))
    "TimerCanceled from created"
  let startPending ← pending
  expectError
    (prepareStart startPending)
    (.nondeterminism (.illegalAction .startCommandPending .prepareStart))
    "duplicate start preparation"
  expectError
    (applyEvent startPending (timerStarted (timerId := "other")))
    (.nondeterminism (.timerIdMismatch 5 "timer-1" "other"))
    "TimerStarted identity mismatch"
  expectError
    (applyEvent startPending (timerFired))
    (.nondeterminism (.illegalEvent .startCommandPending 6 .timerFired))
    "TimerFired before TimerStarted"
  expectError
    (applyEvent startPending (timerCanceled))
    (.nondeterminism (.illegalEvent .startCommandPending 7 .timerCanceled))
    "TimerCanceled before TimerStarted"
  let acknowledged ← started
  expectError
    (applyEvent acknowledged (timerStarted))
    (.nondeterminism (.illegalEvent .started 5 .timerStarted))
    "duplicate TimerStarted"
  expectError
    (applyEvent acknowledged (timerFired (timerId := "other")))
    (.nondeterminism (.timerIdMismatch 6 "timer-1" "other"))
    "TimerFired identity mismatch"
  expectError
    (applyEvent acknowledged (timerCanceled))
    (.nondeterminism (.illegalEvent .started 7 .timerCanceled))
    "TimerCanceled before a cancel command"

  let cancelPending ← getOk "valid cancel preparation failed"
    (cancel acknowledged)
  expectError
    (applyEvent cancelPending.machine (timerStarted))
    (.nondeterminism (.illegalEvent .cancelCommandPending 5 .timerStarted))
    "TimerStarted while cancel-command pending"
  expectError
    (applyEvent cancelPending.machine (timerFired))
    (.nondeterminism (.illegalEvent .cancelCommandPending 6 .timerFired))
    "TimerFired while cancel-command pending"
  expectError
    (applyEvent cancelPending.machine (timerCanceled (timerId := "other")))
    (.nondeterminism (.timerIdMismatch 7 "timer-1" "other"))
    "TimerCanceled identity mismatch"
  let canceled ← getOk "valid TimerCanceled failed"
    (applyEvent cancelPending.machine (timerCanceled))
  expectError
    (applyEvent canceled.machine (timerCanceled))
    (.nondeterminism (.illegalEvent .canceled 7 .timerCanceled))
    "duplicate TimerCanceled"
  expectError
    (applyEvent canceled.machine (timerFired))
    (.nondeterminism (.illegalEvent .canceled 6 .timerFired))
    "TimerFired after TimerCanceled"

  let fired ← getOk "valid TimerFired failed"
    (applyEvent acknowledged (timerFired))
  expectError
    (applyEvent fired.machine (timerFired))
    (.nondeterminism (.illegalEvent .fired 6 .timerFired))
    "duplicate TimerFired"
  expectError
    (applyEvent fired.machine (timerCanceled))
    (.nondeterminism (.illegalEvent .fired 7 .timerCanceled))
    "TimerCanceled after TimerFired"
  expectError
    (applyEvent acknowledged {
      event_id := 8
      event_type := Temporal.Proto.eventWorkflowTaskStarted
    })
    (.nondeterminism (.illegalEvent .started 8
      (.other Temporal.Proto.eventWorkflowTaskStarted.toInt32)))
    "unrouted history event"

private def testMalformedHistory : IO Unit := do
  let startPending ← pending
  expectError
    (applyEvent startPending (timerStarted (eventId := 0)))
    (.malformedReference (.nonpositive 0 .eventId 0))
    "nonpositive TimerStarted event ID"
  expectError
    (applyEvent startPending (timerStarted
      (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive 5 .workflowTaskCompletedEventId 0))
    "nonpositive TimerStarted completion reference"
  expectError
    (applyEvent startPending {
      event_id := 5
      event_type := Temporal.Proto.eventTimerStarted
    })
    (.malformedEvent 5 .timerStarted)
    "missing TimerStarted attributes"

  let acknowledged ← started
  expectError
    (applyEvent acknowledged (timerFired (startedEventId := 0)))
    (.malformedReference (.nonpositive 6 .startedEventId 0))
    "nonpositive TimerFired reference"
  expectError
    (applyEvent acknowledged (timerFired (startedEventId := 4)))
    (.malformedReference (.mismatch 6 .startedEventId 5 4))
    "TimerFired cross-reference mismatch"
  expectError
    (applyEvent acknowledged {
      event_id := 6
      event_type := Temporal.Proto.eventTimerFired
    })
    (.malformedEvent 6 .timerFired)
    "missing TimerFired attributes"

  let cancelPending ← getOk "valid cancel preparation failed"
    (cancel acknowledged)
  expectError
    (applyEvent cancelPending.machine (timerCanceled (startedEventId := 4)))
    (.malformedReference (.mismatch 7 .startedEventId 5 4))
    "TimerCanceled cross-reference mismatch"
  expectError
    (applyEvent cancelPending.machine (timerCanceled
      (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive 7 .workflowTaskCompletedEventId 0))
    "nonpositive TimerCanceled completion reference"
  expectError
    (applyEvent cancelPending.machine {
      event_id := 7
      event_type := Temporal.Proto.eventTimerCanceled
    })
    (.malformedEvent 7 .timerCanceled)
    "missing TimerCanceled attributes"

def main : IO Unit := do
  testStartAndReplayIdentity
  testCancellationMatrix
  testFiring
  testNondeterminism
  testMalformedHistory
  IO.println "Temporal Timer machine tests passed"

end Temporal.Test.TimerMachine

def main : IO Unit :=
  Temporal.Test.TimerMachine.main
