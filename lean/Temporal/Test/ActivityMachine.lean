import Temporal.Workflow.Machine.Activity

namespace Temporal.Test.ActivityMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.Activity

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

private def operationSeq : Activation.OperationSeq :=
  Activation.OperationSeq.ofNat 17

private def scheduleAttributes
    (activityId : String := "activity-1")
    (activityType : String := "example.Activity") : ScheduleAttributes := {
  activity_id := activityId
  activity_type := some { name := activityType }
}

private def scheduledAttributes
    (activityId : String := "activity-1")
    (activityType : Option String := some "example.Activity") :
    ScheduledAttributes := {
  activity_id := activityId
  activity_type := activityType.map fun name => { name }
}

private def startedAttributes
    (scheduledEventId : Int64 := 10) : StartedAttributes := {
  scheduled_event_id := scheduledEventId
}

private def completedAttributes
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : CompletedAttributes := {
  result := some { payloads := #[] }
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
}

private def failedAttributes
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : FailedAttributes := {
  failure := some { «message» := "activity failed" }
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
}

private def timedOutAttributes
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : TimedOutAttributes := {
  failure := some { «message» := "activity timed out" }
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
}

private def cancelRequestedAttributes
    (scheduledEventId : Int64 := 10) : CancelRequestedAttributes := {
  scheduled_event_id := scheduledEventId
}

private def canceledAttributes
    (latestCancelRequestedEventId : Int64 := 12)
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : CanceledAttributes := {
  details := some { payloads := #[] }
  latest_cancel_requested_event_id := latestCancelRequestedEventId
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
}

private def fresh (policy : CancellationPolicy) : IO Machine :=
  getOk "valid Activity creation failed"
    (Machine.create operationSeq policy scheduleAttributes)

private def commandSent (policy : CancellationPolicy) : IO Machine := do
  let machine ← fresh policy
  let transition ← getOk "sending the schedule command failed"
    (machine.sendSchedule)
  pure transition.machine

private def scheduled (policy : CancellationPolicy) : IO Machine := do
  let machine ← commandSent policy
  let transition ← getOk "recording ActivityTaskScheduled failed"
    (machine.applyScheduled 10 scheduledAttributes)
  pure transition.machine

private def active (policy : CancellationPolicy) : IO Machine := do
  let machine ← scheduled policy
  let transition ← getOk "recording ActivityTaskStarted failed"
    (machine.applyStarted 11 startedAttributes)
  pure transition.machine

private def expectState
    (machine : Machine) (expected : StateKind) (detail : String) : IO Unit :=
  expect (machine.state.kind == expected) s!"{detail}: wrong state"

private def expectResolutionHeader
    (job : Activation.Job) (expectedSource : Option Int64)
    (detail : String) : IO Activation.ActivityResolution := do
  expect (job.sourceEventId.map Activation.EventId.toInt64 == expectedSource)
    s!"{detail}: wrong source event ID"
  match job.variant with
  | .resolveActivity resolution =>
      expect (resolution.seq == operationSeq)
        s!"{detail}: wrong operation sequence"
      pure resolution.resolution
  | _ => fail s!"{detail}: wrong activation job variant"

private def expectCanceledJob
    (job : Activation.Job) (expectedSource : Option Int64)
    (detail : String) : IO Unit := do
  let resolution ← expectResolutionHeader job expectedSource detail
  match resolution with
  | .canceled failure =>
      match failure.failure_info with
      | some (.canceled_failure_info _) => pure ()
      | _ =>
          fail s!"{detail}: cancellation failure lacked cancellation metadata"
  | _ => fail s!"{detail}: wrong Activity resolution"

private def testScheduleAndStableIdentity : IO Unit := do
  let machine ← fresh .tryCancel
  expectState machine .commandPending "new Activity"
  let sent ← getOk "schedule command failed" machine.sendSchedule
  expectState sent.machine .scheduled "sent Activity"
  expect (sent.commands.size == 1 && sent.jobs.isEmpty)
    "schedule did not emit exactly one command"
  match (sent.commands[0]? : Option Command.Intent) with
  | some (.scheduleActivity attributes) =>
      expect (attributes.activity_id == "activity-1")
        "schedule changed the Activity ID"
      expect (attributes.activity_type.map (·.name) == some "example.Activity")
        "schedule changed the Activity type"
  | _ => fail "schedule emitted the wrong command"

  let acknowledged ← getOk "matching schedule event failed"
    (sent.machine.applyScheduled 10 scheduledAttributes)
  match acknowledged.machine.state with
  | .scheduled (some eventId) =>
      expect (Activation.EventId.toInt64 eventId == 10)
        "schedule event ID was not retained"
  | _ => fail "schedule event did not enter durable scheduled state"

  expectError
    (sent.machine.applyScheduled 10
      (scheduledAttributes (activityId := "activity-2")))
    (.activityIdMismatch "activity-1" "activity-2")
    "Activity ID replay mismatch"
  expectError
    (sent.machine.applyScheduled 10
      (scheduledAttributes (activityType := some "other.Activity")))
    (.activityTypeMismatch "example.Activity" (some "other.Activity"))
    "Activity type replay mismatch"
  expectError
    (sent.machine.applyScheduled 10
      (scheduledAttributes (activityType := none)))
    (.activityTypeMismatch "example.Activity" none)
    "missing Activity type on replay"

private def testCancelBeforeSend : IO Unit := do
  for policy in #[.tryCancel, .waitCancellationCompleted, .abandon] do
    let machine ← fresh policy
    let transition ← getOk "cancel-before-send failed"
      (machine.requestCancellation)
    expectState transition.machine .terminal "cancel-before-send"
    expect transition.machine.isTerminal
      "cancel-before-send was not terminal"
    expect (transition.commands.isEmpty && transition.jobs.size == 1)
      "cancel-before-send did not elide the schedule and resolve once"
    match transition.jobs[0]? with
    | some job => expectCanceledJob job none "cancel-before-send"
    | none => fail "cancel-before-send omitted its resolution"

private def testCancellationPolicies : IO Unit := do
  for policy in #[.tryCancel, .waitCancellationCompleted, .abandon] do
    let machine ← scheduled policy
    let transition ← getOk "canceling a scheduled Activity failed"
      machine.requestCancellation
    expectState transition.machine .cancelRequested
      "scheduled Activity cancellation"
    expect (!transition.machine.isTerminal)
      "canceled Activity machine was discarded before a terminal event"
    match transition.machine.state with
    | .cancelRequested cancellation =>
        expect (Activation.EventId.toInt64 cancellation.scheduledEventId == 10)
          "cancellation lost its schedule reference"
        expect (cancellation.startedEventId.isNone &&
          cancellation.requestEventId.isNone)
          "scheduled cancellation invented History references"
        expect (cancellation.requestCommandSent == (policy != .abandon))
          "cancellation recorded the wrong command disposition"
    | _ => fail "cancellation did not retain cancel-requested state"

    if policy == .abandon then
      expect transition.commands.isEmpty
        "abandon emitted a cancellation request"
    else
      expect (transition.commands.size == 1)
        "non-abandon cancellation omitted its request"
      match (transition.commands[0]? : Option Command.Intent) with
      | some (.requestCancelActivity attributes) =>
          expect (attributes.scheduled_event_id == 10)
            "cancellation request used the wrong scheduled event ID"
      | _ => fail "Activity cancellation emitted the wrong command"

    if policy == .waitCancellationCompleted then
      expect transition.jobs.isEmpty
        "wait-cancellation-completed resolved before server confirmation"
      expect (!transition.machine.resolutionDelivered)
        "wait-cancellation-completed marked the future resolved"
    else
      expect (transition.jobs.size == 1)
        "immediate cancellation did not resolve exactly once"
      expect transition.machine.resolutionDelivered
        "immediate cancellation did not mark its resolution delivered"
      match transition.jobs[0]? with
      | some job => expectCanceledJob job none "immediate cancellation"
      | none => fail "immediate cancellation omitted its resolution"

  let waiting ← active .waitCancellationCompleted
  let requested ← getOk "requesting wait-policy cancellation failed"
    waiting.requestCancellation
  let recorded ← getOk "recording cancellation request failed"
    (requested.machine.applyCancelRequested 12 cancelRequestedAttributes)
  expect (recorded.jobs.isEmpty && recorded.commands.isEmpty)
    "cancel-request acknowledgement produced frontend effects"
  let canceled ← getOk "recording Activity cancellation failed"
    (recorded.machine.applyCanceled 13 canceledAttributes)
  expectState canceled.machine .terminal "confirmed Activity cancellation"
  expect (canceled.jobs.size == 1 && canceled.commands.isEmpty)
    "confirmed wait-policy cancellation did not resolve once"
  match canceled.jobs[0]? with
  | some job => expectCanceledJob job (some 13) "confirmed cancellation"
  | none => fail "confirmed cancellation omitted its resolution"

private inductive Race where
  | completion
  | failure
  | timeout
deriving Repr

private def Race.sourceEventId : Race → Int64
  | .completion => 20
  | .failure => 21
  | .timeout => 22

private def applyRace (race : Race) (machine : Machine) : Except Error Step :=
  match race with
  | .completion => machine.applyCompleted race.sourceEventId completedAttributes
  | .failure => machine.applyFailed race.sourceEventId failedAttributes
  | .timeout => machine.applyTimedOut race.sourceEventId timedOutAttributes

private def expectRaceResolution
    (race : Race) (job : Activation.Job) : IO Unit := do
  let resolution ← expectResolutionHeader job (some race.sourceEventId)
    s!"late {repr race}"
  match race, resolution with
  | .completion, .completed result =>
      expect result.isSome "late completion discarded its result"
  | .failure, .failed failure =>
      expect (failure.«message» == "activity failed")
        "late failure changed its failure"
  | .timeout, .timedOut failure =>
      expect (failure.«message» == "activity timed out")
        "late timeout changed its failure"
  | _, _ => fail s!"late {repr race}: wrong Activity resolution"

private def testTerminalRacesAfterCancellation : IO Unit := do
  for policy in #[.tryCancel, .waitCancellationCompleted, .abandon] do
    for race in #[.completion, .failure, .timeout] do
      let running ← active policy
      let requested ← getOk "preparing cancellation race failed"
        running.requestCancellation
      let terminal ← getOk s!"late {repr race} was rejected"
        (applyRace race requested.machine)
      expectState terminal.machine .terminal s!"late {repr race}"
      if policy == .waitCancellationCompleted then
        expect (terminal.jobs.size == 1)
          s!"wait policy did not resolve from late {repr race}"
        match terminal.jobs[0]? with
        | some job => expectRaceResolution race job
        | none => fail s!"late {repr race} omitted its resolution"
      else
        expect terminal.jobs.isEmpty
          s!"immediate policy resolved twice after late {repr race}"

  -- A start may race with cancellation while the Activity is only scheduled.
  let scheduledMachine ← scheduled .tryCancel
  let requested ← getOk "canceling before Activity start failed"
    scheduledMachine.requestCancellation
  let started ← getOk "Activity start race was rejected"
    (requested.machine.applyStarted 11 startedAttributes)
  match started.machine.state with
  | .cancelRequested cancellation =>
      expect (cancellation.startedEventId.map Activation.EventId.toInt64 ==
        some 11) "start race did not retain its started event ID"
  | _ => fail "start race left cancel-requested state"
  let completed ← getOk "completion after start/cancel race failed"
    (started.machine.applyCompleted 20 completedAttributes)
  expectState completed.machine .terminal "start/cancel completion race"
  expect completed.jobs.isEmpty
    "try-cancel start race delivered a duplicate resolution"

private def testReferenceValidation : IO Unit := do
  let sent ← commandSent .tryCancel
  expectError
    (sent.applyScheduled 0 scheduledAttributes)
    (.invalidEventId .scheduled 0)
    "nonpositive ActivityTaskScheduled event ID"

  let durable ← scheduled .tryCancel
  expectError
    (durable.applyStarted 11 (startedAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .started 10 9)
    "ActivityTaskStarted schedule reference"

  let running ← active .tryCancel
  expectError
    (running.applyCompleted 20
      (completedAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .completed 10 9)
    "ActivityTaskCompleted schedule reference"
  expectError
    (running.applyCompleted 20
      (completedAttributes (startedEventId := 9)))
    (.startedReferenceMismatch .completed 11 9)
    "ActivityTaskCompleted start reference"
  expectError
    (running.applyFailed 21
      (failedAttributes (startedEventId := 9)))
    (.startedReferenceMismatch .failed 11 9)
    "ActivityTaskFailed start reference"
  expectError
    (running.applyTimedOut 22
      (timedOutAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .timedOut 10 9)
    "ActivityTaskTimedOut schedule reference"

  let requested ← getOk "preparing reference checks failed"
    running.requestCancellation
  expectError
    (requested.machine.applyCancelRequested 12
      (cancelRequestedAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .cancelRequested 10 9)
    "ActivityTaskCancelRequested schedule reference"
  let recorded ← getOk "recording reference-check cancellation failed"
    (requested.machine.applyCancelRequested 12 cancelRequestedAttributes)
  expectError
    (recorded.machine.applyCanceled 13
      (canceledAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .canceled 10 9)
    "ActivityTaskCanceled schedule reference"
  expectError
    (recorded.machine.applyCanceled 13
      (canceledAttributes (startedEventId := 9)))
    (.startedReferenceMismatch .canceled 11 9)
    "ActivityTaskCanceled start reference"
  expectError
    (recorded.machine.applyCanceled 13
      (canceledAttributes (latestCancelRequestedEventId := 9)))
    (.latestCancelReferenceMismatch 12 9)
    "ActivityTaskCanceled latest cancellation reference"

private def testDuplicateAndIllegalTransitions : IO Unit := do
  expectError
    (Machine.create operationSeq .tryCancel {
      activity_type := some { name := "example.Activity" }
    })
    (.invalidSchedule (.missingIdentity .activityId))
    "invalid schedule command"

  let freshMachine ← fresh .tryCancel
  expectError
    (freshMachine.applyScheduled 10 scheduledAttributes)
    (.illegalTransition (.applyEvent .scheduled) .commandPending)
    "schedule event before command"
  let sent ← commandSent .tryCancel
  expectError sent.sendSchedule .duplicateScheduleCommand
    "duplicate schedule command"
  expectError sent.requestCancellation .scheduleEventNotRecorded
    "Workflow cancellation during the between-activation server round-trip"
  let durable ← scheduled .tryCancel
  expectError
    (durable.applyScheduled 10 scheduledAttributes)
    (.duplicateEvent .scheduled)
    "duplicate schedule event"
  expectError
    (durable.applyCompleted 20 completedAttributes)
    (.illegalTransition (.applyEvent .completed) .scheduled)
    "completion before start"

  let running ← active .tryCancel
  expectError
    (running.applyStarted 11 startedAttributes)
    (.duplicateEvent .started)
    "duplicate start event"
  expectError
    (running.applyFailed 21 {
      scheduled_event_id := 10
      started_event_id := 11
    })
    (.missingFailure .failed 21)
    "failure event without Failure"
  expectError
    (running.applyTimedOut 22 {
      scheduled_event_id := 10
      started_event_id := 11
    })
    (.missingFailure .timedOut 22)
    "timeout event without Failure"

  let requested ← getOk "preparing duplicate cancellation failed"
    running.requestCancellation
  expectError requested.machine.requestCancellation .duplicateCancellation
    "duplicate local cancellation"
  expectError
    (requested.machine.applyCanceled 13 canceledAttributes)
    .missingCancelRequestedEvent
    "cancellation before request acknowledgement"
  let recorded ← getOk "recording cancellation failed"
    (requested.machine.applyCancelRequested 12 cancelRequestedAttributes)
  expectError
    (recorded.machine.applyCancelRequested 12 cancelRequestedAttributes)
    (.duplicateEvent .cancelRequested)
    "duplicate cancel-requested event"

  let abandoned ← active .abandon
  let abandonedRequested ← getOk "abandon cancellation failed"
    abandoned.requestCancellation
  expectError
    (abandonedRequested.machine.applyCancelRequested 12
      cancelRequestedAttributes)
    .abandonedCancellationRecorded
    "server cancellation recorded for abandon"

  let completed ← getOk "valid completion failed"
    (running.applyCompleted 20 completedAttributes)
  expectError
    (completed.machine.applyCompleted 23 completedAttributes)
    (.illegalTransition (.applyEvent .completed) .terminal)
    "duplicate terminal event"

def main : IO Unit := do
  testScheduleAndStableIdentity
  testCancelBeforeSend
  testCancellationPolicies
  testTerminalRacesAfterCancellation
  testReferenceValidation
  testDuplicateAndIllegalTransitions
  IO.println "Temporal Activity machine tests passed"

end Temporal.Test.ActivityMachine

def main : IO Unit :=
  Temporal.Test.ActivityMachine.main
