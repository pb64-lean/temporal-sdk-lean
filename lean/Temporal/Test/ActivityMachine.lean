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

private def failedCause : Failure := {
  «message» := "activity failed"
  source := "activity-worker"
  failure_info := some (.application_failure_info {
    «type» := "ExampleActivityFailure"
    non_retryable := true
  })
}

private def failedAttributes
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : FailedAttributes := {
  failure := some failedCause
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
  identity := "failure-worker"
  retry_state := .RETRY_STATE_NON_RETRYABLE_FAILURE
}

private def timedOutCause : Failure := {
  «message» := "activity timed out"
  source := "temporal-server"
  failure_info := some (.timeout_failure_info {
    timeout_type := .TIMEOUT_TYPE_START_TO_CLOSE
  })
}

private def timedOutAttributes
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11)
    (failure : Option Failure := some timedOutCause) : TimedOutAttributes := {
  failure
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
  retry_state := .RETRY_STATE_TIMEOUT
}

private def cancelRequestedAttributes
    (scheduledEventId : Int64 := 10) : CancelRequestedAttributes := {
  scheduled_event_id := scheduledEventId
}

private def cancellationDetails (value : String) : Payloads := {
  payloads := #[{ data := value.toUTF8 }]
}

private def canceledAttributes
    (latestCancelRequestedEventId : Int64 := 12)
    (scheduledEventId : Int64 := 10)
    (startedEventId : Int64 := 11) : CanceledAttributes := {
  details := some (cancellationDetails "server cancellation")
  latest_cancel_requested_event_id := latestCancelRequestedEventId
  scheduled_event_id := scheduledEventId
  started_event_id := startedEventId
  identity := "cancel-worker"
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

private def expectActivityWrapper
    (failure : Failure) (expectedMessage : String)
    (expectedScheduledEventId expectedStartedEventId : Int64)
    (expectedIdentity : String) (expectedRetryState : RetryState)
    (detail : String) : IO (Option Failure) := do
  expect (failure.«message» == expectedMessage)
    s!"{detail}: wrong Activity wrapper message"
  expect (failure.source.isEmpty && failure.stack_trace.isEmpty &&
      failure.encoded_attributes.isNone)
    s!"{detail}: Activity wrapper invented diagnostic fields"
  match failure.failure_info with
  | some (.activity_failure_info info) =>
      expect (info.scheduled_event_id == expectedScheduledEventId &&
          info.started_event_id == expectedStartedEventId &&
          info.identity == expectedIdentity &&
          info.activity_type.map (·.name) == some "example.Activity" &&
          info.activity_id == "activity-1" &&
          info.retry_state == expectedRetryState)
        s!"{detail}: ActivityFailureInfo fields changed"
  | _ => fail s!"{detail}: wrapper omitted ActivityFailureInfo"
  pure failure.cause

private def expectCanceledJob
    (job : Activation.Job) (expectedSource : Option Int64)
    (expectedScheduledEventId expectedStartedEventId : Int64)
    (expectedIdentity : String) (expectedDetail : Option ByteArray)
    (detail : String) : IO Unit := do
  let resolution ← expectResolutionHeader job expectedSource detail
  match resolution with
  | .canceled failure =>
      let cause ← expectActivityWrapper failure "Activity cancelled"
        expectedScheduledEventId expectedStartedEventId expectedIdentity
        .RETRY_STATE_CANCEL_REQUESTED detail
      let some cause := cause
        | fail s!"{detail}: cancellation wrapper omitted its cause"
      expect (cause.«message».isEmpty && cause.source.isEmpty &&
          cause.stack_trace.isEmpty && cause.encoded_attributes.isNone &&
          cause.cause.isNone)
        s!"{detail}: canceled cause invented diagnostic fields"
      match cause.failure_info with
      | some (.canceled_failure_info info) =>
          expect info.identity.isEmpty
            s!"{detail}: CanceledFailureInfo invented an identity"
          match info.details, expectedDetail with
          | none, none => pure ()
          | some details, some expected =>
              expect (details.payloads.size == 1)
                s!"{detail}: cancellation details changed payload count"
              let some payload := details.payloads[0]?
                | fail s!"{detail}: cancellation details omitted its payload"
              expect (payload.data == expected && payload.metadata.isEmpty &&
                  payload.external_payloads.isEmpty)
                s!"{detail}: cancellation detail payload changed"
          | _, _ => fail s!"{detail}: cancellation details presence changed"
      | _ =>
          fail s!"{detail}: cause omitted CanceledFailureInfo"
  | _ => fail s!"{detail}: wrong Activity resolution"

private def testScheduleAndStableIdentity : IO Unit := do
  let machine ← fresh .TRY_CANCEL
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
  for policy in #[.TRY_CANCEL, .WAIT_CANCELLATION_COMPLETED, .ABANDON] do
    let machine ← fresh policy
    let transition ← getOk "cancel-before-send failed"
      (machine.requestCancellation)
    expectState transition.machine .terminal "cancel-before-send"
    expect transition.machine.isTerminal
      "cancel-before-send was not terminal"
    expect (transition.commands.isEmpty && transition.jobs.size == 1)
      "cancel-before-send did not elide the schedule and resolve once"
    match transition.jobs[0]? with
    | some job =>
        expectCanceledJob job none 0 0 "" none "cancel-before-send"
    | none => fail "cancel-before-send omitted its resolution"

private def testCancellationPolicies : IO Unit := do
  for policy in #[.TRY_CANCEL, .WAIT_CANCELLATION_COMPLETED, .ABANDON] do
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
        expect (cancellation.requestCommandSent == (policy != .ABANDON))
          "cancellation recorded the wrong command disposition"
    | _ => fail "cancellation did not retain cancel-requested state"

    if policy == .ABANDON then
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

    if policy == .WAIT_CANCELLATION_COMPLETED then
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
      | some job =>
          expectCanceledJob job none 0 0 "" none "immediate cancellation"
      | none => fail "immediate cancellation omitted its resolution"

  for policy in #[.TRY_CANCEL, .ABANDON] do
    let running ← active policy
    let details := cancellationDetails "synthetic cancellation"
    let transition ← getOk "canceling a started Activity failed"
      (running.requestCancellation (some details))
    expect (transition.jobs.size == 1)
      "started immediate cancellation did not resolve once"
    match transition.jobs[0]? with
    | some job =>
        expectCanceledJob job none 0 0 ""
          (some "synthetic cancellation".toUTF8)
          "started immediate cancellation"
    | none => fail "started immediate cancellation omitted its resolution"

  let waiting ← active .WAIT_CANCELLATION_COMPLETED
  let requested ← getOk "requesting wait-policy cancellation failed"
    waiting.requestCancellation
  let recorded ← getOk "recording cancellation request failed"
    (requested.machine.applyCancelRequested 12 cancelRequestedAttributes)
  expect (recorded.jobs.isEmpty && recorded.commands.isEmpty)
    "cancel-request acknowledgement produced frontend effects"
  let cancellationEvent := canceledAttributes
  let canceled ← getOk "recording Activity cancellation failed"
    (recorded.machine.applyCanceled 13 cancellationEvent)
  expectState canceled.machine .terminal "confirmed Activity cancellation"
  expect (canceled.jobs.size == 1 && canceled.commands.isEmpty)
    "confirmed wait-policy cancellation did not resolve once"
  match canceled.jobs[0]? with
  | some job =>
      expectCanceledJob job (some 13) 10 11 cancellationEvent.identity
        (some "server cancellation".toUTF8) "confirmed cancellation"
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
      let cause ← expectActivityWrapper failure "Activity task failed"
        10 11 "failure-worker" .RETRY_STATE_NON_RETRYABLE_FAILURE
        "late failure"
      let some cause := cause
        | fail "late failure omitted the event failure cause"
      expect (cause.«message» == "activity failed" &&
          cause.source == "activity-worker" && cause.stack_trace.isEmpty &&
          cause.encoded_attributes.isNone && cause.cause.isNone)
        "late failure changed the event failure cause"
      match cause.failure_info with
      | some (.application_failure_info info) =>
          expect (info.«type» == "ExampleActivityFailure" &&
              info.non_retryable && info.details.isNone &&
              info.next_retry_delay.isNone)
            "late failure changed its ApplicationFailureInfo cause"
      | _ => fail "late failure changed the event failure-info cause"
  | .timeout, .timedOut failure =>
      let cause ← expectActivityWrapper failure "Activity task timed out"
        10 11 "" .RETRY_STATE_TIMEOUT "late timeout"
      let some cause := cause
        | fail "late timeout omitted the event failure cause"
      expect (cause.«message» == "activity timed out" &&
          cause.source == "temporal-server" && cause.stack_trace.isEmpty &&
          cause.encoded_attributes.isNone && cause.cause.isNone)
        "late timeout changed the event failure cause"
      match cause.failure_info with
      | some (.timeout_failure_info info) =>
          expect (info.timeout_type == .TIMEOUT_TYPE_START_TO_CLOSE &&
              info.last_heartbeat_details.isNone)
            "late timeout changed its TimeoutFailureInfo cause"
      | _ => fail "late timeout changed the event failure-info cause"
  | _, _ => fail s!"late {repr race}: wrong Activity resolution"

private def testTerminalRacesAfterCancellation : IO Unit := do
  for policy in #[.TRY_CANCEL, .WAIT_CANCELLATION_COMPLETED, .ABANDON] do
    for race in #[.completion, .failure, .timeout] do
      let running ← active policy
      let requested ← getOk "preparing cancellation race failed"
        running.requestCancellation
      let terminal ← getOk s!"late {repr race} was rejected"
        (applyRace race requested.machine)
      expectState terminal.machine .terminal s!"late {repr race}"
      if policy == .WAIT_CANCELLATION_COMPLETED then
        expect (terminal.jobs.size == 1)
          s!"wait policy did not resolve from late {repr race}"
        match terminal.jobs[0]? with
        | some job => expectRaceResolution race job
        | none => fail s!"late {repr race} omitted its resolution"
      else
        expect terminal.jobs.isEmpty
          s!"immediate policy resolved twice after late {repr race}"

  -- A start may race with cancellation while the Activity is only scheduled.
  let scheduledMachine ← scheduled .TRY_CANCEL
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
  let sent ← commandSent .TRY_CANCEL
  expectError
    (sent.applyScheduled 0 scheduledAttributes)
    (.invalidEventId .scheduled 0)
    "nonpositive ActivityTaskScheduled event ID"

  let durable ← scheduled .TRY_CANCEL
  expectError
    (durable.applyStarted 11 (startedAttributes (scheduledEventId := 9)))
    (.scheduledReferenceMismatch .started 10 9)
    "ActivityTaskStarted schedule reference"

  let running ← active .TRY_CANCEL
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
    (Machine.create operationSeq (.«Unknown.Value» 99) scheduleAttributes)
    (.invalidCancellationPolicy 99)
    "unknown Activity cancellation policy"
  let validPolicyMachine ← fresh .TRY_CANCEL
  expectError
    ({ validPolicyMachine with policy := .«Unknown.Value» 100 }).requestCancellation
    (.invalidCancellationPolicy 100)
    "unknown retained Activity cancellation policy"

  expectError
    (Machine.create operationSeq .TRY_CANCEL {
      activity_type := some { name := "example.Activity" }
    })
    (.invalidSchedule (.missingIdentity .activityId))
    "invalid schedule command"

  let freshMachine ← fresh .TRY_CANCEL
  expectError
    (freshMachine.applyScheduled 10 scheduledAttributes)
    (.illegalTransition (.applyEvent .scheduled) .commandPending)
    "schedule event before command"
  let sent ← commandSent .TRY_CANCEL
  expectError sent.sendSchedule .duplicateScheduleCommand
    "duplicate schedule command"
  expectError sent.requestCancellation .scheduleEventNotRecorded
    "Workflow cancellation during the between-activation server round-trip"
  let durable ← scheduled .TRY_CANCEL
  expectError
    (durable.applyScheduled 10 scheduledAttributes)
    (.duplicateEvent .scheduled)
    "duplicate schedule event"
  expectError
    (durable.applyCompleted 20 completedAttributes)
    (.illegalTransition (.applyEvent .completed) .scheduled)
    "completion before start"

  let running ← active .TRY_CANCEL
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
  let noCauseTimeout ← getOk "timeout event without Failure was rejected"
    (running.applyTimedOut 22
      (timedOutAttributes (failure := none)))
  expect (noCauseTimeout.jobs.size == 1)
    "timeout event without Failure omitted its resolution"
  match noCauseTimeout.jobs[0]? with
  | some job =>
      let resolution ← expectResolutionHeader job (some 22)
        "timeout event without Failure"
      match resolution with
      | .timedOut failure =>
          let cause ← expectActivityWrapper failure
            "Activity task timed out" 10 11 "" .RETRY_STATE_TIMEOUT
            "timeout event without Failure"
          expect cause.isNone
            "timeout event without Failure invented a cause"
      | _ => fail "timeout event without Failure changed resolution kind"
  | none => fail "timeout event without Failure omitted its resolution job"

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

  let abandoned ← active .ABANDON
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
