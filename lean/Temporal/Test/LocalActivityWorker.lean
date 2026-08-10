import Temporal.Worker.LocalActivity

namespace Temporal.Test.LocalActivityWorker

open Temporal.Worker

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount "string" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "string"
}

private def emptyPayloadCodec : Payloads.Codec String := {
  encode := fun _ => {}
  decode := stringCodec.decode
}

private def multiplePayloadCodec : Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Payloads.stringPayload value, Payloads.stringPayload value]
  }
  decode := stringCodec.decode
}

private def durationMilliseconds (milliseconds : Nat) : LocalActivity.Duration := {
  seconds := Int64.ofInt (Int.ofNat (milliseconds / 1000))
  nanos := Int32.ofInt (Int.ofNat ((milliseconds % 1000) * 1_000_000))
}

private def timestampMilliseconds (milliseconds : Nat) : LocalActivity.Timestamp := {
  seconds := Int64.ofInt (Int.ofNat (milliseconds / 1000))
  nanos := Int32.ofInt (Int.ofNat ((milliseconds % 1000) * 1_000_000))
}

private def retryPolicy
    (initial : Nat := 1000)
    (maximumAttempts : Nat := 10)
    (nonRetryableTypes : Array String := #[]) : LocalActivity.RetryPolicy := {
  initial_interval := some (durationMilliseconds initial)
  backoff_coefficient := 2.0
  maximum_interval := some (durationMilliseconds 20_000)
  maximum_attempts := Int32.ofInt (Int.ofNat maximumAttempts)
  non_retryable_error_types := nonRetryableTypes
}

private def request
    (activityType : String := "echo")
    (arguments : Array Payloads.Payload :=
      (stringCodec.encode "hello").payloads) : LocalActivity.Request := {
  seq := 1
  activity_id := "local-activity-1"
  activity_type := activityType
  arguments
  start_to_close_timeout := some (durationMilliseconds 60_000)
}

private def register
    (registry : LocalActivity.Registry := LocalActivity.Registry.empty)
    (name : String := "echo")
    (outputCodec : Payloads.Codec String := stringCodec)
    (handler : LocalActivity.Handler String String :=
      fun input _ _ => pure (.ok input)) : IO LocalActivity.Registry :=
  match registry.register name stringCodec outputCodec handler with
  | .ok updated => pure updated
  | .error error => fail s!"registration failed: {repr error}"

private def executeOk
    (registry : LocalActivity.Registry)
    (task : LocalActivity.Request)
    (config : LocalActivity.Config := {})
    (effects : LocalActivity.Effects := {}) : IO LocalActivity.Completion := do
  let shutdown ← Temporal.Cancellation.create
  match ← LocalActivity.execute registry shutdown task
      (config := config) (effects := effects) with
  | .ok completion => pure completion
  | .error error => fail s!"executor failed: {repr error}"

private def createAdmission
    (capacity : Nat) :
    IO Temporal.Worker.LocalActivityAdmission.Admission := do
  match ← Temporal.Worker.LocalActivityAdmission.Admission.create capacity with
  | .ok admission => pure admission
  | .error error => fail s!"admission creation failed: {repr error}"

private def closeAdmission
    (admission : Temporal.Worker.LocalActivityAdmission.Admission) : IO Unit := do
  match ← admission.close with
  | .ok () => pure ()
  | .error error => fail s!"admission close failed: {repr error}"
  match ← admission.awaitDrained with
  | .ok () => pure ()
  | .error error => fail s!"admission drain failed: {repr error}"

private def awaitAdmissionWaiters
    (admission : Temporal.Worker.LocalActivityAdmission.Admission)
    (expected : Nat) : IO Temporal.Worker.LocalActivityAdmission.Snapshot := do
  let mut attempts := 0
  while attempts < 10_000 do
    let snapshot ← admission.snapshot
    if snapshot.waiterTickets.size == expected then
      return snapshot
    attempts := attempts + 1
    IO.sleep 1
  fail s!"Local Activity waiter count did not reach {expected}"

private def completionFailure?
    (completion : LocalActivity.Completion) : Option LocalActivity.Failure :=
  match completion.result.status with
  | some (.failed result) => result.failure
  | some (.cancelled result) => result.failure
  | _ => none

private def expectRawCancellation
    (completion : LocalActivity.Completion) (context : String) : IO Unit := do
  match completion.result.status with
  | some (.cancelled cancelled) =>
      let some failure := cancelled.failure
        | fail s!"{context} omitted its raw cancellation Failure"
      expectEq failure.«message» "Activity cancelled"
        s!"{context} raw cancellation message"
      expect failure.cause.isNone
        s!"{context} unexpectedly wrapped its raw cancellation Failure"
      match failure.failure_info with
      | some (.canceled_failure_info _) => pure ()
      | _ => fail s!"{context} omitted canceled_failure_info"
  | _ => fail s!"{context} did not return a cancelled execution result"

private def applicationType?
    (completion : LocalActivity.Completion) : Option String := do
  let failure ← completionFailure? completion
  match failure.failure_info with
  | some (.application_failure_info info) => some info.«type»
  | _ => none

private def applicationNonRetryable?
    (completion : LocalActivity.Completion) : Option Bool := do
  let failure ← completionFailure? completion
  match failure.failure_info with
  | some (.application_failure_info info) => some info.non_retryable
  | _ => none

private def timeoutType?
    (completion : LocalActivity.Completion) : Option LocalActivity.TimeoutType := do
  let failure ← completionFailure? completion
  match failure.failure_info with
  | some (.timeout_failure_info info) => some info.timeout_type
  | _ => none

private def completedPayload?
    (completion : LocalActivity.Completion) : Option Payloads.Payload := do
  let some (.completed success) := completion.result.status | none
  success.result

private def isFailed (completion : LocalActivity.Completion) : Bool :=
  match completion.result.status with
  | some (.failed _) => true
  | _ => false

private def fixedWallEffects
    (milliseconds : Nat := 0) : LocalActivity.Effects := {
  wallTime := pure (timestampMilliseconds milliseconds)
}

private def testRegistryTypedSuccessAndNormalization : IO Unit := do
  match LocalActivity.Registry.empty.register "  " stringCodec stringCodec
      (fun input _ _ => pure (.ok input)) with
  | .error (.invalidName _) => pure ()
  | .error error => fail s!"unsafe registration changed error: {repr error}"
  | .ok _ => fail "unsafe registration succeeded"
  let sawAttempt ← IO.mkRef false
  let assigned := timestampMilliseconds 12_345
  let registry ← register (handler := fun input context cancellation => do
    expectEq input "hello" "typed input"
    expectEq context.attempt 1 "attempt zero normalization"
    expectEq context.request.attempt 1 "normalized request attempt"
    match context.request.original_schedule_time with
    | some timestamp =>
        expectEq timestamp.seconds assigned.seconds "assigned original seconds"
        expectEq timestamp.nanos assigned.nanos "assigned original nanos"
    | none => fail "body request was missing assigned original schedule time"
    expect (!(← cancellation.isCancelled)) "fresh body was already canceled"
    sawAttempt.set true
    pure (.ok "world"))
  match registry.register "echo" stringCodec stringCodec
      (fun input _ _ => pure (.ok input)) with
  | .error (.duplicateName "echo") => pure ()
  | .error error => fail s!"duplicate registration changed error: {repr error}"
  | .ok _ => fail "duplicate registration succeeded"
  expectEq registry.names #["echo"] "registered names"
  let completion ← executeOk registry request (effects := {
    wallTime := pure assigned
    completionTime := pure (some (timestampMilliseconds 12_400))
  })
  expect (← sawAttempt.get) "typed body was not called"
  expectEq completion.data.attempt 1 "completion normalized attempt"
  match completion.data.original_schedule_time with
  | some timestamp =>
      expectEq timestamp.seconds assigned.seconds "marker original seconds"
      expectEq timestamp.nanos assigned.nanos "marker original nanos"
  | none => fail "completion marker was missing original schedule time"
  match completedPayload? completion with
  | some payload =>
      match Payloads.stringAt #[payload] 0 "result" with
      | .ok value => expectEq value "world" "typed result"
      | .error error => fail s!"result was not a string payload: {repr error}"
  | none => fail "typed body did not produce a generated completed result"

private def testBoundaryFailuresAreTerminal : IO Unit := do
  let registry ← register
  let unknown ← executeOk registry (request (activityType := "missing"))
  expectEq (applicationType? unknown) (some "LocalActivityNotRegistered")
    "unknown activity failure type"
  expectEq (applicationNonRetryable? unknown) (some true)
    "unknown activity retryability"
  let malformed := #[Payloads.integerPayload 7]
  let decodeFailure ← executeOk registry (request (arguments := malformed))
  expectEq (applicationType? decodeFailure)
    (some "LocalActivityInputDecodeError") "decode failure type"
  let emptyOutput ← register (name := "empty-output")
    (outputCodec := emptyPayloadCodec)
  let emptyFailure ← executeOk emptyOutput
    (request (activityType := "empty-output"))
  expectEq (applicationType? emptyFailure)
    (some "LocalActivityOutputEncodeError") "empty output failure type"
  let multipleOutput ← register (name := "multiple-output")
    (outputCodec := multiplePayloadCodec)
  let multipleFailure ← executeOk multipleOutput
    (request (activityType := "multiple-output"))
  expectEq (applicationType? multipleFailure)
    (some "LocalActivityOutputEncodeError") "multiple output failure type"
  let invalidRequests := #[
    { request with activity_id := "\u0001" },
    { request with seq := 0 },
    { request with original_schedule_time := some {
        seconds := 253_402_300_800
      }
    }
  ]
  for (invalid, caseIndex) in invalidRequests.zipIdx do
    let shutdown ← Temporal.Cancellation.create
    match ← LocalActivity.execute registry shutdown invalid with
    | .error (.invalidRequest _) => pure ()
    | .error error =>
        fail s!"invalid request {caseIndex} changed error: {repr error}"
    | .ok _ => fail s!"invalid request {caseIndex} became a durable completion"

private def retryingFailure (failureType : String) : Payloads.ActivityError :=
  .application {
    «type» := failureType
    «message» := "try again"
  }

private def retryingFailureAfter
    (failureType : String) (milliseconds : Nat) : Payloads.ActivityError :=
  .application {
    «type» := failureType
    «message» := "try again later"
    nextRetryDelay := some (durationMilliseconds milliseconds)
  }

private def retryEffects
    (sleeps : IO.Ref (Array Nat)) : LocalActivity.Effects := {
  nowMilliseconds := pure 0
  wallTime := pure (timestampMilliseconds 0)
  sleepMilliseconds := fun milliseconds => do
    sleeps.modify (·.push milliseconds)
    IO.sleep 0
}

private def testBoundedExponentialRetry : IO Unit := do
  let attempts ← IO.mkRef (#[] : Array UInt32)
  let registry ← register (handler := fun _ context _ => do
    attempts.modify (·.push context.attempt)
    if context.attempt < 3 then
      pure (.error (retryingFailure "Retryable"))
    else
      pure (.ok "done"))
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let task := { request with
    retry_policy := some (retryPolicy (initial := 1000))
  }
  let completion ← executeOk registry task
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← attempts.get) #[1, 2, 3] "retry attempts"
  let retrySleeps := (← sleeps.get).filter (· < 10_000)
  expectEq retrySleeps #[1000, 2000] "exponential retry delays"
  expectEq completion.data.attempt 3 "successful retry completion attempt"
  expect (completedPayload? completion).isSome
    "retry series did not eventually succeed"
  let cappedAttempts ← IO.mkRef 0
  let cappedRegistry ← register (handler := fun _ _ _ => do
    let current ← cappedAttempts.get
    cappedAttempts.set (current + 1)
    if current == 0 then
      pure (.error (retryingFailure "Capped"))
    else
      pure (.ok "done"))
  let cappedSleeps ← IO.mkRef (#[] : Array Nat)
  let cappedTask := { request with
    retry_policy := some (retryPolicy (initial := 5000))
  }
  let capped ← executeOk cappedRegistry cappedTask
    (config := {
      pollIntervalMilliseconds := 10_000
      maxBackoffMilliseconds := 1500
    })
    (effects := retryEffects cappedSleeps)
  expectEq (← cappedAttempts.get) 1 "configured local-backoff bound"
  expectEq ((← cappedSleeps.get).filter (· < 10_000)) #[]
    "durable backoff was slept locally"
  expectEq (capped.data.backoff.map (·.seconds)) (some 5)
    "configured local-backoff bound changed the durable delay"

private def testNextRetryDelayOverride : IO Unit := do
  let attempts ← IO.mkRef (#[] : Array UInt32)
  let registry ← register (handler := fun _ context _ => do
    attempts.modify (·.push context.attempt)
    match context.attempt with
    | 1 => pure (.error (retryingFailureAfter "CustomDelay" 5000))
    | 2 => pure (.error (retryingFailure "CustomDelay"))
    | _ => pure (.ok "done"))
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let task := { request with
    retry_policy := some (retryPolicy (initial := 1000))
  }
  let completion ← executeOk registry task
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← attempts.get) #[1, 2, 3] "custom-delay retry attempts"
  expectEq ((← sleeps.get).filter (· < 10_000)) #[5000, 2000]
    "custom delay and resumed policy series"
  expect (completedPayload? completion).isSome
    "custom-delay retry series did not succeed"
  let resumedAttempts ← IO.mkRef (#[] : Array UInt32)
  let resumedRegistry ← register (handler := fun _ context _ => do
    resumedAttempts.modify (·.push context.attempt)
    if context.attempt == 3 then
      pure (.error (retryingFailure "Resumed"))
    else
      pure (.ok "done"))
  let resumedSleeps ← IO.mkRef (#[] : Array Nat)
  let resumedTask := {
    request with
      attempt := 3
      retry_policy := some (retryPolicy (initial := 1000))
  }
  discard <| executeOk resumedRegistry resumedTask
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects resumedSleeps)
  expectEq (← resumedAttempts.get) #[3, 4] "resumed retry attempts"
  expectEq ((← resumedSleeps.get).filter (· < 10_000)) #[4000]
    "resumed absolute-attempt retry delay"

  let durableRegistry ← register (handler := fun _ _ _ =>
    pure (.error (retryingFailureAfter "LongDelay" 3_600_000)))
  let durable ← executeOk durableRegistry task
    (effects := retryEffects sleeps)
  expectEq (durable.data.backoff.map (·.seconds)) (some 3600)
    "long next_retry_delay was capped instead of made durable"

private def testNonRetryableAndAttemptBounds : IO Unit := do
  let attempts ← IO.mkRef 0
  let registry ← register (handler := fun _ _ _ => do
    attempts.modify (· + 1)
    pure (.error (retryingFailure "NeverRetry")))
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let policy := retryPolicy (nonRetryableTypes := #["neverretry"])
  let typedStop := { request with retry_policy := some policy }
  let stopped ← executeOk registry typedStop (effects := retryEffects sleeps)
  expectEq (← attempts.get) 1 "non-retryable type attempt count"
  expectEq (applicationType? stopped) (some "NeverRetry")
    "case-insensitive non-retryable type preservation"
  attempts.set 0
  sleeps.set #[]
  let flaggedRegistry ← register (handler := fun _ _ _ => do
    attempts.modify (· + 1)
    pure (.error (.application {
      «type» := "Flagged"
      «message» := "stop"
      nonRetryable := true
    })))
  let flagged ← executeOk flaggedRegistry {
    request with retry_policy := some (retryPolicy (maximumAttempts := 10))
  } (effects := retryEffects sleeps)
  expectEq (← attempts.get) 1 "explicit non-retryable attempt count"
  expectEq (applicationType? flagged) (some "Flagged")
    "explicit non-retryable type preservation"
  attempts.set 0
  sleeps.set #[]
  let officialBound := { request with
    retry_policy := some (retryPolicy (maximumAttempts := 2))
  }
  let officiallyExhausted ← executeOk registry officialBound
    (config := { maxAttempts := 10, pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← attempts.get) 2 "wire maximum-attempts bound"
  expectEq officiallyExhausted.data.attempt 2 "wire-bounded completion attempt"
  attempts.set 0
  sleeps.set #[]
  let bounded := { request with
    retry_policy := some (retryPolicy (maximumAttempts := 0))
  }
  let exhausted ← executeOk registry bounded
    (config := { maxAttempts := 2, pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← attempts.get) 2 "local retry bound"
  expectEq exhausted.data.attempt 2 "bounded completion attempt"
  expectEq (exhausted.data.backoff.map (·.seconds)) (some 2)
    "local retry bound became terminal policy exhaustion"

private def testDurableBackoffCarriesCoreData : IO Unit := do
  let attempts ← IO.mkRef 0
  let registry ← register (handler := fun _ _ _ => do
    attempts.modify (· + 1)
    pure (.error (retryingFailure "Later")))
  let original := timestampMilliseconds 25_000
  let task := {
    request with
      original_schedule_time := some original
      retry_policy := some (retryPolicy (initial := 2000))
      local_retry_threshold := some (durationMilliseconds 1000)
  }
  let completion ← executeOk registry task (effects := fixedWallEffects 25_500)
  expectEq (← attempts.get) 1 "durable backoff attempt count"
  expect (isFailed completion) "durable backoff result was not generated failed"
  match completion.data.backoff with
  | some backoff =>
      expectEq backoff.seconds 2 "durable backoff seconds"
      expectEq backoff.nanos 0 "durable backoff nanos"
  | none => fail "long retry did not return durable marker backoff"
  match completion.data.original_schedule_time with
  | some carried =>
      expectEq carried.seconds original.seconds "durable original seconds"
      expectEq carried.nanos original.nanos "durable original nanos"
  | none => fail "durable backoff lost original schedule time"

private def testScheduleToStartDeadline : IO Unit := do
  let clock ← IO.mkRef 0
  let registry ← register
  let task := {
    request with
      schedule_to_close_timeout := some (durationMilliseconds 100)
      schedule_to_start_timeout := some (durationMilliseconds 5)
      start_to_close_timeout := none
  }
  let completion ← executeOk registry task (effects := {
    nowMilliseconds := clock.get
    wallTime := pure (timestampMilliseconds 0)
    beforeStart := fun _ => clock.set 6
  })
  expect (isFailed completion) "schedule-to-start was not generated failed"
  expect ((timeoutType? completion).map (·.toInt32) == some (2 : Int32))
    "schedule-to-start deadline"

private def testCoreOptionNormalization : IO Unit := do
  let attempts ← IO.mkRef (#[] : Array UInt32)
  let registry ← register (handler := fun input context _ => do
    attempts.modify (·.push context.attempt)
    if context.attempt == 1 then
      pure (.error (retryingFailure "Normalize"))
    else
      pure (.ok input))
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let policy : LocalActivity.RetryPolicy := {
    initial_interval := some (durationMilliseconds 5000)
    backoff_coefficient := 0.5
    maximum_interval := some (durationMilliseconds 1000)
    maximum_attempts := -1
  }
  let normalized ← executeOk registry { request with retry_policy := some policy }
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← attempts.get) #[1, 2] "normalized retry attempts"
  expectEq ((← sleeps.get).filter (· < 10_000)) #[5000]
    "maximum_interval below initial lowered the first retry"
  expect (completedPayload? normalized).isSome
    "normalized retry policy did not complete"

  let called ← IO.mkRef false
  let clampedRegistry ← register (handler := fun input _ _ => do
    called.set true
    pure (.ok input))
  let clock ← IO.mkRef 0
  let clamped ← executeOk clampedRegistry {
    request with
      schedule_to_close_timeout := some (durationMilliseconds 5)
      schedule_to_start_timeout := some (durationMilliseconds 10)
      start_to_close_timeout := some (durationMilliseconds 10)
  } (effects := {
    nowMilliseconds := clock.get
    wallTime := pure (timestampMilliseconds 0)
    beforeStart := fun _ => clock.set 4
  })
  expect (← called.get) "clamped timeout request did not reach the body"
  expect (completedPayload? clamped).isSome
    "larger close timeouts were rejected instead of clamped"

  called.set false
  clock.set 0
  let exact ← executeOk clampedRegistry {
    request with
      schedule_to_close_timeout := some (durationMilliseconds 100)
      schedule_to_start_timeout := some (durationMilliseconds 5)
      start_to_close_timeout := none
  } (effects := {
    nowMilliseconds := clock.get
    wallTime := pure (timestampMilliseconds 0)
    beforeStart := fun _ => clock.set 5
  })
  expect (← called.get) "exact schedule-to-start boundary timed out"
  expect (completedPayload? exact).isSome
    "schedule-to-start used greater-than-or-equal expiration"

  let zeroAttempts ← IO.mkRef (#[] : Array UInt32)
  let zeroRegistry ← register (handler := fun input context _ => do
    zeroAttempts.modify (·.push context.attempt)
    if context.attempt == 1 then
      pure (.error (retryingFailure "Immediate"))
    else
      pure (.ok input))
  sleeps.set #[]
  let zeroPolicy : LocalActivity.RetryPolicy := {
    initial_interval := some (durationMilliseconds 0)
    maximum_interval := some (durationMilliseconds 0)
  }
  discard <| executeOk zeroRegistry { request with retry_policy := some zeroPolicy }
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (← zeroAttempts.get) #[1, 2] "zero-duration retry attempts"
  expectEq ((← sleeps.get).filter (· < 10_000)) #[]
    "zero-duration retry slept or fell back to one second"

  let hugeRegistry ← register (handler := fun _ _ _ =>
    pure (.error (retryingFailure "Huge")))
  let hugePolicy : LocalActivity.RetryPolicy := {
    initial_interval := some { seconds := 4_000_000_000 }
  }
  let huge ← executeOk hugeRegistry { request with
    retry_policy := some hugePolicy
  }
  expectEq (huge.data.backoff.map (·.seconds)) (some 4_000_000_000)
    "unserializable 100x retry maximum did not fall back to initial"

private def cancellationBody
    (joined : IO.Ref Bool) : LocalActivity.Handler String String :=
  fun _ _ cancellation => do
    while !(← cancellation.isCancelled) do
      IO.sleep 0
    joined.set true
    pure (.ok "canceled")

private def testStartToCloseCancelsAndJoins : IO Unit := do
  let joined ← IO.mkRef false
  let registry ← register (handler := cancellationBody joined)
  let clock ← IO.mkRef 0
  let task := { request with
    start_to_close_timeout := some (durationMilliseconds 2)
  }
  let completion ← executeOk registry task
    (config := { pollIntervalMilliseconds := 1 })
    (effects := {
      nowMilliseconds := clock.get
      wallTime := pure (timestampMilliseconds 0)
      sleepMilliseconds := fun milliseconds => do
        clock.modify (· + milliseconds)
        IO.sleep 0
    })
  expect (isFailed completion) "start-to-close timeout was not failed"
  expect ((timeoutType? completion).map (·.toInt32) == some (1 : Int32))
    "start-to-close deadline"
  expect (← joined.get) "timed-out body was not joined after cancellation"

private def testScheduleToCloseUsesWallElapsedAndJoins : IO Unit := do
  let joined ← IO.mkRef false
  let registry ← register (handler := cancellationBody joined)
  let clock ← IO.mkRef 0
  let original := timestampMilliseconds 1_000
  let task := {
    request with
      original_schedule_time := some original
      schedule_to_close_timeout := some (durationMilliseconds 100)
      start_to_close_timeout := none
  }
  let completion ← executeOk registry task
    (config := { pollIntervalMilliseconds := 10 })
    (effects := {
      nowMilliseconds := clock.get
      wallTime := pure (timestampMilliseconds 1_075)
      sleepMilliseconds := fun milliseconds => do
        clock.modify (· + milliseconds)
        IO.sleep 0
    })
  expect (isFailed completion) "schedule-to-close timeout was not failed"
  expect ((timeoutType? completion).map (·.toInt32) == some (3 : Int32))
    "schedule-to-close deadline"
  expectEq (← clock.get) 25
    "wall elapsed was not subtracted from schedule-to-close"
  expect (← joined.get) "schedule-to-close orphaned the exact body task"

private def testExpiredOriginalScheduleTimeSkipsBody : IO Unit := do
  let called ← IO.mkRef false
  let registry ← register (handler := fun input _ _ => do
    called.set true
    pure (.ok input))
  let original := timestampMilliseconds 2_000
  let task := {
    request with
      original_schedule_time := some original
      schedule_to_close_timeout := some (durationMilliseconds 100)
      start_to_close_timeout := none
  }
  let completion ← executeOk registry task
    (effects := fixedWallEffects 2_100)
  expect (!(← called.get)) "expired schedule-to-close started the body"
  expect (isFailed completion) "expired original schedule was not failed"
  expect ((timeoutType? completion).map (·.toInt32) == some (3 : Int32))
    "expired original schedule timeout type"

private def testShutdownCancelsAndJoins : IO Unit := do
  let joined ← IO.mkRef false
  let registry ← register (handler := cancellationBody joined)
  let shutdown ← Temporal.Cancellation.create
  let effects : LocalActivity.Effects := {
    nowMilliseconds := pure 0
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun _ => do
      shutdown.cancel
      IO.sleep 0
  }
  match ← LocalActivity.execute registry shutdown request (effects := effects) with
  | .error .shutdown => pure ()
  | .error error => fail s!"shutdown changed error: {repr error}"
  | .ok _ => fail "worker shutdown became a durable cancellation completion"
  expect (← joined.get) "shutdown body was not joined after cancellation"

private def testTimerFailureStillJoins : IO Unit := do
  let joined ← IO.mkRef false
  let registry ← register (handler := cancellationBody joined)
  let shutdown ← Temporal.Cancellation.create
  let result ← LocalActivity.execute registry shutdown request (effects := {
    nowMilliseconds := pure 0
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun _ => throw (IO.userError "timer unavailable")
  })
  match result with
  | .error .timerFailure => pure ()
  | .error error => fail s!"timer failure changed classification: {repr error}"
  | .ok _ => fail "timer failure returned a completion"
  expect (← joined.get) "timer failure orphaned the exact body task"

private def testOtherInfrastructureFailures : IO Unit := do
  let registry ← register
  let shutdown ← Temporal.Cancellation.create
  match ← LocalActivity.execute registry shutdown request
      (config := { maxBackoffMilliseconds := 4_294_967_296 }) with
  | .error (.invalidConfiguration _) => pure ()
  | .error error => fail s!"invalid config changed classification: {repr error}"
  | .ok _ => fail "overflowing backoff configuration was accepted"
  match ← LocalActivity.execute registry shutdown request (effects := {
      wallTime := throw (IO.userError "wall clock unavailable")
    }) with
  | .error .clockFailure => pure ()
  | .error error => fail s!"wall clock failure changed classification: {repr error}"
  | .ok _ => fail "wall clock failure returned a completion"
  match ← LocalActivity.execute registry shutdown request (effects := {
      wallTime := pure (timestampMilliseconds 0)
      completionTime := pure (some { seconds := 253_402_300_800 })
    }) with
  | .error .clockFailure => pure ()
  | .error error => fail s!"invalid completion time changed classification: {repr error}"
  | .ok _ => fail "invalid completion timestamp was accepted"
  match ← LocalActivity.execute registry shutdown request (effects := {
      wallTime := pure (timestampMilliseconds 0)
      beforeStart := fun _ => throw (IO.userError "admission unavailable")
    }) with
  | .error .admissionFailure => pure ()
  | .error error => fail s!"admission failure changed classification: {repr error}"
  | .ok _ => fail "admission failure returned a completion"

private def testHandlerExceptionIsStructured : IO Unit := do
  let registry ← register (handler := fun _ _ _ =>
    throw (IO.userError "body panic"))
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let completion ← executeOk registry request
    (config := { pollIntervalMilliseconds := 10_000 })
    (effects := retryEffects sleeps)
  expectEq (applicationType? completion)
    (some "LocalActivityHandlerException") "handler exception type"
  expectEq (applicationNonRetryable? completion) (some true)
    "handler exception retryability"

private def indexedRequest (index : Nat) (input : String) : LocalActivity.Request := {
  request with
  seq := UInt32.ofNat (index + 1)
  activity_id := s!"local-activity-{index + 1}"
  arguments := (stringCodec.encode input).payloads
}

private structure AdmissionTestCounts where
  active : Nat := 0
  maximum : Nat := 0
  started : Nat := 0

private def testAdmissionBoundsConcurrentBatches : IO Unit := do
  let counts ← Std.Mutex.new ({} : AdmissionTestCounts)
  let twoEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseBodies : IO.Promise (Option Unit) ← IO.Promise.new
  let registry ← register (handler := fun input _ _ => do
    let count ← counts.atomically do
      let current ← get
      let next := current.active + 1
      let updated : AdmissionTestCounts := {
        active := next
        maximum := max current.maximum next
        started := current.started + 1
      }
      set updated
      pure next
    if count == 2 then twoEntered.resolve (some ())
    awaitSignal releaseBodies
    counts.atomically do
      modify fun current => { current with active := current.active - 1 }
    pure (.ok input))
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := fixedWallEffects)
  let admission ← createAdmission 2
  let shutdown ← Temporal.Cancellation.create
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let firstRequests := #[
    indexedRequest 0 "first-1",
    indexedRequest 1 "first-2",
    indexedRequest 2 "first-3",
    indexedRequest 3 "first-4"
  ]
  let secondRequests := #[
    indexedRequest 4 "second-1",
    indexedRequest 5 "second-2",
    indexedRequest 6 "second-3",
    indexedRequest 7 "second-4"
  ]
  let firstTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime firstRequests)
    Task.Priority.default
  let secondTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime secondRequests)
    Task.Priority.default
  awaitSignal twoEntered
  let saturated ← awaitAdmissionWaiters admission 6
  expect (saturated.valid && saturated.activeLeaseIds.size == 2)
    "shared Local Activity admission exceeded its Worker-wide capacity"
  releaseBodies.resolve (some ())
  for (task, context) in #[
      (firstTask, "first concurrent batch"),
      (secondTask, "second concurrent batch")] do
    match ← IO.wait task with
    | .ok (.ok completions) =>
        expectEq completions.size 4 s!"{context} completion count"
    | .ok (.error error) => fail s!"{context} failed: {repr error}"
    | .error _ => fail s!"{context} task raised"
  let observed ← counts.atomically get
  expectEq observed.maximum 2
    "Worker-wide Local Activity maximum concurrency"
  expectEq observed.active 0 "Worker-wide Local Activity active count"
  expectEq observed.started 8 "Worker-wide Local Activity start count"
  let settled ← admission.snapshot
  expect (settled.valid && settled.activeLeaseIds.isEmpty &&
      settled.waiterTickets.isEmpty)
    "concurrent Local Activity batches leaked admission ownership"
  closeAdmission admission

private def testAdmissionQueueCountsTowardScheduleToStart : IO Unit := do
  let clock ← Std.Mutex.new (0 : Nat)
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseFirst : IO.Promise (Option Unit) ← IO.Promise.new
  let secondAdmitted : IO.Promise (Option Unit) ← IO.Promise.new
  let allowSecondStart : IO.Promise (Option Unit) ← IO.Promise.new
  let secondBodyCalled ← Std.Mutex.new false
  let registry ← register (handler := fun input _ _ => do
    if input == "first" then
      firstEntered.resolve (some ())
      awaitSignal releaseFirst
    else
      secondBodyCalled.atomically do set true
    pure (.ok input))
  let blockerEffects : LocalActivity.Effects := {
    nowMilliseconds := clock.atomically get
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun _ => IO.sleep 0
  }
  let queuedEffects : LocalActivity.Effects := {
    blockerEffects with
    beforeStart := fun _ => do
      secondAdmitted.resolve (some ())
      awaitSignal allowSecondStart
  }
  let blockerExecutor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := blockerEffects)
  let queuedExecutor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := queuedEffects)
  let admission ← createAdmission 1
  let shutdown ← Temporal.Cancellation.create
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let firstTask ← IO.asTask
    (blockerExecutor.executeWithAdmission admission shutdown workflowTime
      #[indexedRequest 0 "first"])
    Task.Priority.default
  awaitSignal firstEntered
  let secondRequest := {
    indexedRequest 1 "second" with
    schedule_to_start_timeout := some (durationMilliseconds 5)
  }
  let secondTask ← IO.asTask
    (queuedExecutor.executeWithAdmission admission shutdown workflowTime
      #[secondRequest]) Task.Priority.default
  let queued ← awaitAdmissionWaiters admission 1
  expect (queued.valid && queued.activeLeaseIds.size == 1)
    "schedule-to-start queue did not retain its blocking attempt"
  expect (!(← secondAdmitted.isResolved))
    "queued Local Activity bypassed its blocking admission lease"
  -- Advance the controlled clock only after the second request has published
  -- its admission ticket, making the queue-delay boundary explicit.
  clock.atomically do set 10
  releaseFirst.resolve (some ())
  awaitSignal secondAdmitted
  allowSecondStart.resolve (some ())
  match ← IO.wait firstTask with
  | .ok (.ok completions) =>
      expectEq completions.size 1 "admission blocker completion count"
  | .ok (.error error) => fail s!"admission blocker failed: {repr error}"
  | .error _ => fail "admission blocker task raised"
  let secondCompletion ← match ← IO.wait secondTask with
    | .ok (.ok completions) =>
        let some completion := completions[0]?
          | fail "queued schedule-to-start batch omitted its completion"
        pure completion
    | .ok (.error error) =>
        fail s!"queued schedule-to-start batch failed: {repr error}"
    | .error _ => fail "queued schedule-to-start task raised"
  expect (!(← secondBodyCalled.atomically get))
    "schedule-to-start-expired Local Activity entered its body"
  expect ((timeoutType? secondCompletion).map (·.toInt32) == some (2 : Int32))
    "admission queue delay changed the schedule-to-start timeout type"
  let some completeTime := secondCompletion.data.complete_time
    | fail "queued schedule-to-start completion omitted Workflow time"
  expectEq completeTime.seconds 100
    "queued schedule-to-start completion changed Workflow seconds"
  expectEq completeTime.nanos 10_000_000
    "queued schedule-to-start completion omitted admission delay"
  closeAdmission admission

private def testRetryBackoffReleasesAdmission : IO Unit := do
  let retrySleeping : IO.Promise (Option Unit) ← IO.Promise.new
  let resumeRetry : IO.Promise (Option Unit) ← IO.Promise.new
  let peerRan : IO.Promise (Option Unit) ← IO.Promise.new
  let attempts ← Std.Mutex.new (#[] : Array UInt32)
  let registry ← register (handler := fun input context _ => do
    if input == "retry" then
      attempts.atomically do modify (·.push context.attempt)
      if context.attempt == 1 then
        pure (.error (retryingFailureAfter "RetryOnce" 50))
      else
        pure (.ok input)
    else
      peerRan.resolve (some ())
      pure (.ok input))
  let effects : LocalActivity.Effects := {
    nowMilliseconds := pure 0
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun milliseconds => do
      if milliseconds == 50 then
        retrySleeping.resolve (some ())
        awaitSignal resumeRetry
      else
        IO.sleep 0
  }
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (config := { pollIntervalMilliseconds := 100 }) (effects := effects)
  let admission ← createAdmission 1
  let shutdown ← Temporal.Cancellation.create
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let retryRequest := {
    indexedRequest 0 "retry" with
    retry_policy := some (retryPolicy (initial := 50))
  }
  let retryTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime
      #[retryRequest]) Task.Priority.default
  awaitSignal retrySleeping
  let duringBackoff ← admission.snapshot
  expect (duringBackoff.valid && duringBackoff.activeLeaseIds.isEmpty)
    "Local Activity retry backoff retained an execution permit"
  let peerTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime
      #[indexedRequest 1 "peer"]) Task.Priority.default
  awaitSignal peerRan
  match ← IO.wait peerTask with
  | .ok (.ok completions) =>
      expectEq completions.size 1 "retry-backoff peer completion count"
  | .ok (.error error) => fail s!"retry-backoff peer failed: {repr error}"
  | .error _ => fail "retry-backoff peer task raised"
  resumeRetry.resolve (some ())
  match ← IO.wait retryTask with
  | .ok (.ok completions) =>
      expectEq completions.size 1 "retried batch completion count"
  | .ok (.error error) => fail s!"retried batch failed: {repr error}"
  | .error _ => fail "retried batch task raised"
  expectEq (← attempts.atomically get) #[1, 2]
    "Local Activity retry did not reacquire for its next attempt"
  let settled ← admission.snapshot
  expect (settled.valid && settled.activeLeaseIds.isEmpty &&
      settled.waiterTickets.isEmpty)
    "Local Activity retry leaked admission ownership"
  closeAdmission admission

private def testRetryPreservesScheduleToStartOrigin : IO Unit := do
  let clock ← Std.Mutex.new (0 : Nat)
  let retrySleeping : IO.Promise (Option Unit) ← IO.Promise.new
  let resumeRetry : IO.Promise (Option Unit) ← IO.Promise.new
  let peerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releasePeer : IO.Promise (Option Unit) ← IO.Promise.new
  let attempts ← Std.Mutex.new (#[] : Array UInt32)
  let registry ← register (handler := fun input context _ => do
    if input == "retry" then
      attempts.atomically do modify (·.push context.attempt)
      pure (.error (retryingFailureAfter "RetryPastStart" 4))
    else
      peerEntered.resolve (some ())
      awaitSignal releasePeer
      pure (.ok input))
  let effects : LocalActivity.Effects := {
    nowMilliseconds := clock.atomically get
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun milliseconds => do
      if milliseconds == 4 then
        clock.atomically do modify (· + milliseconds)
        retrySleeping.resolve (some ())
        awaitSignal resumeRetry
      else
        IO.sleep 0
  }
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (config := { pollIntervalMilliseconds := 100 }) (effects := effects)
  let admission ← createAdmission 1
  let shutdown ← Temporal.Cancellation.create
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let retryRequest := {
    indexedRequest 0 "retry" with
    schedule_to_start_timeout := some (durationMilliseconds 5)
    retry_policy := some (retryPolicy (initial := 4))
  }
  let retryTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime
      #[retryRequest]) Task.Priority.default
  awaitSignal retrySleeping
  let peerTask ← IO.asTask
    (executor.executeWithAdmission admission shutdown workflowTime
      #[indexedRequest 1 "peer"]) Task.Priority.default
  awaitSignal peerEntered
  clock.atomically do set 6
  resumeRetry.resolve (some ())
  discard <| awaitAdmissionWaiters admission 1
  releasePeer.resolve (some ())
  match ← IO.wait peerTask with
  | .ok (.ok completions) =>
      expectEq completions.size 1 "schedule-to-start peer completion count"
  | .ok (.error error) =>
      fail s!"schedule-to-start peer failed: {repr error}"
  | .error _ => fail "schedule-to-start peer task raised"
  let completion ← match ← IO.wait retryTask with
    | .ok (.ok completions) =>
        let some completion := completions[0]?
          | fail "schedule-to-start retry omitted its completion"
        pure completion
    | .ok (.error error) =>
        fail s!"schedule-to-start retry failed: {repr error}"
    | .error _ => fail "schedule-to-start retry task raised"
  expectEq (← attempts.atomically get) #[1]
    "retry reset Schedule-to-Start before its next attempt"
  expectEq completion.data.attempt 2
    "Schedule-to-Start retry timeout changed its attempt"
  expect ((timeoutType? completion).map (·.toInt32) == some (2 : Int32))
    "retry admission delay changed the Schedule-to-Start timeout type"
  let some completeTime := completion.data.complete_time
    | fail "retry Schedule-to-Start timeout omitted completion time"
  expectEq completeTime.seconds 100
    "retry Schedule-to-Start timeout changed Workflow seconds"
  expectEq completeTime.nanos 6_000_000
    "retry Schedule-to-Start timeout reset its scheduling origin"
  closeAdmission admission

private def testBatchRunsConcurrentlyInObservedOrder : IO Unit := do
  let entered ← IO.mkRef (0 : Nat)
  let bothEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let registry ← register (handler := fun input _ _ => do
    let count ← entered.modifyGet fun count =>
      let next := count + 1
      (next, next)
    if count == 2 then
      bothEntered.resolve (some ())
    awaitSignal bothEntered
    if input == "first" then
      IO.sleep 50
    pure (.ok input))
  let first := {
    request with
    seq := 1
    activity_id := "local-activity-1"
    arguments := (stringCodec.encode "first").payloads
  }
  let second := {
    request with
    seq := 2
    activity_id := "local-activity-2"
    arguments := (stringCodec.encode "second").payloads
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := fixedWallEffects)
  match ← executor.execute shutdown workflowTime #[first, second] with
  | .error error => fail s!"concurrent batch failed: {repr error}"
  | .ok completions =>
      expectEq (← entered.get) 2 "concurrent batch admission count"
      expectEq (completions.map (·.data.seq)) #[2, 1]
        "batch did not preserve observed completion order"

private def testQueuedCancellationSkipsExecution : IO Unit := do
  let bodyCalls ← Std.Mutex.new (0 : Nat)
  let beforeStartCalls ← Std.Mutex.new (0 : Nat)
  let registry ← register (handler := fun input _ _ => do
    bodyCalls.atomically do modify (· + 1)
    pure (.ok input))
  let assignedOrigin := timestampMilliseconds 12_345
  let executor := LocalActivity.BatchExecutor.ofRegistry registry (effects := {
    nowMilliseconds := pure 0
    wallTime := pure assignedOrigin
    beforeStart := fun _ => beforeStartCalls.atomically do modify (· + 1)
  })
  let admission ← createAdmission 1
  let shutdown ← Temporal.Cancellation.create
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 123_000_000
    | fail "test Workflow time was invalid"
  let tryCancel := {
    indexedRequest 0 "try-cancel" with
    activity_type := "unregistered.cancelled"
    cancellation_type := .TRY_CANCEL
  }
  let waitCancellationCompleted := {
    indexedRequest 1 "wait-cancellation-completed" with
    activity_type := "unregistered.cancelled"
    cancellation_type := .WAIT_CANCELLATION_COMPLETED
  }
  let abandon := {
    indexedRequest 2 "abandon" with
    activity_type := "unregistered.cancelled"
    cancellation_type := .ABANDON
  }
  let executable := indexedRequest 3 "execute"
  let completions ← match ← executor.executeWithAdmissionWork admission
      shutdown workflowTime #[
        .cancelBeforeStart tryCancel,
        .cancelBeforeStart waitCancellationCompleted,
        .cancelBeforeStart abandon,
        .execute executable
      ] with
    | .ok completions => pure completions
    | .error error => fail s!"queued cancellation batch failed: {repr error}"
  expectEq (completions.map (·.data.seq)) #[1, 2, 3, 4]
    "queued cancellations did not retain Work order ahead of execution"
  expectEq (completions.map (·.data.activity_id)) #[
      "local-activity-1", "local-activity-2", "local-activity-3",
      "local-activity-4"]
    "queued cancellations changed Local Activity identity"
  for (completion, index) in (completions.take 3).zipIdx do
    expectEq completion.data.attempt 1
      s!"queued cancellation {index} attempt normalization"
    expect completion.data.backoff.isNone
      s!"queued cancellation {index} fabricated retry backoff"
    match completion.data.original_schedule_time with
    | some origin =>
        expectEq origin.seconds assignedOrigin.seconds
          s!"queued cancellation {index} original schedule seconds"
        expectEq origin.nanos assignedOrigin.nanos
          s!"queued cancellation {index} original schedule nanos"
    | none => fail s!"queued cancellation {index} omitted schedule origin"
    expectRawCancellation completion s!"queued cancellation {index}"
  let some tryCompletion := completions[0]?
    | fail "TRY_CANCEL completion was missing"
  expect tryCompletion.data.complete_time.isNone
    "TRY_CANCEL unexpectedly recorded a completion time"
  let some waitCompletion := completions[1]?
    | fail "WAIT_CANCELLATION_COMPLETED completion was missing"
  match waitCompletion.data.complete_time with
  | some completeTime =>
      expectEq completeTime.seconds workflowTime.seconds
        "WAIT_CANCELLATION_COMPLETED completion seconds"
      expectEq completeTime.nanos workflowTime.nanos
        "WAIT_CANCELLATION_COMPLETED completion nanos"
  | none => fail "WAIT_CANCELLATION_COMPLETED omitted Workflow completion time"
  let some abandonCompletion := completions[2]?
    | fail "ABANDON completion was missing"
  expect abandonCompletion.data.complete_time.isNone
    "ABANDON unexpectedly recorded a completion time"
  let some executedCompletion := completions[3]?
    | fail "mixed cancellation batch omitted its executable completion"
  match executedCompletion.result.status with
  | some (.completed _) => pure ()
  | _ => fail "mixed cancellation batch did not run its executable item"
  expectEq (← beforeStartCalls.atomically get) 1
    "queued cancellation entered the post-admission start hook"
  expectEq (← bodyCalls.atomically get) 1
    "queued cancellation invoked a registered Local Activity body"
  let snapshot ← admission.snapshot
  expect (snapshot.valid && snapshot.nextLeaseId == 2 &&
      snapshot.nextWaiterTicket == 1 && snapshot.activeLeaseIds.isEmpty &&
      snapshot.waiterTickets.isEmpty)
    "queued cancellation acquired or leaked an admission permit"
  closeAdmission admission

private def testBatchCompletionTimeUsesReportedAttemptRuntime : IO Unit := do
  let clock ← IO.mkRef (0 : Nat)
  let registry ← register (handler := fun input context _ => do
    if context.attempt == 1 then
      clock.modify (· + 40)
      pure (.error (retryingFailureAfter "RetryOnce" 5))
    else
      clock.modify (· + 25)
      pure (.ok input))
  let effects : LocalActivity.Effects := {
    nowMilliseconds := clock.get
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun milliseconds => do
      if milliseconds == 5 then clock.modify (· + milliseconds)
      IO.sleep 0
    beforeStart := fun attempt =>
      if attempt == 2 then clock.modify (· + 10) else pure ()
  }
  let task := {
    request with
    retry_policy := some (retryPolicy (initial := 5))
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 990_000_000
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (config := { pollIntervalMilliseconds := 100 }) (effects := effects)
  let completion ← match ← executor.execute shutdown workflowTime #[task] with
    | .ok completions =>
        let some completion := completions[0]?
          | fail "reported-attempt batch omitted its completion"
        pure completion
    | .error error => fail s!"reported-attempt batch failed: {repr error}"
  expectEq completion.data.attempt 2
    "reported-attempt batch changed the successful attempt"
  let some completeTime := completion.data.complete_time
    | fail "worker-driven completion omitted deterministic completion time"
  expectEq completeTime.seconds 101
    "completion time included an earlier local retry"
  expectEq completeTime.nanos 15_000_000
    "completion time did not use final-attempt monotonic runtime"

private def testBatchTimeoutFreezesRuntimeBeforeCleanup : IO Unit := do
  let clock ← IO.mkRef (0 : Nat)
  let joined ← IO.mkRef false
  let registry ← register (handler := fun input _ cancellation => do
    while !(← cancellation.isCancelled) do
      IO.sleep 0
    clock.modify (· + 1000)
    joined.set true
    pure (.ok input))
  let task := {
    request with
      start_to_close_timeout := some (durationMilliseconds 5)
      retry_policy := some (retryPolicy (maximumAttempts := 1))
  }
  let effects : LocalActivity.Effects := {
    nowMilliseconds := clock.get
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun milliseconds => do
      clock.modify (· + milliseconds)
      IO.sleep 0
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (config := { pollIntervalMilliseconds := 5 }) (effects := effects)
  let completion ← match ← executor.execute shutdown workflowTime #[task] with
    | .ok completions =>
        let some completion := completions[0]?
          | fail "timeout batch omitted its completion"
        pure completion
    | .error error => fail s!"timeout batch failed: {repr error}"
  expect ((timeoutType? completion).map (·.toInt32) == some (1 : Int32))
    "timeout batch changed the timeout type"
  expect (← joined.get) "timeout batch returned before cancellation cleanup"
  expectEq (← clock.get) 1005
    "timeout cleanup did not exercise the delayed clock path"
  let some completeTime := completion.data.complete_time
    | fail "timeout batch omitted deterministic completion time"
  expectEq completeTime.seconds 100
    "timeout completion time included cleanup seconds"
  expectEq completeTime.nanos 5_000_000
    "timeout completion time included cancellation cleanup latency"

private def testBatchScheduleCloseRetryUsesZeroRuntime : IO Unit := do
  let clock ← Std.Mutex.new (0 : Nat)
  let attempts ← Std.Mutex.new (#[] : Array UInt32)
  let attemptFailed : IO.Promise (Option Unit) ← IO.Promise.new
  let registry ← register (handler := fun input context _ => do
    attempts.atomically do modify (·.push context.attempt)
    clock.atomically do set 3
    attemptFailed.resolve (some ())
    if context.attempt == 1 then
      pure (.error (retryingFailureAfter "RetryPastClose" 2000))
    else
      pure (.ok input))
  let task := {
    request with
      schedule_to_close_timeout := some (durationMilliseconds 1000)
      retry_policy := some (retryPolicy (initial := 2000))
  }
  let effects : LocalActivity.Effects := {
    nowMilliseconds := clock.atomically get
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun milliseconds => do
      if ← attemptFailed.isResolved then
        clock.atomically do
          modify fun current => min 1000 (current + milliseconds)
      IO.sleep 0
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := effects)
  let completion ← match ← executor.execute shutdown workflowTime #[task] with
    | .ok completions =>
        let some completion := completions[0]?
          | fail "schedule-close batch omitted its completion"
        pure completion
    | .error error => fail s!"schedule-close batch failed: {repr error}"
  expect ((timeoutType? completion).map (·.toInt32) == some (3 : Int32))
    "retry past close changed the timeout type"
  let some completeTime := completion.data.complete_time
    | fail "schedule-close batch omitted deterministic completion time"
  expectEq completeTime.seconds 100
    "schedule-close retry reused the failed attempt runtime"
  expectEq completeTime.nanos 0
    "schedule-close retry did not use Core's zero runtime"
  expectEq (← attempts.atomically get) #[1]
    "schedule-close retry started another attempt after its deadline"
  expectEq (← clock.atomically get) 1000
    "local retry reported schedule-close before its deadline"

private def testBatchDurableBackoffPrecedesFutureScheduleClose : IO Unit := do
  let clock ← Std.Mutex.new (0 : Nat)
  let registry ← register (handler := fun _ _ _ => do
    clock.atomically do set 3
    pure (.error (retryingFailureAfter "DurablePastClose" 10)))
  let task := {
    request with
      schedule_to_close_timeout := some (durationMilliseconds 8)
      local_retry_threshold := some (durationMilliseconds 2)
      retry_policy := some (retryPolicy (initial := 10))
  }
  let effects : LocalActivity.Effects := {
    nowMilliseconds := clock.atomically get
    wallTime := pure (timestampMilliseconds 0)
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := effects)
  let completion ← match ← executor.execute shutdown workflowTime #[task] with
    | .ok completions =>
        let some completion := completions[0]?
          | fail "durable-backoff batch omitted its completion"
        pure completion
    | .error error => fail s!"durable-backoff batch failed: {repr error}"
  expectEq (applicationType? completion) (some "DurablePastClose")
    "future schedule-close replaced the durable attempt failure"
  match completion.data.backoff with
  | some backoff =>
      expectEq backoff.seconds 0 "durable retry backoff seconds"
      expectEq backoff.nanos 10_000_000 "durable retry backoff nanos"
  | none => fail "future schedule-close removed the durable retry backoff"
  expectEq (← clock.atomically get) 3
    "durable retry waited for schedule-close instead of yielding to Workflow"
  let some completeTime := completion.data.complete_time
    | fail "durable-backoff batch omitted deterministic completion time"
  expectEq completeTime.seconds 100
    "durable backoff changed the attempt completion seconds"
  expectEq completeTime.nanos 3_000_000
    "durable backoff lost the failed attempt runtime"

private def testBatchPreCancelledFastPath : IO Unit := do
  let wallTimeCalled ← IO.mkRef false
  let shutdown ← Temporal.Cancellation.create
  shutdown.cancel
  let executor := LocalActivity.BatchExecutor.ofRegistry
    LocalActivity.Registry.empty (effects := {
      wallTime := do
        wallTimeCalled.set true
        pure (timestampMilliseconds 0)
    })
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  match ← executor.execute shutdown workflowTime #[request "missing"] with
  | .error .shutdown => pure ()
  | .error error => fail s!"pre-cancelled batch changed error: {repr error}"
  | .ok _ => fail "pre-cancelled unknown activity produced a marker"
  expect (!(← wallTimeCalled.get))
    "pre-cancelled batch evaluated a fast path before shutdown"
  let racedShutdown ← Temporal.Cancellation.create
  let racedExecutor := LocalActivity.BatchExecutor.ofRegistry
    LocalActivity.Registry.empty (effects := {
      wallTime := pure (timestampMilliseconds 0)
      nowMilliseconds := do
        racedShutdown.cancel
        pure 0
    })
  match ← racedExecutor.execute racedShutdown workflowTime #[request "missing"] with
  | .error .shutdown => pure ()
  | .error error =>
      fail s!"shutdown during batch publication changed error: {repr error}"
  | .ok _ =>
      fail "shutdown during batch publication fabricated a completion"

private def testBatchFailureCancelsAndJoinsPeers : IO Unit := do
  let peerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let joined ← Std.Mutex.new false
  let failClock ← Std.Mutex.new false
  let registry ← register (handler := fun input _ cancellation => do
    if input == "peer" then
      peerEntered.resolve (some ())
      while !(← cancellation.isCancelled) do
        IO.sleep 0
      joined.atomically do set true
      pure (.ok input)
    else
      awaitSignal peerEntered
      failClock.atomically do set true
      pure (.ok input))
  let peer := {
    request with
    seq := 1
    activity_id := "local-activity-peer"
    arguments := (stringCodec.encode "peer").payloads
  }
  let failing := {
    request with
    seq := 2
    activity_id := "local-activity-failing"
    arguments := (stringCodec.encode "failing").payloads
  }
  let effects : LocalActivity.Effects := {
    nowMilliseconds := do
      if ← failClock.atomically get then
        throw (IO.userError "clock unavailable")
      pure 0
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun _ => IO.sleep 0
  }
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry
    (effects := effects)
  match ← executor.execute shutdown workflowTime #[peer, failing] with
  | .error .clockFailure => pure ()
  | .error error => fail s!"batch peer failure changed error: {repr error}"
  | .ok _ => fail "batch clock failure resumed with partial completions"
  expect (← joined.atomically get)
    "batch infrastructure failure returned before its peer was canceled and joined"

private def testBatchOwnerCancellationJoinsBodies : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let joined ← IO.mkRef false
  let registry ← register (handler := fun input _ cancellation => do
    entered.resolve (some ())
    while !(← cancellation.isCancelled) do
      IO.sleep 0
    joined.set true
    pure (.ok input))
  let some workflowTime :=
      Temporal.Workflow.Activation.WorkflowTimestamp.ofParts? 100 0
    | fail "test Workflow time was invalid"
  let shutdown ← Temporal.Cancellation.create
  let executor := LocalActivity.BatchExecutor.ofRegistry registry (effects := {
    nowMilliseconds := pure 0
    wallTime := pure (timestampMilliseconds 0)
    sleepMilliseconds := fun _ => IO.sleep 0
  })
  let owner ← IO.asTask
    (executor.execute shutdown workflowTime #[request]) Task.Priority.dedicated
  awaitSignal entered
  IO.cancel owner
  match ← IO.wait owner with
  | .error _ => pure ()
  | .ok _ => fail "cancelled batch owner returned normally"
  expect (← joined.get)
    "cancelled batch owner released before joining its Local Activity body"

def run : IO Unit := do
  testRegistryTypedSuccessAndNormalization
  testBoundaryFailuresAreTerminal
  testBoundedExponentialRetry
  testNextRetryDelayOverride
  testNonRetryableAndAttemptBounds
  testDurableBackoffCarriesCoreData
  testScheduleToStartDeadline
  testCoreOptionNormalization
  testStartToCloseCancelsAndJoins
  testScheduleToCloseUsesWallElapsedAndJoins
  testExpiredOriginalScheduleTimeSkipsBody
  testShutdownCancelsAndJoins
  testTimerFailureStillJoins
  testOtherInfrastructureFailures
  testHandlerExceptionIsStructured
  testAdmissionBoundsConcurrentBatches
  testAdmissionQueueCountsTowardScheduleToStart
  testRetryBackoffReleasesAdmission
  testRetryPreservesScheduleToStartOrigin
  testBatchRunsConcurrentlyInObservedOrder
  testQueuedCancellationSkipsExecution
  testBatchCompletionTimeUsesReportedAttemptRuntime
  testBatchTimeoutFreezesRuntimeBeforeCleanup
  testBatchScheduleCloseRetryUsesZeroRuntime
  testBatchDurableBackoffPrecedesFutureScheduleClose
  testBatchPreCancelledFastPath
  testBatchFailureCancelsAndJoinsPeers
  testBatchOwnerCancellationJoinsBodies
  IO.println "Temporal Local Activity worker tests passed"

end Temporal.Test.LocalActivityWorker

def main : IO Unit :=
  Temporal.Test.LocalActivityWorker.run
