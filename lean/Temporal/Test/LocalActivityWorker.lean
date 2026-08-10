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

private def completionFailure?
    (completion : LocalActivity.Completion) : Option LocalActivity.Failure :=
  match completion.result.status with
  | some (.failed result) => result.failure
  | some (.cancelled result) => result.failure
  | _ => none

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
  IO.println "Temporal Local Activity worker tests passed"

end Temporal.Test.LocalActivityWorker

def main : IO Unit :=
  Temporal.Test.LocalActivityWorker.run
