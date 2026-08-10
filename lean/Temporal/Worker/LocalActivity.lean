import Coresdk.ActivityResult.activity_result
import Coresdk.WorkflowCommands.workflow_commands
import Std.Time.DateTime.Timestamp
import Temporal.Cancellation
import Temporal.Identifiers
import Temporal.Payloads
import Temporal.Workflow.LocalActivity

/-!
# Bounded Local Activity execution

This module is the worker-side trust boundary for Local Activities. A typed
registry decodes application inputs and encodes application results through
`Temporal.Payloads.Codec`; the executor owns one body task at a time and joins
that exact task before returning after completion, timeout, or shutdown.

Execution is deliberately synchronous with the Workflow Task in this first
stage. Short retries may run locally, while a longer retry is returned as a
durable backoff for the Workflow layer. There is no Local Activity queue or
long-Workflow-Task heartbeat owner here. Handlers must cooperate with the
supplied cancellation token: Lean tasks cannot safely preempt arbitrary code,
and timeout or shutdown ownership waits for the exact body task to exit.
The executor clock is millisecond-granular; positive sub-millisecond protobuf
durations round upward so a deadline is never observed prematurely.
-/

namespace Temporal.Worker.LocalActivity

abbrev Request := _root_.coresdk.workflow_commands.ScheduleLocalActivity
abbrev Completion := Temporal.Workflow.LocalActivity.Completion
abbrev ActivityExecutionResult :=
  _root_.coresdk.activity_result.ActivityExecutionResult
abbrev Payload := Temporal.Payloads.Payload
abbrev Payloads := Temporal.Payloads.Payloads
abbrev Failure := Temporal.Payloads.Failure
abbrev Duration := _root_.google.protobuf.Duration
abbrev Timestamp := _root_.google.protobuf.Timestamp
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev TimeoutType := _root_.temporal.api.enums.v1.TimeoutType

/-- Per-attempt information supplied to a typed Local Activity body. -/
structure Context where
  request : Request
  attempt : UInt32

/--
A Local Activity body receives cooperative cancellation and no heartbeat.
The body must observe cancellation; the executor joins it before returning.
-/
abbrev Handler (Input Output : Type) :=
  Input → Context → Temporal.Cancellation →
    IO (Except Temporal.Payloads.ActivityError Output)

private inductive AttemptResult where
  | succeeded (result : Payload)
  | failed (failure : Failure) (terminal : Bool := false)

private def applicationFailure
    (failureType detail : String) (nonRetryable : Bool := true) : Failure := {
  «message» := Temporal.Payloads.boundedFailureDetail detail
  failure_info := some (.application_failure_info {
    «type» := failureType
    non_retryable := nonRetryable
  })
}

private def codecFailure (failureType context : String) : Failure :=
  applicationFailure failureType
    ("Local Activity " ++ context ++ " did not satisfy its registered payload codec")

private structure Entry where
  name : String
  run : Context → Temporal.Cancellation → Array Payload → IO AttemptResult

/-- Registration failures are local configuration errors, not task failures. -/
inductive RegistrationError where
  | invalidName (name : String)
  | duplicateName (name : String)
deriving BEq, DecidableEq, Repr

/-- Type-erased entries whose construction remains guarded by typed codecs. -/
structure Registry where
  private entries : Array Entry := #[]

namespace Registry

def empty : Registry := {}

def names (registry : Registry) : Array String :=
  registry.entries.map (·.name)

private def find? (registry : Registry) (name : String) : Option Entry :=
  registry.entries.find? (·.name == name)

/-!
Register one safe, unique activity type. Type erasure happens only after the
input codec, body, and output codec have been captured in one closure.
-/
def register
    (registry : Registry)
    (name : String)
    (inputCodec : Temporal.Payloads.Codec Input)
    (outputCodec : Temporal.Payloads.Codec Output)
    (handler : Handler Input Output) : Except RegistrationError Registry := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    throw (.invalidName name)
  if (registry.find? name).isSome then
    throw (.duplicateName name)
  let run := fun context cancellation arguments => do
    let input ← match inputCodec.decode { payloads := arguments } with
      | .ok value => pure value
      | .error _ =>
          return .failed
            (codecFailure "LocalActivityInputDecodeError" "input") true
    match ← handler input context cancellation with
    | .error error =>
        pure (.failed (Temporal.Payloads.failureOfError error))
    | .ok output =>
        let encoded := outputCodec.encode output
        if encoded.payloads.size != 1 then
          return .failed
            (codecFailure "LocalActivityOutputEncodeError" "result") true
        let some result := encoded.payloads[0]?
          | return .failed
              (codecFailure "LocalActivityOutputEncodeError" "result") true
        pure (.succeeded result)
  pure { entries := registry.entries.push { name, run } }

end Registry

/-- Runtime bounds for one synchronous execution owner. -/
structure Config where
  /-- Hard local bound even when the wire retry policy has no maximum. -/
  maxAttempts : Nat := 100
  /-- Cancellation/deadline observation interval. -/
  pollIntervalMilliseconds : Nat := 10
  /-- Largest backoff slept inside this Workflow Task; larger values are durable. -/
  maxBackoffMilliseconds : Nat := 60_000

private def systemSleepMilliseconds (milliseconds : Nat) : IO Unit :=
  IO.sleep (UInt32.ofNat milliseconds)

private def systemWallTime : IO Timestamp := do
  let current ← Std.Time.Timestamp.now
  let totalNanoseconds := current.toNanosecondsSinceUnixEpoch.val
  pure {
    seconds := Int64.ofInt (totalNanoseconds.ediv 1_000_000_000)
    nanos := Int32.ofInt (totalNanoseconds.emod 1_000_000_000)
  }

/-- Replaceable clock and scheduling seams used by deterministic executor tests. -/
structure Effects where
  nowMilliseconds : IO Nat := IO.monoMsNow
  /-- Real UTC wall time is used only for durable marker timestamps. -/
  wallTime : IO Timestamp := systemWallTime
  sleepMilliseconds : Nat → IO Unit := systemSleepMilliseconds
  /--
  Marker completion time. There is deliberately no host-wall-clock fallback:
  the Worker adapter supplies Workflow Task start time plus monotonic runtime,
  matching SDK Core. Context-free executor use leaves this absent.
  -/
  completionTime : IO (Option Timestamp) := pure none
  /-- A deterministic admission hook; production starts immediately. -/
  beforeStart : UInt32 → IO Unit := fun _ => pure ()

/-- Executor control and machinery failures which must not become markers. -/
inductive Error where
  | shutdown
  | invalidConfiguration (detail : String)
  | invalidRequest (detail : String)
  | clockFailure
  | timerFailure
  | admissionFailure
  | spawnFailure
deriving BEq, DecidableEq, Repr

private structure ValidatedTimeouts where
  scheduleToClose : Option Nat
  scheduleToStart : Option Nat
  startToClose : Option Nat

private structure RetrySettings where
  initialInterval : Nat
  coefficient : Float
  maximumInterval : Nat
  maximumAttempts : Option Nat
  nonRetryableTypes : Array String

private structure ValidatedRequest where
  timeouts : ValidatedTimeouts
  retry : RetrySettings
  localRetryThreshold : Nat

private def maximumDurationMilliseconds : Nat :=
  315_576_000_000 * 1000 + 999

private def durationMilliseconds? (duration : Duration) : Option Nat := do
  if duration.seconds < 0 || duration.seconds > 315_576_000_000 ||
      duration.nanos < 0 || duration.nanos >= 1_000_000_000 then
    none
  else
    let seconds := duration.seconds.toInt.toNat
    let nanos := duration.nanos.toInt.toNat
    let milliseconds := seconds * 1000 + (nanos + 999_999) / 1_000_000
    some (min milliseconds maximumDurationMilliseconds)

private def validTimestamp (timestamp : Timestamp) : Bool :=
  -62_135_596_800 <= timestamp.seconds &&
    timestamp.seconds <= 253_402_300_799 &&
    0 <= timestamp.nanos && timestamp.nanos < 1_000_000_000

private def timestampNanoseconds (timestamp : Timestamp) : Int :=
  timestamp.seconds.toInt * 1_000_000_000 + timestamp.nanos.toInt

private def wallElapsedMilliseconds
    (original current : Timestamp) : Nat :=
  let nanoseconds := timestampNanoseconds current - timestampNanoseconds original
  if nanoseconds <= 0 then 0
  else (nanoseconds / 1_000_000).toNat

private def millisecondsDuration (milliseconds : Nat) : Duration := {
  seconds := Int64.ofInt (Int.ofNat (milliseconds / 1000))
  nanos := Int32.ofInt (Int.ofNat ((milliseconds % 1000) * 1_000_000))
}

private def parseDuration
    (name : String) (duration : Option Duration) : Except String (Option Nat) :=
  match duration with
  | none => pure none
  | some value =>
      match durationMilliseconds? value with
      | some milliseconds => pure (some milliseconds)
      | none => throw (name ++ " must be a canonical nonnegative protobuf duration")

private def parseRetryPolicy
    (policy? : Option RetryPolicy) : Except String RetrySettings := do
  let policy := policy?.getD {}
  -- SDK Core normalizes each malformed retry-policy field independently.
  -- Command-level timeout validation remains strict, but an invalid retry
  -- field must not turn the whole Local Activity into an application failure.
  let initial := policy.initial_interval.bind durationMilliseconds? |>.getD 1000
  let coefficient :=
    if policy.backoff_coefficient >= 1.0 then policy.backoff_coefficient else 2.0
  let multipliedMaximum := initial * 100
  let defaultMaximum :=
    if multipliedMaximum <= maximumDurationMilliseconds then
      multipliedMaximum
    else
      initial
  let requestedMaximum := policy.maximum_interval.bind durationMilliseconds?
    |>.getD defaultMaximum
  let maximum := max requestedMaximum initial
  let maximumAttempts :=
    if policy.maximum_attempts <= 0 then none
    else some policy.maximum_attempts.toInt.toNat
  pure {
    initialInterval := initial
    coefficient
    maximumInterval := maximum
    maximumAttempts
    nonRetryableTypes := policy.non_retryable_error_types
  }

private def validateRequest
    (request : Request) : Except String ValidatedRequest := do
  if request.seq == 0 then throw "sequence must be nonzero"
  unless Temporal.Identifiers.isSafeNonBlank request.activity_id do
    throw "activity ID must be safe and nonblank"
  unless Temporal.Identifiers.isSafeNonBlank request.activity_type do
    throw "activity type must be safe and nonblank"
  match request.original_schedule_time with
  | some timestamp =>
      unless validTimestamp timestamp do
        throw "original schedule time must be a canonical protobuf timestamp"
  | none => throw "original schedule time must be assigned before validation"
  let scheduleToClose ← parseDuration
    "schedule-to-close timeout" request.schedule_to_close_timeout
  let scheduleToStart ← parseDuration
    "schedule-to-start timeout" request.schedule_to_start_timeout
  let startToClose ← parseDuration
    "start-to-close timeout" request.start_to_close_timeout
  if scheduleToClose.isNone && startToClose.isNone then
    throw "schedule-to-close or start-to-close timeout is required"
  let scheduleToStart := match scheduleToClose, scheduleToStart with
    | some total, some start => some (min start total)
    | _, value => value
  let startToClose := match scheduleToClose, startToClose with
    | some total, some running => some (min running total)
    | _, value => value
  let retry ← parseRetryPolicy request.retry_policy
  let localRetryThreshold ←
    match ← parseDuration
      "local retry threshold" request.local_retry_threshold with
    | some milliseconds => pure milliseconds
    | none => pure 60_000
  pure {
    timeouts := { scheduleToClose, scheduleToStart, startToClose }
    retry
    localRetryThreshold
  }

private def timeoutFailure (timeoutType : TimeoutType) : Failure := {
  «message» := "Activity timed out"
  failure_info := some (.timeout_failure_info { timeout_type := timeoutType })
}

private def completedResult (result : Payload) : ActivityExecutionResult := {
  status := some (.completed { result := some result })
}

private def failedResult (failure : Failure) : ActivityExecutionResult := {
  status := some (.failed { failure := some failure })
}

private def now (effects : Effects) : IO (Except Error Nat) :=
  try
    pure (.ok (← effects.nowMilliseconds))
  catch _ =>
    pure (.error .clockFailure)

private def wallNow (effects : Effects) : IO (Except Error Timestamp) :=
  try
    let timestamp ← effects.wallTime
    unless validTimestamp timestamp do
      return .error .clockFailure
    pure (.ok timestamp)
  catch _ =>
    pure (.error .clockFailure)

private def sleep
    (effects : Effects) (milliseconds : Nat) : IO (Except Error Unit) :=
  try
    effects.sleepMilliseconds milliseconds
    pure (.ok ())
  catch _ =>
    pure (.error .timerFailure)

private def complete
    (effects : Effects)
    (request : Request)
    (attempt : UInt32)
    (result : ActivityExecutionResult)
    (backoff : Option Duration := none) : IO (Except Error Completion) :=
  try
    let completeTime ← effects.completionTime
    match completeTime with
    | some timestamp =>
        unless validTimestamp timestamp do
          return .error .clockFailure
    | none => pure ()
    pure (.ok {
      data := {
        seq := request.seq
        attempt
        activity_id := request.activity_id
        activity_type := request.activity_type
        complete_time := completeTime
        backoff
        original_schedule_time := request.original_schedule_time
      }
      result
    })
  catch _ =>
    pure (.error .clockFailure)

private def elapsed (startedAt current : Nat) : Nat :=
  current - startedAt

private def remaining? (startedAt duration current : Nat) : Option Nat :=
  let spent := elapsed startedAt current
  if spent >= duration then none else some (duration - spent)

private inductive WaitResult where
  | body (result : AttemptResult)
  | timedOut (timeoutType : TimeoutType)
  | canceled

private def joinBody
    (task : Task (Except IO.Error AttemptResult)) : IO AttemptResult := do
  match ← IO.wait task with
  | .ok result => pure result
  | .error _ =>
      pure (.failed
        (applicationFailure "LocalActivityHandlerException"
          "Local Activity body raised an IO exception") true)

private def cancelAndJoin
    (cancellation : Temporal.Cancellation)
    (task : Task (Except IO.Error AttemptResult)) : IO Unit := do
  cancellation.cancel
  IO.cancel task
  discard <| joinBody task

private partial def waitForBody
    (effects : Effects)
    (shutdown cancellation : Temporal.Cancellation)
    (task : Task (Except IO.Error AttemptResult))
    (scheduledAt startedAt : Nat)
    (timeouts : ValidatedTimeouts)
    (pollMilliseconds : Nat) : IO (Except Error WaitResult) := do
  if ← IO.hasFinished task then
    return .ok (.body (← joinBody task))
  if ← shutdown.isCancelled then
    cancelAndJoin cancellation task
    return .ok .canceled
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error =>
        cancelAndJoin cancellation task
        return .error error
  match timeouts.scheduleToClose with
  | some duration =>
      if (remaining? scheduledAt duration current).isNone then
        cancelAndJoin cancellation task
        return .ok (.timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE)
  | none => pure ()
  match timeouts.startToClose with
  | some duration =>
      if (remaining? startedAt duration current).isNone then
        cancelAndJoin cancellation task
        return .ok (.timedOut .TIMEOUT_TYPE_START_TO_CLOSE)
  | none => pure ()
  let totalRemaining := timeouts.scheduleToClose.bind fun duration =>
    remaining? scheduledAt duration current
  let runningRemaining := timeouts.startToClose.bind fun duration =>
    remaining? startedAt duration current
  let delay := min pollMilliseconds <|
    match totalRemaining, runningRemaining with
    | some total, some running => min total running
    | some total, none => total
    | none, some running => running
    | none, none => pollMilliseconds
  match ← sleep effects delay with
  | .ok () =>
      waitForBody effects shutdown cancellation task scheduledAt startedAt
        timeouts pollMilliseconds
  | .error error =>
      cancelAndJoin cancellation task
      pure (.error error)

private def failureApplicationInfo?
    (failure : Failure) : Option _root_.temporal.api.failure.v1.ApplicationFailureInfo :=
  match failure.failure_info with
  | some (.application_failure_info info) => some info
  | _ => none

private def isNonRetryable
    (settings : RetrySettings) (failure : Failure) : Bool :=
  match failureApplicationInfo? failure with
  | none => false
  | some info =>
      info.non_retryable || settings.nonRetryableTypes.any fun candidate =>
        candidate.toLower == info.«type».toLower

private def retryOverride? (failure : Failure) : Option Duration := do
  let info ← failureApplicationInfo? failure
  info.next_retry_delay

private def policyRetryDelay
    (settings : RetrySettings) (attempt : UInt32) : Nat :=
  let cap := settings.maximumInterval
  let exponent := attempt.toNat - 1
  let product := settings.initialInterval.toFloat *
    settings.coefficient.pow exponent.toFloat
  if !product.isFinite || product >= cap.toFloat then cap
  else product.floor.toUInt64.toNat

private def retryDelay
    (failure : Failure)
    (defaultDelay : Nat) : Nat :=
  match retryOverride? failure with
  | none => defaultDelay
  | some duration =>
      match durationMilliseconds? duration with
      | none => defaultDelay
      | some milliseconds => milliseconds

private def policyAttemptsExhausted
    (settings : RetrySettings)
    (attempt : UInt32) : Bool :=
  attempt.toNat == 4_294_967_295 ||
    match settings.maximumAttempts with
    | none => false
    | some maximum => attempt.toNat >= maximum

private inductive DelayResult where
  | elapsed
  | canceled
  | scheduleTimedOut

private partial def waitForRetry
    (effects : Effects)
    (shutdown : Temporal.Cancellation)
    (scheduledAt : Nat)
    (scheduleToClose : Option Nat)
    (remainingDelay pollMilliseconds : Nat) : IO (Except Error DelayResult) := do
  if remainingDelay == 0 then return .ok .elapsed
  if ← shutdown.isCancelled then return .ok .canceled
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  let totalRemaining := scheduleToClose.bind fun duration =>
    remaining? scheduledAt duration current
  match scheduleToClose, totalRemaining with
  | some _, none => return .ok .scheduleTimedOut
  | _, _ => pure ()
  let delay := min remainingDelay <| min pollMilliseconds <|
    totalRemaining.getD pollMilliseconds
  match ← sleep effects delay with
  | .error error => pure (.error error)
  | .ok () =>
      waitForRetry effects shutdown scheduledAt scheduleToClose
        (remainingDelay - delay) pollMilliseconds

private def configError? (config : Config) : Option Error :=
  if config.maxAttempts == 0 then
    some (.invalidConfiguration "maxAttempts must be positive")
  else if config.pollIntervalMilliseconds == 0 ||
      config.pollIntervalMilliseconds > 4_294_967_295 then
    some (.invalidConfiguration
      "pollIntervalMilliseconds must fit a positive UInt32")
  else if config.maxBackoffMilliseconds == 0 then
    some (.invalidConfiguration "maxBackoffMilliseconds must be positive")
  else if config.maxBackoffMilliseconds > 4_294_967_295 then
    some (.invalidConfiguration "maxBackoffMilliseconds must fit a UInt32")
  else
    none

private def terminalFailure
    (effects : Effects) (request : Request) (attempt : UInt32)
    (failure : Failure) : IO (Except Error Completion) :=
  complete effects request attempt (failedResult failure)

mutual

private partial def executeAttempts
    (entry : Entry)
    (shutdown : Temporal.Cancellation)
    (request : Request)
    (validated : ValidatedRequest)
    (config : Config)
    (effects : Effects)
    (scheduledAt : Nat)
    (attempt : UInt32)
    (executed : Nat) : IO (Except Error Completion) := do
  if ← shutdown.isCancelled then
    return .error .shutdown
  let attemptScheduledAt ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  try
    effects.beforeStart attempt
  catch _ =>
    return .error .admissionFailure
  let admissionTime ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  if ← shutdown.isCancelled then
    return .error .shutdown
  match validated.timeouts.scheduleToClose with
  | some duration =>
      if (remaining? scheduledAt duration admissionTime).isNone then
        return ← complete effects request attempt
          (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | none => pure ()
  match validated.timeouts.scheduleToStart with
  | some duration =>
      if elapsed attemptScheduledAt admissionTime > duration then
        return ← complete effects request attempt
          (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_START))
  | none => pure ()
  let contextRequest := { request with attempt }
  let context : Context := { request := contextRequest, attempt }
  let allocated : Except IO.Error
      (Temporal.Cancellation × Task (Except IO.Error AttemptResult)) ← try
    let cancellation ← Temporal.Cancellation.create
    let task ← IO.asTask
      (entry.run context cancellation request.arguments) Task.Priority.dedicated
    pure (Except.ok (cancellation, task))
  catch error =>
    pure (Except.error error)
  let (cancellation, task) ← match allocated with
    | Except.ok owned => pure owned
    | Except.error _ => return .error .spawnFailure
  let waitResult ← waitForBody effects shutdown cancellation task scheduledAt
    admissionTime validated.timeouts config.pollIntervalMilliseconds
  let result ← match waitResult with
    | .ok value => pure value
    | .error error => return .error error
  if ← shutdown.isCancelled then
    return .error .shutdown
  match result with
  | .canceled => pure (.error .shutdown)
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE =>
      complete effects request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_START =>
      complete effects request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_START))
  | .timedOut timeoutType =>
      let failure := timeoutFailure timeoutType
      let executed := executed + 1
      if policyAttemptsExhausted validated.retry attempt then
        complete effects request attempt (failedResult failure)
      else
        retryOrBackoff entry shutdown request validated config effects
          scheduledAt attempt executed failure
          (executed >= config.maxAttempts)
  | .body (.succeeded result) =>
      complete effects request attempt (completedResult result)
  | .body (.failed failure terminal) =>
      let executed := executed + 1
      if terminal || isNonRetryable validated.retry failure ||
          policyAttemptsExhausted validated.retry attempt then
        terminalFailure effects request attempt failure
      else
        retryOrBackoff entry shutdown request validated config effects
          scheduledAt attempt executed failure
          (executed >= config.maxAttempts)

private partial def retryOrBackoff
    (entry : Entry)
    (shutdown : Temporal.Cancellation)
    (request : Request)
    (validated : ValidatedRequest)
    (config : Config)
    (effects : Effects)
    (scheduledAt : Nat)
    (attempt : UInt32)
    (executed : Nat)
    (failure : Failure)
    (forceDurable : Bool := false) : IO (Except Error Completion) := do
  if ← shutdown.isCancelled then
    return .error .shutdown
  let delay := retryDelay failure
    (policyRetryDelay validated.retry attempt)
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  match validated.timeouts.scheduleToClose with
  | some duration =>
      let some remaining := remaining? scheduledAt duration current
        | return ← complete effects request attempt
            (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
      if delay >= remaining then
        return ← complete effects request attempt
          (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | none => pure ()
  if forceDurable || delay > validated.localRetryThreshold ||
      delay > config.maxBackoffMilliseconds then
    return ← complete effects request attempt (failedResult failure)
      (some (millisecondsDuration delay))
  match ← waitForRetry effects shutdown scheduledAt
      validated.timeouts.scheduleToClose delay
      config.pollIntervalMilliseconds with
  | .error error => pure (.error error)
  | .ok .canceled => pure (.error .shutdown)
  | .ok .scheduleTimedOut =>
      complete effects request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .ok .elapsed =>
      executeAttempts entry shutdown request validated config effects
        scheduledAt (attempt + 1) executed

end

/-!
Execute one Local Activity request. Lookup, codec, body, and application
errors are represented by terminal `Completion` values. Invalid command data,
Worker shutdown, and failures of the executor's clock, timer, admission hook,
or task allocation escape through `Error`; none may be persisted as an
activity result marker.
-/
def execute
    (registry : Registry)
    (shutdown : Temporal.Cancellation)
    (request : Request)
    (config : Config := {})
    (effects : Effects := {}) : IO (Except Error Completion) := do
  if let some error := configError? config then
    return .error error
  let wallTime ← match ← wallNow effects with
    | .ok value => pure value
    | .error error => return .error error
  let attempt := if request.attempt == 0 then 1 else request.attempt
  let originalScheduleTime := match request.original_schedule_time with
    | some value => some value
    | none => some wallTime
  let request := {
    request with
      attempt
      original_schedule_time := originalScheduleTime
  }
  let validated ← match validateRequest request with
    | .ok value => pure value
    | .error detail => return .error (.invalidRequest detail)
  let originalScheduleTime := request.original_schedule_time.getD wallTime
  let wallElapsed := wallElapsedMilliseconds originalScheduleTime wallTime
  let validated ← match validated.timeouts.scheduleToClose with
    | none => pure validated
    | some total =>
        if wallElapsed >= total then
          return ← complete effects request attempt
            (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
        pure {
          validated with timeouts := {
            validated.timeouts with scheduleToClose := some (total - wallElapsed)
          }
        }
  let some entry := registry.find? request.activity_type
    | return ← complete effects request attempt
        (failedResult (applicationFailure "LocalActivityNotRegistered"
          ("No Local Activity is registered as " ++ request.activity_type)))
  let scheduledAt ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  executeAttempts entry shutdown request validated config effects
    scheduledAt attempt 0

end Temporal.Worker.LocalActivity
