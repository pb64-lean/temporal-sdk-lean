import Coresdk.ActivityResult.activity_result
import Coresdk.WorkflowCommands.workflow_commands
import Std.Sync.Mutex
import Std.Time.DateTime.Timestamp
import Temporal.Cancellation
import Temporal.Identifiers
import Temporal.Payloads
import Temporal.Worker.LocalActivityAdmission
import Temporal.Workflow.Activation
import Temporal.Workflow.LocalActivity

/-!
# Local Activity execution

This module is the worker-side trust boundary for Local Activities. A typed
registry decodes application inputs and encodes application results through
`Temporal.Payloads.Codec`; each execution owns one body task and joins that
exact task before returning after completion, timeout, or shutdown. A Workflow
Task batch may own several such executions concurrently.

Execution is currently synchronous with the Workflow Task. Short retries may
run locally, while a longer retry is returned as a durable backoff for the
Workflow layer. The Runtime supplies one FIFO admission owner shared by normal
and sticky Workflow pollers; its permit is held only by a physical attempt, so
queueing counts toward Schedule-to-Start and retry backoff releases capacity.
Cancellation before Worker handoff is represented as distinct batch work and
produces a Core-compatible marker without admitting or running a body.
There is not yet a long-Workflow-Task heartbeat owner. Handlers must cooperate
with the supplied cancellation token: Lean tasks cannot safely preempt
arbitrary code, and timeout or shutdown ownership waits for the exact body
task to exit.
The executor clock is millisecond-granular; positive sub-millisecond protobuf
durations round upward so a deadline is never observed prematurely.
-/

namespace Temporal.Worker.LocalActivity

abbrev Request := _root_.coresdk.workflow_commands.ScheduleLocalActivity
abbrev Work := Temporal.Workflow.LocalActivity.Work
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
  /-- A deterministic post-permit start hook used by executor tests. -/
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
  | batchTaskFailure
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

private def canceledResult : ActivityExecutionResult := {
  status := some (.cancelled {
    failure := some {
      «message» := "Activity cancelled"
      failure_info := some (.canceled_failure_info {})
    }
  })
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

private structure ExecutionOrigin where
  wallTime : Timestamp
  scheduledAt : Nat

private def captureExecutionOrigin
    (effects : Effects) : IO (Except Error ExecutionOrigin) := do
  let wallTime ← match ← wallNow effects with
    | .ok value => pure value
    | .error error => return .error error
  let scheduledAt ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  pure (.ok { wallTime, scheduledAt })

private def sleep
    (effects : Effects) (milliseconds : Nat) : IO (Except Error Unit) :=
  try
    effects.sleepMilliseconds milliseconds
    pure (.ok ())
  catch _ =>
    pure (.error .timerFailure)

private def timestampAfterMilliseconds
    (base : Temporal.Workflow.Activation.WorkflowTimestamp)
    (milliseconds : Nat) : Option Timestamp := do
  let wholeSeconds := Int.ofNat (milliseconds / 1000)
  let addedNanos := Int.ofNat ((milliseconds % 1000) * 1_000_000)
  let nanos := base.nanos.toInt + addedNanos
  let carry := nanos / 1_000_000_000
  let normalizedNanos := nanos % 1_000_000_000
  let seconds := base.seconds.toInt + wholeSeconds + carry
  if seconds < Temporal.Workflow.Activation.WorkflowTimestamp.minimumSeconds.toInt ||
      seconds > Temporal.Workflow.Activation.WorkflowTimestamp.maximumSeconds.toInt then
    none
  else
    some {
      seconds := Int64.ofInt seconds
      nanos := Int32.ofInt normalizedNanos
    }

private def completionEffectsAt
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (elapsed : Nat) : Effects :=
  match workflowTime with
  | none => effects
  | some workflowTime => {
      effects with
      completionTime := do
        let some timestamp := timestampAfterMilliseconds workflowTime elapsed
          | throw (IO.userError "Local Activity completion time overflowed")
        pure (some timestamp)
    }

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

/--
Resolve a Workflow-requested cancellation that still owns its request in the
deterministic queue. The Worker supplies the one wall-clock origin needed by
the durable marker, but deliberately performs no registry lookup, admission,
or handler execution.

Wait-for-completion cancellation is already confirmed at this boundary, so it
uses the Workflow Task time. Try-cancel and abandon are Core-compatible
no-wait resolutions and therefore do not advance Workflow time.
-/
private def cancelBeforeStart
    (effects : Effects)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : ExecutionOrigin)
    (request : Request) : IO (Except Error Completion) := do
  let attempt := if request.attempt == 0 then 1 else request.attempt
  let request := {
    request with
      attempt
      original_schedule_time := match request.original_schedule_time with
        | some value => some value
        | none => some origin.wallTime
  }
  match validateRequest request with
  | .error detail => pure (.error (.invalidRequest detail))
  | .ok _ =>
      let completionEffects :=
        if request.cancellation_type == .WAIT_CANCELLATION_COMPLETED then
          completionEffectsAt effects (some workflowTime) 0
        else
          { effects with completionTime := pure none }
      complete completionEffects request attempt canceledResult

private def elapsed (startedAt current : Nat) : Nat :=
  current - startedAt

private def remaining? (startedAt duration current : Nat) : Option Nat :=
  let spent := elapsed startedAt current
  if spent >= duration then none else some (duration - spent)

private inductive WaitResult where
  | body (result : AttemptResult) (runtimeMilliseconds : Nat)
  | timedOut (timeoutType : TimeoutType) (runtimeMilliseconds : Nat)
  | canceled

private inductive AttemptDispatch where
  | completed (completion : Completion)
  | waited (result : WaitResult)

private def admissionError
    (error : Temporal.Worker.LocalActivityAdmission.Error) : Error :=
  match error with
  | .closed | .cancelled => .shutdown
  | _ => .admissionFailure

private def acquireAttemptLease
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation) :
    IO (Except Error
      (Option Temporal.Worker.LocalActivityAdmission.Lease)) := do
  let some admission := admission | return .ok none
  match ← admission.acquire shutdown batchAbort with
  | .ok lease => pure (.ok (some lease))
  | .error error => pure (.error (admissionError error))

/-- Run one admitted attempt and release its exact lease on every exit path. -/
private def withAttemptLease
    (lease : Option Temporal.Worker.LocalActivityAdmission.Lease)
    (action : IO (Except Error α)) : IO (Except Error α) := do
  let some lease := lease | return ← action
  let releaseFailed ← IO.mkRef false
  let result ←
    try
      action
    finally
      try
        match ← lease.release with
        | .ok () => pure ()
        | .error _ => releaseFailed.set true
      catch _ =>
        releaseFailed.set true
  if ← releaseFailed.get then
    pure (.error .admissionFailure)
  else
    pure result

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

private def cancellationRequested
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation) : IO Bool := do
  if ← shutdown.isCancelled then
    pure true
  else
    match batchAbort with
    | some cancellation => cancellation.isCancelled
    | none => pure false

private partial def waitForBody
    (effects : Effects)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (cancellation : Temporal.Cancellation)
    (task : Task (Except IO.Error AttemptResult))
    (scheduledAt startedAt : Nat)
    (timeouts : ValidatedTimeouts)
    (pollMilliseconds : Nat) : IO (Except Error WaitResult) := do
  if ← IO.hasFinished task then
    let current ← match ← now effects with
      | .ok value => pure value
      | .error error =>
          discard <| joinBody task
          return .error error
    if current < startedAt then
      discard <| joinBody task
      return .error .clockFailure
    return .ok (.body (← joinBody task) (elapsed startedAt current))
  if ← cancellationRequested shutdown batchAbort then
    cancelAndJoin cancellation task
    return .ok .canceled
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error =>
        cancelAndJoin cancellation task
        return .error error
  if current < scheduledAt || current < startedAt then
    cancelAndJoin cancellation task
    return .error .clockFailure
  match timeouts.scheduleToClose with
  | some duration =>
      if (remaining? scheduledAt duration current).isNone then
        cancelAndJoin cancellation task
        return .ok (.timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE 0)
  | none => pure ()
  match timeouts.startToClose with
  | some duration =>
      if (remaining? startedAt duration current).isNone then
        let runtime := elapsed startedAt current
        cancelAndJoin cancellation task
        return .ok (.timedOut .TIMEOUT_TYPE_START_TO_CLOSE runtime)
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
      waitForBody effects shutdown batchAbort cancellation task scheduledAt
        startedAt timeouts pollMilliseconds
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
    (batchAbort : Option Temporal.Cancellation)
    (scheduledAt : Nat)
    (scheduleToClose : Option Nat)
    (remainingDelay pollMilliseconds : Nat) : IO (Except Error DelayResult) := do
  if remainingDelay == 0 then return .ok .elapsed
  if ← cancellationRequested shutdown batchAbort then return .ok .canceled
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  if current < scheduledAt then
    return .error .clockFailure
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
      waitForRetry effects shutdown batchAbort scheduledAt scheduleToClose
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
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (request : Request)
    (validated : ValidatedRequest)
    (config : Config)
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (scheduledAt : Nat)
    (attempt : UInt32)
    (executed : Nat) : IO (Except Error Completion) := do
  if ← cancellationRequested shutdown batchAbort then
    return .error .shutdown
  let attemptScheduledAt := scheduledAt
  let lease ← match ← acquireAttemptLease admission shutdown batchAbort with
    | .ok lease => pure lease
    | .error error => return .error error
  let dispatch ← match ← withAttemptLease lease do
      try
        effects.beforeStart attempt
      catch _ =>
        return .error .admissionFailure
      let admissionTime ← match ← now effects with
        | .ok value => pure value
        | .error error => return .error error
      if admissionTime < scheduledAt || admissionTime < attemptScheduledAt then
        return .error .clockFailure
      if ← cancellationRequested shutdown batchAbort then
        return .error .shutdown
      match validated.timeouts.scheduleToClose with
      | some duration =>
          if (remaining? scheduledAt duration admissionTime).isNone then
            return (← complete (completionEffectsAt effects workflowTime 0)
              request attempt
              (failedResult
                (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))).map
                  AttemptDispatch.completed
      | none => pure ()
      match validated.timeouts.scheduleToStart with
      | some duration =>
          if elapsed attemptScheduledAt admissionTime > duration then
            return (← complete (completionEffectsAt effects workflowTime
              (elapsed attemptScheduledAt admissionTime)) request attempt
              (failedResult
                (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_START))).map
                  AttemptDispatch.completed
      | none => pure ()
      let contextRequest := { request with attempt }
      let context : Context := { request := contextRequest, attempt }
      let allocated : Except IO.Error
          (Temporal.Cancellation × Task (Except IO.Error AttemptResult)) ← try
        let cancellation ← Temporal.Cancellation.create
        let task ← IO.asTask
          (entry.run context cancellation request.arguments)
            Task.Priority.dedicated
        pure (Except.ok (cancellation, task))
      catch error =>
        pure (Except.error error)
      let (cancellation, task) ← match allocated with
        | Except.ok owned => pure owned
        | Except.error _ => return .error .spawnFailure
      match ← waitForBody effects shutdown batchAbort cancellation task
          scheduledAt admissionTime validated.timeouts
          config.pollIntervalMilliseconds with
      | .ok result => pure (.ok (.waited result))
      | .error error => pure (.error error) with
    | .ok dispatch => pure dispatch
    | .error error => return .error error
  let result ← match dispatch with
  | .completed completion => return .ok completion
  | .waited result => pure result
  if ← cancellationRequested shutdown batchAbort then
    return .error .shutdown
  match result with
  | .canceled => pure (.error .shutdown)
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE _ =>
      complete (completionEffectsAt effects workflowTime 0) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_START runtime =>
      complete (completionEffectsAt effects workflowTime runtime) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_START))
  | .timedOut timeoutType runtime =>
      let failure := timeoutFailure timeoutType
      let attemptEffects := completionEffectsAt effects workflowTime runtime
      let executed := executed + 1
      if policyAttemptsExhausted validated.retry attempt then
        complete attemptEffects request attempt (failedResult failure)
      else
        retryOrBackoff entry admission shutdown batchAbort request validated config effects
          workflowTime attemptEffects scheduledAt attempt executed failure
          (executed >= config.maxAttempts)
  | .body (.succeeded result) runtime =>
      complete (completionEffectsAt effects workflowTime runtime) request attempt
        (completedResult result)
  | .body (.failed failure terminal) runtime =>
      let attemptEffects := completionEffectsAt effects workflowTime runtime
      let executed := executed + 1
      if terminal || isNonRetryable validated.retry failure ||
          policyAttemptsExhausted validated.retry attempt then
        terminalFailure attemptEffects request attempt failure
      else
        retryOrBackoff entry admission shutdown batchAbort request validated config effects
          workflowTime attemptEffects scheduledAt attempt executed failure
          (executed >= config.maxAttempts)

private partial def retryOrBackoff
    (entry : Entry)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (request : Request)
    (validated : ValidatedRequest)
    (config : Config)
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (attemptEffects : Effects)
    (scheduledAt : Nat)
    (attempt : UInt32)
    (executed : Nat)
    (failure : Failure)
    (forceDurable : Bool := false) : IO (Except Error Completion) := do
  if ← cancellationRequested shutdown batchAbort then
    return .error .shutdown
  let delay := retryDelay failure
    (policyRetryDelay validated.retry attempt)
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  if current < scheduledAt then
    return .error .clockFailure
  match validated.timeouts.scheduleToClose with
  | some duration =>
      let some _ := remaining? scheduledAt duration current
        | return ← complete (completionEffectsAt effects workflowTime 0)
            request attempt
            (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | none => pure ()
  if forceDurable || delay > validated.localRetryThreshold ||
      delay > config.maxBackoffMilliseconds then
    return ← complete attemptEffects request attempt (failedResult failure)
      (some (millisecondsDuration delay))
  match ← waitForRetry effects shutdown batchAbort scheduledAt
      validated.timeouts.scheduleToClose delay
      config.pollIntervalMilliseconds with
  | .error error => pure (.error error)
  | .ok .canceled => pure (.error .shutdown)
  | .ok .scheduleTimedOut =>
      complete (completionEffectsAt effects workflowTime 0) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .ok .elapsed =>
      executeAttempts entry admission shutdown batchAbort request validated config
        effects workflowTime scheduledAt (attempt + 1) executed

end

/-!
Execute one Local Activity request. Lookup, codec, body, and application
errors are represented by terminal `Completion` values. Invalid command data,
Worker shutdown, and failures of the executor's clock, timer, admission hook,
or task allocation escape through `Error`; none may be persisted as an
activity result marker.
-/
private def executeWithWorkflowTime
    (registry : Registry)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (request : Request)
    (config : Config)
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : Option ExecutionOrigin := none) :
    IO (Except Error Completion) := do
  if ← cancellationRequested shutdown batchAbort then
    return .error .shutdown
  if let some error := configError? config then
    return .error error
  let origin ← match origin with
    | some origin => pure origin
    | none =>
        match ← captureExecutionOrigin effects with
        | .ok origin => pure origin
        | .error error => return .error error
  let wallTime := origin.wallTime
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
          return ← complete (completionEffectsAt effects workflowTime 0)
            request attempt
            (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
        pure {
          validated with timeouts := {
            validated.timeouts with scheduleToClose := some (total - wallElapsed)
          }
        }
  let some entry := registry.find? request.activity_type
    | return ← complete (completionEffectsAt effects workflowTime 0)
        request attempt
        (failedResult (applicationFailure "LocalActivityNotRegistered"
          ("No Local Activity is registered as " ++ request.activity_type)))
  let scheduledAt := origin.scheduledAt
  executeAttempts entry admission shutdown batchAbort request validated config
    effects workflowTime scheduledAt attempt 0

def execute
    (registry : Registry)
    (shutdown : Temporal.Cancellation)
    (request : Request)
    (config : Config := {})
    (effects : Effects := {}) : IO (Except Error Completion) :=
  executeWithWorkflowTime registry none shutdown none request config effects none

/-!
## Concurrent Workflow Task batches

The Workflow Engine exposes every runnable Local Activity in one suspension.
This owner starts the whole suspension concurrently, joins every exact task,
and returns completions in the order in which executions publish their
results. That order is durable because it becomes marker-command order.
-/

private inductive BatchOutcome where
  | completed (completion : Completion)
  | failed (error : Error)

private structure OwnedBatchTask where
  gate : IO.Promise (Option Unit)
  settled : Temporal.Cancellation
  task : Task (Except IO.Error Unit)
  settlementTask : Task Unit

/--
Worker-owned execution for one complete Local Activity suspension. Capturing
the typed registry here keeps Workflow registration type-erased without
weakening Local Activity payload validation.
-/
structure BatchExecutor where
  private mk ::
  private runBatch :
    Option Temporal.Worker.LocalActivityAdmission.Admission →
      Temporal.Cancellation →
      Temporal.Workflow.Activation.WorkflowTimestamp →
      Array Work → IO (Except Error (Array Completion))

namespace BatchExecutor

private def checkOwnerCancellation : IO Unit := do
  if ← IO.checkCanceled then
    throw (IO.userError "Local Activity batch owner was cancelled")

private def ownerCancellationPollMilliseconds : Nat := 25

/-- Block without occupying a scheduler worker while retaining `IO.cancel`. -/
private partial def waitOwnedTask
    (owned : OwnedBatchTask) : IO (Except IO.Error Unit) := do
  checkOwnerCancellation
  if ← IO.hasFinished owned.task then
    return owned.task.get
  let poll ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat
    ownerCancellationPollMilliseconds)).block
  discard <| (Std.Async.Selectable.one #[
    Std.Async.Selectable.case owned.settled.selector fun _ => pure (),
    Std.Async.Selectable.case poll.selector fun _ => pure ()
  ]).block
  waitOwnedTask owned

private def executeBatchRequest
    (registry : Registry)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (config : Config)
    (effects : Effects)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : ExecutionOrigin)
    (request : Request)
    (outcomes : Std.Mutex (Array BatchOutcome))
    (batchAbort : Temporal.Cancellation) : IO Unit := do
  let result : Except Error Completion ← try
    executeWithWorkflowTime registry admission shutdown (some batchAbort) request
      config effects (some workflowTime) (some origin)
  catch _ =>
    pure (.error .batchTaskFailure)
  let outcome := match result with
    | .ok completion => BatchOutcome.completed completion
    | .error error => BatchOutcome.failed error
  outcomes.atomically do
    modify (·.push outcome)
  match result with
  | .error _ => batchAbort.cancel
  | .ok _ => pure ()

private def executeOwnedBatch
    (registry : Registry)
    (config : Config)
    (effects : Effects)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (work : Array Work) : IO (Except Error (Array Completion)) := do
  if work.isEmpty then
    return Except.ok #[]
  if ← cancellationRequested shutdown none then
    return .error .shutdown
  if let some error := configError? config then
    return .error error
  let origin ← match ← captureExecutionOrigin effects with
    | .ok origin => pure origin
    | .error error => return .error error
  -- Pre-dispatch cancellations are already ordered deterministically before
  -- this effect boundary. Materialize them in that action order before
  -- launching any executable request, matching marker-command precedence.
  let mut immediate : Array BatchOutcome := #[]
  let mut requests : Array Request := #[]
  for item in work do
    match item with
    | .execute request => requests := requests.push request
    | .cancelBeforeStart request =>
        match ← cancelBeforeStart effects workflowTime origin request with
        | .ok completion =>
            immediate := immediate.push (.completed completion)
        | .error error => return .error error
  let batchAbort ← Temporal.Cancellation.create
  let outcomes ← Std.Mutex.new immediate
  let tasks ← IO.mkRef (#[] : Array OwnedBatchTask)
  let mut allocationFailure := false
  try
    for request in requests do
      if !allocationFailure then
        checkOwnerCancellation
        let allocated : Except IO.Error
            OwnedBatchTask ← try
          let gate : IO.Promise (Option Unit) ← IO.Promise.new
          let settled ← Temporal.Cancellation.create
          let gateResult := gate.result?
          let action : IO Unit := do
            let some (some ()) ← IO.wait gateResult
              | return ()
            try
              executeBatchRequest registry admission config effects shutdown
                workflowTime origin request outcomes batchAbort
            catch _ =>
              outcomes.atomically do
                modify (·.push (.failed .batchTaskFailure))
              batchAbort.cancel
          let task ← IO.asTask action Task.Priority.default
          -- Publish only from a continuation of the terminal task state. A
          -- signal in `action`'s finalizer would become sticky just before the
          -- task itself settles and could starve that last scheduler step.
          let settlementTask ← BaseIO.mapTask
            (prio := Task.Priority.default) (sync := false)
            (fun _ => settled.cancel) task
          pure (Except.ok { gate, settled, task, settlementTask })
        catch error =>
          pure (Except.error error)
        match allocated with
        | .ok owned =>
            tasks.modify (·.push owned)
            owned.gate.resolve (some ())
        | .error _ =>
            allocationFailure := true
            batchAbort.cancel
    let mut taskFailure := false
    for owned in ← tasks.get do
      match ← waitOwnedTask owned with
      | .ok () => pure ()
      | .error _ => taskFailure := true
    if allocationFailure then
      return .error .spawnFailure
    if taskFailure then
      return .error .batchTaskFailure
    let observed ← outcomes.atomically get
    let mut completions : Array Completion := #[]
    for outcome in observed do
      match outcome with
      | .completed completion => completions := completions.push completion
      | .failed error => return .error error
    if completions.size != work.size then
      return .error .batchTaskFailure
    pure (.ok completions)
  finally
    -- The batch owns every admitted outer task, even if its own caller is
    -- interrupted while tasks are still being allocated or joined. Let each
    -- outer task observe the shared abort so it can cancel and join its exact
    -- body before this owner releases the task handle.
    batchAbort.cancel
    let ownedTasks ← tasks.get
    for owned in ownedTasks do
      owned.gate.resolve (some ())
    for owned in ownedTasks do
      discard <| IO.wait owned.task
      discard <| IO.wait owned.settlementTask

/-- Build a concurrent batch owner over one typed Local Activity registry. -/
def ofRegistry
    (registry : Registry)
    (config : Config := {})
    (effects : Effects := {}) : BatchExecutor :=
  .mk (executeOwnedBatch registry config effects)

/-- Execute Engine-owned Local Activity work, including queued cancellation. -/
def executeWork
    (executor : BatchExecutor)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (work : Array Work) : IO (Except Error (Array Completion)) :=
  executor.runBatch none shutdown workflowTime work

/-- Execute one exact Engine suspension under the Worker's shutdown owner. -/
def execute
    (executor : BatchExecutor)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (requests : Array Request) : IO (Except Error (Array Completion)) :=
  executeWork executor shutdown workflowTime
    (requests.map Temporal.Workflow.LocalActivity.Work.execute)

/--
Execute Engine-owned Local Activity work through the Worker-lifetime admission
owner. Cancellation-before-start items never acquire from that owner.
-/
def executeWithAdmissionWork
    (executor : BatchExecutor)
    (admission : Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (work : Array Work) : IO (Except Error (Array Completion)) :=
  executor.runBatch (some admission) shutdown workflowTime work

/--
Execute one suspension through the Worker-lifetime Local Activity attempt
admission shared by every normal and sticky Workflow poller.
-/
def executeWithAdmission
    (executor : BatchExecutor)
    (admission : Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (requests : Array Request) : IO (Except Error (Array Completion)) :=
  executeWithAdmissionWork executor admission shutdown workflowTime
    (requests.map Temporal.Workflow.LocalActivity.Work.execute)

end BatchExecutor

end Temporal.Worker.LocalActivity
