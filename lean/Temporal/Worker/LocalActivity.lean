import Coresdk.ActivityResult.activity_result
import Coresdk.WorkflowCommands.workflow_commands
import Std.Sync.Mutex
import Std.Time.DateTime.Timestamp
import Temporal.Activity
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

The direct batch path synchronously joins one Engine suspension. Retained
Workflow execution instead uses a run-local stream that accepts successive work
deltas across physical Workflow Tasks, reserves each sequence identity once,
and exposes completions in physical publication order. The Workflow adapter can
use a safe Engine checkpoint near four-fifths of the Workflow Task timeout to
request an immediate replacement task without abandoning unresolved Local
Activities. Disposing the retained session closes the stream and joins its
exact execution tasks.

Short retries may run locally, while a longer retry is returned as a durable
backoff for the Workflow layer. The Runtime supplies one FIFO admission owner
shared by normal and sticky Workflow pollers; its permit is held only by a
physical attempt, so queueing counts toward Schedule-to-Start and retry backoff
releases capacity. Cancellation before Worker handoff is represented as
distinct batch work and produces a Core-compatible marker without admitting or
running a body. After handoff, WAIT and TRY signal the exact accepted execution
while ABANDON leaves it running; TRY and ABANDON publish their no-wait
cancellation immediately and suppress the later physical result. Handlers must
cooperate with the supplied cancellation token: Lean tasks cannot safely
preempt arbitrary code, and timeout, disposal, cancellation confirmation, or
shutdown ownership waits for the exact body task to exit.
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
After a WAIT or TRY signal, returning `.error (.canceled details)` explicitly
confirms cancellation. Returning success or another failure preserves that
actual terminal result for WAIT.
-/
abbrev Handler (Input Output : Type) :=
  Input → Context → Temporal.Cancellation →
    IO (Except Temporal.Payloads.ActivityError Output)

private inductive AttemptResult where
  | succeeded (result : Payload)
  | failed (failure : Failure) (terminal : Bool := false)
  | canceled (failure : Failure)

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

/-- Outcome observed by a Local Activity registry interceptor. -/
inductive InterceptorOutcome where
  | succeeded
  | failed
deriving BEq, DecidableEq, Repr

/--
Observational and admission hooks around one Local Activity handler invocation.
`after` is failure-isolated; rejecting in `before` produces a non-retryable
application failure without decoding input or entering user code.
-/
structure Interceptor where
  before : String → Context → IO (Except String Unit) :=
    fun _ _ => pure (.ok ())
  after : String → Context → InterceptorOutcome → IO Unit :=
    fun _ _ _ => pure ()

namespace Registry

def empty : Registry := {}

def names (registry : Registry) : Array String :=
  registry.entries.map (·.name)

private def safeBefore
    (interceptor : Interceptor) (name : String) (context : Context) :
    IO (Except String Unit) :=
  try interceptor.before name context
  catch exception => pure (.error (toString exception))

private def safeAfter
    (interceptor : Interceptor) (name : String) (context : Context)
    (outcome : InterceptorOutcome) : IO Unit :=
  try interceptor.after name context outcome
  catch _ => pure ()

/-- Decorate every typed entry already present in this registry. -/
def intercept (registry : Registry) (interceptor : Interceptor) : Registry := {
  entries := registry.entries.map fun entry => {
    entry with run := fun context cancellation arguments => do
      match ← safeBefore interceptor entry.name context with
      | .error detail =>
          pure (.failed (applicationFailure "LocalActivityInterceptorError"
            s!"Local Activity interceptor rejected execution: {detail}") true)
      | .ok () =>
          let result ← entry.run context cancellation arguments
          safeAfter interceptor entry.name context <|
            match result with
            | .succeeded _ => .succeeded
            | .failed _ _ | .canceled _ => .failed
          pure result
  }
}

private def find? (registry : Registry) (name : String) : Option Entry :=
  registry.entries.find? (·.name == name)

/-!
Register one safe, unique activity type. Type erasure happens only after the
input codec, body, and output codec have been captured in one closure.
-/
private def registerConverted
    (registry : Registry)
    (name : String)
    (decode : Temporal.Payloads.Payloads →
      Except Temporal.PayloadCodec.Error Input)
    (encode : Output → Except Temporal.PayloadCodec.Error Temporal.Payloads.Payloads)
    (handler : Handler Input Output) : Except RegistrationError Registry := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    throw (.invalidName name)
  if (registry.find? name).isSome then
    throw (.duplicateName name)
  let run := fun context cancellation arguments => do
    let input ← match decode { payloads := arguments } with
      | .ok value => pure value
      | .error _ =>
          return .failed
            (codecFailure "LocalActivityInputDecodeError" "input") true
    match ← handler input context cancellation with
    | .error error =>
        let failure := Temporal.Payloads.failureOfError error
        match error with
        | .canceled _ => pure (.canceled failure)
        | _ => pure (.failed failure)
    | .ok output =>
        let encoded ← match encode output with
          | .ok encoded => pure encoded
          | .error _ =>
              return .failed
                (codecFailure "LocalActivityOutputEncodeError" "result") true
        if encoded.payloads.size != 1 then
          return .failed
            (codecFailure "LocalActivityOutputEncodeError" "result") true
        let some result := encoded.payloads[0]?
          | return .failed
              (codecFailure "LocalActivityOutputEncodeError" "result") true
        pure (.succeeded result)
  pure { entries := registry.entries.push { name, run } }

def register
    (registry : Registry)
    (name : String)
    (inputCodec : Temporal.Payloads.Codec Input)
    (outputCodec : Temporal.Payloads.Codec Output)
    (handler : Handler Input Output) : Except RegistrationError Registry :=
  registry.registerConverted name
    (fun payloads => inputCodec.decode payloads
      |>.mapError Temporal.PayloadCodec.Error.payloadConversion)
    (fun output => pure (outputCodec.encode output)) handler

/--
Register a shared typed Activity definition for Local Activity execution.
Validation and type erasure use the same path as direct registry registration.
-/
def registerDefinition
    (registry : Registry)
    (definition : Temporal.Activity.Definition Input Output)
    (handler : Handler Input Output) : Except RegistrationError Registry :=
  registry.registerConverted definition.name definition.inputConverter.decode
    definition.outputConverter.encode handler

end Registry

/-- Runtime bounds shared by direct-batch and retained-stream execution owners. -/
structure Config where
  /-- Hard local bound even when the wire retry policy has no maximum. -/
  maxAttempts : Nat := 100
  /-- Cancellation/deadline observation interval. -/
  pollIntervalMilliseconds : Nat := 10
  /-- Largest backoff slept inside this Workflow Task; larger values are durable. -/
  maxBackoffMilliseconds : Nat := 60_000

private def systemSleepMilliseconds (milliseconds : Nat) : IO Unit := do
  let sleeper ← (Std.Async.Sleep.mk
    (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
  discard <| (Std.Async.Selectable.one #[
    Std.Async.Selectable.case sleeper.selector fun _ => pure ()
  ]).block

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

private def canceledResultWith (failure : Failure) : ActivityExecutionResult := {
  status := some (.cancelled {
    failure := some failure
  })
}

private def canceledResult : ActivityExecutionResult :=
  canceledResultWith (Temporal.Payloads.failureOfError (.canceled none))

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

private def requestCancellationCompletion
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (request : Request)
    (attempt : UInt32)
    (scheduledAt : Nat) : IO (Except Error Completion) := do
  let current ← match ← now effects with
    | .ok value => pure value
    | .error error => return .error error
  if current < scheduledAt then return .error .clockFailure
  complete (completionEffectsAt effects workflowTime
    (elapsed scheduledAt current)) request attempt canceledResult

private inductive WaitResult where
  | body
      (result : AttemptResult)
      (runtimeMilliseconds : Nat)
      (requestWasSignaled : Bool)
  | timedOut
      (timeoutType : TimeoutType)
      (runtimeMilliseconds : Nat)
      (requestWasSignaled : Bool)
  | canceled

private inductive AttemptDispatch where
  | completed (completion : Completion)
  | waited (result : WaitResult)

private inductive ControlCause where
  | running
  | request
  | owner
deriving BEq, DecidableEq

private def controlCause
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation := none) :
    IO ControlCause := do
  if ← shutdown.isCancelled then
    pure .owner
  else
    match batchAbort with
    | some cancellation =>
        if ← cancellation.isCancelled then
          pure .owner
        else
          match requestCancel with
          | some cancellation =>
              pure (if ← cancellation.isCancelled then .request else .running)
          | none => pure .running
    | none =>
        match requestCancel with
        | some cancellation =>
            pure (if ← cancellation.isCancelled then .request else .running)
        | none => pure .running

private def admissionError
    (error : Temporal.Worker.LocalActivityAdmission.Error) : Error :=
  match error with
  | .closed | .cancelled => .shutdown
  | _ => .admissionFailure

private inductive AttemptLeaseResult where
  | acquired (lease : Option Temporal.Worker.LocalActivityAdmission.Lease)
  | requestCanceled

private def acquireAttemptLease
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation)
    (request : Request) :
    IO (Except Error
      AttemptLeaseResult) := do
  let some admission := admission | return .ok (.acquired none)
  match ← admission.acquire shutdown batchAbort requestCancel (some {
      typeName := request.activity_type
      activityId := request.activity_id
    }) with
  | .ok lease => pure (.ok (.acquired (some lease)))
  | .error .cancelled =>
      match ← controlCause shutdown batchAbort requestCancel with
      | .request => pure (.ok .requestCanceled)
      | _ => pure (.error .shutdown)
  | .error error => pure (.error (admissionError error))

/-- Run one admitted attempt and release its exact lease on every exit path. -/
private def attemptDispatchFailed : Except Error AttemptDispatch → Bool
  | .ok (.waited (.body (.succeeded _) _ _)) => false
  | _ => true

private def withAttemptLease
    (lease : Option Temporal.Worker.LocalActivityAdmission.Lease)
    (action : IO (Except Error AttemptDispatch)) :
    IO (Except Error AttemptDispatch) := do
  let some lease := lease | return ← action
  let outcome : Except IO.Error (Except Error AttemptDispatch) ← try
    pure (Except.ok (← action))
  catch error => pure (Except.error error)
  let failed := match outcome with
    | .ok result => attemptDispatchFailed result
    | .error _ => true
  let released : Except Temporal.Worker.LocalActivityAdmission.Error Unit ← try
    lease.releaseProcessed failed
  catch _ => pure (Except.error .closed)
  match released with
  | .error _ => pure (.error .admissionFailure)
  | .ok () => match outcome with
      | .ok result => pure result
      | .error error => throw error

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
  pure ((← controlCause shutdown batchAbort) != .running)

private partial def waitForBody
    (effects : Effects)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation)
    (cancellation : Temporal.Cancellation)
    (task : Task (Except IO.Error AttemptResult))
    (scheduledAt startedAt : Nat)
    (timeouts : ValidatedTimeouts)
    (pollMilliseconds : Nat)
    (requestedAt : Option Nat := none) : IO (Except Error WaitResult) := do
  if ← IO.hasFinished task then
    let current ← match ← now effects with
      | .ok value => pure value
      | .error error =>
          discard <| joinBody task
          return .error error
    if current < startedAt then
      discard <| joinBody task
      return .error .clockFailure
    let result ← joinBody task
    let requestIsSignaled ← match requestCancel with
      | some cancellation => cancellation.isCancelled
      | none => pure false
    return .ok (.body result (elapsed startedAt current)
      (requestedAt.isSome || requestIsSignaled))
  match ← controlCause shutdown batchAbort requestCancel with
  | .owner =>
      cancelAndJoin cancellation task
      return .ok .canceled
  | .request =>
      match requestedAt with
      | some _ => pure ()
      | none =>
          -- Workflow-requested cancellation is cooperative. Remember its
          -- first observation and signal the exact handler, while preserving
          -- deadline polling so timeout or owner shutdown can settle custody.
          let current ← match ← now effects with
            | .ok value => pure value
            | .error error =>
                cancelAndJoin cancellation task
                return .error error
          if current < startedAt then
            cancelAndJoin cancellation task
            return .error .clockFailure
          cancellation.cancel
          return ← waitForBody effects shutdown batchAbort requestCancel
            cancellation task scheduledAt startedAt timeouts pollMilliseconds
            (some (elapsed startedAt current))
  | .running => pure ()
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
        return .ok (.timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE 0
          requestedAt.isSome)
  | none => pure ()
  match timeouts.startToClose with
  | some duration =>
      if (remaining? startedAt duration current).isNone then
        let runtime := elapsed startedAt current
        cancelAndJoin cancellation task
        return .ok (.timedOut .TIMEOUT_TYPE_START_TO_CLOSE runtime
          requestedAt.isSome)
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
    waitForBody effects shutdown batchAbort requestCancel cancellation task scheduledAt
        startedAt timeouts pollMilliseconds requestedAt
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
  | requestCanceled
  | canceled
  | scheduleTimedOut

private partial def waitForRetry
    (effects : Effects)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation)
    (scheduledAt : Nat)
    (scheduleToClose : Option Nat)
    (remainingDelay pollMilliseconds : Nat) : IO (Except Error DelayResult) := do
  if remainingDelay == 0 then return .ok .elapsed
  match ← controlCause shutdown batchAbort requestCancel with
  | .owner => return .ok .canceled
  | .request => return .ok .requestCanceled
  | .running => pure ()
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
      waitForRetry effects shutdown batchAbort requestCancel scheduledAt scheduleToClose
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
    (requestCancel : Option Temporal.Cancellation)
    (request : Request)
    (validated : ValidatedRequest)
    (config : Config)
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (scheduledAt : Nat)
    (attempt : UInt32)
    (executed : Nat) : IO (Except Error Completion) := do
  match ← controlCause shutdown batchAbort requestCancel with
  | .owner => return .error .shutdown
  | .request =>
      return ← requestCancellationCompletion effects workflowTime request
        attempt scheduledAt
  | .running => pure ()
  let attemptScheduledAt := scheduledAt
  let lease ← match ← acquireAttemptLease admission shutdown batchAbort
      requestCancel request with
    | .ok (.acquired lease) => pure lease
    | .ok .requestCanceled =>
        return ← requestCancellationCompletion effects workflowTime request
          attempt scheduledAt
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
      match ← controlCause shutdown batchAbort requestCancel with
      | .owner => return .error .shutdown
      | .request =>
          return (← requestCancellationCompletion effects workflowTime request
            attempt scheduledAt).map AttemptDispatch.completed
      | .running => pure ()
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
      match ← waitForBody effects shutdown batchAbort requestCancel cancellation task
          scheduledAt admissionTime validated.timeouts
          config.pollIntervalMilliseconds with
      | .ok result => pure (.ok (.waited result))
      | .error error => pure (.error error) with
    | .ok dispatch => pure dispatch
    | .error error => return .error error
  let result ← match dispatch with
  | .completed completion => return .ok completion
  | .waited result => pure result
  if (← controlCause shutdown batchAbort requestCancel) == .owner then
    return .error .shutdown
  match result with
  | .canceled => pure (.error .shutdown)
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE _ _ =>
      complete (completionEffectsAt effects workflowTime 0) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .timedOut .TIMEOUT_TYPE_SCHEDULE_TO_START runtime _ =>
      complete (completionEffectsAt effects workflowTime runtime) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_START))
  | .timedOut timeoutType runtime requestWasSignaled =>
      let failure := timeoutFailure timeoutType
      let attemptEffects := completionEffectsAt effects workflowTime runtime
      let executed := executed + 1
      if requestWasSignaled || policyAttemptsExhausted validated.retry attempt then
        complete attemptEffects request attempt (failedResult failure)
      else
        retryOrBackoff entry admission shutdown batchAbort requestCancel request
          validated config effects
          workflowTime attemptEffects scheduledAt attempt executed failure
          (executed >= config.maxAttempts)
  | .body (.succeeded result) runtime _ =>
      complete (completionEffectsAt effects workflowTime runtime) request attempt
        (completedResult result)
  | .body (.canceled failure) runtime _ =>
      complete (completionEffectsAt effects workflowTime runtime) request attempt
        (canceledResultWith failure)
  | .body (.failed failure terminal) runtime requestWasSignaled =>
      let attemptEffects := completionEffectsAt effects workflowTime runtime
      let executed := executed + 1
      if requestWasSignaled || terminal || isNonRetryable validated.retry failure ||
          policyAttemptsExhausted validated.retry attempt then
        terminalFailure attemptEffects request attempt failure
      else
        retryOrBackoff entry admission shutdown batchAbort requestCancel request
          validated config effects
          workflowTime attemptEffects scheduledAt attempt executed failure
          (executed >= config.maxAttempts)

private partial def retryOrBackoff
    (entry : Entry)
    (admission :
      Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation)
    (batchAbort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation)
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
  match ← controlCause shutdown batchAbort requestCancel with
  | .owner => return .error .shutdown
  | .request =>
      return ← requestCancellationCompletion effects workflowTime request
        attempt scheduledAt
  | .running => pure ()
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
  match ← waitForRetry effects shutdown batchAbort requestCancel scheduledAt
      validated.timeouts.scheduleToClose delay
      config.pollIntervalMilliseconds with
  | .error error => pure (.error error)
  | .ok .canceled => pure (.error .shutdown)
  | .ok .requestCanceled =>
      requestCancellationCompletion effects workflowTime request attempt scheduledAt
  | .ok .scheduleTimedOut =>
      complete (completionEffectsAt effects workflowTime 0) request attempt
        (failedResult (timeoutFailure .TIMEOUT_TYPE_SCHEDULE_TO_CLOSE))
  | .ok .elapsed =>
      executeAttempts entry admission shutdown batchAbort requestCancel request
        validated config effects workflowTime scheduledAt (attempt + 1) executed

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
    (requestCancel : Option Temporal.Cancellation)
    (request : Request)
    (config : Config)
    (effects : Effects)
    (workflowTime : Option Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : Option ExecutionOrigin := none) :
    IO (Except Error Completion) := do
  if (← controlCause shutdown batchAbort requestCancel) == .owner then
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
  match ← controlCause shutdown batchAbort requestCancel with
  | .owner => return .error .shutdown
  | .request =>
      return ← requestCancellationCompletion effects workflowTime request
        attempt origin.scheduledAt
  | .running => pure ()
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
  executeAttempts entry admission shutdown batchAbort requestCancel request
    validated config effects workflowTime scheduledAt attempt 0

def execute
    (registry : Registry)
    (shutdown : Temporal.Cancellation)
    (request : Request)
    (config : Config := {})
    (effects : Effects := {}) : IO (Except Error Completion) :=
  executeWithWorkflowTime registry none shutdown none none request config effects none

/-!
## Concurrent batches and retained streams

The direct Workflow Engine path exposes every runnable Local Activity in one
suspension. Its batch owner starts the whole suspension concurrently, joins
every exact task, and returns completions in the order in which executions
publish their results. Retained execution uses the streaming owner below to
preserve the same publication ordering while completions and later work cross
physical Workflow Task boundaries. That order is durable because it becomes
marker-command order.
-/

private inductive BatchOutcome where
  | completed (completion : Completion)
  | failed (error : Error)

private structure OwnedBatchTask where
  gate : IO.Promise (Option Unit)
  settled : Temporal.Cancellation
  task : Task (Except IO.Error Unit)
  settlementTask : Task Unit

private structure StreamingOwnedTask where
  sequence : UInt32
  request : Request
  workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp
  origin : ExecutionOrigin
  requestCancel : Temporal.Cancellation
  owned : OwnedBatchTask

private structure StreamingPublication where
  completion : Completion
  /-- Physical completion owns exact reaping; synthetic no-wait does not. -/
  reapSequence : Option UInt32 := none

/-- Nonblocking observation of one run-local Local Activity stream. -/
inductive StreamingPoll where
  /-- The next completion in physical publication order. -/
  | completion (completion : Completion)
  /-- No completion is ready for nonblocking consumption; work may remain. -/
  | pending
  /-- Cleanup has completed and the stream is permanently inert. -/
  | closed

/-- Result of waiting for one stream publication up to an absolute monotonic deadline. -/
inductive StreamingWait where
  | completion (completion : Completion)
  | deadline
  | closed

/-- Physical TRY_CANCEL custody which may require another Workflow Task. -/
inductive StreamingTrackingWait where
  | settled
  | deadline
  | closed

/-- Read-only ownership evidence for a run-local Local Activity stream. -/
structure StreamingSnapshot where
  acceptedSequences : Array UInt32
  bufferedSequences : Array UInt32
  cancellationSequences : Array UInt32
  suppressedSequences : Array UInt32
  heartbeatSequences : Array UInt32
  taskCount : Nat
  inFlight : Nat
  firstError : Option Error
  closing : Bool
  closed : Bool
deriving BEq, Repr

namespace StreamingSnapshot

/-- Accepted identities are unique and all retained execution counts are bounded. -/
def valid (snapshot : StreamingSnapshot) : Bool :=
  snapshot.acceptedSequences.eraseDups.size ==
      snapshot.acceptedSequences.size &&
    snapshot.acceptedSequences.all (· != 0) &&
    snapshot.bufferedSequences.all snapshot.acceptedSequences.contains &&
    snapshot.cancellationSequences.eraseDups.size ==
      snapshot.cancellationSequences.size &&
    snapshot.cancellationSequences.all snapshot.acceptedSequences.contains &&
    snapshot.suppressedSequences.eraseDups.size ==
      snapshot.suppressedSequences.size &&
    snapshot.suppressedSequences.all snapshot.cancellationSequences.contains &&
    snapshot.heartbeatSequences.eraseDups.size ==
      snapshot.heartbeatSequences.size &&
    snapshot.heartbeatSequences.all snapshot.suppressedSequences.contains &&
    decide (snapshot.inFlight <= snapshot.taskCount) &&
    (!snapshot.closed || snapshot.closing) &&
    (!snapshot.closed || snapshot.taskCount == 0) &&
    (!snapshot.closed || snapshot.inFlight == 0) &&
    (!snapshot.closed || snapshot.heartbeatSequences.isEmpty) &&
    (!snapshot.closed || snapshot.bufferedSequences.isEmpty)

end StreamingSnapshot

private structure StreamingState where
  acceptedSequences : Array UInt32 := #[]
  publications : Array StreamingPublication := #[]
  cancellationSequences : Array UInt32 := #[]
  suppressedSequences : Array UInt32 := #[]
  heartbeatSequences : Array UInt32 := #[]
  cleanupSequences : Array UInt32 := #[]
  /-- A no-wait result is withheld until its exact cancel signal is published. -/
  controlPublishing : Bool := false
  tasks : Array StreamingOwnedTask := #[]
  inFlight : Nat := 0
  firstError : Option Error := none
  closing : Bool := false
  closed : Bool := false
  closeError : Option Error := none
  wake : Temporal.Cancellation

private def StreamingState.snapshot (state : StreamingState) : StreamingSnapshot := {
  acceptedSequences := state.acceptedSequences
  bufferedSequences := state.publications.map (·.completion.data.seq)
  cancellationSequences := state.cancellationSequences
  suppressedSequences := state.suppressedSequences
  heartbeatSequences := state.heartbeatSequences
  taskCount := state.tasks.size
  inFlight := state.inFlight
  firstError := state.firstError
  closing := state.closing
  closed := state.closed
}

/--
One run-local owner which accepts deterministic Local Activity work in
successive Engine suspensions. Its constructor and concrete task custody remain
private: callers can submit work, observe ordered completions, or close and
join the exact tasks, but cannot detach an execution.
-/
structure StreamingOwner where
  private mk ::
  private registry : Registry
  private admission : Option Temporal.Worker.LocalActivityAdmission.Admission
  private shutdown : Temporal.Cancellation
  private config : Config
  private effects : Effects
  private abort : Temporal.Cancellation
  private state : Std.Mutex StreamingState
  /-- Serializes allocation against the close snapshot without running bodies. -/
  private submissions : Std.Mutex Unit
  private closeDone : Temporal.Cancellation

/--
Worker-owned execution for either a direct Local Activity suspension or one
retained stream. Capturing the typed registry here keeps Workflow registration
type-erased without weakening Local Activity payload validation.
-/
structure BatchExecutor where
  private mk ::
  private runBatch :
    Option Temporal.Worker.LocalActivityAdmission.Admission →
      Temporal.Cancellation →
      Temporal.Workflow.Activation.WorkflowTimestamp →
      Array Work → IO (Except Error (Array Completion))
  private openStreaming :
    Option Temporal.Worker.LocalActivityAdmission.Admission →
      Temporal.Cancellation → IO (Except Error StreamingOwner)

namespace StreamingOwner

private def requestOfWork : Work → Request
  | .execute request | .cancelBeforeStart request | .cancelAfterStart request =>
      request

private def currentError? (owner : StreamingOwner) : IO (Option Error) :=
  owner.state.atomically do
    let state ← get
    pure state.firstError

private def publishFailure
    (owner : StreamingOwner) (error : Error) : IO Unit := do
  let freshWake ← Temporal.Cancellation.create
  let (wake, won) ← owner.state.atomically do
    let state ← get
    if state.closing || state.firstError.isSome then
      pure (state.wake, false)
    else
      set { state with firstError := some error, wake := freshWake }
      pure (state.wake, true)
  if won then
    wake.cancel
    owner.abort.cancel

private def recordFailure
    (owner : StreamingOwner) (error : Error) : IO Error := do
  owner.publishFailure error
  match ← owner.currentError? with
  | some firstError => pure firstError
  | none => pure error

private def shutdownFailure?
    (owner : StreamingOwner) : IO (Option Error) := do
  if ← owner.shutdown.isCancelled then
    some <$> owner.recordFailure .shutdown
  else
    pure none

private def publishCompletion
    (owner : StreamingOwner) (completion : Completion)
    (reapSequence : Option UInt32 := none) : IO Unit := do
  let freshWake ← Temporal.Cancellation.create
  let (wake, published) ← owner.state.atomically do
    let state ← get
    if state.closing || state.firstError.isSome then
      pure (state.wake, false)
    else
      set {
        state with
        publications := state.publications.push { completion, reapSequence }
        wake := freshWake
      }
      pure (state.wake, true)
  if published then wake.cancel

private def settleTask
    (owner : StreamingOwner) (sequence : UInt32)
    (result : Except Error Completion) : IO Unit := do
  let freshWake ← Temporal.Cancellation.create
  let (wake, publish, abort) ← owner.state.atomically do
    let state ← get
    let inFlight := state.inFlight - 1
    if state.closing then
      set { state with inFlight }
      pure (state.wake, false, false)
    else if state.suppressedSequences.contains sequence then
      -- TRY_CANCEL and ABANDON already published their synthetic result. The
      -- eventual physical outcome exists only to discharge exact ownership.
      set {
        state with
        inFlight
        heartbeatSequences :=
          state.heartbeatSequences.filter (· != sequence)
        cleanupSequences :=
          if state.cleanupSequences.contains sequence then
            state.cleanupSequences
          else
            state.cleanupSequences.push sequence
        wake := freshWake
      }
      pure (state.wake, true, false)
    else
      match result with
      | .ok completion =>
          if state.firstError.isSome then
            set { state with inFlight }
            pure (state.wake, false, false)
          else
            set {
              state with
              publications := state.publications.push {
                completion
                reapSequence := some sequence
              }
              inFlight
              wake := freshWake
            }
            pure (state.wake, true, false)
      | .error error =>
          if state.firstError.isSome then
            set { state with inFlight }
            pure (state.wake, false, false)
          else
            set {
              state with
              firstError := some error
              inFlight
              wake := freshWake
            }
            pure (state.wake, true, true)
  if publish then wake.cancel
  if abort then owner.abort.cancel

private def executeRequest
    (owner : StreamingOwner)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : ExecutionOrigin)
    (request : Request)
    (requestCancel : Temporal.Cancellation)
    (gate : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait gate.result? | return ()
  let result : Except Error Completion ← try
    executeWithWorkflowTime owner.registry owner.admission owner.shutdown
      (some owner.abort) (some requestCancel) request owner.config owner.effects
        (some workflowTime) (some origin)
  catch _ =>
    pure (.error .batchTaskFailure)
  try
    owner.settleTask request.seq result
  catch _ =>
    owner.abort.cancel

private def allocateTask
    (owner : StreamingOwner)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (origin : ExecutionOrigin)
    (request : Request) : IO (Except Error StreamingOwnedTask) := do
  let allocated : Except IO.Error StreamingOwnedTask ← try
    let gate : IO.Promise (Option Unit) ← IO.Promise.new
    let settled ← Temporal.Cancellation.create
    let requestCancel ← Temporal.Cancellation.create
    let task ← IO.asTask
      (executeRequest owner workflowTime origin request requestCancel gate)
      Task.Priority.default
    let settlementTask ← BaseIO.mapTask
      (prio := Task.Priority.default) (sync := false)
      (fun _ => pure ()) task
    -- `settled` proves both retained handles are terminal. Signaling from the
    -- retained continuation itself would expose a sticky wake one scheduler
    -- step too early and could starve that final step on a single worker.
    BaseIO.chainTask settlementTask (fun _ => settled.cancel)
    pure (Except.ok {
      sequence := request.seq
      request
      workflowTime
      origin
      requestCancel
      owned := { gate, settled, task, settlementTask }
    })
  catch error =>
    pure (Except.error error)
  match allocated with
  | .ok owned => pure (.ok owned)
  | .error _ => pure (.error .spawnFailure)

private def invalidSequenceBatch? (requests : Array Request) : Option Error :=
  if requests.any (fun request => request.seq == 0) then
    some (.invalidRequest "Local Activity stream sequence must be positive")
  else if (requests.map (fun (request : Request) => request.seq)).eraseDups.size !=
      requests.size then
    some (.invalidRequest
      "Local Activity stream submission repeated a sequence")
  else
    none

private def reserve
    (owner : StreamingOwner) (requests : Array Request) :
    IO (Except Error Unit) := do
  let result : Except Error Unit ← owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.closing then
          pure (.error .shutdown)
        else if let some error := invalidSequenceBatch? requests then
          pure (.error error)
        else if requests.any fun request =>
            state.acceptedSequences.contains request.seq then
          pure (.error (.invalidRequest
            "Local Activity stream sequence was already accepted"))
        else
          set {
            state with
            acceptedSequences := state.acceptedSequences ++
              requests.map (fun (request : Request) => request.seq)
          }
          pure (.ok ())
  match result with
  | .ok () => pure (.ok ())
  | .error error =>
      if error == .shutdown then
        pure (.error error)
      else
        pure (.error (← owner.recordFailure error))

private def appendOwnedTask
    (owner : StreamingOwner) (owned : StreamingOwnedTask) :
    IO (Except Error Unit) :=
  owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.closing then
          pure (.error .shutdown)
        else
          set {
            state with
            tasks := state.tasks.push owned
            inFlight := state.inFlight + 1
          }
          pure (.ok ())

private def sameCancellationIdentity
    (expected actual : Request) : Bool :=
  expected.seq == actual.seq &&
    expected.attempt == actual.attempt &&
    expected.activity_id == actual.activity_id &&
    expected.activity_type == actual.activity_type &&
    expected.cancellation_type == actual.cancellation_type

private def cancellationTarget
    (owner : StreamingOwner) (request : Request) :
    IO (Except Error StreamingOwnedTask) := do
  let result : Except Error StreamingOwnedTask ← owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.closing then
          pure (.error .shutdown)
        else if request.seq == 0 ||
            !state.acceptedSequences.contains request.seq then
          pure (.error (.invalidRequest
            "Local Activity cancellation addressed an unknown stream sequence"))
        else if state.cancellationSequences.contains request.seq then
          pure (.error (.invalidRequest
            "Local Activity stream cancellation repeated a sequence"))
        else
          match state.tasks.find? (·.sequence == request.seq) with
          | none =>
              pure (.error (.invalidRequest
                "Local Activity cancellation addressed a settled stream sequence"))
          | some task =>
              if sameCancellationIdentity task.request request then
                pure (.ok task)
              else
                pure (.error (.invalidRequest
                  "Local Activity cancellation changed accepted request identity"))
  match result with
  | .ok target => pure (.ok target)
  | .error .shutdown => pure (.error .shutdown)
  | .error error => pure (.error (← owner.recordFailure error))

private def applyAfterStartCancellation
    (owner : StreamingOwner)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (request : Request) : IO (Except Error Unit) := do
  let target ← match ← owner.cancellationTarget request with
    | .ok target => pure target
    | .error error => return .error error
  let noWait :=
    request.cancellation_type != .WAIT_CANCELLATION_COMPLETED
  let synthetic ←
    if !noWait then
      pure none
    else
      match ← cancelBeforeStart owner.effects workflowTime target.origin request with
      | .ok completion => pure (some completion)
      | .error error => return .error (← owner.recordFailure error)
  let freshWake ← Temporal.Cancellation.create
  let applied : Except Error
      (Temporal.Cancellation × Option Temporal.Cancellation × Bool) ←
      owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.closing then
          pure (.error .shutdown)
        else if state.cancellationSequences.contains request.seq then
          pure (.error (.invalidRequest
            "Local Activity stream cancellation repeated a sequence"))
        else
          match state.tasks.find? (·.sequence == request.seq) with
          | none =>
              pure (.error (.invalidRequest
                "Local Activity cancellation lost its accepted execution"))
          | some current =>
              if !sameCancellationIdentity current.request request then
                pure (.error (.invalidRequest
                  "Local Activity cancellation changed accepted request identity"))
              else if !noWait then
                let completionAlreadyKnown := state.publications.any fun
                    (publication : StreamingPublication) =>
                  publication.completion.data.seq == request.seq
                set {
                  state with
                  cancellationSequences :=
                    state.cancellationSequences.push request.seq
                }
                pure (.ok (state.wake,
                  if completionAlreadyKnown then none else some current.requestCancel,
                  false))
              else
                let some completion := synthetic
                  | pure (.error (.invalidRequest
                      "Local Activity no-wait cancellation omitted its completion"))
                let completionAlreadyKnown := state.publications.any fun
                    (publication : StreamingPublication) =>
                  publication.reapSequence == some request.seq
                set {
                  state with
                  publications :=
                    (state.publications.filter fun
                        (publication : StreamingPublication) =>
                      publication.completion.data.seq != request.seq).push {
                        completion
                      }
                  cancellationSequences :=
                    state.cancellationSequences.push request.seq
                  suppressedSequences :=
                    state.suppressedSequences.push request.seq
                  heartbeatSequences :=
                    if request.cancellation_type ==
                        _root_.coresdk.workflow_commands.ActivityCancellationType.TRY_CANCEL &&
                        !completionAlreadyKnown then
                      state.heartbeatSequences.push request.seq
                    else
                      state.heartbeatSequences
                  cleanupSequences :=
                    if completionAlreadyKnown &&
                        !state.cleanupSequences.contains request.seq then
                      state.cleanupSequences.push request.seq
                    else
                      state.cleanupSequences
                  controlPublishing := true
                  wake := freshWake
                }
                pure (.ok (state.wake,
                  if request.cancellation_type ==
                      _root_.coresdk.workflow_commands.ActivityCancellationType.TRY_CANCEL &&
                      !completionAlreadyKnown then
                    some current.requestCancel
                  else
                    none,
                  true))
  match applied with
  | .ok (wake, signal, published) =>
      signal.forM (·.cancel)
      if published then
        let readyWake ← Temporal.Cancellation.create
        let publishingWake ← owner.state.atomically do
          let state ← get
          set { state with controlPublishing := false, wake := readyWake }
          pure state.wake
        wake.cancel
        publishingWake.cancel
      pure (.ok ())
  | .error .shutdown => pure (.error .shutdown)
  | .error error => pure (.error (← owner.recordFailure error))

private def readyCleanupTasks
    (owner : StreamingOwner) : IO (Array StreamingOwnedTask) :=
  owner.state.atomically do
    let state ← get
    let mut ready : Array StreamingOwnedTask := #[]
    for sequence in state.cleanupSequences do
      match state.tasks.find? (·.sequence == sequence) with
      | none => pure ()
      | some task =>
          if (← IO.hasFinished task.owned.task) &&
              (← IO.hasFinished task.owned.settlementTask) then
            ready := ready.push task
    pure ready

private def reapReadyCleanup
    (owner : StreamingOwner) : IO (Except Error Unit) := do
  let ready ← owner.readyCleanupTasks
  let mut failure : Option Error := none
  for retained in ready do
    match ← IO.wait retained.owned.task with
    | .ok () => pure ()
    | .error _ => failure := some .batchTaskFailure
    discard <| IO.wait retained.owned.settlementTask
    owner.state.atomically do
      modify fun state => {
        state with
        tasks := state.tasks.filter (·.sequence != retained.sequence)
        cleanupSequences :=
          state.cleanupSequences.filter (· != retained.sequence)
      }
  match failure with
  | none => pure (.ok ())
  | some error => pure (.error (← owner.recordFailure error))

private def submitOwned
    (owner : StreamingOwner)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (work : Array Work) : IO (Except Error Unit) := do
  match ← owner.reapReadyCleanup with
  | .ok () => pure ()
  | .error error => return .error error
  match ← owner.currentError? with
  | some error => return .error error
  | none => pure ()
  if ← cancellationRequested owner.shutdown (some owner.abort) then
    return .error (← owner.recordFailure .shutdown)
  if work.isEmpty then
    let closed ← owner.state.atomically do
      let state ← get
      pure state.closing
    return if closed then .error .shutdown else .ok ()
  -- Controls target already accepted executions and must linearize before any
  -- new body from this deterministic delta is allowed to start.
  for item in work do
    match item with
    | .cancelAfterStart request =>
        match ← owner.applyAfterStartCancellation workflowTime request with
        | .ok () => pure ()
        | .error error => return .error error
    | _ => pure ()
  let mut freshWork : Array Work := #[]
  for item in work do
    match item with
    | .execute _ | .cancelBeforeStart _ =>
        freshWork := freshWork.push item
    | .cancelAfterStart _ => pure ()
  if freshWork.isEmpty then
    match ← owner.currentError? with
    | some error => return .error error
    | none => return .ok ()
  let requests := freshWork.map requestOfWork
  match ← owner.reserve requests with
  | .error error => return .error error
  | .ok () => pure ()
  let origin ← match ← captureExecutionOrigin owner.effects with
    | .ok origin => pure origin
    | .error error =>
        return .error (← owner.recordFailure error)
  -- Preserve action precedence for synthetic pre-dispatch cancellation before
  -- allowing any executable request from this submission to start.
  let mut executable : Array Request := #[]
  for item in freshWork do
    match item with
    | .execute request => executable := executable.push request
    | .cancelBeforeStart request =>
        match ← cancelBeforeStart owner.effects workflowTime origin request with
        | .ok completion => owner.publishCompletion completion
        | .error error =>
            return .error (← owner.recordFailure error)
    | .cancelAfterStart _ =>
        return .error (← owner.recordFailure (.invalidRequest
          "Local Activity cancellation escaped stream control routing"))
  let mut allocated : Array StreamingOwnedTask := #[]
  let mut allocationError : Option Error := none
  for request in executable do
    if allocationError.isNone then
      match ← owner.allocateTask workflowTime origin request with
      | .error error => allocationError := some error
      | .ok retained =>
          match ← owner.appendOwnedTask retained with
          | .ok () => allocated := allocated.push retained
          | .error error =>
              retained.owned.gate.resolve none
              retained.owned.settled.wait
              discard <| IO.wait retained.owned.task
              discard <| IO.wait retained.owned.settlementTask
              allocationError := some error
  match allocationError with
  | some error =>
      let error ← owner.recordFailure error
      for retained in allocated do retained.owned.gate.resolve (some ())
      pure (.error error)
  | none =>
      for retained in allocated do retained.owned.gate.resolve (some ())
      match ← owner.currentError? with
      | some error => pure (.error error)
      | none => pure (.ok ())

/--
Accept one deterministic work delta. Sequence identities are reserved across
the whole run before effects begin, so a repeated submission can never execute
the same Local Activity twice.
-/
def submit
    (owner : StreamingOwner)
    (workflowTime : Temporal.Workflow.Activation.WorkflowTimestamp)
    (work : Array Work) : IO (Except Error Unit) :=
  owner.submissions.atomically do
    owner.submitOwned workflowTime work

private inductive Observation where
  | completion
      (completion : Completion) (task : Option StreamingOwnedTask)
  | closed
  | wait (wake : Temporal.Cancellation)

private inductive LifecycleView where
  | active
  | closed

private def lifecycleView
    (owner : StreamingOwner) : IO (Except Error LifecycleView) :=
  owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none => pure (.ok (if state.closed then .closed else .active))

private def observe
    (owner : StreamingOwner) (settledOnly : Bool := false) :
    IO (Except Error Observation) :=
  owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.controlPublishing then
          pure (.ok (.wait state.wake))
        else match state.publications[0]? with
        | some publication =>
            let task := publication.reapSequence.bind fun sequence =>
              state.tasks.find? fun retained => retained.sequence == sequence
            let settlementWake ←
              if !settledOnly then
                pure none
              else
                match task with
                | none => pure none
                | some retained =>
                    if (← IO.hasFinished retained.owned.task) &&
                        (← IO.hasFinished retained.owned.settlementTask) then
                      pure none
                    else
                      pure (some retained.owned.settled)
            match settlementWake with
            | some wake => pure (.ok (.wait wake))
            | none =>
              set {
                state with
                publications :=
                  state.publications.extract 1 state.publications.size
              }
              pure (.ok (.completion publication.completion task))
        | none =>
            if state.closed then
              pure (.ok .closed)
            else
              pure (.ok (.wait state.wake))

private def reapConsumedTask
    (owner : StreamingOwner) (task : Option StreamingOwnedTask) :
    IO (Except Error Unit) := do
  let some retained := task | return .ok ()
  let taskResult ← IO.wait retained.owned.task
  discard <| IO.wait retained.owned.settlementTask
  let failure ← match taskResult with
    | .error _ => some <$> owner.recordFailure .batchTaskFailure
    | .ok () => pure none
  owner.state.atomically do
    modify fun state => {
      state with
      tasks := state.tasks.filter (·.sequence != retained.sequence)
    }
  match failure with
  | some error => pure (.error error)
  | none =>
      match ← owner.currentError? with
      | some error => pure (.error error)
      | none => pure (.ok ())

/-- Poll for exactly one completion without waiting. -/
def poll (owner : StreamingOwner) : IO (Except Error StreamingPoll) := do
  match ← owner.reapReadyCleanup with
  | .ok () => pure ()
  | .error error => return .error error
  match ← owner.lifecycleView with
  | .error error => return .error error
  | .ok .closed => return .ok .closed
  | .ok .active => pure ()
  if let some error ← owner.shutdownFailure? then return .error error
  match ← owner.observe (settledOnly := true) with
  | .error error => pure (.error error)
  | .ok (.completion completion task) =>
      match ← owner.reapConsumedTask task with
      | .error error => pure (.error error)
      | .ok () => pure (.ok (.completion completion))
  | .ok .closed => pure (.ok .closed)
  | .ok (.wait _) => pure (.ok .pending)

/-- Read the monotonic clock used by this owner and its absolute deadlines. -/
def nowMilliseconds (owner : StreamingOwner) : IO (Except Error Nat) := do
  if let some error ← owner.shutdownFailure? then return .error error
  match ← owner.currentError? with
  | some error => return .error error
  | none => pure ()
  match ← now owner.effects with
  | .ok current =>
      match ← owner.currentError? with
      | some error => pure (.error error)
      | none => pure (.ok current)
  | .error error => pure (.error (← owner.recordFailure error))

private partial def waitUntilLoop
    (owner : StreamingOwner) (deadlineMilliseconds : Nat) :
    IO (Except Error StreamingWait) := do
  match ← owner.reapReadyCleanup with
  | .ok () => pure ()
  | .error error => return .error error
  match ← owner.lifecycleView with
  | .error error => return .error error
  | .ok .closed => return .ok .closed
  | .ok .active => pure ()
  if let some error ← owner.shutdownFailure? then return .error error
  let current ← match ← now owner.effects with
    | .ok current => pure current
    | .error error => return .error (← owner.recordFailure error)
  -- Errors and terminal cleanup which linearize during the clock read still
  -- take precedence over an expired deadline.
  match ← owner.lifecycleView with
  | .error error => return .error error
  | .ok .closed => return .ok .closed
  | .ok .active => pure ()
  if current >= deadlineMilliseconds then return .ok .deadline
  match ← owner.observe (settledOnly := true) with
  | .error error => return .error error
  | .ok (.completion completion task) =>
      match ← owner.reapConsumedTask task with
      | .error error => return .error error
      | .ok () => return .ok (.completion completion)
  | .ok .closed => return .ok .closed
  | .ok (.wait wake) =>
      let selected : Except IO.Error Unit ← try
        let timer ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat
          (deadlineMilliseconds - current))).block
        discard <| (Std.Async.Selectable.one #[
          Std.Async.Selectable.case wake.selector fun _ => pure (),
          Std.Async.Selectable.case owner.shutdown.selector fun _ => pure (),
          Std.Async.Selectable.case timer.selector fun _ => pure ()
        ]).block
        pure (Except.ok ())
      catch error => pure (Except.error error)
      match selected with
      | .ok () => waitUntilLoop owner deadlineMilliseconds
      | .error _ =>
          pure (.error (← owner.recordFailure .timerFailure))

/-- Wait for one completion or an absolute monotonic deadline. -/
def waitUntil
    (owner : StreamingOwner) (deadlineMilliseconds : Nat) :
    IO (Except Error StreamingWait) :=
  waitUntilLoop owner deadlineMilliseconds

private inductive TrackingObservation where
  | settled
  | closed
  | wait (wake : Temporal.Cancellation)

private def observeTracking
    (owner : StreamingOwner) : IO (Except Error TrackingObservation) :=
  owner.state.atomically do
    let state ← get
    match state.firstError with
    | some error => pure (.error error)
    | none =>
        if state.closed then
          pure (.ok .closed)
        else if state.heartbeatSequences.isEmpty then
          pure (.ok .settled)
        else
          pure (.ok (.wait state.wake))

private partial def waitForTrackingUntilLoop
    (owner : StreamingOwner) (deadlineMilliseconds : Nat) :
    IO (Except Error StreamingTrackingWait) := do
  match ← owner.reapReadyCleanup with
  | .ok () => pure ()
  | .error error => return .error error
  if let some error ← owner.shutdownFailure? then return .error error
  match ← owner.observeTracking with
  | .error error => return .error error
  | .ok .settled => return .ok .settled
  | .ok .closed => return .ok .closed
  | .ok (.wait wake) =>
      let current ← match ← now owner.effects with
        | .ok current => pure current
        | .error error => return .error (← owner.recordFailure error)
      if current >= deadlineMilliseconds then return .ok .deadline
      let selected : Except IO.Error Unit ← try
        let timer ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat
          (deadlineMilliseconds - current))).block
        discard <| (Std.Async.Selectable.one #[
          Std.Async.Selectable.case wake.selector fun _ => pure (),
          Std.Async.Selectable.case owner.shutdown.selector fun _ => pure (),
          Std.Async.Selectable.case timer.selector fun _ => pure ()
        ]).block
        pure (Except.ok ())
      catch error => pure (Except.error error)
      match selected with
      | .ok () => waitForTrackingUntilLoop owner deadlineMilliseconds
      | .error _ => pure (.error (← owner.recordFailure .timerFailure))

/--
Wait until every TRY_CANCEL execution has physically acknowledged cancellation,
or until the current Workflow Task reaches its absolute heartbeat deadline.
ABANDON work is deliberately excluded while remaining under exact task custody.
-/
def waitForTrackingUntil
    (owner : StreamingOwner) (deadlineMilliseconds : Nat) :
    IO (Except Error StreamingTrackingWait) :=
  waitForTrackingUntilLoop owner deadlineMilliseconds

/--
Promptly signal every accepted execution when its Workflow selects a terminal
command. This is intentionally nonblocking: the terminal Workflow Task may be
sent immediately, while retained-session disposal still owns the exact joins.
-/
def requestCancellationOfAll (owner : StreamingOwner) : IO Unit := do
  let cancellations ← owner.state.atomically do
    let state ← get
    pure <| state.tasks.map (·.requestCancel)
  for cancellation in cancellations do cancellation.cancel

private inductive CloseDecision where
  | owner (tasks : Array StreamingOwnedTask) (wake : Temporal.Cancellation)
  | wait
  | done (error : Option Error)

private def claimClose (owner : StreamingOwner) : IO CloseDecision :=
  owner.submissions.atomically do
    let freshWake ← Temporal.Cancellation.create
    owner.state.atomically do
      let state ← get
      if state.closed then
        pure (.done state.closeError)
      else if state.closing then
        pure .wait
      else
        set {
          state with
          publications := #[]
          closing := true
          wake := freshWake
        }
        pure (.owner state.tasks state.wake)

private def closeResult (owner : StreamingOwner) : IO (Except Error Unit) :=
  owner.state.atomically do
    let state ← get
    if !state.closed then
      pure (.error .batchTaskFailure)
    else
      match state.closeError with
      | some error => pure (.error error)
      | none => pure (.ok ())

/--
Cancel the stream and join every exact outer and settlement task. The first
caller owns cleanup; concurrent and later callers observe the same sticky
result.
-/
def cancelAndJoin (owner : StreamingOwner) : IO (Except Error Unit) := do
  match ← owner.claimClose with
  | .done (some error) => pure (.error error)
  | .done none => pure (.ok ())
  | .wait =>
      owner.closeDone.wait
      owner.closeResult
  | .owner tasks wake =>
      wake.cancel
      owner.abort.cancel
      let mut joinFailure := false
      for retained in tasks do retained.owned.gate.resolve (some ())
      for retained in tasks do
        retained.owned.settled.wait
        match ← IO.wait retained.owned.task with
        | .ok () => pure ()
        | .error _ => joinFailure := true
        discard <| IO.wait retained.owned.settlementTask
      let (error, finalWake) ← owner.state.atomically do
        let state ← get
        let error := match state.firstError with
          | some error => some error
          | none => if joinFailure || state.inFlight != 0 then
              some .batchTaskFailure else none
        set {
          state with
          tasks := #[]
          inFlight := 0
          cleanupSequences := #[]
          heartbeatSequences := #[]
          controlPublishing := false
          closed := true
          closeError := error
        }
        pure (error, state.wake)
      finalWake.cancel
      owner.closeDone.cancel
      match error with
      | some error => pure (.error error)
      | none => pure (.ok ())

/-- Inspect immutable ownership evidence without exposing task handles. -/
def snapshot (owner : StreamingOwner) : IO StreamingSnapshot := do
  discard <| owner.reapReadyCleanup
  owner.state.atomically do
    let state ← get
    pure state.snapshot

private def create
    (registry : Registry) (config : Config) (effects : Effects)
    (admission : Option Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation) : IO (Except Error StreamingOwner) := do
  if let some error := configError? config then return .error error
  if ← shutdown.isCancelled then return .error .shutdown
  let abort ← Temporal.Cancellation.create
  let wake ← Temporal.Cancellation.create
  let closeDone ← Temporal.Cancellation.create
  let state ← Std.Mutex.new ({ wake } : StreamingState)
  let submissions ← Std.Mutex.new ()
  pure (.ok {
    registry, admission, shutdown, config, effects, abort, state, submissions,
    closeDone
  })

end StreamingOwner

namespace BatchExecutor

private def checkOwnerCancellation : IO Unit := do
  if ← IO.checkCanceled then
    throw (IO.userError "Local Activity batch owner was cancelled")

private def ownerCancellationPollMilliseconds : Nat := 25

/-- Block without occupying a scheduler worker while retaining `IO.cancel`. -/
private partial def waitOwnedTask
    (owned : OwnedBatchTask) : IO (Except IO.Error Unit) := do
  checkOwnerCancellation
  if (← IO.hasFinished owned.task) &&
      (← IO.hasFinished owned.settlementTask) then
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
    executeWithWorkflowTime registry admission shutdown (some batchAbort) none
      request config effects (some workflowTime) (some origin)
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
    | .cancelAfterStart _ =>
        return .error (.invalidRequest
          "post-handoff Local Activity cancellation requires a retained stream")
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
          let settlementTask ← BaseIO.mapTask
            (prio := Task.Priority.default) (sync := false)
            (fun _ => pure ()) task
          -- Publish only after the retained continuation is itself terminal;
          -- consumers may then join both handles without occupying a worker.
          BaseIO.chainTask settlementTask (fun _ => settled.cancel)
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
      owned.settled.wait
      discard <| IO.wait owned.task
      discard <| IO.wait owned.settlementTask

/-- Build a concurrent batch owner over one typed Local Activity registry. -/
def ofRegistry
    (registry : Registry)
    (config : Config := {})
    (effects : Effects := {}) : BatchExecutor :=
  .mk (executeOwnedBatch registry config effects)
    (StreamingOwner.create registry config effects)

/-- Open one run-local completion stream without shared Worker admission. -/
def openStream
    (executor : BatchExecutor)
    (shutdown : Temporal.Cancellation) :
    IO (Except Error StreamingOwner) :=
  executor.openStreaming none shutdown

/-- Open one run-local completion stream under shared Worker admission. -/
def openStreamWithAdmission
    (executor : BatchExecutor)
    (admission : Temporal.Worker.LocalActivityAdmission.Admission)
    (shutdown : Temporal.Cancellation) :
    IO (Except Error StreamingOwner) :=
  executor.openStreaming (some admission) shutdown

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
