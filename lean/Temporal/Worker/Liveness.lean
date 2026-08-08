import Temporal.Cancellation
import Temporal.Proto.WorkerWire

/-!
# Activity liveness owner

An activity body may run for hours.  This owner keeps the task heartbeat-live
independently of the body, observes both worker shutdown and server-requested
cancellation every 500 ms, and does not return until the exact body task has
acknowledged cancellation and joined.

The cadence is an immediate heartbeat, a liveness tick every 500 ms, and
another heartbeat every derived interval.  The interval rule is exact: with a
positive per-task heartbeat timeout (from the polled
`PollActivityTaskQueueResponse.heartbeat_timeout`), heartbeat at 80% of that
timeout — the reference SDKs' throttle convention — floored at one 500 ms
tick and capped at the 30-second default; with no configured timeout, use the
30-second default (sixty ticks).
-/

namespace Temporal.Worker.Liveness

abbrev Cancellation := Temporal.Cancellation
abbrev HeartbeatResponse :=
  _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse

def tickMilliseconds : Nat := 500
def heartbeatEveryTicks : Nat := 60

/-- Fallback heartbeat interval when a task carries no heartbeat timeout. -/
def defaultHeartbeatIntervalMilliseconds : Nat :=
  tickMilliseconds * heartbeatEveryTicks

/--
Heartbeat interval for one task.  Rule: with a positive configured heartbeat
timeout, 80% of that timeout, floored at one `tickMilliseconds` tick and
capped at `defaultHeartbeatIntervalMilliseconds`; otherwise the default.
-/
def heartbeatIntervalMilliseconds
    (heartbeatTimeoutMilliseconds : Option Nat) : Nat :=
  match heartbeatTimeoutMilliseconds with
  | none => defaultHeartbeatIntervalMilliseconds
  | some 0 => defaultHeartbeatIntervalMilliseconds
  | some timeout =>
      max tickMilliseconds
        (min defaultHeartbeatIntervalMilliseconds (timeout * 4 / 5))

/-- Liveness ticks between heartbeats for one task's derived interval. -/
def heartbeatTicksOf (heartbeatTimeoutMilliseconds : Option Nat) : Nat :=
  max 1
    (heartbeatIntervalMilliseconds heartbeatTimeoutMilliseconds /
      tickMilliseconds)

inductive Outcome (ε α : Type) where
  | completed (value : α)
  | failed (detail : ε)
  /--
  The body was cancelled and joined.  `serverRequested` is true only when the
  Temporal server itself reported `cancel_requested` through this task's
  heartbeat.  The distinction is load-bearing for settlement:
  `RespondActivityTaskCanceled` is only legal after the server recorded a
  cancellation request, so a worker-local shutdown interruption
  (`serverRequested = false`) must settle as a failure instead.  This mirrors
  the Java Temporal SDK, which reaches a canceled respond only through
  `ActivityCanceledException` raised by a heartbeat that observed the server's
  cancellation request; any other local abort settles through
  `RespondActivityTaskFailed`.
  -/
  | canceled (serverRequested : Bool)
deriving Repr

inductive Error where
  | allocation
  | heartbeat (detail : String)
  | heartbeatException
  | timer
  | bodyJoin
  | supervisorException
deriving BEq, DecidableEq, Repr

structure Effects where
  sleepMs : Nat → IO Unit := fun milliseconds =>
    IO.sleep (UInt32.ofNat milliseconds)
  /-- Post-allocation seam; production leaves this as the no-op default. -/
  beforeSupervise : IO Unit := pure ()

private abbrev BodyTask (ε α : Type) :=
  Task (Except IO.Error (Except ε α))

private def joinBody (task : BodyTask ε α) :
    IO (Except Error (Except ε α)) := do
  match ← IO.wait task with
  | .ok result => pure (.ok result)
  | .error _ => pure (.error .bodyJoin)

private def cancelAndJoin
    (cancellation : Cancellation) (task : BodyTask ε α) :
    IO (Except Error Unit) := do
  cancellation.cancel
  match ← joinBody task with
  | .ok _ => pure (.ok ())
  | .error error => pure (.error error)

private def settledOutcome (task : BodyTask ε α) :
    IO (Except Error (Outcome ε α)) := do
  match ← joinBody task with
  | .error error => pure (.error error)
  | .ok (.ok value) => pure (.ok (.completed value))
  | .ok (.error detail) => pure (.ok (.failed detail))

private partial def supervise
    (effects : Effects)
    (shutdown bodyCancellation : Cancellation)
    (heartbeat : IO (Except String HeartbeatResponse))
    (task : BodyTask ε α)
    (ticksPerHeartbeat : Nat)
    (tick : Nat) :
    IO (Except Error (Outcome ε α)) := do
  -- Completion wins only once it is observable. Otherwise cancellation owns
  -- the same still-live task and must join it before returning.
  if ← IO.hasFinished task then
    return (← settledOutcome task)
  if ← shutdown.isCancelled then
    match ← cancelAndJoin bodyCancellation task with
    | .ok () => return .ok (.canceled false)
    | .error error => return .error error
  if tick % ticksPerHeartbeat == 0 then
    let beat ← try
      pure (Except.ok (← heartbeat) :
        Except Unit (Except String HeartbeatResponse))
    catch _ =>
      pure (Except.error () :
        Except Unit (Except String HeartbeatResponse))
    match beat with
    | .error () =>
        discard <| cancelAndJoin bodyCancellation task
        return .error .heartbeatException
    | .ok (.error detail) =>
        match ← cancelAndJoin bodyCancellation task with
        | .ok () => return .error (.heartbeat detail)
        | .error error => return .error error
    | .ok (.ok response) =>
        if response.cancel_requested then
          match ← cancelAndJoin bodyCancellation task with
          | .ok () => return .ok (.canceled true)
          | .error error => return .error error
  let slept ← try
    effects.sleepMs tickMilliseconds
    pure true
  catch _ =>
    pure false
  unless slept do
    discard <| cancelAndJoin bodyCancellation task
    return .error .timer
  supervise effects shutdown bodyCancellation heartbeat task
    ticksPerHeartbeat (tick + 1)

/--
Start and own one cooperative activity body. `body` must treat its cancellation
argument as process authority: after it becomes canceled, the body must close
and join every child, transport, and log owner before returning.

`heartbeatTimeoutMilliseconds` is the polled task's configured heartbeat
timeout; the heartbeat cadence is derived from it by
`heartbeatIntervalMilliseconds` and falls back to the 30-second default when
it is absent.
-/
def execute
    (shutdown : Cancellation)
    (heartbeat : IO (Except String HeartbeatResponse))
    (body : Cancellation → IO (Except ε α))
    (effects : Effects := {})
    (heartbeatTimeoutMilliseconds : Option Nat := none) :
    IO (Except Error (Outcome ε α)) := do
  let allocated :
      Except IO.Error (Cancellation × BodyTask ε α) ← try
    let cancellation ← Temporal.Cancellation.create
    let task ← IO.asTask (body cancellation) Task.Priority.dedicated
    pure (Except.ok (cancellation, task))
  catch error =>
    pure (Except.error error)
  match allocated with
  | .error _ => pure (.error .allocation)
  | .ok (cancellation, task) =>
      let supervised : Except Unit (Except Error (Outcome ε α)) ← try
        effects.beforeSupervise
        pure (Except.ok
          (← supervise effects shutdown cancellation heartbeat task
            (heartbeatTicksOf heartbeatTimeoutMilliseconds) 0))
      catch _ =>
        pure (Except.error ())
      match supervised with
      | Except.ok result => pure result
      | Except.error () =>
          -- Once the body task exists, even an unexpected supervisor exception
          -- must signal and join that exact task before the owner can return.
          let joined : Except Error Unit ← try
            cancelAndJoin cancellation task
          catch _ =>
            pure (Except.error .bodyJoin)
          match joined with
          | .ok () => pure (.error .supervisorException)
          | .error error => pure (.error error)

end Temporal.Worker.Liveness
