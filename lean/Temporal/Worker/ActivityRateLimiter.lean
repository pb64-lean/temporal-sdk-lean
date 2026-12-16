module

public import Grpc.Cancellation
public import Std.Sync.Mutex

public section

/-!
# Worker-local Activity start-rate limiting

This limiter spaces starts of polled Activity tasks across one Worker process.
It is intentionally separate from the server-managed task-queue dispatch rate.
-/

namespace Temporal.Worker.ActivityRateLimiter

structure Effects where
  /-- Monotonic pacing clock, sampled outside the limiter mutex. -/
  nowNanos : IO Nat := IO.monoNanosNow
  sleepMilliseconds : Nat → IO Unit := fun milliseconds =>
    IO.sleep milliseconds.toUInt32
  /-- A provisional turn can be returned before its pacing delay elapses. -/
  waitForRelease : Nat → Grpc.Cancellation → IO Unit := fun milliseconds released => do
    let timer ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat milliseconds)).block
    discard <| (Std.Async.Selectable.one #[
      Std.Async.Selectable.case timer.selector fun _ => pure (),
      Std.Async.Selectable.case released.selector fun _ => pure ()
    ]).block

private structure State where
  nextStartNanos : Nat := 0
  pending : Option Grpc.Cancellation := none

structure Limiter where
  private intervalNanos : Nat
  private state : Std.Mutex State
  private effects : Effects
  /-- Observe a failed try-lock outside the mutex, before waiting for its holder. -/
  private onClaimContention : BaseIO Unit := pure ()

def Limiter.create (ratePerSecond : Float) (effects : Effects := {}) :
    IO (Option Limiter) := do
  if !ratePerSecond.isFinite || ratePerSecond <= 0.0 then
    pure none
  else
    let interval := (1000000000.0 / ratePerSecond).ceil.toUInt64.toNat
    pure (some {
      intervalNanos := max 1 interval
      state := ← Std.Mutex.new {}
      effects
    })

/-- A provisional start. Claim at dispatch, or return unused capacity on early exit. -/
structure Reservation where
  private mk ::
  private limiter : Limiter
  private previous : Nat
  private released : Grpc.Cancellation

inductive ClaimResult where
  | claimed
  | cancelled
  | expired
  | superseded
deriving BEq, Repr

-- The sticky wake signal identifies this exact turn, even across refunds at
-- the same timestamp. Clearing or replacing it permanently retires the turn.
private def Reservation.owns (turn : Reservation) (current : State) : BaseIO Bool := do
  let some pending := current.pending | return false
  pending.same turn.released

private def Reservation.refund (turn : Reservation) {m : Type → Type}
    [Monad m] [MonadLiftT (ST IO.RealWorld) m] [MonadLiftT BaseIO m] :
    Std.AtomicT State m Bool := do
  let current ← get
  unless ← turn.owns current do return false
  set { current with pending := none, nextStartNanos := turn.previous }
  return true

def Reservation.releaseUnused (turn : Reservation) : BaseIO Unit := do
  if ← turn.limiter.state.atomically turn.refund then turn.released.cancel

private def cancellationRequested (cancelled tokenCancelled : IO Bool) : IO Bool := do
  return (← cancelled) || (← tokenCancelled)

private def Reservation.claimCurrent (turn : Reservation) (cancelled tokenCancelled : IO Bool)
    (deadlineNanos : Option Nat) (deadlineNowNanos : Option (IO Nat)) : IO ClaimResult := do
  let limiter := turn.limiter
  let isCancelled := cancellationRequested cancelled tokenCancelled
  let reject (result : ClaimResult) : IO ClaimResult := do
    turn.releaseUnused
    return result
  let expired : IO ClaimResult := do
    -- The clock that observed expiry may also have cancelled the Activity.
    reject (if ← isCancelled then .cancelled else .expired)
  try
    repeat
      if ← isCancelled then return ← reject .cancelled
      if let (some cutoff, some read) := (deadlineNanos, deadlineNowNanos) then
        if (← read) >= cutoff then return ← expired
      let dispatchNanos ← limiter.effects.nowNanos
      if deadlineNowNanos.isNone && deadlineNanos.any (dispatchNanos >= ·) then
        return ← expired
      -- An arbitrary callback here could invalidate both clock samples.
      if ← tokenCancelled then return ← reject .cancelled
      let attempted ← limiter.state.tryAtomically do
        let current ← get
        unless ← turn.owns current do return ClaimResult.superseded
        set { current with
          pending := none
          nextStartNanos := max current.nextStartNanos (dispatchNanos + limiter.intervalNanos) }
        return ClaimResult.claimed
      if let some result := attempted then return result
      -- Wait out contention, then discard both samples before retrying.
      limiter.onClaimContention
      if ← isCancelled then return ← reject .cancelled
      unless ← limiter.state.atomically (do turn.owns (← get)) do return .superseded
  catch error =>
    turn.releaseUnused
    throw error

/-- Sample an independent deadline clock before the pacing clock. These IO reads
are non-atomic, so one pass gives O(1) clock reads per uncontended claim and
anchors spacing to dispatch even when the deadline read blocks or both clocks tick.

Each attempt runs `cancelled` before sampling either clock. Expiry rechecks it
so cancellation takes precedence. Contention rechecks it before retrying with
fresh samples. No callback runs between the final samples and commit. Pass
concrete `Grpc.Cancellation` tokens in `cancellations` to detect cancellation
during sampling. Only these tokens are checked just before `tryAtomically`.

`Grpc.Cancellation.isCancelled` takes a mutex and has no lock-free equivalent.
Check callbacks and tokens outside the limiter mutex to preserve token-before-limiter lock
order and return immediately on commit without taking any cleanup locks. -/
def Reservation.claim (turn : Reservation) (cancellations : Array Grpc.Cancellation := #[])
    (deadlineNanos : Option Nat := none)
    (deadlineNowNanos : Option (IO Nat) := none)
    (cancelled : IO Bool := pure false) : IO ClaimResult :=
  turn.claimCurrent cancelled (cancellations.anyM Grpc.Cancellation.isCancelled)
    deadlineNanos deadlineNowNanos

private inductive Admission where
  | admitted (turn : Reservation)
  | wait (nanos : Nat) (pending : Option Grpc.Cancellation)

/-- Wait for admission or the exclusive deadline. Only durations can be
compared across the deadline clock and the limiter's pacing clock. A paused
deadline clock does not stop the limiter from admitting the next start.
Callbacks and token checks run outside the mutex. A cancellation observed
immediately after admission returns the provisional turn. -/
def Limiter.reserveUntil (limiter : Limiter) (cancelled : IO Bool := pure false)
    (deadlineNanos : Option Nat := none)
    (deadlineNowNanos : Option (IO Nat) := none)
    (cancellations : Array Grpc.Cancellation := #[]) : IO (Option Reservation) := do
  let isCancelled := cancellationRequested cancelled (cancellations.anyM Grpc.Cancellation.isCancelled)
  if ← isCancelled then return none
  let released ← Grpc.Cancellation.create
  repeat
    -- A cancellation callback can block on another waiter. Sample both clocks
    -- after it returns, including when retrying after a sleep or a refund.
    if ← isCancelled then return none
    let (now, remaining) ← match deadlineNanos, deadlineNowNanos with
      | some cutoff, some read => do
          let remaining := cutoff - (← read)
          pure (← limiter.effects.nowNanos, some remaining)
      | _, _ => do
          let now ← limiter.effects.nowNanos
          pure (now, deadlineNanos.map (· - now))
    if remaining == some 0 then return none
    let admission : Admission ← limiter.state.atomically do
      let current ← get
      let next := current.nextStartNanos
      if now >= next then
        set { current with nextStartNanos := now + limiter.intervalNanos, pending := some released }
        return .admitted (.mk limiter next released)
      let delay := next - now
      pure (.wait (min delay (remaining.getD delay)) current.pending)
    match admission with
    | .admitted turn =>
        let stop ← try isCancelled catch error =>
          turn.releaseUnused
          throw error
        if stop then
          turn.releaseUnused
          return none
        return some turn
    | .wait nanos pending =>
        let ms := min 10 ((nanos + 999999) / 1000000)
        match pending with
        | none => limiter.effects.sleepMilliseconds ms
        | some wake => limiter.effects.waitForRelease ms wake

/-- Wait and consume a turn immediately when no further dispatch checks are needed.
`reserveUntil` checks `cancelled` before reading the clocks and again after
admission, outside the mutex. Each claim checks it before the final clock reads
so a callback returning `false` cannot bypass expiry or leave stale spacing.
Expiry and contention recheck it only on paths that discard those samples.
Pass concrete `Grpc.Cancellation` tokens in `cancellations` to also observe
cancellation during the final reads, just before `tryAtomically` and without
running user code. -/
def Limiter.waitUntil (limiter : Limiter) (cancelled : IO Bool := pure false)
    (deadlineNanos : Option Nat := none)
    (deadlineNowNanos : Option (IO Nat) := none)
    (cancellations : Array Grpc.Cancellation := #[]) : IO Bool := do
  repeat
    let some turn ← limiter.reserveUntil cancelled deadlineNanos deadlineNowNanos cancellations
      | return false
    match ← turn.claim cancellations deadlineNanos deadlineNowNanos cancelled with
    | .claimed => return true
    | .cancelled | .expired => return false
    | .superseded => continue

/-- Wait for the next available start instant or stop on cancellation. -/
def Limiter.wait
    (limiter : Limiter) (cancellation : Grpc.Cancellation) : IO Bool := do
  limiter.waitUntil (cancellations := #[cancellation])

end Temporal.Worker.ActivityRateLimiter
