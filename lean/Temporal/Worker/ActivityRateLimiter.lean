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
  nowNanos : IO Nat := IO.monoNanosNow
  sleepMilliseconds : Nat → IO Unit := fun milliseconds =>
    IO.sleep milliseconds.toUInt32

private structure State where
  nextStartNanos : Nat := 0

structure Limiter where
  private intervalNanos : Nat
  private state : Std.Mutex State
  private effects : Effects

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

private partial def Limiter.awaitTarget
    (limiter : Limiter) (target : Nat)
    (cancelled : IO Bool) : IO Bool := do
  if ← cancelled then
    return false
  let now ← limiter.effects.nowNanos
  if now >= target then
    return true
  let remaining := target - now
  let milliseconds := max 1 ((remaining + 999999) / 1000000)
  limiter.effects.sleepMilliseconds (min milliseconds 10)
  limiter.awaitTarget target cancelled

/-- Reserve the next start instant and wait while the caller remains live. -/
def Limiter.waitUntil (limiter : Limiter) (cancelled : IO Bool) : IO Bool := do
  let now ← limiter.effects.nowNanos
  let target ← limiter.state.atomically do
    let state ← get
    let target := max now state.nextStartNanos
    set ({ nextStartNanos := target + limiter.intervalNanos } : State)
    pure target
  limiter.awaitTarget target cancelled

/-- Reserve the next start instant and wait for it, or stop on cancellation. -/
def Limiter.wait
    (limiter : Limiter) (cancellation : Grpc.Cancellation) : IO Bool := do
  limiter.waitUntil cancellation.isCancelled

end Temporal.Worker.ActivityRateLimiter
