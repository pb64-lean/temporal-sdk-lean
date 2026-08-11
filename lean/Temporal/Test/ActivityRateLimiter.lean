import Temporal.Worker.ActivityRateLimiter

namespace Temporal.Test.ActivityRateLimiter

private def expect (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

def main : IO Unit := do
  let now ← IO.mkRef (0 : Nat)
  let slept ← IO.mkRef (0 : Nat)
  let effects : Temporal.Worker.ActivityRateLimiter.Effects := {
    nowNanos := now.get
    sleepMilliseconds := fun milliseconds => do
      slept.modify (· + milliseconds)
      now.modify (· + milliseconds * 1000000)
  }
  let some limiter ←
      Temporal.Worker.ActivityRateLimiter.Limiter.create 2.0 effects
    | throw (IO.userError "valid Activity rate was rejected")
  let cancellation ← Temporal.Cancellation.create
  expect (← limiter.wait cancellation)
    "the first Activity start was unexpectedly delayed or canceled"
  expect (← limiter.wait cancellation)
    "the second Activity start was unexpectedly canceled"
  expect ((← slept.get) == 500)
    "the worker Activity limiter changed its configured spacing"
  cancellation.cancel
  expect (!(← limiter.wait cancellation))
    "the worker Activity limiter ignored cancellation"
  expect ((← slept.get) == 500)
    "a canceled Activity limiter wait kept sleeping"
  IO.println "Temporal worker Activity rate limiter tests passed"

end Temporal.Test.ActivityRateLimiter

def main : IO Unit := Temporal.Test.ActivityRateLimiter.main
