import Temporal.Worker.Liveness

namespace Temporal.Test.Liveness

open Temporal.Worker.Liveness

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test signal was dropped"

private def testHeartbeatCadenceAndCompletion : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let ticks ← IO.mkRef 0
  let heartbeats ← IO.mkRef 0
  let result : Except Error (Outcome String String) ← execute shutdown
    (do
      heartbeats.modify (· + 1)
      pure (.ok {}))
    (fun _ => do
      awaitSignal release
      pure (.ok "done"))
    {
      sleepMs := fun _ => do
        let tick ← ticks.modifyGet fun value => (value, value + 1)
        if tick == heartbeatEveryTicks then release.resolve (some ())
        IO.sleep 1
    }
  match result with
  | .ok (.completed "done") => pure ()
  | other => fail s!"liveness owner did not return body completion: {repr other}"
  expect ((← heartbeats.get) == 2)
    "heartbeat cadence was not immediate and every sixty ticks"

/--
The exact derivation rule: 80% of a positive configured heartbeat timeout,
floored at one 500 ms tick, capped at the 30 s default; absent or zero
timeouts fall back to the default.
-/
private def testHeartbeatIntervalDerivationRule : IO Unit := do
  expect (heartbeatIntervalMilliseconds none == 30_000)
    "an absent heartbeat timeout changed the default interval"
  expect (heartbeatIntervalMilliseconds (some 0) == 30_000)
    "a zero heartbeat timeout was not treated as unset"
  expect (heartbeatIntervalMilliseconds (some 5_000) == 4_000)
    "the derived interval was not 80% of the configured timeout"
  expect (heartbeatIntervalMilliseconds (some 500) == 500)
    "the derived interval lost its one-tick floor"
  expect (heartbeatIntervalMilliseconds (some 100_000) == 30_000)
    "the derived interval lost its default cap"
  expect (heartbeatTicksOf (some 5_000) == 8)
    "the derived tick cadence changed"
  expect (heartbeatTicksOf none == heartbeatEveryTicks)
    "the fallback tick cadence changed"

/--
A 5-second task heartbeat timeout derives a 4-second interval (eight ticks):
the owner heartbeats immediately and again at tick eight.  Under the 30 s
default cadence only the immediate heartbeat would have been emitted before
the body completes, so this test fails if the polled timeout stops driving
the cadence.
-/
private def testDerivedHeartbeatCadence : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let ticks ← IO.mkRef 0
  let heartbeats ← IO.mkRef 0
  let result : Except Error (Outcome String String) ← execute shutdown
    (do
      heartbeats.modify (· + 1)
      pure (.ok {}))
    (fun _ => do
      awaitSignal release
      pure (.ok "done"))
    {
      sleepMs := fun _ => do
        let tick ← ticks.modifyGet fun value => (value, value + 1)
        if tick == 8 then release.resolve (some ())
        IO.sleep 1
    }
    (heartbeatTimeoutMilliseconds := some 5_000)
  match result with
  | .ok (.completed "done") => pure ()
  | other => fail s!"derived-cadence owner changed its outcome: {repr other}"
  expect ((← heartbeats.get) == 2)
    "the heartbeat cadence was not derived from the task heartbeat timeout"

private def testServerCancellationJoinsBody : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result ← execute shutdown
    (pure (.ok { cancel_requested := true }))
    (fun cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "canceled" : Except String Unit))
    { sleepMs := fun _ => fail "canceled activity unexpectedly slept" }
  match result with
  | .ok (.canceled true) => pure ()
  | other => fail s!"server cancellation changed outcome: {repr other}"
  expect (← bodyExited.isResolved)
    "server cancellation returned before the body acknowledged and joined"

private def testShutdownCancellationJoinsBody : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  shutdown.cancel
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let heartbeatCalls ← IO.mkRef 0
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (do heartbeatCalls.modify (· + 1); pure (.ok {}))
    (fun cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "shutdown" : Except String Unit))
  match result with
  -- A worker-local shutdown carries no server cancellation request, so its
  -- outcome must be distinguishable from a heartbeat-observed cancellation:
  -- settling it as CANCELED is rejected by the Temporal frontend.
  | .ok (.canceled false) => pure ()
  | other => fail s!"worker shutdown changed outcome: {repr other}"
  expect (← bodyExited.isResolved)
    "worker shutdown returned before the body acknowledged and joined"
  expect ((← heartbeatCalls.get) == 0)
    "a shut-down activity emitted a heartbeat"

private def testHeartbeatFailureCancelsBody : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (pure (.error "network down"))
    (fun cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "canceled" : Except String Unit))
  match result with
  | .error (.heartbeat "network down") => pure ()
  | other => fail s!"heartbeat failure classification changed: {repr other}"
  expect (← bodyExited.isResolved)
    "heartbeat failure abandoned the activity body"

private def testBodyFailure : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (pure (.ok {}))
    (fun _ => pure (.error "agent failed" : Except String Unit))
    { sleepMs := fun _ => IO.sleep 1 }
  match result with
  | .ok (.failed "agent failed") => pure ()
  | other => fail s!"body failure outcome changed: {repr other}"

private def testTimerFailureCancelsAndJoinsBody : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (pure (.ok {}))
    (fun cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "timer failed" : Except String Unit))
    { sleepMs := fun _ => throw (IO.userError "injected timer failure") }
  match result with
  | .error .timer => pure ()
  | other => fail s!"timer failure changed classification: {repr other}"
  expect (← bodyExited.isResolved)
    "timer failure returned before the activity body joined"

private def testBodyTaskExceptionIsJoinFailure : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (pure (.ok {}))
    (fun _ =>
      (throw (IO.userError "injected body task exception") :
        IO (Except String Unit)))
    { sleepMs := fun _ => IO.sleep 1 }
  match result with
  | .error .bodyJoin => pure ()
  | other => fail s!"body task exception changed classification: {repr other}"

private def testPostAllocationExceptionCancelsAndJoinsBody : IO Unit := do
  let shutdown ← Temporal.Cancellation.create
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Outcome String Unit) ← execute shutdown
    (pure (.ok {}))
    (fun cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "supervisor exception" : Except String Unit))
    {
      beforeSupervise :=
        throw (IO.userError "injected post-allocation supervisor exception")
    }
  match result with
  | .error .supervisorException => pure ()
  | other =>
      fail s!"post-allocation exception changed classification: {repr other}"
  expect (← bodyExited.isResolved)
    "post-allocation supervisor exception abandoned the activity body"

def run : IO Unit := do
  testHeartbeatCadenceAndCompletion
  testHeartbeatIntervalDerivationRule
  testDerivedHeartbeatCadence
  testServerCancellationJoinsBody
  testShutdownCancellationJoinsBody
  testHeartbeatFailureCancelsBody
  testBodyFailure
  testTimerFailureCancelsAndJoinsBody
  testBodyTaskExceptionIsJoinFailure
  testPostAllocationExceptionCancelsAndJoinsBody
  IO.println "Temporal activity liveness tests passed"

end Temporal.Test.Liveness

def main : IO Unit :=
  Temporal.Test.Liveness.run
