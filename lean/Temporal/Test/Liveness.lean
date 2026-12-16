import Temporal.Worker.Liveness

namespace Temporal.Test.Liveness

open Temporal.Worker.Liveness

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def contains (whole fragment : String) : Bool :=
  (whole.splitOn fragment).length > 1

private def expectBodyOk [BEq α] [Repr α]
    (body : Except String α) (expected : α) (detail : String) : IO Unit := do
  match body with
  | .ok actual => expectEq actual expected detail
  | .error error => fail s!"{detail}: body failed with {error}"

private def expectBodyError
    (body : Except String α) (expected : String) (detail : String) : IO Unit := do
  match body with
  | .ok _ => fail s!"{detail}: body unexpectedly completed"
  | .error actual => expectEq actual expected detail

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test signal was dropped"

private def successfulHeartbeat : HeartbeatResponse := {}

/-!
## User-driven recording and aggregation
-/

/--
An Activity which does not call its heartbeat capability must not be kept alive
by its Worker.  Leave the body alive briefly so the owner has an opportunity to
make an unsolicited call if that behavior regresses.
-/
private def testNoUnsolicitedHeartbeat : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let calls ← IO.mkRef (0 : Nat)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun _ => do
      calls.modify (· + 1)
      pure (.ok successfulHeartbeat))
    (fun _ _ _ => do
      IO.sleep 20
      pure (.ok "done"))
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "an un-heartbeated Activity changed its body result"
      expectEq settlement.latest none
        "an un-heartbeated Activity gained recorded details"
  | .error error =>
      fail s!"an un-heartbeated Activity failed supervision: {repr error}"
  expectEq (← calls.get) 0
    "the Worker emitted an unsolicited Activity heartbeat"

/--
A completed body must cancel and join its real native deadline timer without
waiting for the effective 4.5-second buffered start-to-close deadline. The
accepted heartbeat forces supervision into `waitEvent` before the body is
allowed to return.
-/
private def testCompletedBodyCancelsRealTimerPromptly : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let sendStarted : IO.Promise (Option Unit) ← IO.Promise.new
  let started ← IO.monoMsNow
  let result : Except Error (Settlement Unit String String) ← execute shutdown
    (fun _ => do
      sendStarted.resolve (some ())
      pure (.ok successfulHeartbeat))
    (fun record _ _ => do
      expect (← record ())
        "the real-timer body could not publish its first heartbeat"
      awaitSignal sendStarted
      pure (.ok "done"))
    (startToCloseTimeoutMilliseconds := some 500)
    (localTimeoutBufferMilliseconds := 4_000)
  let elapsed := (← IO.monoMsNow) - started
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "canceling the real timer changed the completed body result"
      expect (!settlement.suppressSettlement)
        "canceling the real timer suppressed a legal terminal settlement"
  | .error error =>
      fail s!"real-timer completion failed supervision: {repr error}"
  expect (elapsed < 2_000)
    s!"completed Activity waited {elapsed} ms for its canceled deadline timer"

/-- The aggregation interval follows Core's default, ratio, and maximum. -/
private def testHeartbeatThrottleDerivation : IO Unit := do
  expectEq defaultLocalActivityTimeoutBufferMilliseconds 5_000
    "the local Activity timeout grace changed"
  expectEq (heartbeatThrottleMilliseconds none) 30_000
    "an absent timeout changed the default heartbeat throttle"
  expectEq (heartbeatThrottleMilliseconds (some 0)) 30_000
    "a zero timeout was not treated as absent"
  expectEq (heartbeatThrottleMilliseconds (some 5_000)) 4_000
    "the heartbeat throttle was not 80% of the task timeout"
  expectEq (heartbeatThrottleMilliseconds (some 100_000)) 60_000
    "the heartbeat throttle exceeded the Worker maximum"

/--
The first user record wakes the owner immediately, while recording itself does
not wait for the heartbeat RPC.  The callback waits for proof that `record`
returned; an in-line RPC implementation would deadlock this test.
-/
private def testFirstHeartbeatIsImmediateAndNonblocking : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let recordReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let sendStarted : IO.Promise (Option Unit) ← IO.Promise.new
  let calls ← IO.mkRef (0 : Nat)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      calls.modify (· + 1)
      expectEq details "first"
        "the first heartbeat RPC received different details"
      sendStarted.resolve (some ())
      awaitSignal recordReturned
      pure (.ok successfulHeartbeat))
    (fun record _ _ => do
      expect (← record "first")
        "the live owner rejected its first heartbeat record"
      recordReturned.resolve (some ())
      awaitSignal sendStarted
      pure (.ok "done"))
    {
      sleepMilliseconds := fun _ _ =>
        fail "the first heartbeat was delayed behind a throttle timer"
    }
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "the first-heartbeat body result changed"
      expectEq settlement.latest (some "first")
        "the owner did not retain the first user record"
  | .error error =>
      fail s!"first-heartbeat supervision failed: {repr error}"
  expectEq (← calls.get) 1
    "the first user heartbeat was not sent exactly once"

/--
An accepted first record linearizes before the body return which follows it.
Even when the body has already settled before supervision begins, the owner
must start that report before closing its heartbeat state.
-/
private def testAcceptedFirstHeartbeatPrecedesSettlement : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let sent ← IO.mkRef (#[] : Array String)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      sent.modify (·.push details)
      pure (.ok successfulHeartbeat))
    (fun record _ _ => do
      expect (← record "accepted-first")
        "the live owner rejected the body's first heartbeat"
      bodyReturned.resolve (some ())
      pure (.ok "done"))
    { beforeSupervise := awaitSignal bodyReturned }
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "the immediately settled body changed its result"
      expectEq settlement.latest (some "accepted-first")
        "the immediately settled body lost its accepted heartbeat"
      expectEq settlement.pending none
        "the flushed first heartbeat remained pending at settlement"
  | .error error =>
      fail s!"accepted-first-heartbeat supervision failed: {repr error}"
  expectEq (← sent.get) #["accepted-first"]
    "the accepted first heartbeat was not sent before settlement"

/--
Body completion remains authoritative over late server control flags, but a
final NOT_FOUND response proves the token is already gone and must survive in
the settlement so the runtime can suppress its terminal RPC.
-/
private def testFinalHeartbeatNotFoundSurvivesFastCompletion : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let bodyReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let calls ← IO.mkRef (0 : Nat)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      calls.modify (· + 1)
      expectEq details "final-progress"
        "the final NOT_FOUND heartbeat received different details"
      pure (.error .notFound))
    (fun record _ _ => do
      expect (← record "final-progress")
        "the live owner rejected its final heartbeat"
      bodyReturned.resolve (some ())
      pure (.ok "done"))
    { beforeSupervise := awaitSignal bodyReturned }
  let expected : CancellationInfo := { primary := .notFound }
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "final NOT_FOUND changed the completed body result"
      expectEq settlement.interruption (some expected)
        "final NOT_FOUND lost task-token ownership evidence"
      expect settlement.suppressSettlement
        "final NOT_FOUND did not suppress terminal settlement"
      expectEq settlement.latest (some "final-progress")
        "final NOT_FOUND lost the latest heartbeat details"
  | .error error =>
      fail s!"final-NOT_FOUND supervision failed: {repr error}"
  expectEq (← calls.get) 1
    "the final NOT_FOUND heartbeat was not attempted exactly once"

private def expectClosingNotFound
    (result : Except Error (Settlement String String String))
    (sent : Array String) : IO Unit := do
  let .ok settlement := result | fail "closing heartbeat supervision failed"
  expectBodyOk settlement.body "done" "closing heartbeat changed the body result"
  expectEq sent #["first"] "the closing heartbeat was not sent exactly once"
  expectEq settlement.latest (some "first") "the closing heartbeat was lost"
  expectEq settlement.pending none "the closing heartbeat remained pending"
  expectEq settlement.interruption (some { primary := .notFound })
    "a timeout displaced the closing heartbeat's NOT_FOUND"
  expect settlement.suppressSettlement "NOT_FOUND allowed a terminal RPC"

/-- Finish the body during initialization or the first deadline check.
Even a throwing clock must preserve the result and closing heartbeat. -/
private def testCloseDuringClockRead (now : IO Nat) (closeOnRead : Nat := 2) : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clockEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let joinTask ← IO.mkRef (fail "missing body task" : IO Unit)
  let reads ← IO.mkRef 0
  let sent ← IO.mkRef (#[] : Array String)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      sent.modify (·.push details)
      pure (.error .notFound))
    (fun record _ _ => do
      awaitSignal clockEntered
      expect (← record "first") "the closing body could not record"
      pure (.ok "done"))
    {
      observeBody := fun _ finished => joinTask.set finished
      nowMilliseconds := do
        let read ← reads.modifyGet fun n => (n + 1, n + 1)
        if read < closeOnRead then return 0
        clockEntered.resolve (some ())
        (← joinTask.get)
        now
    }
    (heartbeatTimeoutMilliseconds := some 100)
    (localTimeoutBufferMilliseconds := 0)
  expectEq (← reads.get) closeOnRead "the body did not close during the supervisor clock read"
  expectClosingNotFound result (← sent.get)

/-- Keep both the body and its report live until the timer wins selection.
Join the body task before the timeout latch and only then release NOT_FOUND. -/
private def testCloseAfterInFlightTimerWins (throwAfterClose : Bool) : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let recorded : IO.Promise (Option Unit) ← IO.Promise.new
  let sending : IO.Promise (Option Unit) ← IO.Promise.new
  let timerWon : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseReport : IO.Promise (Option Unit) ← IO.Promise.new
  let joinTask ← IO.mkRef (fail "missing body task" : IO Unit)
  let sent ← IO.mkRef (#[] : Array String)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      sent.modify (·.push details)
      sending.resolve (some ())
      awaitSignal releaseReport
      pure (.error .notFound))
    (fun record _ _ => do
      expect (← record "first") "the in-flight heartbeat was rejected"
      recorded.resolve (some ())
      awaitSignal timerWon
      pure (.ok "done"))
    {
      observeBody := fun _ finished => joinTask.set finished
      beforeSupervise := awaitSignal recorded
      nowMilliseconds := pure 0
      sleepMilliseconds := fun _ _ => awaitSignal sending
      beforeInFlightTimeout := do
        timerWon.resolve (some ())
        (← joinTask.get)
        releaseReport.resolve (some ())
        if throwAfterClose then fail "timer failed after body completion"
    }
    (heartbeatTimeoutMilliseconds := some 100)
    (localTimeoutBufferMilliseconds := 0)
  expectClosingNotFound result (← sent.get)

/--
Shutdown may win while a heartbeat is in flight. The owner still joins and
inspects that exact report, so a concurrent NOT_FOUND prevents the later
WorkerShutdown failure RPC from targeting a vanished token.
-/
private def testShutdownInspectsInFlightNotFound : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let bodyObservedShutdown : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun details => do
      expectEq details "in-flight"
        "the shutdown-racing heartbeat received different details"
      shutdown.cancel
      awaitSignal bodyObservedShutdown
      pure (.error .notFound))
    (fun record _ cancellation => do
      expect (← record "in-flight")
        "the owner rejected the shutdown-racing heartbeat"
      cancellation.wait
      bodyObservedShutdown.resolve (some ())
      pure (.error "shutdown"))
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "shutdown"
        "shutdown/NOT_FOUND changed the joined body result"
      expect settlement.suppressSettlement
        "shutdown discarded in-flight NOT_FOUND ownership evidence"
      let some info := settlement.interruption
        | fail "shutdown/NOT_FOUND omitted interruption evidence"
      expectEq info.primary .workerShutdown
        "the selected shutdown event lost first-interruption precedence"
  | .error error =>
      fail s!"shutdown/in-flight-NOT_FOUND supervision failed: {repr error}"

/--
The first record is sent as A. Records B and C made before the throttle opens
coalesce to C, while `latest` still proves that the user record was retained.
-/
private def testRapidHeartbeatsCoalesceLatest : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clock ← IO.mkRef (100 : Nat)
  let delays ← IO.mkRef (#[] : Array Nat)
  let sent ← IO.mkRef (#[] : Array String)
  let releaseBody : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun details => do
      sent.modify (·.push details)
      if details == "C" then releaseBody.resolve (some ())
      pure (.ok successfulHeartbeat))
    (fun record _ _ => do
      expect (← record "A") "the owner rejected heartbeat A"
      expect (← record "B") "the owner rejected heartbeat B"
      expect (← record "C") "the owner rejected heartbeat C"
      awaitSignal releaseBody
      pure (.ok "done"))
    {
      nowMilliseconds := clock.get
      sleepMilliseconds := fun milliseconds _ => do
        delays.modify (·.push milliseconds)
        clock.modify (· + milliseconds)
        IO.sleep 1
    }
    (defaultThrottleMilliseconds := 4_000)
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "done"
        "the coalesced-heartbeat body result changed"
      expectEq settlement.latest (some "C")
        "the latest user heartbeat was not retained"
      expectEq settlement.pending none
        "a sent coalesced heartbeat remained pending"
  | .error error =>
      fail s!"coalesced-heartbeat supervision failed: {repr error}"
  expectEq (← sent.get) #["A", "C"]
    "rapid A/B/C heartbeats were not sent as A followed by latest C"
  let waits ← delays.get
  expect (waits.size > 0)
    "coalesced heartbeats did not wait for the throttle"
  expectEq waits[0]! 4_000
    "coalesced heartbeats used the wrong aggregation throttle"

/-!
## Server and transport interruption
-/

private def checkControlResponse
    (response : HeartbeatResponse)
    (expected : CancellationInfo)
    (label : String) : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun details => do
      expectEq details "control"
        s!"{label} heartbeat received different details"
      pure (.ok response))
    (fun record cancellationInfo cancellation => do
      expect (← record "control")
        s!"{label} heartbeat record was rejected"
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "acknowledged"))
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "acknowledged"
        s!"{label} changed the joined body result"
      expectEq settlement.interruption (some expected)
        s!"{label} changed the settlement cancellation information"
  | .error error =>
      fail s!"{label} supervision failed: {repr error}"
  expect (← bodyExited.isResolved)
    s!"{label} returned before the canceled body joined"
  expectEq (← observed.get) (some expected)
    s!"{label} was not visible through the body cancellation-info capability"

/-- Cancel takes precedence over reset and pause, without discarding flags. -/
private def testControlFlagsAndPrecedence : IO Unit := do
  checkControlResponse
    {
      cancel_requested := true
      activity_reset := true
      activity_paused := true
    }
    {
      primary := .serverCancelled
      cancelRequested := true
      activityReset := true
      activityPaused := true
    }
    "cancel/reset/pause response"
  checkControlResponse
    { activity_reset := true, activity_paused := true }
    {
      primary := .serverReset
      activityReset := true
      activityPaused := true
    }
    "reset/pause response"
  checkControlResponse
    { activity_paused := true }
    { primary := .serverPaused, activityPaused := true }
    "pause response"

/--
Server cancellation wakes the body but does not evict its heartbeat owner.
Cleanup may continue heartbeating until the body returns its acknowledgment.
-/
private def testCancellationCleanupHeartbeatIsSent : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clock ← IO.mkRef (0 : Nat)
  let sent ← IO.mkRef (#[] : Array String)
  let cleanupSent : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun details => do
      sent.modify (·.push details)
      if details == "request-cancel" then
        pure (.ok { cancel_requested := true })
      else if details == "cleanup-progress" then
        cleanupSent.resolve (some ())
        pure (.ok successfulHeartbeat)
      else
        fail s!"unexpected cancellation-cleanup heartbeat: {details}")
    (fun record _ cancellation => do
      expect (← record "request-cancel")
        "the owner rejected the cancellation-triggering heartbeat"
      cancellation.wait
      expect (← record "cleanup-progress")
        "the canceled Activity's live heartbeat owner rejected cleanup progress"
      awaitSignal cleanupSent
      pure (.error "acknowledged"))
    {
      nowMilliseconds := clock.get
      sleepMilliseconds := fun milliseconds _ => do
        clock.modify (· + milliseconds)
        IO.sleep 1
    }
    (defaultThrottleMilliseconds := 10)
  let expected : CancellationInfo := {
    primary := .serverCancelled
    cancelRequested := true
  }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "acknowledged"
        "cleanup heartbeating changed the canceled body result"
      expectEq settlement.interruption (some expected)
        "cleanup heartbeating changed cancellation evidence"
      expect (!settlement.suppressSettlement)
        "server cancellation incorrectly discarded terminal ownership"
  | .error error =>
      fail s!"cancellation-cleanup heartbeat supervision failed: {repr error}"
  expectEq (← sent.get) #["request-cancel", "cleanup-progress"]
    "the heartbeat owner stopped before cancellation cleanup completed"

/-- Ordinary heartbeat RPC errors are reported but do not stop the Activity. -/
private def testGenericHeartbeatFailureIsNonfatal : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let reported : IO.Promise (Option Unit) ← IO.Promise.new
  let reports ← IO.mkRef (#[] : Array String)
  let wasCancelled ← IO.mkRef false
  let observedInfo ← IO.mkRef (none : Option CancellationInfo)
  let result : Except Error (Settlement String String String) ← execute shutdown
    (fun _ => pure (.error (.other "network unavailable")))
    (fun record cancellationInfo cancellation => do
      expect (← record "retry-later")
        "the generic-error heartbeat record was rejected"
      awaitSignal reported
      wasCancelled.set (← cancellation.isCancelled)
      observedInfo.set (← cancellationInfo)
      pure (.ok "continued"))
    {
      reportHeartbeatFailure := fun detail => do
        reports.modify (·.push detail)
        reported.resolve (some ())
    }
  match result with
  | .ok settlement =>
      expectBodyOk settlement.body "continued"
        "an ordinary heartbeat failure changed the body result"
      expectEq settlement.interruption none
        "an ordinary heartbeat failure became an interruption"
      expectEq settlement.latest (some "retry-later")
        "an ordinary heartbeat failure lost the user record"
  | .error error =>
      fail s!"an ordinary heartbeat failure killed supervision: {repr error}"
  expectEq (← wasCancelled.get) false
    "an ordinary heartbeat failure canceled the Activity"
  expectEq (← observedInfo.get) none
    "an ordinary heartbeat failure published cancellation information"
  let messages ← reports.get
  expectEq messages.size 1
    "an ordinary heartbeat failure was not reported exactly once"
  expect (contains messages[0]! "network unavailable")
    "the heartbeat failure report lost its cause"

/-- NotFound means the server no longer owns the task token. -/
private def testNotFoundInterruptsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => pure (.error .notFound))
    (fun record cancellationInfo cancellation => do
      expect (← record "lost-token")
        "the NotFound heartbeat record was rejected"
      cancellation.wait
      expect (!(← record "after-token-loss"))
        "the owner accepted a heartbeat after losing the task token"
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "stopped"))
  let expected : CancellationInfo := { primary := .notFound }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "stopped"
        "NotFound changed the joined body result"
      expectEq settlement.interruption (some expected)
        "NotFound changed the settlement interruption"
      expect settlement.suppressSettlement
        "NotFound did not suppress terminal settlement"
  | .error error =>
      fail s!"NotFound supervision failed: {repr error}"
  expect (← bodyExited.isResolved)
    "NotFound returned before the Activity body joined"
  expectEq (← observed.get) (some expected)
    "NotFound was not visible to the Activity body"
  expect CancellationReason.notFound.suppressesSettlement
    "NotFound no longer suppresses an invalid terminal settlement"

/-- The local heartbeat deadline applies even when the Activity never records. -/
private def testHeartbeatTimeoutInterruptsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clock ← IO.mkRef (0 : Nat)
  let delays ← IO.mkRef (#[] : Array Nat)
  let heartbeatCalls ← IO.mkRef (0 : Nat)
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => do
      heartbeatCalls.modify (· + 1)
      pure (.ok successfulHeartbeat))
    (fun _ cancellationInfo cancellation => do
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "timed out"))
    {
      nowMilliseconds := clock.get
      sleepMilliseconds := fun milliseconds _ => do
        delays.modify (·.push milliseconds)
        clock.modify (· + milliseconds)
    }
    (heartbeatTimeoutMilliseconds := some 100)
    (localTimeoutBufferMilliseconds := 0)
  let expected : CancellationInfo := { primary := .timedOut }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "timed out"
        "heartbeat timeout changed the joined body result"
      expectEq settlement.interruption (some expected)
        "heartbeat timeout changed the settlement interruption"
      expect settlement.suppressSettlement
        "heartbeat timeout did not suppress terminal settlement"
      expectEq settlement.latest none
        "heartbeat timeout manufactured heartbeat details"
  | .error error =>
      fail s!"heartbeat-timeout supervision failed: {repr error}"
  expect (← bodyExited.isResolved)
    "heartbeat timeout returned before the Activity body joined"
  expectEq (← observed.get) (some expected)
    "heartbeat timeout was not visible to the Activity body"
  expectEq (← heartbeatCalls.get) 0
    "heartbeat timeout caused an unsolicited heartbeat"
  let waits ← delays.get
  expect (waits.size > 0) "heartbeat timeout did not arm a local timer"
  expectEq waits[0]! 100 "heartbeat timeout armed the wrong local deadline"

/-- A completed report resets heartbeat timeout from completion, including grace. -/
private def testHeartbeatCompletionResetsBufferedTimeout : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clock ← IO.mkRef (0 : Nat)
  let bodyRecorded : IO.Promise (Option Unit) ← IO.Promise.new
  let delays ← IO.mkRef (#[] : Array Nat)
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun details => do
      expectEq details "reset-deadline"
        "the timeout-reset heartbeat received different details"
      clock.modify (· + 40)
      pure (.ok successfulHeartbeat))
    (fun record _ cancellation => do
      expect (← record "reset-deadline")
        "the owner rejected the timeout-reset heartbeat"
      bodyRecorded.resolve (some ())
      cancellation.wait
      pure (.error "timed out after reset"))
    {
      nowMilliseconds := clock.get
      sleepMilliseconds := fun milliseconds _ => do
        delays.modify (·.push milliseconds)
        clock.modify (· + milliseconds)
      beforeSupervise := awaitSignal bodyRecorded
    }
    (heartbeatTimeoutMilliseconds := some 100)
    (localTimeoutBufferMilliseconds := 25)
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "timed out after reset"
        "the reset heartbeat timeout changed the body result"
      expect settlement.suppressSettlement
        "the reset heartbeat timeout did not suppress terminal settlement"
  | .error error =>
      fail s!"heartbeat-timeout reset supervision failed: {repr error}"
  let waits ← delays.get
  expect (waits.size > 0)
    "the reset heartbeat timeout did not arm its replacement timer"
  expectEq waits[0]! 125
    "heartbeat completion did not reset timeout plus local grace"

/-- Start-to-close is locally enforced even when no heartbeat timeout exists. -/
private def testStartToCloseTimeoutInterruptsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let clock ← IO.mkRef (0 : Nat)
  let delays ← IO.mkRef (#[] : Array Nat)
  let heartbeatCalls ← IO.mkRef (0 : Nat)
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => do
      heartbeatCalls.modify (· + 1)
      pure (.ok successfulHeartbeat))
    (fun _ cancellationInfo cancellation => do
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "start-to-close timed out"))
    {
      nowMilliseconds := clock.get
      sleepMilliseconds := fun milliseconds _ => do
        delays.modify (·.push milliseconds)
        clock.modify (· + milliseconds)
    }
    (startToCloseTimeoutMilliseconds := some 75)
    (localTimeoutBufferMilliseconds := 0)
  let expected : CancellationInfo := { primary := .timedOut }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "start-to-close timed out"
        "start-to-close timeout changed the joined body result"
      expectEq settlement.interruption (some expected)
        "start-to-close timeout changed the settlement interruption"
      expect settlement.suppressSettlement
        "start-to-close timeout did not suppress terminal settlement"
      expectEq settlement.latest none
        "start-to-close timeout manufactured heartbeat details"
  | .error error =>
      fail s!"start-to-close supervision failed: {repr error}"
  expect (← bodyExited.isResolved)
    "start-to-close timeout returned before the Activity body joined"
  expectEq (← observed.get) (some expected)
    "start-to-close timeout was not visible to the Activity body"
  expectEq (← heartbeatCalls.get) 0
    "start-to-close timeout caused an unsolicited heartbeat"
  let waits ← delays.get
  expect (waits.size > 0) "start-to-close timeout did not arm a local timer"
  expectEq waits[0]! 75
    "start-to-close timeout armed the wrong local deadline"

/-!
## Local ownership failures
-/

private def testStartToCloseUsesRemainingBudget : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let now ← IO.mkRef 60
  let waits ← IO.mkRef (#[] : Array Nat)
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => fail "unexpected heartbeat during start-to-close timeout")
    (fun _ _ cancellation => do
      cancellation.wait
      pure (.error "interrupted"))
    {
      nowMilliseconds := now.get
      sleepMilliseconds := fun ms _ => do
        waits.modify (·.push ms)
        now.modify (· + ms)
    }
    (localTimeoutBufferMilliseconds := 5)
    (startToCloseDeadlineMilliseconds := some 75)
  let .ok settlement := result | fail "absolute Activity deadline failed"
  expectEq (← waits.get) #[20] "admission time was added back to the Activity deadline"
  expect (settlement.suppressSettlement &&
      settlement.interruption.any (·.primary == .timedOut))
    "absolute deadline did not retain server timeout ownership"

private def testShutdownInterruptsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  shutdown.cancel
  let heartbeatCalls ← IO.mkRef (0 : Nat)
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => do
      heartbeatCalls.modify (· + 1)
      pure (.ok successfulHeartbeat))
    (fun _ cancellationInfo cancellation => do
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "shutdown"))
  let expected : CancellationInfo := { primary := .workerShutdown }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "shutdown"
        "Worker shutdown changed the joined body result"
      expectEq settlement.interruption (some expected)
        "Worker shutdown changed the settlement interruption"
      expect (!settlement.suppressSettlement)
        "Worker shutdown incorrectly discarded terminal ownership"
  | .error error =>
      fail s!"Worker shutdown supervision failed: {repr error}"
  expect (← bodyExited.isResolved)
    "Worker shutdown returned before the Activity body joined"
  expectEq (← observed.get) (some expected)
    "Worker shutdown was not visible to the Activity body"
  expectEq (← heartbeatCalls.get) 0
    "a shut-down Activity emitted a heartbeat"

/-- A Worker Command cancellation enters through the liveness owner. -/
private def testServerCommandInterruptsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let serverCancellation ← Grpc.Cancellation.create
  serverCancellation.cancel
  let heartbeatCalls ← IO.mkRef (0 : Nat)
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => do
      heartbeatCalls.modify (· + 1)
      pure (.ok successfulHeartbeat))
    (fun _ cancellationInfo cancellation => do
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "server command"))
    (serverCancellation := some serverCancellation)
  let expected : CancellationInfo := { primary := .serverCancelled }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "server command"
        "Worker Command cancellation changed the joined body result"
      expectEq settlement.interruption (some expected)
        "Worker Command cancellation changed the settlement interruption"
      expect (!settlement.suppressSettlement)
        "Worker Command cancellation discarded terminal ownership"
  | .error error =>
      fail s!"Worker Command cancellation failed supervision: {repr error}"
  expect (← bodyExited.isResolved)
    "Worker Command cancellation returned before the Activity body joined"
  expectEq (← observed.get) (some expected)
    "Worker Command cancellation was not visible to the Activity body"
  expectEq (← heartbeatCalls.get) 0
    "a command-cancelled Activity emitted an unsolicited heartbeat"

/-- Command cancellation joins an already in-flight heartbeat before eviction. -/
private def testServerCommandJoinsInFlightHeartbeat : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let serverCancellation ← Grpc.Cancellation.create
  let heartbeatExited : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let observed ← IO.mkRef (none : Option CancellationInfo)
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun details => do
      expectEq details "in-flight"
        "the command-racing heartbeat received different details"
      serverCancellation.cancel
      IO.sleep 20
      heartbeatExited.resolve (some ())
      pure (.ok successfulHeartbeat))
    (fun record cancellationInfo cancellation => do
      expect (← record "in-flight")
        "the owner rejected the command-racing heartbeat"
      cancellation.wait
      observed.set (← cancellationInfo)
      bodyExited.resolve (some ())
      pure (.error "server command"))
    (serverCancellation := some serverCancellation)
  let expected : CancellationInfo := { primary := .serverCancelled }
  match result with
  | .ok settlement =>
      expectBodyError settlement.body "server command"
        "in-flight Worker Command cancellation changed the body result"
      expectEq settlement.interruption (some expected)
        "in-flight Worker Command cancellation changed interruption evidence"
  | .error error =>
      fail s!"in-flight Worker Command cancellation failed: {repr error}"
  expect (← heartbeatExited.isResolved)
    "Worker Command cancellation abandoned an in-flight heartbeat"
  expect (← bodyExited.isResolved)
    "Worker Command cancellation abandoned the Activity body"
  expectEq (← observed.get) (some expected)
    "in-flight Worker Command cancellation lost server provenance"

private def testBodyTaskExceptionIsJoinFailure : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => pure (.ok successfulHeartbeat))
    (fun _ _ _ =>
      (throw (IO.userError "injected body task exception") :
        IO (Except String Unit)))
  match result with
  | .error .bodyJoin => pure ()
  | .error error =>
      fail s!"body task exception changed classification: {repr error}"
  | .ok _ =>
      fail "body task exception unexpectedly produced a settlement"

private def testPostAllocationExceptionCancelsAndJoinsBody : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let bodyExited : IO.Promise (Option Unit) ← IO.Promise.new
  let result : Except Error (Settlement String String Unit) ← execute shutdown
    (fun _ => pure (.ok successfulHeartbeat))
    (fun _ _ cancellation => do
      cancellation.wait
      bodyExited.resolve (some ())
      pure (.error "supervisor exception"))
    {
      beforeSupervise :=
        throw (IO.userError "injected post-allocation supervisor exception")
    }
  match result with
  | .error .supervisorException => pure ()
  | .error error =>
      fail s!"post-allocation exception changed classification: {repr error}"
  | .ok _ =>
      fail "post-allocation exception unexpectedly produced a settlement"
  expect (← bodyExited.isResolved)
    "post-allocation supervisor exception abandoned the Activity body"

def run : IO Unit := do
  testNoUnsolicitedHeartbeat
  testCompletedBodyCancelsRealTimerPromptly
  testHeartbeatThrottleDerivation
  testFirstHeartbeatIsImmediateAndNonblocking
  testAcceptedFirstHeartbeatPrecedesSettlement
  testFinalHeartbeatNotFoundSurvivesFastCompletion
  testCloseDuringClockRead (pure 99)
  testCloseDuringClockRead (pure 100)
  testCloseDuringClockRead (fail "initial clock failed") (closeOnRead := 1)
  testCloseDuringClockRead (fail "deadline clock failed")
  testCloseAfterInFlightTimerWins false
  testCloseAfterInFlightTimerWins true
  testShutdownInspectsInFlightNotFound
  testRapidHeartbeatsCoalesceLatest
  testControlFlagsAndPrecedence
  testCancellationCleanupHeartbeatIsSent
  testGenericHeartbeatFailureIsNonfatal
  testNotFoundInterruptsAndJoinsBody
  testHeartbeatTimeoutInterruptsAndJoinsBody
  testHeartbeatCompletionResetsBufferedTimeout
  testStartToCloseTimeoutInterruptsAndJoinsBody
  testStartToCloseUsesRemainingBudget
  testShutdownInterruptsAndJoinsBody
  testServerCommandInterruptsAndJoinsBody
  testServerCommandJoinsInFlightHeartbeat
  testBodyTaskExceptionIsJoinFailure
  testPostAllocationExceptionCancelsAndJoinsBody
  IO.println "Temporal activity liveness tests passed"

end Temporal.Test.Liveness

def main : IO Unit :=
  Temporal.Test.Liveness.run
