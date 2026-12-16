module

import all Grpc.Cancellation
import all Temporal.Worker.ActivityRateLimiter

namespace Temporal.Test.ActivityRateLimiter

private def expect (condition : Bool) (message : String) : IO Unit :=
  unless condition do throw (IO.userError message)

private def awaitSignal (signal : Grpc.Cancellation) (message : String) : IO Unit := do
  let defaults : Temporal.Worker.ActivityRateLimiter.Effects := {}
  defaults.waitForRelease 5000 signal
  expect (← signal.isCancelled) message

/-- The second check waits for a competing start. The timer only bounds a
deadlock failure. The two admissions are ordered by the signals alone. -/
private def testOverlappingCancellationCheck : IO Unit := do
  let checking ← Grpc.Cancellation.create
  let admitted ← Grpc.Cancellation.create
  let checks ← IO.mkRef 0
  let now ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1000 {
      nowNanos := do pure ((← now.get) * 1000000)
      sleepMilliseconds := fun ms => now.modify (· + ms)
    } | throw (IO.userError "valid Activity rate was rejected")
  let cancelled : IO Bool := do
    let check ← checks.modifyGet fun n => (n + 1, n + 1)
    if check == 2 then
      let timeout ← (Std.Async.Sleep.mk (Std.Time.Millisecond.Offset.ofNat 5000)).block
      checking.cancel
      return ← (Std.Async.Selectable.one #[
        Std.Async.Selectable.case admitted.selector fun _ => pure false,
        Std.Async.Selectable.case timeout.selector fun _ => pure true
      ]).block
    return false
  let first ← IO.asTask (limiter.waitUntil cancelled) Task.Priority.dedicated
  checking.wait
  let second ← limiter.waitUntil (pure false)
  let secondStart ← now.get
  admitted.cancel
  let .ok true ← IO.wait first
    | throw (IO.userError "cancellation check blocked competing admission")
  expect (second && secondStart == 0 && (← now.get) == 1)
    "overlapping waiters did not consume exactly two successive turns"

/-- Start the competitor under the token lock, let its pre-checks through,
then retake the lock before admission. It must reach the pending turn. -/
private def testAdmissionLockOrder : IO Unit := do
  let token ← Grpc.Cancellation.create
  let started ← Grpc.Cancellation.create
  let sampled ← Grpc.Cancellation.create
  let proceed ← Grpc.Cancellation.create
  let waiting ← Grpc.Cancellation.create
  let reads ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        if (← reads.modifyGet fun n => (n + 1, n + 1)) == 2 then
          sampled.cancel
          awaitSignal proceed "the token owner did not resume admission"
        return 0
      waitForRelease := fun _ released => do
        waiting.cancel
        awaitSignal released "the token owner could not refund the pending turn"
    } | throw (IO.userError "valid Activity rate was rejected")
  let some first ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let some task ← token.linearizeIfActive (do
    let task ← IO.asTask (limiter.reserveUntil (do started.cancel; return false)
      (cancellations := #[token])) Task.Priority.dedicated
    awaitSignal started "the competitor did not enter reserveUntil"
    return task) | throw (IO.userError "unexpected cancellation")
  awaitSignal sampled "the competitor did not sample the clock"
  let some () ← token.linearizeIfActive (do
    proceed.cancel
    awaitSignal waiting "admission waited for the token while holding the limiter"
    first.releaseUnused) | throw (IO.userError "unexpected cancellation")
  let .ok (some next) ← IO.wait task | throw (IO.userError "competing admission failed")
  expect ((← next.claim #[token]) == .claimed) "the competitor lost the refunded turn"

/-- Cancellation between the admission pre-check and the provisional grant
must return capacity before reserveUntil reports failure. -/
private def testCancellationDuringAdmission : IO Unit := do
  let token ← Grpc.Cancellation.create
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do token.cancel; return 0
      sleepMilliseconds := fun _ => throw (IO.userError "cancellation consumed capacity")
      waitForRelease := fun _ _ => throw (IO.userError "a cancelled grant remained pending")
    } | throw (IO.userError "valid Activity rate was rejected")
  expect (← limiter.reserveUntil (cancellations := #[token])).isNone
    "admission missed cancellation during the clock read"
  expect (← limiter.waitUntil) "the cancelled grant was not refunded"

/-- The callback catches cancellation during admission. A concrete token
also catches cancellation during the final dispatch read. -/
private def testWaitUntilCancellation (cancelOnRead : Nat) : IO Unit := do
  let token ← Grpc.Cancellation.create
  let reads ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
      nowNanos := do
        if (← reads.modifyGet fun n => (n + 1, n + 1)) == cancelOnRead then token.cancel
        return 0
      sleepMilliseconds := fun _ => throw (IO.userError "cancellation consumed capacity")
      waitForRelease := fun _ _ => throw (IO.userError "a cancelled turn remained pending")
    } | throw (IO.userError "valid Activity rate was rejected")
  let admitted ← if cancelOnRead == 1 then limiter.waitUntil token.isCancelled
    else limiter.waitUntil (cancellations := #[token])
  expect (!admitted) "waitUntil ignored cancellation during a clock read"
  expect ((← reads.get) == cancelOnRead) "cancellation did not stop the next clock read"
  expect (← limiter.waitUntil) "cancellation did not restore capacity"

/-- Hold the callback outside the mutex until another caller is waiting on
this exact turn. Exercise reserveUntil separately so claim cannot mask a miss. -/
private def testCallbackRefund (duringClaim throws : Bool) : IO Unit := do
  let checking ← Grpc.Cancellation.create
  let waiting ← Grpc.Cancellation.create
  let checks ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
      nowNanos := pure 0
      sleepMilliseconds := fun _ => throw (IO.userError "callback failure consumed capacity")
      waitForRelease := fun _ released => do
        waiting.cancel
        awaitSignal released "the callback refund did not wake the waiter"
    } | throw (IO.userError "valid Activity rate was rejected")
  let cancelled : IO Bool := do
    -- Check three follows admission. Check four precedes the claim clocks.
    let check ← checks.modifyGet fun n => (n + 1, n + 1)
    if check < (if duringClaim then 4 else 3) then return false
    checking.cancel
    awaitSignal waiting "the callback blocked a competing reservation"
    if throws then throw (IO.userError "cancellation check failed")
    return true
  let waiter ← IO.asTask (do
    awaitSignal checking "the cancellation callback was skipped"
    limiter.waitUntil) Task.Priority.dedicated
  let result ← try
    if duringClaim then some <$> limiter.waitUntil cancelled
    else pure (some (← limiter.reserveUntil cancelled).isSome)
  catch error =>
    unless error.toString == "cancellation check failed" do throw error
    pure none
  expect (result == if throws then none else some false) "unexpected cancellation result"
  expect (← IO.ofExcept (← IO.wait waiter)) "the waiter lost the returned turn"

/-- An uncontended wait has four callback checks. Returning a pending turn
on the first wait adds one admission retry, making check five the last one. -/
private def withAdmissionRetry (limiter : Temporal.Worker.ActivityRateLimiter.Limiter) :
    IO Temporal.Worker.ActivityRateLimiter.Limiter := do
  let some first ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  return { limiter with effects.waitForRelease := fun _ wake => do
    expect (← wake.same first.released) "waitUntil did not wait for the first turn"
    first.releaseUnused }

/-- Advance either deadline clock at each callback position. Once admitted,
hold the callback until a second caller is waiting on the provisional turn. -/
private def testExpiryDuringCancellationCheck (separateClock : Bool) (advanceOn : Nat) : IO Unit := do
  let now ← IO.mkRef 0
  let checks ← IO.mkRef 0
  let waiting ← Grpc.Cancellation.create
  let waiter ← IO.mkRef none
  let readNanos : IO Nat := do pure ((← now.get) * 1000000)
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := readNanos
      sleepMilliseconds := fun _ => throw (IO.userError "the available turn was lost")
      waitForRelease := fun _ released => do
        waiting.cancel
        awaitSignal released "expiry did not wake the blocked waiter"
    } | throw (IO.userError "valid Activity rate was rejected")
  let cancelled : IO Bool := do
    let check ← checks.modifyGet fun n => (n + 1, n + 1)
    if check == advanceOn then
      if advanceOn >= 3 then
        waiter.set (some (← IO.asTask limiter.waitUntil Task.Priority.dedicated))
        awaitSignal waiting "the callback blocked a competing reservation"
      now.set 1001
    return false
  let owner ← if advanceOn == 5 then withAdmissionRetry limiter else pure limiter
  let admitted ← owner.waitUntil cancelled (some (1000 * 1000000))
    (if separateClock then some readNanos else none)
  expect (!admitted && (← now.get) == 1001) s!"missed expiry at callback {advanceOn}"
  let next ← match ← waiter.get with
    | some task => IO.ofExcept (← IO.wait task)
    | none => limiter.waitUntil
  expect next "an expired waiter consumed the available turn"

/-- A false callback can delay dispatch even when there is no deadline. -/
private def testSpacingDuringCancellationCheck (retry : Bool) : IO Unit := do
  let now ← IO.mkRef 0
  let checks ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do return (← now.get) * 1000000
    } | throw (IO.userError "valid Activity rate was rejected")
  let owner ← if retry then withAdmissionRetry limiter else pure limiter
  let finalCheck := if retry then 5 else 4
  let cancelled : IO Bool := do
    let check ← checks.modifyGet fun n => (n + 1, n + 1)
    if check == finalCheck then now.set 9999
    return false
  expect (← owner.waitUntil cancelled) "the delayed start was rejected"
  expect ((← checks.get) == finalCheck) "unexpected callback count at dispatch"
  let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
  expect (nextStart == 19999 * 1000000) "spacing used a pre-callback dispatch time"

/-- A waiter already blocked on the provisional start must see its return
without advancing either clock. A stale receipt cannot undo its replacement. -/
private def testReturnWakesWaiter : IO Unit := do
  let waiting ← Grpc.Cancellation.create
  let now ← IO.mkRef 0
  let defaults : Temporal.Worker.ActivityRateLimiter.Effects := {}
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do pure ((← now.get) * 1000000)
      sleepMilliseconds := fun ms => now.modify (· + ms)
      waitForRelease := fun _ released => do
        waiting.cancel
        defaults.waitForRelease 5000 released
        expect (← released.isCancelled) "returning a turn did not wake the waiter"
    } | throw (IO.userError "valid Activity rate was rejected")
  let some first ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let waiter ← IO.asTask limiter.reserveUntil Task.Priority.dedicated
  waiting.wait
  first.releaseUnused
  let .ok (some second) ← IO.wait waiter | throw (IO.userError "lost returned turn")
  expect ((← now.get) == 0) "returning a turn advanced the clock"
  first.releaseUnused
  expect ((← second.claim) == .claimed) "the replacement turn was lost"
  expect ((← second.claim) == .superseded) "a consumed turn could be claimed twice"
  expect ((← limiter.waitUntil) && (← now.get) == 10000)
    "an old receipt released a newer turn at the same timestamp"

/-- Once the next interval arrives, a slow owner cannot refund its successor. -/
private def testLateReturn : IO Unit := do
  let now ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do pure ((← now.get) * 1000000)
      sleepMilliseconds := fun ms => now.modify (· + ms)
    } | throw (IO.userError "valid Activity rate was rejected")
  let some first ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  now.set 10000
  let some second ← limiter.reserveUntil | throw (IO.userError "missing second turn")
  expect ((← first.claim) == .superseded) "a stale turn could still dispatch"
  let cancelled ← Grpc.Cancellation.create
  cancelled.cancel
  expect ((← first.claim #[cancelled]) == .cancelled) "cancellation lost to supersession"
  first.releaseUnused
  expect ((← second.claim) == .claimed) "a stale refund invalidated its successor"
  expect ((← limiter.waitUntil) && (← now.get) == 20000)
    "a late return bypassed the next interval"

private inductive ClaimBlock where
  | expiry
  | spacing
  | cancelAtToken
  | cancelAtMutex
deriving BEq

/-- Hold a token across a clock advance or cancellation, or cancel after a
failed try-lock. Claim must never register a selector on either token. -/
private def testCancellationDuringClaim (scenario : ClaimBlock) : IO Unit := do
  let checking ← Grpc.Cancellation.create
  let cancelled ← Grpc.Cancellation.create
  let tokens := #[checking, cancelled]
  let started ← Grpc.Cancellation.create
  let contended ← Grpc.Cancellation.create
  let now ← IO.mkRef 0
  let claiming ← IO.mkRef false
  let calls ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        let sample ← now.get
        if ← claiming.get then
          for token in tokens do
            expect ((← Grpc.Cancellation.TestSupport.registeredWaiters token) == 0)
              "claim registered a cancellation waiter"
        return sample * 1000000
      sleepMilliseconds := fun ms => do
        expect (scenario == .spacing) "a rejected claim consumed capacity"
        now.modify (· + ms)
      waitForRelease := fun _ _ => throw (IO.userError "a rejected turn remained pending")
    } | throw (IO.userError "valid Activity rate was rejected")
  let limiter := { limiter with onClaimContention := contended.cancel }
  let deadline := if scenario == .expiry then some (1000 * 1000000) else none
  let some turn ← limiter.reserveUntil (deadlineNanos := deadline)
    | throw (IO.userError "missing first turn")
  let start := IO.asTask (do
    claiming.set true
    started.cancel
    let result ← turn.claim tokens deadline
    if result == .claimed then calls.modify (· + 1)
    return result) Task.Priority.dedicated
  let task ← if scenario == .cancelAtMutex then
      limiter.state.atomically do
        let task ← start
        awaitSignal contended "claim did not contend for the mutex"
        cancelled.cancel
        return task
    else do
      let some task ← checking.linearizeIfActive (do
        let task ← start
        started.wait
        expect (← limiter.state.tryAtomically (pure ())).isSome
          "claim held the limiter mutex while waiting for a token"
        if scenario == .cancelAtToken then cancelled.cancel
        else now.set (if scenario == .expiry then 1001 else 9999)
        return task) | throw (IO.userError "unexpected cancellation")
      pure task
  let result ← IO.ofExcept (← IO.wait task)
  claiming.set false
  for token in tokens do
    expect ((← Grpc.Cancellation.TestSupport.registeredWaiters token) == 0)
      "claim leaked a cancellation waiter"
  if scenario == .spacing then
    expect (result == .claimed && (← calls.get) == 1) "the delayed claim did not dispatch"
    let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
    expect (nextStart == 19999 * 1000000) "claim committed a pre-token clock sample"
    expect ((← limiter.waitUntil) && (← now.get) == 19999)
      "the next Activity did not wait ten seconds after dispatch"
    return
  expect (result == if scenario == .expiry then .expired else .cancelled)
    "claim missed expiry or cancellation"
  expect ((← calls.get) == 0) "a rejected claim dispatched a handler"
  expect (← turn.released.isCancelled) "the refund did not signal waiting Activities"
  expect (← limiter.waitUntil) "the next Activity did not receive immediate admission"

-- The public path adds no cleanup around the operation exercised below.
example (turn : Temporal.Worker.ActivityRateLimiter.Reservation)
    (tokens : Array Grpc.Cancellation) (deadline : Option Nat) (clock : Option (IO Nat))
    (cancelled : IO Bool) :
    turn.claim tokens deadline clock cancelled =
      turn.claimCurrent cancelled (tokens.anyM Grpc.Cancellation.isCancelled) deadline clock := rfl

/-- Gate the last token check just after reading the result. Hold that token
through both the commit and the return, so cleanup cannot silently reacquire it. -/
private def testClaimReturnsWithTokenHeld : IO Unit := do
  let token ← Grpc.Cancellation.create
  let checked ← Grpc.Cancellation.create
  let held ← Grpc.Cancellation.create
  let returned ← Grpc.Cancellation.create
  let checks ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 { nowNanos := pure 0 }
    | throw (IO.userError "valid Activity rate was rejected")
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let check : IO Bool := do
    let cancelled ← token.isCancelled
    if (← checks.modifyGet fun n => (n + 1, n + 1)) == 2 then
      checked.cancel
      awaitSignal held "the token was not held across commit"
    return cancelled
  let task ← IO.asTask (do
    let result ← turn.claimCurrent (pure false) check none none
    returned.cancel
    return result) Task.Priority.dedicated
  awaitSignal checked "claim did not recheck cancellation before committing"
  expect ((← Grpc.Cancellation.TestSupport.registeredWaiters token) == 0)
    "claim registered a waiter before commit"
  let some () ← token.linearizeIfActive (do
    held.cancel
    awaitSignal returned "claim blocked on the token after committing"
    let .ok .claimed ← IO.wait task | throw (IO.userError "the claim did not succeed")
    expect (← limiter.state.atomically do pure (← get).pending.isNone)
      "claim returned before consuming the turn") | throw (IO.userError "unexpected cancellation")
  expect ((← Grpc.Cancellation.TestSupport.registeredWaiters token) == 0)
    "claim retained a waiter after commit"

/-- Reproduce the state between publishing the reason and notifying consumers.
The dispatch clock publishes cancellation without resolving any waiter. -/
private def testPublishedCancellation : IO Unit := do
  let token ← Grpc.Cancellation.create
  let reserved ← IO.mkRef false
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
      nowNanos := do
        if ← reserved.get then
          token.token.state.atomically do
            modify fun state => { state with reason := some .cancel, consumers := ∅ }
        return 0
    } | throw (IO.userError "valid Activity rate was rejected")
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  reserved.set true
  expect ((← turn.claim #[token]) == .cancelled) "claim missed a published cancellation"
  expect (← turn.released.isCancelled) "published cancellation did not wake waiters"

/-- A dispatch clock may wait for another owner to take the next interval.
The timeout bounds a failure if the first claim holds the limiter mutex. -/
private def testOverlappingClaimClock : IO Unit := do
  let sampling ← Grpc.Cancellation.create
  let admitted ← Grpc.Cancellation.create
  let reads ← IO.mkRef 0
  let defaults : Temporal.Worker.ActivityRateLimiter.Effects := {}
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1000 {
      nowNanos := do
        let read ← reads.modifyGet fun n => (n + 1, n + 1)
        if read == 1 then return 0
        if read == 2 then
          sampling.cancel
          defaults.waitForRelease 5000 admitted
          expect (← admitted.isCancelled) "the pacing clock blocked competing admission"
        return 1000000
      sleepMilliseconds := fun _ => throw (IO.userError "unexpected pacing delay")
      waitForRelease := fun _ _ => throw (IO.userError "unexpected pending turn")
    } | throw (IO.userError "valid Activity rate was rejected")
  let some first ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let task ← IO.asTask first.claim Task.Priority.dedicated
  sampling.wait
  let some second ← limiter.reserveUntil | throw (IO.userError "missing competing turn")
  admitted.cancel
  let .ok .superseded ← IO.wait task
    | throw (IO.userError "the dispatch clock could not wait for another admission")
  second.releaseUnused
  expect (← limiter.waitUntil) "the returned turn was not immediately available"

/-- The first shared-clock read reserves. The next is the dispatch sample. -/
private def testClaimClockExit (throws : Bool) (withToken : Bool := false) : IO Unit := do
  let token ← Grpc.Cancellation.create
  let reads ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
      nowNanos := do
        let read ← reads.modifyGet fun n => (n + 1, n + 1)
        if read == 2 && throws then throw (IO.userError "claim clock failed")
        return if read < 2 then 0 else 1
      sleepMilliseconds := fun _ => throw (IO.userError "the failed claim consumed capacity")
      waitForRelease := fun _ _ => throw (IO.userError "the failed claim left a pending turn")
    } | throw (IO.userError "valid Activity rate was rejected")
  let result ← try
    some <$> limiter.waitUntil (deadlineNanos := some 1)
      (cancellations := if withToken then #[token] else #[])
  catch error =>
    unless error.toString == "claim clock failed" do throw error
    pure none
  expect (result == if throws then none else some false) "unexpected claim clock result"
  expect ((← Grpc.Cancellation.TestSupport.registeredWaiters token) == 0)
    "the failed claim retained its cancellation waiter"
  expect (← limiter.waitUntil) "the failed claim was not refunded"

/-- Neither independent clock ever repeats a value. One read of each must
be enough to dispatch well before the cutoff. -/
private def testAdvancingClaimClocks : IO Unit := do
  let pacingMs ← IO.mkRef 0
  let deadlineMs ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := pacingMs.modifyGet fun n => ((n + 1) * 1000000, n + 1)
    } | throw (IO.userError "valid Activity rate was rejected")
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let readDeadline : IO Nat := deadlineMs.modifyGet fun n => ((n + 2) * 1000000, n + 2)
  let result ← turn.claim #[] (some (1000 * 1000000)) (some readDeadline)
  expect (result == .claimed) "advancing clocks starved an uncontended claim"
  expect ((← deadlineMs.get) == 2 && (← pacingMs.get) == 2)
    "claim sampled either clock more than once after reservation"
  let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
  expect (nextStart == 10002 * 1000000) "claim did not use the dispatch sample"

/-- Pacing advances while the independent deadline read is blocked. A paused
deadline must still produce fresh spacing, and expiry must skip pacing. -/
private def testBlockedDeadline (expires : Bool) : IO Unit := do
  let reading ← Grpc.Cancellation.create
  let resume ← Grpc.Cancellation.create
  let now ← IO.mkRef 0
  let pacingReads ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        pacingReads.modify (· + 1)
        return (← now.get) * 1000000
      sleepMilliseconds := fun _ => throw (IO.userError "expiry consumed capacity")
      waitForRelease := fun _ _ => throw (IO.userError "expiry left a pending turn")
    } | throw (IO.userError "valid Activity rate was rejected")
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let readDeadline : IO Nat := do
    expect (!(← reading.isCancelled)) "claim repeated the independent deadline read"
    reading.cancel
    awaitSignal resume "the deadline read did not resume"
    return if expires then 1000 * 1000000 else 0
  let task ← IO.asTask (turn.claim #[] (some (1000 * 1000000)) (some readDeadline))
    Task.Priority.dedicated
  awaitSignal reading "claim did not read the independent deadline"
  now.set 9999
  resume.cancel
  let result ← IO.ofExcept (← IO.wait task)
  if expires then
    expect (result == .expired && (← pacingReads.get) == 1) "expiry did not skip pacing"
    expect (← turn.released.isCancelled) "expiry did not wake waiters"
    expect (← limiter.waitUntil) "expiry did not refund the provisional turn"
  else
    expect (result == .claimed && (← pacingReads.get) == 2) "unexpected dispatch sample count"
    let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
    expect (nextStart == 19999 * 1000000) "claim sampled pacing before the deadline returned"

/-- The owner and a blocked waiter take reads one and two. Force contention
on reads three and four, then expire at the fifth (final dispatch) sample. -/
private def testSharedClockFinalRead : IO Unit := do
  let waiting ← Grpc.Cancellation.create
  let defaults : Temporal.Worker.ActivityRateLimiter.Effects := {}
  let reads ← IO.mkRef 0
  let held ← IO.mkRef 0
  let contended ← IO.mkRef 0
  let awaitCount (count : IO.Ref Nat) (target : Nat) : IO Unit := do
    let cutoff := (← IO.monoMsNow) + 5000
    while (← count.get) < target do
      if (← IO.monoMsNow) >= cutoff then throw (IO.userError "claim did not retry")
      IO.sleep 1
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        let read ← reads.modifyGet fun n => (n + 1, n + 1)
        if read == 3 || read == 4 then awaitCount held read
        return if read < 5 then 0 else 1
      sleepMilliseconds := fun _ => throw (IO.userError "expiry consumed the turn")
      waitForRelease := fun _ released => do
        waiting.cancel
        defaults.waitForRelease 5000 released
        expect (← released.isCancelled) "expiry did not wake the blocked waiter"
    } | throw (IO.userError "valid Activity rate was rejected")
  let limiter := { limiter with onClaimContention := contended.modify (· + 1) }
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  let waiter ← IO.asTask limiter.reserveUntil Task.Priority.dedicated
  waiting.wait
  let task ← IO.asTask (turn.claim (deadlineNanos := some 1)) Task.Priority.dedicated
  for read in [3:5] do
    awaitCount reads read
    limiter.state.atomically do
      held.set read
      awaitCount contended (read - 2)
  let result ← IO.wait task
  let replacement ← IO.wait waiter
  let .ok .expired := result | throw (IO.userError "shared dispatch sample missed expiry")
  expect (← turn.released.isCancelled) "expiry did not notify the waiter"
  let .ok (some next) := replacement | throw (IO.userError "the waiter lost the refund")
  expect ((← reads.get) == 6) "the waiter did not reserve immediately after read five"
  expect ((← next.claim) == .claimed) "expiry did not immediately restore capacity"

/-- A cancellation published by the clock that observes expiry wins. -/
private def testCancellationAtExpiry (separateClock : Bool) : IO Unit := do
  let token ← Grpc.Cancellation.create
  let expire : IO Nat := do
    token.cancel
    return 1
  let reserved ← IO.mkRef false
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        if !separateClock && (← reserved.get) then expire else pure 0
      sleepMilliseconds := fun _ => throw (IO.userError "cancellation consumed capacity")
      waitForRelease := fun _ _ => throw (IO.userError "cancellation left a pending turn")
    } | throw (IO.userError "valid Activity rate was rejected")
  let some turn ← limiter.reserveUntil | throw (IO.userError "missing first turn")
  reserved.set true
  let result ← turn.claim #[token] (some 1) (if separateClock then some expire else none)
  expect (result == .cancelled) "clock cancellation lost to expiry"
  expect (← turn.released.isCancelled) "cancellation did not notify waiters"
  expect (← limiter.waitUntil) "cancellation did not immediately restore capacity"

def main : IO Unit := do
  testOverlappingCancellationCheck
  testAdmissionLockOrder
  testCancellationDuringAdmission
  testWaitUntilCancellation 1
  testWaitUntilCancellation 2
  testCallbackRefund false false
  testCallbackRefund false true
  testCallbackRefund true false
  testCallbackRefund true true
  for advanceOn in [1:6] do
    testExpiryDuringCancellationCheck false advanceOn
    testExpiryDuringCancellationCheck true advanceOn
  testSpacingDuringCancellationCheck false
  testSpacingDuringCancellationCheck true
  testReturnWakesWaiter
  testLateReturn
  testCancellationDuringClaim .expiry
  testCancellationDuringClaim .spacing
  testCancellationDuringClaim .cancelAtToken
  testCancellationDuringClaim .cancelAtMutex
  testClaimReturnsWithTokenHeld
  testPublishedCancellation
  testOverlappingClaimClock
  testClaimClockExit false
  testClaimClockExit true
  testClaimClockExit false true
  testClaimClockExit true true
  testAdvancingClaimClocks
  testBlockedDeadline false
  testBlockedDeadline true
  testSharedClockFinalRead
  testCancellationAtExpiry false
  testCancellationAtExpiry true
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
  let cancellation ← Grpc.Cancellation.create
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

public def main : IO Unit := Temporal.Test.ActivityRateLimiter.main
