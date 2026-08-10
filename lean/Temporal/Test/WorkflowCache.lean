import Temporal.Worker.WorkflowCache

namespace Temporal.Test.WorkflowCache

open Temporal.Worker.WorkflowCache

private abbrev StringCache := Cache String

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def runA : Execution := {
  workflowId := "workflow-a"
  runId := "run-shared"
}

private def runB : Execution := {
  workflowId := "workflow-b"
  runId := "run-b"
}

private def runC : Execution := {
  workflowId := "workflow-c"
  runId := "run-c"
}

private def sameRunIdDifferentWorkflow : Execution := {
  workflowId := "workflow-other"
  runId := "run-shared"
}

private def create (capacity : Nat) : IO StringCache := do
  match ← Cache.create capacity with
  | .ok cache => pure cache
  | .error error => fail s!"cache creation failed: {repr error}"

private def acquire
    (cache : StringCache) (execution : Execution) :
    IO (Acquisition String) := do
  match ← cache.begin execution with
  | .ok (.acquired acquisition) => pure acquisition
  | .ok .saturated => fail "cache acquisition unexpectedly saturated"
  | .ok .closed => fail "cache acquisition unexpectedly observed close"
  | .error error => fail s!"cache acquisition failed: {repr error}"

private def acquireOwned
    (cache : StringCache) (execution : Execution) :
    IO (OwnedAcquisition String) := do
  match ← cache.beginOwned execution with
  | .ok (.acquired acquisition) => pure acquisition
  | .ok .saturated => fail "owned cache acquisition unexpectedly saturated"
  | .ok .closed => fail "owned cache acquisition unexpectedly observed close"
  | .error error => fail s!"owned cache acquisition failed: {repr error}"

private def expectValid
    (cache : StringCache) (context : String) : IO Snapshot := do
  let snapshot ← cache.snapshot
  expect snapshot.valid s!"{context} violated the cache invariant"
  pure snapshot

private partial def waitForCancellationWaiter
    (cancellation : Temporal.Cancellation)
    (remaining : Nat := 1000) : IO Unit := do
  let registered ←
    Temporal.Cancellation.TestSupport.registeredWaiters cancellation
  if 0 < registered then
    pure ()
  else if remaining == 0 then
    fail "cache acquisition did not register its shutdown waiter"
  else
    IO.sleep 1
    waitForCancellationWaiter cancellation (remaining - 1)

private def expectExactEvictions
    (actual expected : Array Execution) (context : String) : IO Unit := do
  expect (actual.size == expected.size &&
      expected.all actual.contains && actual.all expected.contains)
    s!"{context} returned the wrong evictions"

private def ownedEviction
    (execution : Execution) (session : String) : OwnedEviction String := {
  execution
  session
}

private def expectExactOwnedEvictions
    (actual expected : Array (OwnedEviction String))
    (context : String) : IO Unit := do
  expect (actual == expected)
    s!"{context} returned the wrong owned evictions: {repr actual}"

private def testCapacityValidation : IO Unit := do
  match ← Cache.create (Session := String) 0 with
  | .error .invalidCapacity => pure ()
  | .error error => fail s!"zero capacity changed classification: {repr error}"
  | .ok _ => fail "zero capacity created a cache"
  let cache ← create 1
  let snapshot ← expectValid cache "positive creation"
  expect (snapshot.capacity == 1 && snapshot.available.isEmpty &&
      snapshot.busy.isEmpty && !snapshot.closing)
    "positive creation did not start empty and open"

private def testCommitRollbackDropAndStaleLease : IO Unit := do
  let cache ← create 2
  let vacant ← acquire cache runA
  expect (vacant.session.isNone && vacant.evicted.isEmpty)
    "first acquisition was not a vacant reserved slot"
  match ← vacant.lease.commit "session-a-1" with
  | .ok evicted => expect evicted.isEmpty "first commit evicted a session"
  | .error error => fail s!"first commit failed: {repr error}"
  let hit ← acquire cache runA
  expect (hit.session == some "session-a-1" && hit.evicted.isEmpty)
    "committed session was not the next cache hit"
  match ← hit.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "open rollback evicted its prior"
  | .error error => fail s!"rollback failed: {repr error}"
  let hitAgain ← acquire cache runA
  expect (hitAgain.session == some "session-a-1")
    "rollback did not restore the exact prior session"
  match ← hitAgain.lease.commit "session-a-2" with
  | .ok evicted => expect evicted.isEmpty "replacement commit evicted a run"
  | .error error => fail s!"replacement commit failed: {repr error}"
  match ← hitAgain.lease.commit "duplicate" with
  | .error (.staleLease execution) =>
      expect (execution == runA) "stale lease reported the wrong execution"
  | other => fail s!"duplicate lease settlement was accepted: {repr other}"
  let toDrop ← acquire cache runA
  expect (toDrop.session == some "session-a-2")
    "replacement candidate was not published"
  match ← toDrop.lease.drop with
  | .ok evicted => expectExactEvictions evicted #[runA] "drop"
  | .error error => fail s!"drop failed: {repr error}"
  let snapshot ← expectValid cache "drop"
  expect (snapshot.available.isEmpty && snapshot.busy.isEmpty)
    "drop retained cache ownership"

private def commitVacant
    (cache : StringCache) (execution : Execution) (session : String) : IO Unit := do
  let acquisition ← acquire cache execution
  expect acquisition.session.isNone "expected a vacant cache acquisition"
  match ← acquisition.lease.commit session with
  | .ok evicted => expect evicted.isEmpty "vacant commit evicted unexpectedly"
  | .error error => fail s!"vacant commit failed: {repr error}"

private def testExactExecutionKeyAndLru : IO Unit := do
  let cache ← create 2
  commitVacant cache runA "session-a"
  commitVacant cache sameRunIdDifferentWorkflow "session-other"
  let first ← acquire cache runA
  expect (first.session == some "session-a")
    "workflow ID was omitted from the exact cache key"
  match ← first.lease.commit "session-a-touched" with
  | .ok evicted => expect evicted.isEmpty "cache hit evicted another run"
  | .error error => fail s!"cache hit commit failed: {repr error}"
  let third ← acquire cache runC
  expect (third.session.isNone)
    "new execution unexpectedly inherited an evicted session"
  expectExactEvictions third.evicted #[sameRunIdDifferentWorkflow]
    "least-recently-used acquisition"
  let snapshot ← expectValid cache "LRU reservation"
  expect (snapshot.available == #[runA] && snapshot.busy == #[runC])
    "LRU reservation displaced the recently touched or busy execution"
  match ← third.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "vacant rollback invented an eviction"
  | .error error => fail s!"vacant rollback failed: {repr error}"

private def testSaturationNeverEvictsBusy : IO Unit := do
  let cache ← create 2
  let first ← acquire cache runA
  let second ← acquire cache runB
  let snapshot ← expectValid cache "two busy reservations"
  expect (snapshot.available.isEmpty && snapshot.busy.size == 2 &&
      snapshot.busy.contains runA && snapshot.busy.contains runB)
    "busy reservations did not occupy the exact bounded slots"
  match ← cache.begin runC with
  | .ok .saturated => pure ()
  | .error error => fail s!"all-busy miss failed: {repr error}"
  | .ok _ => fail "all-busy miss did not saturate"
  match ← first.lease.commit "session-a" with
  | .ok evicted => expect evicted.isEmpty "busy commit evicted a peer"
  | .error error => fail s!"busy commit failed: {repr error}"
  let third ← acquire cache runC
  expectExactEvictions third.evicted #[runA]
    "miss with one available and one busy slot"
  let after ← expectValid cache "busy-preserving eviction"
  expect (after.busy.contains runB && after.busy.contains runC &&
      !after.available.contains runA)
    "LRU selection evicted a busy execution"
  match ← third.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "vacant rollback evicted a run"
  | .error error => fail s!"third rollback failed: {repr error}"
  match ← second.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "vacant rollback evicted a run"
  | .error error => fail s!"second rollback failed: {repr error}"
  discard <| expectValid cache "saturation cleanup"

private def testSameRunWaitsAndReacquires : IO Unit := do
  let cache ← create 1
  commitVacant cache runA "session-a"
  let owner ← acquire cache runA
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let waiter ← IO.asTask (do
    entered.resolve (some ())
    cache.begin runA) Task.Priority.dedicated
  let some (some ()) ← IO.wait entered.result?
    | fail "same-run waiter entry signal was dropped"
  IO.sleep 10
  expect (!(← IO.hasFinished waiter))
    "same-run contender acquired while the first lease was busy"
  match ← owner.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "waited rollback evicted its prior"
  | .error error => fail s!"waited rollback failed: {repr error}"
  let waitingAcquisition ← match ← IO.wait waiter with
    | .ok (.ok (.acquired acquisition)) => pure acquisition
    | .ok (.error error) =>
        fail s!"same-run waiter failed to reacquire: {repr error}"
    | .ok (.ok _) => fail "same-run waiter did not reacquire"
    | .error _ => fail "same-run waiter task raised"
  expect (waitingAcquisition.session == some "session-a")
    "same-run waiter lost the restored prior session"
  match ← waitingAcquisition.lease.commit "session-a-2" with
  | .ok evicted => expect evicted.isEmpty "waiter commit evicted a run"
  | .error error => fail s!"waiter commit failed: {repr error}"
  discard <| expectValid cache "same-run handoff"

private def testCancelledAcquisitionNeverReserves : IO Unit := do
  let cache ← create 1
  let shutdown ← Temporal.Cancellation.create
  shutdown.cancel
  match ← cache.beginOwnedWithCancellation shutdown runA with
  | .ok .closed => pure ()
  | .ok _ => fail "pre-cancelled owned acquisition reserved cache capacity"
  | .error error =>
      fail s!"pre-cancelled owned acquisition failed: {repr error}"
  match ← cache.beginWithCancellation shutdown runA with
  | .ok .closed => pure ()
  | .ok _ => fail "pre-cancelled acquisition reserved cache capacity"
  | .error error => fail s!"pre-cancelled acquisition failed: {repr error}"
  match ← cache.beginExistingWithCancellation shutdown runA with
  | .ok .closed => pure ()
  | .ok _ => fail "pre-cancelled existing lookup observed cache state"
  | .error error =>
      fail s!"pre-cancelled existing lookup failed: {repr error}"
  let snapshot ← expectValid cache "pre-cancelled acquisitions"
  expect (snapshot.available.isEmpty && snapshot.busy.isEmpty &&
      !snapshot.closing)
    "pre-cancelled acquisition mutated the open cache"

private def testOwnedWaiterWakesForShutdownWithoutOwnership : IO Unit := do
  let cache ← create 1
  commitVacant cache runA "session-a"
  let owner ← acquireOwned cache runA
  let shutdown ← Temporal.Cancellation.create
  let waiter ← IO.asTask
    (cache.beginOwnedWithCancellation shutdown runA)
    Task.Priority.dedicated
  waitForCancellationWaiter shutdown
  expect (!(← IO.hasFinished waiter))
    "same-run owned waiter returned before lease release or shutdown"
  shutdown.cancel
  match ← IO.wait waiter with
  | .ok (.ok .closed) => pure ()
  | .ok (.ok _) => fail "shutdown granted the same-run waiter ownership"
  | .ok (.error error) =>
      fail s!"shutdown-aware owned waiter failed: {repr error}"
  | .error _ => fail "shutdown-aware owned waiter task raised"
  expect ((← Temporal.Cancellation.TestSupport.registeredWaiters shutdown) == 0)
    "settled owned waiter remained registered on shutdown"
  let during ← expectValid cache "owned waiter shutdown"
  expect (during.available.isEmpty && during.busy == #[runA] &&
      !during.closing)
    "shutdown-aware waiter changed the current owner's cache state"
  match ← owner.lease.rollbackOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "owned shutdown waiter cleanup"
  | .error error => fail s!"owned waiter cleanup failed: {repr error}"
  let restored ← expectValid cache "owned waiter cleanup"
  expect (restored.available == #[runA] && restored.busy.isEmpty)
    "shutdown-aware waiter lost the current owner's prior session"

private def testActiveOwnedWaiterStillReacquires : IO Unit := do
  let cache ← create 1
  commitVacant cache runA "session-a"
  let owner ← acquireOwned cache runA
  let shutdown ← Temporal.Cancellation.create
  let waiter ← IO.asTask
    (cache.beginOwnedWithCancellation shutdown runA)
    Task.Priority.dedicated
  waitForCancellationWaiter shutdown
  match ← owner.lease.rollbackOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "active waiter owner rollback"
  | .error error => fail s!"active waiter owner rollback failed: {repr error}"
  let acquired ← match ← IO.wait waiter with
    | .ok (.ok (.acquired acquisition)) => pure acquisition
    | .ok (.ok _) => fail "active shutdown signal prevented reacquisition"
    | .ok (.error error) =>
        fail s!"active cancellation-aware waiter failed: {repr error}"
    | .error _ => fail "active cancellation-aware waiter task raised"
  expect (acquired.session == some "session-a")
    "active cancellation-aware waiter lost the prior session"
  expect (!(← shutdown.isCancelled))
    "cache acquisition consumed its caller's active shutdown signal"
  expect ((← Temporal.Cancellation.TestSupport.registeredWaiters shutdown) == 0)
    "reacquired waiter remained registered on shutdown"
  match ← acquired.lease.commitOwned "session-a-2" with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "active waiter commit"
  | .error error => fail s!"active waiter commit failed: {repr error}"
  discard <| expectValid cache "active cancellation-aware handoff"

private def testExistingWaiterShutdownBeatsLeaseWake : IO Unit := do
  let cache ← create 1
  commitVacant cache runA "session-a"
  let owner ← match ← cache.beginExisting runA with
    | .ok (.acquired acquisition) => pure acquisition
    | .ok _ => fail "existing owner did not acquire the cached session"
    | .error error => fail s!"existing owner acquisition failed: {repr error}"
  let shutdown ← Temporal.Cancellation.create
  let waiter ← IO.asTask
    (cache.beginExistingWithCancellation shutdown runA)
    Task.Priority.dedicated
  waitForCancellationWaiter shutdown
  shutdown.cancel
  match ← owner.lease.rollbackOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "existing owner rollback"
  | .error error => fail s!"existing owner rollback failed: {repr error}"
  match ← IO.wait waiter with
  | .ok (.ok .closed) => pure ()
  | .ok (.ok _) =>
      fail "published shutdown lost to the later existing-lease wake"
  | .ok (.error error) =>
      fail s!"shutdown-aware existing waiter failed: {repr error}"
  | .error _ => fail "shutdown-aware existing waiter task raised"
  expect ((← Temporal.Cancellation.TestSupport.registeredWaiters shutdown) == 0)
    "settled existing waiter remained registered on shutdown"
  let restored ← expectValid cache "existing waiter shutdown"
  expect (restored.available == #[runA] && restored.busy.isEmpty)
    "shutdown-aware existing waiter acquired or lost the restored session"

private def testExistingMissDoesNotEvict : IO Unit := do
  let cache ← create 2
  commitVacant cache runA "session-a"
  commitVacant cache runB "session-b"
  match ← cache.beginExisting runC with
  | .ok .miss => pure ()
  | .ok _ => fail "absent read-only lookup did not report a miss"
  | .error error => fail s!"absent read-only lookup failed: {repr error}"
  let afterMiss ← expectValid cache "read-only miss"
  expect (afterMiss.available.size == 2 &&
      afterMiss.available.contains runA && afterMiss.available.contains runB &&
      afterMiss.busy.isEmpty)
    "read-only miss evicted or reserved a cache entry"
  let hit ← match ← cache.beginExisting runA with
    | .ok (.acquired acquisition) => pure acquisition
    | .ok _ => fail "existing read-only lookup missed"
    | .error error => fail s!"existing read-only lookup failed: {repr error}"
  expect (hit.session == "session-a")
    "existing read-only lookup returned the wrong session"
  match ← hit.lease.rollback with
  | .ok evicted => expect evicted.isEmpty "read-only rollback evicted its hit"
  | .error error => fail s!"read-only lookup rollback failed: {repr error}"
  discard <| expectValid cache "read-only hit rollback"

private def testCloseDrainsAndWakesWithoutEvictingBusy : IO Unit := do
  let cache ← create 2
  commitVacant cache runA "session-a"
  commitVacant cache runB "session-b"
  let owner ← acquire cache runA
  let waiterEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let waiter ← IO.asTask (do
    waiterEntered.resolve (some ())
    cache.begin runA) Task.Priority.dedicated
  let some (some ()) ← IO.wait waiterEntered.result?
    | fail "close waiter entry signal was dropped"
  IO.sleep 10
  match ← cache.close with
  | .ok evicted => expectExactEvictions evicted #[runB] "cache close"
  | .error error => fail s!"cache close failed: {repr error}"
  match ← IO.wait waiter with
  | .ok (.ok .closed) => pure ()
  | .ok (.error error) =>
      fail s!"close waiter failed instead of waking: {repr error}"
  | .ok (.ok _) => fail "close did not wake a same-run waiter as closed"
  | .error _ => fail "close waiter task raised"
  let during ← expectValid cache "close with busy lease"
  expect (during.closing && during.available.isEmpty &&
      during.busy == #[runA])
    "close drained or published a busy session"
  match ← owner.lease.rollback with
  | .ok evicted => expectExactEvictions evicted #[runA] "post-close rollback"
  | .error error => fail s!"post-close rollback failed: {repr error}"
  let final ← expectValid cache "closed lease settlement"
  expect (final.closing && final.available.isEmpty && final.busy.isEmpty)
    "closed cache retained ownership after its final lease"
  match ← cache.begin runC with
  | .ok .closed => pure ()
  | .error error => fail s!"closed cache begin failed: {repr error}"
  | .ok _ => fail "closed cache admitted new work"
  match ← cache.close with
  | .ok evicted => expect evicted.isEmpty "repeated close repeated eviction"
  | .error error => fail s!"repeated close failed: {repr error}"

private def testCommitLinearizedAfterCloseReturnsReset : IO Unit := do
  let cache ← create 1
  let vacant ← acquire cache runC
  match ← cache.close with
  | .ok evicted => expect evicted.isEmpty "close evicted a vacant busy slot"
  | .error error => fail s!"close before commit failed: {repr error}"
  match ← vacant.lease.commit "accepted-session" with
  | .ok evicted => do
      expectExactEvictions evicted #[runC] "commit after close"
  | .error error => fail s!"commit after close failed: {repr error}"
  discard <| expectValid cache "commit after close"

private def testOwnedEvictionValues : IO Unit := do
  let lruCache ← create 1
  commitVacant lruCache runA "lru-session-a"
  let lru ← acquireOwned lruCache runB
  expect (lru.session.isNone)
    "owned LRU acquisition inherited the displaced session"
  expectExactOwnedEvictions lru.evicted
    #[ownedEviction runA "lru-session-a"] "owned LRU acquisition"
  match ← lru.lease.rollbackOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "owned vacant rollback"
  | .error error => fail s!"owned vacant rollback failed: {repr error}"

  let dropCache ← create 1
  commitVacant dropCache runA "drop-session-a"
  let dropped ← acquireOwned dropCache runA
  expect (dropped.session == some "drop-session-a")
    "owned drop acquisition lost its prior session"
  match ← dropped.lease.dropOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted
        #[ownedEviction runA "drop-session-a"] "owned drop"
  | .error error => fail s!"owned drop failed: {repr error}"

  let closingCommitCache ← create 1
  let closingCommit ← acquireOwned closingCommitCache runB
  match ← closingCommitCache.closeOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "close with vacant busy lease"
  | .error error => fail s!"owned close before commit failed: {repr error}"
  match ← closingCommit.lease.commitOwned "closing-candidate-b" with
  | .ok evicted =>
      expectExactOwnedEvictions evicted
        #[ownedEviction runB "closing-candidate-b"] "owned closing commit"
  | .error error => fail s!"owned closing commit failed: {repr error}"

  let closingRollbackCache ← create 1
  commitVacant closingRollbackCache runC "closing-prior-c"
  let closingRollback ← acquireOwned closingRollbackCache runC
  match ← closingRollbackCache.closeOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "close with occupied busy lease"
  | .error error => fail s!"owned close before rollback failed: {repr error}"
  match ← closingRollback.lease.rollbackOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted
        #[ownedEviction runC "closing-prior-c"] "owned closing rollback"
  | .error error => fail s!"owned closing rollback failed: {repr error}"

  let closeCache ← create 2
  commitVacant closeCache runA "close-session-a"
  commitVacant closeCache runB "close-session-b"
  match ← closeCache.closeOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[
        ownedEviction runA "close-session-a",
        ownedEviction runB "close-session-b"
      ] "owned close"
  | .error error => fail s!"owned close failed: {repr error}"
  match ← closeCache.closeOwned with
  | .ok evicted =>
      expectExactOwnedEvictions evicted #[] "repeated owned close"
  | .error error => fail s!"repeated owned close failed: {repr error}"

def run : IO Unit := do
  testCapacityValidation
  testCommitRollbackDropAndStaleLease
  testExactExecutionKeyAndLru
  testSaturationNeverEvictsBusy
  testSameRunWaitsAndReacquires
  testCancelledAcquisitionNeverReserves
  testOwnedWaiterWakesForShutdownWithoutOwnership
  testActiveOwnedWaiterStillReacquires
  testExistingWaiterShutdownBeatsLeaseWake
  testExistingMissDoesNotEvict
  testCloseDrainsAndWakesWithoutEvictingBusy
  testCommitLinearizedAfterCloseReturnsReset
  testOwnedEvictionValues
  IO.println "Temporal Workflow cache tests passed"

end Temporal.Test.WorkflowCache

def main : IO Unit :=
  Temporal.Test.WorkflowCache.run
