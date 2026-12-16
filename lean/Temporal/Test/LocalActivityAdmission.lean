import Temporal.Worker.LocalActivityAdmission

namespace Temporal.Test.LocalActivityAdmission

open Temporal.Worker.LocalActivityAdmission

private abbrev AcquireTask :=
  Task (Except IO.Error (Except Error Lease))

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def create (capacity : Nat) : IO Admission := do
  match ← Admission.create capacity with
  | .ok admission => pure admission
  | .error error => fail s!"admission creation failed: {repr error}"

private def freshCancellation : IO Grpc.Cancellation :=
  Grpc.Cancellation.create

private def acquire
    (admission : Admission)
    (shutdown : Grpc.Cancellation)
    (abort : Option Grpc.Cancellation := none) : IO Lease := do
  match ← admission.acquire shutdown abort with
  | .ok lease => pure lease
  | .error error => fail s!"admission acquisition failed: {repr error}"

private def release (lease : Lease) : IO Unit := do
  match ← lease.release with
  | .ok () => pure ()
  | .error error => fail s!"admission release failed: {repr error}"

private def closeAndDrain (admission : Admission) : IO Unit := do
  match ← admission.close with
  | .ok () => pure ()
  | .error error => fail s!"admission close failed: {repr error}"
  match ← admission.awaitDrained with
  | .ok () => pure ()
  | .error error => fail s!"admission drain failed: {repr error}"

private def joinAcquire (task : AcquireTask) (context : String) : IO Lease := do
  match ← IO.wait task with
  | .ok (.ok lease) => pure lease
  | .ok (.error error) => fail s!"{context}: {repr error}"
  | .error _ => fail s!"{context}: task raised"

private def expectAcquireError
    (task : AcquireTask) (expected : Error) (context : String) : IO Unit := do
  match ← IO.wait task with
  | .ok (.error error) => expectEq error expected context
  | .ok (.ok _) => fail s!"{context}: acquired a lease"
  | .error _ => fail s!"{context}: task raised"

private def awaitWaiterCount
    (admission : Admission) (expected : Nat) (context : String) : IO Snapshot := do
  let mut attempts := 0
  while attempts < 10_000 do
    let snapshot ← admission.snapshot
    if snapshot.waiterTickets.size == expected then
      return snapshot
    attempts := attempts + 1
    IO.sleep 1
  fail s!"{context}: waiter count did not reach {expected}"

private def awaitRegisteredWaiter
    (cancellation : Grpc.Cancellation) (context : String) : IO Unit := do
  let mut attempts := 0
  while attempts < 10_000 do
    if (← Grpc.Cancellation.TestSupport.registeredWaiters cancellation) != 0 then
      return
    attempts := attempts + 1
    IO.sleep 1
  fail s!"{context}: cancellation selector was not registered"

private def awaitSignal (signal : IO.Promise Unit) (context : String) : IO Unit := do
  let some () ← IO.wait signal.result?
    | fail s!"{context}: synchronization promise was dropped"

private def testCapacityIdentityAndPreCancellation : IO Unit := do
  match ← Admission.create 0 with
  | .error .invalidCapacity => pure ()
  | .error error => fail s!"zero capacity changed error: {repr error}"
  | .ok _ => fail "zero capacity created an admission owner"
  let first ← create 2
  let second ← create 2
  expectEq first.capacity 2 "public immutable capacity"
  expect (← Admission.same first first)
    "an admission owner did not preserve its identity"
  expect (!(← Admission.same first second))
    "distinct admission owners shared an identity"
  let initial ← first.snapshot
  expect (initial.valid && !initial.closing &&
      initial.activeLeaseIds.isEmpty && initial.waiterTickets.isEmpty)
    "positive admission did not start open, empty, and valid"
  let cancelled ← freshCancellation
  cancelled.cancel
  match ← first.acquire cancelled with
  | .error .cancelled => pure ()
  | .error error => fail s!"pre-cancellation changed error: {repr error}"
  | .ok _ => fail "pre-cancelled acquisition issued a lease"
  let unchanged ← first.snapshot
  expect (unchanged.valid && unchanged.activeLeaseIds.isEmpty &&
      unchanged.waiterTickets.isEmpty)
    "pre-cancelled acquisition changed ownership"
  closeAndDrain first
  closeAndDrain second

private def testFifoCapacityAndStaleRelease : IO Unit := do
  let admission ← create 1
  let shutdown ← freshCancellation
  let first ← acquire admission shutdown
  let secondTask ← IO.asTask
    (admission.acquire shutdown) Task.Priority.dedicated
  let oneQueued ← awaitWaiterCount admission 1 "first FIFO waiter"
  expectEq oneQueued.waiterTickets #[1] "first FIFO ticket"
  let thirdTask ← IO.asTask
    (admission.acquire shutdown) Task.Priority.dedicated
  let twoQueued ← awaitWaiterCount admission 2 "second FIFO waiter"
  expectEq twoQueued.waiterTickets #[1, 2] "FIFO ticket order"
  release first
  let second ← joinAcquire secondTask "first FIFO waiter did not acquire"
  expect (!(← IO.hasFinished thirdTask))
    "later FIFO waiter bypassed the first"
  let secondOwned ← admission.snapshot
  expect (secondOwned.valid && secondOwned.activeLeaseIds.size == 1 &&
      secondOwned.waiterTickets == #[2])
    "first queued claim changed bounded FIFO ownership"
  release second
  let third ← joinAcquire thirdTask "second FIFO waiter did not acquire"
  release third
  match ← third.release with
  | .error (.staleLease _) => pure ()
  | .error error => fail s!"duplicate release changed error: {repr error}"
  | .ok () => fail "duplicate release was accepted"
  closeAndDrain admission

private def testCancellationWithdrawsExactTicket : IO Unit := do
  let admission ← create 1
  let shutdown ← freshCancellation
  let batchAbort ← freshCancellation
  let first ← acquire admission shutdown
  let cancelledTask ← IO.asTask
    (admission.acquire shutdown (some batchAbort)) Task.Priority.dedicated
  discard <| awaitWaiterCount admission 1 "cancellable waiter"
  awaitRegisteredWaiter batchAbort "cancellable waiter"
  batchAbort.cancel
  expectAcquireError cancelledTask .cancelled
    "batch cancellation changed admission error"
  let afterCancellation ← admission.snapshot
  expect (afterCancellation.valid &&
      afterCancellation.activeLeaseIds.size == 1 &&
      afterCancellation.waiterTickets.isEmpty)
    "batch cancellation retained or released the wrong ownership"
  expectEq (← Grpc.Cancellation.TestSupport.registeredWaiters shutdown) 0
    "batch cancellation retained a Worker-shutdown selector"
  expectEq (← Grpc.Cancellation.TestSupport.registeredWaiters batchAbort) 0
    "batch cancellation retained its abort selector"

  let racingShutdown ← freshCancellation
  let racingTask ← IO.asTask
    (admission.acquire racingShutdown) Task.Priority.dedicated
  discard <| awaitWaiterCount admission 1 "cancellation-release race waiter"
  awaitRegisteredWaiter racingShutdown "cancellation-release race waiter"
  racingShutdown.cancel
  release first
  expectAcquireError racingTask .cancelled
    "cancellation-release race issued a lease"
  let drainedOpen ← admission.snapshot
  expect (drainedOpen.valid && drainedOpen.activeLeaseIds.isEmpty &&
      drainedOpen.waiterTickets.isEmpty)
    "cancellation-release race leaked a ticket or lease"
  closeAndDrain admission

private def testTaskCancellationWithdrawsExactTicket : IO Unit := do
  let admission ← create 1
  let shutdown ← freshCancellation
  let first ← acquire admission shutdown
  let waiting ← IO.asTask
    (admission.acquire shutdown) Task.Priority.dedicated
  discard <| awaitWaiterCount admission 1 "task-cancelled waiter"
  awaitRegisteredWaiter shutdown "task-cancelled waiter"
  IO.cancel waiting
  expectAcquireError waiting .cancelled
    "task cancellation changed admission error"
  expectEq (← Grpc.Cancellation.TestSupport.registeredWaiters shutdown) 0
    "task cancellation retained a shutdown selector"
  let afterCancellation ← admission.snapshot
  expect (afterCancellation.valid &&
      afterCancellation.activeLeaseIds.size == 1 &&
      afterCancellation.waiterTickets.isEmpty)
    "task cancellation retained its exact FIFO ticket"
  let racingAbort ← freshCancellation
  let racing ← IO.asTask
    (admission.acquire shutdown (some racingAbort)) Task.Priority.dedicated
  awaitRegisteredWaiter racingAbort "task-cancellation release race"
  IO.cancel racing
  release first
  expectAcquireError racing .cancelled
    "task-cancellation release race issued a lease"
  let afterRace ← admission.snapshot
  expect (afterRace.valid && afterRace.activeLeaseIds.isEmpty &&
      afterRace.waiterTickets.isEmpty)
    "task-cancellation release race leaked admission ownership"
  closeAndDrain admission

private def testCapacityWaitRetainsBoundedSelectors : IO Unit := do
  let admission ← create 1
  let shutdown ← freshCancellation
  let first ← acquire admission shutdown
  let waiting ← IO.asTask
    (admission.acquire shutdown) Task.Priority.default
  discard <| awaitWaiterCount admission 1 "bounded-selector waiter"
  for _ in [0:8] do
    IO.sleep 30
    let retained ←
      Temporal.Worker.LocalActivityAdmission.TestSupport.registeredWakeWaiters
        admission
    expect (retained <= 1)
      "capacity polling accumulated notification selector consumers"
  shutdown.cancel
  expectAcquireError waiting .cancelled
    "bounded-selector waiter changed cancellation error"
  expectEq (←
      Temporal.Worker.LocalActivityAdmission.TestSupport.registeredWakeWaiters
        admission) 0
    "capacity cancellation retained a notification selector"
  release first
  closeAndDrain admission

private def testCloseWakesRejectsAndDrains : IO Unit := do
  let admission ← create 2
  let shutdown ← freshCancellation
  let first ← acquire admission shutdown
  let second ← acquire admission shutdown
  let waiting ← IO.asTask
    (admission.acquire shutdown) Task.Priority.dedicated
  discard <| awaitWaiterCount admission 1 "close waiter"
  let drainTask ← IO.asTask admission.awaitDrained Task.Priority.dedicated
  expect (!(← IO.hasFinished drainTask))
    "open admission reported itself drained"
  match ← admission.close with
  | .ok () => pure ()
  | .error error => fail s!"close failed: {repr error}"
  expectAcquireError waiting .closed "close did not wake queued acquisition"
  match ← admission.acquire shutdown with
  | .error .closed => pure ()
  | .error error => fail s!"closed admission changed error: {repr error}"
  | .ok _ => fail "closed admission issued a new lease"
  expect (!(← IO.hasFinished drainTask))
    "close reported drained while leases were active"
  release first
  expect (!(← IO.hasFinished drainTask))
    "first release drained a second active lease"
  release second
  match ← IO.wait drainTask with
  | .ok (.ok ()) => pure ()
  | .ok (.error error) => fail s!"drain task failed: {repr error}"
  | .error _ => fail "drain task raised"
  match ← admission.close with
  | .ok () => pure ()
  | .error error => fail s!"idempotent close failed: {repr error}"
  let final ← admission.snapshot
  expect (final.valid && final.closing && final.activeLeaseIds.isEmpty &&
      final.waiterTickets.isEmpty)
    "closed admission did not retain exact drained evidence"

private def testConcurrentCapacityBound : IO Unit := do
  let admission ← create 2
  let shutdown ← freshCancellation
  let active ← IO.mkRef 0
  let maximum ← IO.mkRef 0
  let twoEntered : IO.Promise Unit ← IO.Promise.new
  let releaseFirstWave : IO.Promise Unit ← IO.Promise.new
  let body := do
    let lease ← acquire admission shutdown
    let count ← active.modifyGet fun current =>
      let next := current + 1
      (next, next)
    maximum.modify fun current => max current count
    if count == 2 then twoEntered.resolve ()
    awaitSignal releaseFirstWave "concurrent capacity wave"
    active.modify (· - 1)
    release lease
  let mut tasks : Array (Task (Except IO.Error Unit)) := #[]
  for _ in [0:12] do
    tasks := tasks.push (← IO.asTask body Task.Priority.default)
  awaitSignal twoEntered "two concurrent admissions"
  let saturated ← admission.snapshot
  expect (saturated.valid && saturated.activeLeaseIds.size == 2 &&
      saturated.waiterTickets.size <= 10)
    "concurrent ownership exceeded or lost capacity"
  releaseFirstWave.resolve ()
  for task in tasks do
    match ← IO.wait task with
    | .ok () => pure ()
    | .error _ => fail "concurrent admission task raised"
  expectEq (← maximum.get) 2 "maximum concurrent admission"
  expectEq (← active.get) 0 "concurrent active accounting"
  let settled ← admission.snapshot
  expect (settled.valid && settled.activeLeaseIds.isEmpty &&
      settled.waiterTickets.isEmpty)
    "concurrent admission did not settle every exact owner"
  closeAndDrain admission

private def testWorkerLocalActivityRateSpacesAdmission : IO Unit := do
  let now ← IO.mkRef (0 : Nat)
  let slept ← IO.mkRef (0 : Nat)
  let effects : Temporal.Worker.ActivityRateLimiter.Effects := {
    nowNanos := now.get
    sleepMilliseconds := fun milliseconds => do
      slept.modify (· + milliseconds)
      now.modify (· + milliseconds * 1000000)
  }
  let some limiter ←
      Temporal.Worker.ActivityRateLimiter.Limiter.create 4.0 effects
    | fail "valid Local Activity rate was rejected"
  let admission ← match ← Admission.create 2 (some limiter) with
    | .ok admission => pure admission
    | .error error => fail s!"rate-limited admission creation failed: {repr error}"
  let shutdown ← freshCancellation
  let first ← acquire admission shutdown
  release first
  let second ← acquire admission shutdown
  expectEq (← slept.get) 250
    "Local Activity rate changed its configured spacing"
  release second
  closeAndDrain admission

/-- A pending turn forces admission through waitForRelease while it owns
both the only capacity lease and an unused supplier permit. -/
private def testRateWaitExceptionReleasesCapacity : IO Unit := do
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
      nowNanos := pure 0
      sleepMilliseconds := fun _ => fail "unexpected pacing delay"
      waitForRelease := fun _ _ => fail "rate wait failed"
    } | fail "valid Local Activity rate was rejected"
  let some turn ← limiter.reserveUntil | fail "missing pending turn"
  let issued ← IO.mkRef 0
  let releases ← IO.mkRef (#[] : Array (Array UInt8 × Bool))
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "LocalCustom" {
    reserve := fun _ _ => do
      let id ← issued.modifyGet fun n => (n + 1, n + 1)
      return some { token := ByteArray.mk #[id.toUInt8] }
    tryReserve := fun _ => pure none
    release := fun permit info => releases.modify (·.push (permit.token.data, info.isSome))
  }
  let .ok admission ← Admission.create 1 (some limiter) (some supplier)
    | fail "rate-limited admission creation failed"
  let shutdown ← freshCancellation
  let attempt := admission.acquire shutdown (slotInfo := some { activityId := "local-id" })
  try
    discard <| attempt
    fail "admission swallowed the rate wait failure"
  catch error =>
    expectEq error.toString "rate wait failed" "rate wait exception"
  let failed ← admission.snapshot
  expect (failed.valid && failed.activeLeaseIds.isEmpty && failed.waiterTickets.isEmpty &&
      failed.nextLeaseId == 2) "rate wait failure leaked the capacity lease"
  expectEq (← releases.get) #[(#[1], false)] "unused permit release"
  turn.releaseUnused
  let .ok lease ← attempt | fail "admission failed after the rate wait exception"
  let retry ← admission.snapshot
  expect (retry.activeLeaseIds == #[2] && retry.nextWaiterTicket == 1)
    "the next admission did not acquire immediately"
  release lease
  closeAndDrain admission
  expectEq (← issued.get) 2 "supplier reservation count"
  expectEq (← releases.get) #[(#[1], false), (#[2], true)] "exact supplier releases"

private def testCustomSupplierOwnsExactAttempt : IO Unit := do
  let reservations ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.ReservationContext)
  let used ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.SlotInfo)
  let releases ← IO.mkRef
    (#[] : Array (Option Temporal.Worker.SlotSupplier.SlotInfo))
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "LocalCustom" {
    reserve := fun context _ => do
      reservations.modify (·.push context)
      pure (some { token := ByteArray.mk #[1] })
    tryReserve := fun _ => pure none
    markUsed := fun _ info => used.modify (·.push info)
    release := fun _ info => releases.modify (·.push info)
  }
  let admission ← match ← Admission.create 2 none (some supplier)
      "queue-1" "worker-1" with
    | .ok admission => pure admission
    | .error error => fail s!"custom admission creation failed: {repr error}"
  let shutdown ← freshCancellation
  let lease ← match ← admission.acquire shutdown none none (some {
      typeName := "local-type"
      activityId := "local-id"
    }) with
    | .ok lease => pure lease
    | .error error => fail s!"custom admission acquisition failed: {repr error}"
  release lease
  let contexts ← reservations.get
  expect (contexts.size == 1 && contexts.all fun context =>
      context.kind == .localActivity && context.taskQueue == "queue-1" &&
        context.workerIdentity == "worker-1" && context.issuedSlots == 0)
    "custom Local Activity supplier observed incorrect reservation context"
  expect ((← used.get).map (·.typeName) == #["local-type"])
    "custom Local Activity supplier observed incorrect task metadata"
  let released ← releases.get
  expect (released.size == 1 && released[0]?.join.map (·.activityId) ==
      some "local-id")
    "custom Local Activity supplier changed exact release provenance"
  closeAndDrain admission

def run : IO Unit := do
  testCapacityIdentityAndPreCancellation
  testFifoCapacityAndStaleRelease
  testCancellationWithdrawsExactTicket
  testTaskCancellationWithdrawsExactTicket
  testCapacityWaitRetainsBoundedSelectors
  testCloseWakesRejectsAndDrains
  testConcurrentCapacityBound
  testWorkerLocalActivityRateSpacesAdmission
  testRateWaitExceptionReleasesCapacity
  testCustomSupplierOwnsExactAttempt
  IO.println "Temporal Local Activity admission tests passed"

end Temporal.Test.LocalActivityAdmission

def main : IO Unit :=
  Temporal.Test.LocalActivityAdmission.run
