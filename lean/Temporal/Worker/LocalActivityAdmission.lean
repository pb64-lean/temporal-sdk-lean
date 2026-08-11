import Std.Async
import Std.Sync.Mutex
import Temporal.Cancellation
import Temporal.Worker.ActivityRateLimiter
import Temporal.Worker.SlotSupplier

/-!
# Local Activity admission

This module owns one Worker-lifetime concurrency bound for Local Activity
attempts.  Admission is FIFO: a caller which finds capacity full receives an
exact waiter ticket, and later callers cannot bypass that ticket.  A successful
acquisition returns an opaque lease which is the sole authority for releasing
its counted slot.

The owner contains no Local Activity protocol or execution machinery. Waiting
callers supply the Worker's shutdown signal and may also supply narrower
owner-abort and exact-request signals. Cancellation removes the exact queued
ticket before returning; closing wakes all waiters, rejects new admission, and
becomes drained only after every issued lease and queued waiter has settled.
-/

namespace Temporal.Worker.LocalActivityAdmission

open Std.Async

/-- Read-only evidence for one Local Activity admission owner. -/
structure Snapshot where
  capacity : Nat
  activeLeaseIds : Array Nat
  waiterTickets : Array Nat
  nextLeaseId : Nat
  nextWaiterTicket : Nat
  closing : Bool
deriving BEq, Repr

/-- Process-lifetime and since-heartbeat Local Activity attempt counters. -/
structure MetricsSnapshot where
  totalProcessed : Nat := 0
  totalFailed : Nat := 0
  intervalProcessed : Nat := 0
  intervalFailed : Nat := 0
deriving BEq, Repr

namespace Snapshot

private def unique (values : Array Nat) : Bool :=
  values.all fun value => (values.filter (· == value)).size == 1

/--
Capacity is positive, every active lease and queued ticket is uniquely owned
below its fresh sequence frontier, and active ownership is capacity bounded.
-/
def valid (snapshot : Snapshot) : Bool :=
  snapshot.capacity != 0 &&
    snapshot.nextLeaseId != 0 &&
    snapshot.nextWaiterTicket != 0 &&
    unique snapshot.activeLeaseIds &&
    unique snapshot.waiterTickets &&
    snapshot.activeLeaseIds.all (fun leaseId =>
      leaseId != 0 && leaseId < snapshot.nextLeaseId) &&
    snapshot.waiterTickets.all (fun ticket =>
      ticket != 0 && ticket < snapshot.nextWaiterTicket) &&
    decide (snapshot.activeLeaseIds.size ≤ snapshot.capacity)

end Snapshot

/-- Admission control failures never become Local Activity marker results. -/
inductive Error where
  | invalidCapacity
  | closed
  | cancelled
  | invariantViolation (context : String)
  | staleLease (leaseId : Nat)
  | waiterDropped (ticket : Nat)
deriving BEq, Repr

private structure Waiter where
  ticket : Nat
  wake : Temporal.Cancellation

private structure State where
  capacity : Nat
  activeLeaseIds : Array Nat := #[]
  waiters : Array Waiter := #[]
  nextLeaseId : Nat := 1
  nextWaiterTicket : Nat := 1
  closing : Bool := false

private def State.snapshot (state : State) : Snapshot := {
  capacity := state.capacity
  activeLeaseIds := state.activeLeaseIds
  waiterTickets := state.waiters.map (·.ticket)
  nextLeaseId := state.nextLeaseId
  nextWaiterTicket := state.nextWaiterTicket
  closing := state.closing
}

private def State.valid (state : State) : Bool :=
  state.snapshot.valid

/-- Opaque Worker-lifetime owner for one positive Local Activity capacity. -/
structure Admission where
  private mk ::
  /-- Immutable maximum number of concurrently issued leases. -/
  capacity : Nat
  private state : Std.Mutex State
  private identity : IO.Ref Unit
  private drained : IO.Promise Unit
  private rateLimiter : Option Temporal.Worker.ActivityRateLimiter.Limiter
  private slotSupplier : Option Temporal.Worker.SlotSupplier.Supplier
  private taskQueue : String
  private workerIdentity : String
  private metrics : IO.Ref MetricsSnapshot

/-- Exact authority for one counted Local Activity execution slot. -/
structure Lease where
  private mk ::
  private admission : Admission
  private leaseId : Nat
  private supplierLease : Option Temporal.Worker.SlotSupplier.Lease

private def cancellationRequested
    (shutdown : Temporal.Cancellation)
    (abort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation := none) : IO Bool := do
  if ← shutdown.isCancelled then
    pure true
  else
    match abort with
    | some cancellation =>
        if ← cancellation.isCancelled then
          pure true
        else
          match requestCancel with
          | some cancellation => cancellation.isCancelled
          | none => pure false
    | none =>
        match requestCancel with
        | some cancellation => cancellation.isCancelled
        | none => pure false

private inductive WaitEvent where
  | notified
  | cancelled
  | taskCancellationPoll

/-- Exceptional `IO.cancel` fallback; explicit shutdown and abort wake at once. -/
private def taskCancellationPollMilliseconds : Nat := 25

private def waitForNotification
    (wake : Temporal.Cancellation)
    (shutdown : Temporal.Cancellation)
    (abort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation := none) :
    IO (Except Error Unit) := do
  let selected : Except IO.Error WaitEvent ← try
    let poll ← (Sleep.mk (Std.Time.Millisecond.Offset.ofNat
      taskCancellationPollMilliseconds)).block
    let base := #[
      Selectable.case wake.selector fun _ => pure WaitEvent.notified,
      Selectable.case shutdown.selector fun _ => pure WaitEvent.cancelled,
      Selectable.case poll.selector fun _ => pure WaitEvent.taskCancellationPoll
    ]
    let choices := match abort with
      | none => base
      | some cancellation =>
          base.push <| Selectable.case cancellation.selector fun _ =>
            pure WaitEvent.cancelled
    let choices := match requestCancel with
      | none => choices
      | some cancellation =>
          choices.push <| Selectable.case cancellation.selector fun _ =>
            pure WaitEvent.cancelled
    pure (Except.ok (← (Selectable.one choices).block))
  catch error =>
    pure (Except.error error)
  match selected with
  | Except.error _ =>
      pure (.error (.invariantViolation
        "Local Activity admission wait selector failed"))
  | Except.ok _ => pure (.ok ())

private inductive AcquireDecision where
  | acquired (leaseId : Nat)
  | queued (waiter : Waiter)
  | closed
  | failed (error : Error)

private inductive ClaimDecision where
  | acquired (leaseId : Nat) (wakeNext : Option Temporal.Cancellation)
  | wait (wake : Temporal.Cancellation)
  | closed
  | failed (error : Error)

private structure Withdrawal where
  removed : Temporal.Cancellation
  wakeNext : Option Temporal.Cancellation
  resolveDrained : Bool

private structure ReleaseEffects where
  wakeNext : Option Temporal.Cancellation
  resolveDrained : Bool

private def releaseLease (lease : Lease) : IO (Except Error Unit) := do
  let result : Except Error ReleaseEffects ← lease.admission.state.atomically do
    let state ← get
    if !state.valid || state.capacity != lease.admission.capacity then
      return .error (.invariantViolation "lease release source")
    unless state.activeLeaseIds.contains lease.leaseId do
      return .error (.staleLease lease.leaseId)
    let candidate : State := {
      state with
      activeLeaseIds := state.activeLeaseIds.filter (· != lease.leaseId)
    }
    if !candidate.valid then
      return .error (.invariantViolation "lease release")
    set candidate
    pure (.ok {
      wakeNext := candidate.waiters[0]?.map (·.wake)
      resolveDrained := candidate.closing &&
        candidate.activeLeaseIds.isEmpty && candidate.waiters.isEmpty
    })
  match result with
  | .error error =>
      if let some supplierLease := lease.supplierLease then
        discard <| supplierLease.release
      pure (.error error)
  | .ok effects =>
      effects.wakeNext.forM (·.cancel)
      if effects.resolveDrained then lease.admission.drained.resolve ()
      if let some supplierLease := lease.supplierLease then
        discard <| supplierLease.release
      pure (.ok ())

namespace Admission

/-- Allocate a fresh open FIFO admission owner with positive capacity. -/
def create
    (capacity : Nat)
    (rateLimiter : Option Temporal.Worker.ActivityRateLimiter.Limiter := none)
    (slotSupplier : Option Temporal.Worker.SlotSupplier.Supplier := none)
    (taskQueue : String := "") (workerIdentity : String := "") :
    IO (Except Error Admission) := do
  if capacity == 0 then
    pure (.error .invalidCapacity)
  else
    let state : State := { capacity }
    if !state.valid then
      pure (.error (.invariantViolation "admission creation"))
    else
      pure (.ok (.mk capacity
        (← Std.Mutex.new state) (← IO.mkRef ()) (← IO.Promise.new) rateLimiter
        slotSupplier taskQueue workerIdentity (← IO.mkRef {})))

/-- Capability identity without exposing the mutex or rendering local state. -/
def same (left right : Admission) : BaseIO Bool :=
  left.identity.ptrEq right.identity

/-- Inspect immutable ownership evidence without mutating admission. -/
def snapshot (admission : Admission) : IO Snapshot :=
  admission.state.atomically do
    pure (← get).snapshot

/-- Atomically snapshot cumulative counters and consume the current interval. -/
def heartbeatMetrics (admission : Admission) : IO MetricsSnapshot :=
  admission.metrics.modifyGet fun snapshot =>
    (snapshot, { snapshot with intervalProcessed := 0, intervalFailed := 0 })

private def begin (admission : Admission) : IO AcquireDecision := do
  let wake ← Temporal.Cancellation.create
  admission.state.atomically do
    let state ← get
    if !state.valid || state.capacity != admission.capacity then
      return .failed (.invariantViolation "admission source")
    if state.closing then
      return .closed
    if state.activeLeaseIds.size < state.capacity && state.waiters.isEmpty then
      let leaseId := state.nextLeaseId
      let candidate : State := {
        state with
        activeLeaseIds := state.activeLeaseIds.push leaseId
        nextLeaseId := leaseId + 1
      }
      if !candidate.valid then
        return .failed (.invariantViolation "immediate admission")
      set candidate
      pure (.acquired leaseId)
    else
      let waiter : Waiter := {
        ticket := state.nextWaiterTicket
        wake
      }
      let candidate : State := {
        state with
        waiters := state.waiters.push waiter
        nextWaiterTicket := waiter.ticket + 1
      }
      if !candidate.valid then
        return .failed (.invariantViolation "queued admission")
      set candidate
      pure (.queued waiter)

private def tryClaim
    (admission : Admission) (ticket : Nat) : IO ClaimDecision := do
  admission.state.atomically do
    let state ← get
    if !state.valid || state.capacity != admission.capacity then
      return .failed (.invariantViolation "queued admission source")
    let some index := state.waiters.findIdx? (·.ticket == ticket)
      | return .failed (.waiterDropped ticket)
    let some waiter := state.waiters[index]?
      | return .failed (.waiterDropped ticket)
    if state.closing then
      return .closed
    if index != 0 || state.activeLeaseIds.size >= state.capacity then
      return .wait waiter.wake
    let leaseId := state.nextLeaseId
    let remaining := state.waiters.eraseIdxIfInBounds 0
    let candidate : State := {
      state with
      activeLeaseIds := state.activeLeaseIds.push leaseId
      waiters := remaining
      nextLeaseId := leaseId + 1
    }
    if !candidate.valid then
      return .failed (.invariantViolation "queued admission claim")
    set candidate
    let wakeNext :=
      if candidate.activeLeaseIds.size < candidate.capacity then
        candidate.waiters[0]?.map (·.wake)
      else
        none
    pure (.acquired leaseId wakeNext)

private def withdraw
    (admission : Admission) (ticket : Nat) : IO (Except Error Unit) := do
  let result : Except Error Withdrawal ← admission.state.atomically do
    let state ← get
    if !state.valid || state.capacity != admission.capacity then
      return .error (.invariantViolation "waiter withdrawal source")
    let some index := state.waiters.findIdx? (·.ticket == ticket)
      | return .error (.waiterDropped ticket)
    let some waiter := state.waiters[index]?
      | return .error (.waiterDropped ticket)
    let candidate : State := {
      state with waiters := state.waiters.eraseIdxIfInBounds index
    }
    if !candidate.valid then
      return .error (.invariantViolation "waiter withdrawal")
    set candidate
    let wakeNext :=
      if index == 0 && candidate.activeLeaseIds.size < candidate.capacity then
        candidate.waiters[0]?.map (·.wake)
      else
        none
    pure (.ok {
      removed := waiter.wake
      wakeNext
      resolveDrained := candidate.closing &&
        candidate.activeLeaseIds.isEmpty && candidate.waiters.isEmpty
    })
  match result with
  | .error error => pure (.error error)
  | .ok effects =>
      effects.removed.cancel
      effects.wakeNext.forM (·.cancel)
      if effects.resolveDrained then admission.drained.resolve ()
      pure (.ok ())

private inductive TicketResult where
  | acquired (lease : Lease)
  | failed (error : Error) (queued : Bool)

private def watchReservationCancellation
    (source combined : Temporal.Cancellation) : IO Unit := do
  discard <| (Std.Async.Selectable.one #[
    Std.Async.Selectable.case source.selector fun _ => pure (),
    Std.Async.Selectable.case combined.selector fun _ => pure ()
  ]).block
  combined.cancel

private def reserveSupplier
    (admission : Admission) (shutdown : Temporal.Cancellation)
    (abort requestCancel : Option Temporal.Cancellation) :
    IO (Except Error (Option Temporal.Worker.SlotSupplier.Lease)) := do
  let some supplier := admission.slotSupplier | return .ok none
  let issued ← admission.state.atomically do
    pure (← get).activeLeaseIds.size
  let combined ← Temporal.Cancellation.create
  let mut watchers : Array (Task (Except IO.Error Unit)) := #[]
  for source in #[some shutdown, abort, requestCancel] do
    if let some source := source then
      watchers := watchers.push (← IO.asTask
        (watchReservationCancellation source combined))
  let reserved : Except IO.Error
      (Option Temporal.Worker.SlotSupplier.Lease) ← try
    pure (Except.ok (← supplier.reserve {
      kind := .localActivity
      taskQueue := admission.taskQueue
      workerIdentity := admission.workerIdentity
      issuedSlots := issued
    } combined))
  catch error => pure (Except.error error)
  combined.cancel
  for watcher in watchers do discard <| IO.wait watcher
  match reserved with
  | .error _ => pure (.error (.invariantViolation
      "Local Activity slot reservation threw unexpectedly"))
  | .ok (some lease) => pure (.ok (some lease))
  | .ok none =>
      if ← cancellationRequested shutdown abort requestCancel then
        pure (.error .cancelled)
      else
        pure (.error (.invariantViolation
          "Local Activity slot reservation ended without cancellation"))

private partial def awaitTicket
    (admission : Admission)
    (shutdown : Temporal.Cancellation)
    (abort : Option Temporal.Cancellation)
    (requestCancel : Option Temporal.Cancellation)
    (supplierLease : Option Temporal.Worker.SlotSupplier.Lease)
    (ticket : Nat) : IO TicketResult := do
  if (← IO.checkCanceled) ||
      (← cancellationRequested shutdown abort requestCancel) then
    return .failed .cancelled true
  match ← admission.tryClaim ticket with
  | .failed error =>
      pure (.failed error (match error with
        | .waiterDropped _ => false
        | _ => true))
  | .closed => pure (.failed .closed true)
  | .wait wake =>
      match ← waitForNotification wake shutdown abort requestCancel with
      | .error error => pure (.failed error true)
      | .ok () => admission.awaitTicket shutdown abort requestCancel supplierLease ticket
  | .acquired leaseId wakeNext =>
      wakeNext.forM (·.cancel)
      let lease := Lease.mk admission leaseId supplierLease
      if (← IO.checkCanceled) ||
          (← cancellationRequested shutdown abort requestCancel) then
        match ← releaseLease lease with
        | .ok () => pure (.failed .cancelled false)
        | .error error => pure (.failed error false)
      else
        pure (.acquired lease)

/--
Acquire one FIFO capacity lease, observing the exact Worker shutdown signal,
an optional owner abort, and an optional exact-request cancellation.
Cancellation wins any simultaneous notification;
the queued ticket is removed before this operation returns without a lease.
-/
def acquire
    (admission : Admission)
    (shutdown : Temporal.Cancellation)
    (abort : Option Temporal.Cancellation := none)
    (requestCancel : Option Temporal.Cancellation := none)
    (slotInfo : Option Temporal.Worker.SlotSupplier.SlotInfo := none) :
    IO (Except Error Lease) := do
  if (← IO.checkCanceled) ||
      (← cancellationRequested shutdown abort requestCancel) then
    return .error .cancelled
  let supplierLease ← match ← admission.reserveSupplier shutdown abort
      requestCancel with
    | .ok lease => pure lease
    | .error error => return .error error
  let acquired ← match ← admission.begin with
  | .failed error =>
      supplierLease.forM fun lease => discard <| lease.release
      return .error error
  | .closed =>
      supplierLease.forM fun lease => discard <| lease.release
      return .error .closed
  | .acquired leaseId =>
      let lease := Lease.mk admission leaseId supplierLease
      if (← IO.checkCanceled) ||
          (← cancellationRequested shutdown abort requestCancel) then
        match ← releaseLease lease with
        | .ok () => return .error .cancelled
        | .error error => return .error error
      else
        pure lease
  | .queued waiter =>
      let result ← admission.awaitTicket shutdown abort requestCancel
        supplierLease waiter.ticket
      match result with
      | .acquired lease => pure lease
      | .failed error false =>
          supplierLease.forM fun lease => discard <| lease.release
          return .error error
      | .failed error true =>
          match ← admission.withdraw waiter.ticket with
          | .ok () =>
              supplierLease.forM fun lease => discard <| lease.release
              return .error error
          | .error cleanup =>
              supplierLease.forM fun lease => discard <| lease.release
              return .error cleanup
  let admitted : Except Error Lease ← match admission.rateLimiter with
  | none => pure (Except.ok acquired)
  | some limiter =>
      let live ← limiter.waitUntil do
        pure ((← IO.checkCanceled) ||
          (← cancellationRequested shutdown abort requestCancel))
      if live then
        pure (Except.ok acquired)
      else
        match ← releaseLease acquired with
        | .ok () => pure (Except.error .cancelled)
        | .error error => pure (Except.error error)
  let lease ← match admitted with
    | .ok lease => pure lease
    | .error error => return .error error
  match lease.supplierLease, slotInfo with
  | some supplierLease, some info =>
      unless (← supplierLease.markUsed info) do
        match ← releaseLease lease with
        | .ok () => return .error (.invariantViolation
            "Local Activity slot was already used or released")
        | .error error => return .error error
  | _, _ => pure ()
  pure (.ok lease)

/--
Stop new admission and wake every queued caller. Existing leases retain exact
release authority; `awaitDrained` observes their eventual settlement.
-/
def close (admission : Admission) : IO (Except Error Unit) := do
  let result : Except Error (Array Temporal.Cancellation × Bool) ←
      admission.state.atomically do
    let state ← get
    if !state.valid || state.capacity != admission.capacity then
      return .error (.invariantViolation "admission close source")
    let candidate : State := { state with closing := true }
    if !candidate.valid then
      return .error (.invariantViolation "admission close")
    set candidate
    pure (.ok (candidate.waiters.map (·.wake),
      candidate.activeLeaseIds.isEmpty && candidate.waiters.isEmpty))
  match result with
  | .error error => pure (.error error)
  | .ok (wakes, resolveDrained) =>
      for wake in wakes do wake.cancel
      if resolveDrained then admission.drained.resolve ()
      pure (.ok ())

/--
Wait for a closed owner to retain neither active leases nor queued tickets.
Calling this before `close` intentionally waits for a future close transition.
-/
def awaitDrained (admission : Admission) : IO (Except Error Unit) := do
  let some () ← IO.wait admission.drained.result?
    | return .error (.invariantViolation
        "Local Activity admission drained promise was dropped")
  let observed ← admission.snapshot
  if observed.valid && observed.closing &&
      observed.activeLeaseIds.isEmpty && observed.waiterTickets.isEmpty then
    pure (.ok ())
  else
    pure (.error (.invariantViolation
      "admission drained notification preceded ownership settlement"))

end Admission

namespace TestSupport

/-- Number of selector consumers retained by queued admission notifications. -/
def registeredWakeWaiters (admission : Admission) : IO Nat := do
  let waiters ← admission.state.atomically do
    pure (← get).waiters
  let mut total := 0
  for waiter in waiters do
    total := total +
      (← Temporal.Cancellation.TestSupport.registeredWaiters waiter.wake)
  pure total

end TestSupport

namespace Lease

/-- Atomically release this lease's exact counted capacity. -/
def release (lease : Lease) : IO (Except Error Unit) :=
  releaseLease lease

/-- Release one executed attempt and publish its terminal outcome exactly once. -/
def releaseProcessed (lease : Lease) (failed : Bool) : IO (Except Error Unit) := do
  let result ← releaseLease lease
  match result with
  | .ok () => lease.admission.metrics.modify fun snapshot => {
        totalProcessed := snapshot.totalProcessed + 1
        totalFailed := snapshot.totalFailed + if failed then 1 else 0
        intervalProcessed := snapshot.intervalProcessed + 1
        intervalFailed := snapshot.intervalFailed + if failed then 1 else 0
      }
  | .error _ => pure ()
  pure result

end Lease

end Temporal.Worker.LocalActivityAdmission
