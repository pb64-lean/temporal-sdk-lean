import Std.Async
import Std.Sync.Mutex
import Temporal.Cancellation

/-!
# Transactional Workflow session cache

This module owns a bounded collection of opaque Workflow sessions.  It is
independent of the Workflow engine and Worker RPC layer: callers decide what a
session contains and perform any server-side reset only after a cache
transition returns the affected executions.

An acquired lease removes its execution from the available LRU set and makes
that exact cache slot busy.  A candidate becomes visible only when `commit`
linearizes; `rollback` restores the previous session, while `drop` permanently
releases the slot.  Contenders for the same busy execution wait for its lease,
and an unrelated vacant acquisition reports saturation when every bounded slot
is busy.  No callback or external effect runs while the cache mutex is held.
-/

namespace Temporal.Worker.WorkflowCache

/-- Exact identity of one Workflow run within the cache's namespace. -/
structure Execution where
  workflowId : String
  runId : String
deriving BEq, DecidableEq, Repr

/-- Read-only evidence for the cache's bounded ownership state. -/
structure Snapshot where
  capacity : Nat
  available : Array Execution
  busy : Array Execution
  closing : Bool
deriving BEq, Repr

namespace Snapshot

private def unique [BEq α] (values : Array α) : Bool :=
  values.all (fun value => (values.filter (· == value)).size == 1)

/--
Available and busy ownership are unique, disjoint, and jointly bounded by the
configured positive capacity.
-/
def valid (snapshot : Snapshot) : Bool :=
  snapshot.capacity != 0 &&
    unique snapshot.available &&
    unique snapshot.busy &&
    snapshot.available.all (fun execution =>
      !snapshot.busy.contains execution) &&
    decide (snapshot.available.size + snapshot.busy.size ≤ snapshot.capacity)

end Snapshot

inductive Error where
  | invalidCapacity
  | invariantViolation (context : String)
  | staleLease (execution : Execution)
  | waiterDropped (execution : Execution)
deriving Repr

private structure Entry (Session : Type) where
  execution : Execution
  session : Session
  recency : Nat

private structure Busy (Session : Type) where
  execution : Execution
  leaseId : Nat
  prior : Option (Entry Session)
  wake : Temporal.Cancellation

private structure State (Session : Type) where
  capacity : Nat
  available : Array (Entry Session) := #[]
  busy : Array (Busy Session) := #[]
  nextLeaseId : Nat := 1
  nextRecency : Nat := 1
  closing : Bool := false

private def State.snapshot (state : State Session) : Snapshot := {
  capacity := state.capacity
  available := state.available.map (·.execution)
  busy := state.busy.map (·.execution)
  closing := state.closing
}

private def State.valid (state : State Session) : Bool :=
  state.snapshot.valid &&
    state.nextLeaseId != 0 &&
    state.nextRecency != 0 &&
    state.busy.all (fun busy =>
      busy.leaseId < state.nextLeaseId &&
        match busy.prior with
        | some prior => prior.execution == busy.execution
        | none => true) &&
    Snapshot.unique (state.busy.map (·.leaseId)) &&
    state.available.all (fun entry => entry.recency < state.nextRecency)

private def State.owned (state : State Session) : Nat :=
  state.available.size + state.busy.size

private def leastRecent? (entries : Array (Entry Session)) : Option (Entry Session) :=
  entries.foldl (fun current entry =>
    match current with
    | none => some entry
    | some least =>
        if entry.recency < least.recency then some entry else current) none

/-- Opaque mutex owner for sessions of one caller-selected type. -/
structure Cache (Session : Type) where
  private mk ::
  private state : Std.Mutex (State Session)

/--
Exclusive ownership of one occupied cache slot.  Constructors and the lease
sequence are private, so only the cache that issued a lease can settle it.
-/
structure Lease (Session : Type) where
  private mk ::
  private cache : Cache Session
  private executionValue : Execution
  private leaseId : Nat

namespace Lease

/-- Execution exclusively owned by this lease. -/
def execution (lease : Lease Session) : Execution :=
  lease.executionValue

end Lease

/-- One exact session value removed from cache ownership. -/
structure OwnedEviction (Session : Type) where
  execution : Execution
  session : Session
deriving BEq, Repr

/-- Successful acquisition of a hit or a newly reserved vacant slot. -/
structure Acquisition (Session : Type) where
  lease : Lease Session
  /-- `some` for a cache hit and `none` for a vacant reserved slot. -/
  session : Option Session
  /-- Available LRU entries removed to reserve this slot. -/
  evicted : Array Execution := #[]

inductive BeginResult (Session : Type) where
  | acquired (acquisition : Acquisition Session)
  /-- A new execution found every bounded slot owned by another lease. -/
  | saturated
  /-- Cache close or a caller-owned acquisition cancellation has linearized. -/
  | closed

/--
An acquisition which transfers every LRU-evicted session value to the caller.
This is the resource-owning counterpart of `Acquisition`.
-/
structure OwnedAcquisition (Session : Type) where
  lease : Lease Session
  /-- `some` for a cache hit and `none` for a vacant reserved slot. -/
  session : Option Session
  /-- Exact available LRU entries removed to reserve this slot. -/
  evicted : Array (OwnedEviction Session) := #[]

/--
Resource-owning counterpart of `BeginResult`; `closed` also represents a
caller-owned cancellation for the cancellation-aware acquisition method.
-/
inductive OwnedBeginResult (Session : Type) where
  | acquired (acquisition : OwnedAcquisition Session)
  | saturated
  | closed

/-- A read-only lookup never reserves capacity or evicts another execution. -/
structure ExistingAcquisition (Session : Type) where
  lease : Lease Session
  session : Session

/--
Result of an exact existing-session lookup; `closed` also represents a
caller-owned cancellation for the cancellation-aware lookup method.
-/
inductive ExistingBeginResult (Session : Type) where
  | acquired (acquisition : ExistingAcquisition Session)
  | miss
  | closed

namespace Cache

/-- Allocate a positive-capacity empty cache. -/
def create (capacity : Nat) : IO (Except Error (Cache Session)) := do
  if capacity == 0 then
    pure (.error .invalidCapacity)
  else
    let state : State Session := { capacity }
    if !state.valid then
      pure (.error (.invariantViolation "cache creation"))
    else
      pure (.ok (.mk (← Std.Mutex.new state)))

private inductive BeginDecision (Session : Type) where
  | acquired (leaseId : Nat) (session : Option Session)
      (evicted : Array (OwnedEviction Session))
  | wait (wake : Temporal.Cancellation)
  | saturated
  | closed

private inductive WaitDecision where
  | notified
  | cancelled

private def waitForLeaseWake
    (wake : Temporal.Cancellation)
    (cancellation : Option Temporal.Cancellation)
    (execution : Execution) : IO (Except Error WaitDecision) := do
  match cancellation with
  | none =>
      wake.wait
      pure (.ok .notified)
  | some cancellation =>
      let selected : Except IO.Error WaitDecision ← try
        pure (Except.ok (← (Std.Async.Selectable.one #[
          Std.Async.Selectable.case wake.selector fun _ =>
            pure WaitDecision.notified,
          Std.Async.Selectable.case cancellation.selector fun _ =>
            pure WaitDecision.cancelled
        ]).block))
      catch error =>
        pure (Except.error error)
      match selected with
      | .ok decision => pure (.ok decision)
      | .error _ => pure (.error (.waiterDropped execution))

private def whileCancellationActive
    (cancellation : Option Temporal.Cancellation)
    (action : IO α) : IO (Option α) :=
  -- Lock order is caller cancellation, then cache state. Settlement and close
  -- must continue publishing their per-lease wake only after releasing state.
  match cancellation with
  | none => some <$> action
  | some cancellation => cancellation.linearizeIfActive action

private partial def beginOwnedLoop
    (cache : Cache Session)
    (cancellation : Option Temporal.Cancellation)
    (execution : Execution) :
    IO (Except Error (OwnedBeginResult Session)) := do
  let freshWake ← Temporal.Cancellation.create
  let decision? : Option (Except Error (BeginDecision Session)) ←
      whileCancellationActive cancellation <| cache.state.atomically do
        let state ← get
        if !state.valid then
          return .error (.invariantViolation "cache acquisition source")
        if state.closing then
          return .ok .closed
        match state.busy.find? (·.execution == execution) with
        | some busy => return .ok (.wait busy.wake)
        | none => pure ()
        let leaseId := state.nextLeaseId
        match state.available.find? (·.execution == execution) with
        | some prior =>
            let candidate : State Session := {
              state with
              available := state.available.filter (·.execution != execution)
              busy := state.busy.push {
                execution
                leaseId
                prior := some prior
                wake := freshWake
              }
              nextLeaseId := leaseId + 1
            }
            if !candidate.valid then
              return .error (.invariantViolation "cache hit acquisition")
            set candidate
            pure (.ok (.acquired leaseId (some prior.session) #[]))
        | none =>
            if state.owned < state.capacity then
              let candidate : State Session := {
                state with
                busy := state.busy.push {
                  execution
                  leaseId
                  prior := none
                  wake := freshWake
                }
                nextLeaseId := leaseId + 1
              }
              if !candidate.valid then
                return .error (.invariantViolation "vacant cache acquisition")
              set candidate
              pure (.ok (.acquired leaseId none #[]))
            else
              match leastRecent? state.available with
              | none => pure (.ok .saturated)
              | some least =>
                  let candidate : State Session := {
                    state with
                    available := state.available.filter
                      (·.execution != least.execution)
                    busy := state.busy.push {
                      execution
                      leaseId
                      prior := none
                      wake := freshWake
                    }
                    nextLeaseId := leaseId + 1
                  }
                  if !candidate.valid then
                    return .error (.invariantViolation "LRU cache acquisition")
                  set candidate
                  pure (.ok (.acquired leaseId none #[{
                    execution := least.execution
                    session := least.session
                  }]))
  let some decision := decision?
    | return .ok .closed
  match decision with
  | .error error => pure (.error error)
  | .ok .closed => pure (.ok .closed)
  | .ok .saturated => pure (.ok .saturated)
  | .ok (.acquired leaseId session evicted) =>
      pure (.ok (.acquired {
        lease := .mk cache execution leaseId
        session
        evicted
      }))
  | .ok (.wait wake) =>
      match ← waitForLeaseWake wake cancellation execution with
      | .error error => pure (.error error)
      | .ok .cancelled => pure (.ok .closed)
      | .ok .notified => beginOwnedLoop cache cancellation execution

/--
Acquire one exact execution and transfer ownership of every displaced LRU
session to the caller. Same-run contention and saturation semantics are
identical to `begin`.
-/
def beginOwned
    (cache : Cache Session) (execution : Execution) :
    IO (Except Error (OwnedBeginResult Session)) :=
  beginOwnedLoop cache none execution

/--
Acquire one exact execution while a caller-owned shutdown remains active.
Same-run contention waits on both the current lease generation and shutdown.
If shutdown wins, this returns `closed` without reserving a slot; a lease wake
always rechecks shutdown under its cancellation linearization lock before it
may grant ownership.
-/
def beginOwnedWithCancellation
    (cache : Cache Session)
    (shutdown : Temporal.Cancellation)
    (execution : Execution) :
    IO (Except Error (OwnedBeginResult Session)) :=
  beginOwnedLoop cache (some shutdown) execution

/--
Acquire one exact execution. Same-run contention waits for the current lease;
an unrelated miss reports `saturated` only when every bounded slot is busy.
-/
def begin
    (cache : Cache Session) (execution : Execution) :
    IO (Except Error (BeginResult Session)) := do
  pure <| (← cache.beginOwned execution).map fun
    | .acquired acquisition => .acquired {
        lease := acquisition.lease
        session := acquisition.session
        evicted := acquisition.evicted.map (·.execution)
      }
    | .saturated => .saturated
    | .closed => .closed

/-- Non-resource-owning view of `beginOwnedWithCancellation`. -/
def beginWithCancellation
    (cache : Cache Session)
    (shutdown : Temporal.Cancellation)
    (execution : Execution) :
    IO (Except Error (BeginResult Session)) := do
  pure <| (← cache.beginOwnedWithCancellation shutdown execution).map fun
    | .acquired acquisition => .acquired {
        lease := acquisition.lease
        session := acquisition.session
        evicted := acquisition.evicted.map (·.execution)
      }
    | .saturated => .saturated
    | .closed => .closed

private inductive ExistingDecision (Session : Type) where
  | acquired (leaseId : Nat) (session : Session)
  | wait (wake : Temporal.Cancellation)
  | miss
  | closed

private partial def beginExistingLoop
    (cache : Cache Session)
    (cancellation : Option Temporal.Cancellation)
    (execution : Execution) :
    IO (Except Error (ExistingBeginResult Session)) := do
  let freshWake ← Temporal.Cancellation.create
  let decision? : Option (Except Error (ExistingDecision Session)) ←
      whileCancellationActive cancellation <| cache.state.atomically do
        let state ← get
        if !state.valid then
          return .error (.invariantViolation "cache lookup source")
        if state.closing then
          return .ok .closed
        match state.busy.find? (·.execution == execution) with
        | some busy => return .ok (.wait busy.wake)
        | none => pure ()
        let some prior := state.available.find? (·.execution == execution)
          | return .ok .miss
        let leaseId := state.nextLeaseId
        let candidate : State Session := {
          state with
          available := state.available.filter (·.execution != execution)
          busy := state.busy.push {
            execution
            leaseId
            prior := some prior
            wake := freshWake
          }
          nextLeaseId := leaseId + 1
        }
        if !candidate.valid then
          return .error (.invariantViolation "cache lookup acquisition")
        set candidate
        pure (.ok (.acquired leaseId prior.session))
  let some decision := decision?
    | return .ok .closed
  match decision with
  | .error error => pure (.error error)
  | .ok .closed => pure (.ok .closed)
  | .ok .miss => pure (.ok .miss)
  | .ok (.acquired leaseId session) =>
      pure (.ok (.acquired {
        lease := .mk cache execution leaseId
        session
      }))
  | .ok (.wait wake) =>
      match ← waitForLeaseWake wake cancellation execution with
      | .error error => pure (.error error)
      | .ok .cancelled => pure (.ok .closed)
      | .ok .notified => beginExistingLoop cache cancellation execution

/--
Acquire an existing exact execution without reserving a vacant slot. Same-run
contention waits for its current lease; an absent execution reports `miss`
without changing LRU ownership.
-/
def beginExisting
    (cache : Cache Session) (execution : Execution) :
    IO (Except Error (ExistingBeginResult Session)) :=
  beginExistingLoop cache none execution

/--
Acquire an existing exact execution while a caller-owned shutdown remains
active. A same-run waiter returns `closed` promptly when shutdown wins and
never converts that notification into session ownership.
-/
def beginExistingWithCancellation
    (cache : Cache Session)
    (shutdown : Temporal.Cancellation)
    (execution : Execution) :
    IO (Except Error (ExistingBeginResult Session)) :=
  beginExistingLoop cache (some shutdown) execution

/-- Inspect immutable ownership evidence without exposing cached sessions. -/
def snapshot (cache : Cache Session) : IO Snapshot :=
  cache.state.atomically do
    pure (← get).snapshot

private inductive Settlement (Session : Type) where
  | commit (candidate : Session)
  | rollback
  | drop

private structure Settled (Session : Type) where
  wake : Temporal.Cancellation
  evicted : Array (OwnedEviction Session)

private def settleOwned
    (lease : Lease Session) (settlement : Settlement Session) :
    IO (Except Error (Array (OwnedEviction Session))) := do
  let result : Except Error (Settled Session) ← lease.cache.state.atomically do
    let state ← get
    if !state.valid then
      return .error (.invariantViolation "lease settlement source")
    let some busy := state.busy.find? (fun busy =>
        busy.execution == lease.executionValue &&
          busy.leaseId == lease.leaseId)
      | return .error (.staleLease lease.executionValue)
    let mut available := state.available
    let mut nextRecency := state.nextRecency
    let mut evicted : Array (OwnedEviction Session) := #[]
    match settlement with
    | .commit candidate =>
      if state.closing then
          evicted := evicted.push {
            execution := lease.executionValue
            session := candidate
          }
        else
          available := available.push {
            execution := lease.executionValue
            session := candidate
            recency := nextRecency
          }
          nextRecency := nextRecency + 1
    | .rollback =>
        match busy.prior with
        | none => pure ()
        | some prior =>
            if state.closing then
              evicted := evicted.push {
                execution := lease.executionValue
                session := prior.session
              }
            else
              available := available.push prior
    | .drop =>
        if let some prior := busy.prior then
          evicted := evicted.push {
            execution := lease.executionValue
            session := prior.session
          }
    let candidate : State Session := {
      state with
      available
      busy := state.busy.filter (fun item =>
        item.execution != lease.executionValue ||
          item.leaseId != lease.leaseId)
      nextRecency
    }
    if !candidate.valid then
      return .error (.invariantViolation "lease settlement")
    set candidate
    pure (.ok { wake := busy.wake, evicted })
  match result with
  | .error error => pure (.error error)
  | .ok settled =>
      settled.wake.cancel
      pure (.ok settled.evicted)

private def settle
    (lease : Lease Session) (settlement : Settlement Session) :
    IO (Except Error (Array Execution)) := do
  pure <| (← settleOwned lease settlement).map fun evicted =>
    evicted.map (·.execution)

end Cache

namespace Lease

/--
Atomically publish a candidate and transfer any exact session rejected because
cache closing has already linearized.
-/
def commitOwned
    (lease : Lease Session) (candidate : Session) :
    IO (Except Error (Array (OwnedEviction Session))) :=
  Cache.settleOwned lease (.commit candidate)

/-- Atomically publish a candidate session and release the exclusive lease. -/
def commit
    (lease : Lease Session) (candidate : Session) :
    IO (Except Error (Array Execution)) :=
  Cache.settle lease (.commit candidate)

/--
Restore the observed session, transferring that exact value when cache closing
has already linearized.
-/
def rollbackOwned
    (lease : Lease Session) :
    IO (Except Error (Array (OwnedEviction Session))) :=
  Cache.settleOwned lease .rollback

/-- Restore the session observed by this lease, if any. -/
def rollback
    (lease : Lease Session) : IO (Except Error (Array Execution)) :=
  Cache.settle lease .rollback

/-- Permanently release this slot and transfer its exact prior session, if any. -/
def dropOwned
    (lease : Lease Session) :
    IO (Except Error (Array (OwnedEviction Session))) :=
  Cache.settleOwned lease .drop

/-- Permanently release this slot without publishing or restoring a session. -/
def drop
    (lease : Lease Session) : IO (Except Error (Array Execution)) :=
  Cache.settle lease .drop

end Lease

namespace Cache

/--
Stop new acquisitions, transfer every available session to the caller, and
wake same-run waiters. Busy sessions remain lease-owned and are transferred by
a later `commitOwned` or `rollbackOwned`; `dropOwned` continues to mean an
intentional terminal discard.
-/
def closeOwned
    (cache : Cache Session) :
    IO (Except Error (Array (OwnedEviction Session))) := do
  let result : Except Error
      (Array (OwnedEviction Session) × Array Temporal.Cancellation) ←
      cache.state.atomically do
    let state ← get
    if !state.valid then
      return .error (.invariantViolation "cache close source")
    let evicted := state.available.map fun entry => {
      execution := entry.execution
      session := entry.session
    }
    let wakes := state.busy.map (·.wake)
    let candidate : State Session := {
      state with
      available := #[]
      closing := true
    }
    if !candidate.valid then
      return .error (.invariantViolation "cache close")
    set candidate
    pure (.ok (evicted, wakes))
  match result with
  | .error error => pure (.error error)
  | .ok (evicted, wakes) =>
      for wake in wakes do
        wake.cancel
      pure (.ok evicted)

/--
Stop new acquisitions, drain every available session, and wake same-run
waiters. Busy sessions remain lease-owned and are returned as evictions by a
later commit or rollback; `drop` continues to mean an intentional terminal
discard.
-/
def close (cache : Cache Session) : IO (Except Error (Array Execution)) := do
  pure <| (← cache.closeOwned).map fun evicted =>
    evicted.map (·.execution)

end Cache

end Temporal.Worker.WorkflowCache
