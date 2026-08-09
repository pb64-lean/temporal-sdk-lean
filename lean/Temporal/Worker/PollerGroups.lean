import Temporal.Proto.WorkerWire
import Std.Sync.Mutex

/-!
# Poller-group routing

This module owns the concurrent state machine used to assign outbound polls to
server-advised poller groups. Wire configuration remains in the generated
Temporal API types. Runtime state adds only routing mode, atomic in-flight
counts, and opaque reservation ownership.
-/

namespace Temporal.Worker.PollerGroups

/-- The official Temporal wire description of one poller group. -/
abbrev PollerGroupInfo :=
  _root_.temporal.api.taskqueue.v1.PollerGroupInfo

/-- The official versioned Temporal wire snapshot. -/
abbrev PollerGroupsInfo :=
  _root_.temporal.api.taskqueue.v1.PollerGroupsInfo

private def validGroupId (id : String) : Bool :=
  !id.trimAscii.isEmpty

private def validWeight (weight : Float32) : Bool :=
  weight.isFinite && weight > 0.0

private def unique [BEq α] (values : Array α) : Bool :=
  values.all fun value => (values.filter (· == value)).size == 1

/-- Which server update contract currently owns the routing view. -/
inductive Mode where
  | uninitialized
  | legacy
  | versioned (version : Int64)
deriving BEq, Repr

/-- Read-only state for one active or draining poller group. -/
structure GroupSnapshot where
  id : String
  weight : Float32
  inFlight : Nat
  /-- False only after a replacement removed a group that still owns polls. -/
  active : Bool
deriving Repr

/-- Read-only evidence for one outstanding poll reservation. -/
structure ReservationSnapshot where
  reservationId : Nat
  groupId : String
deriving BEq, Repr

/-- Inspectable evidence for the complete routing invariant. -/
structure Snapshot where
  mode : Mode
  maxPollerCount : Nat
  activeGroupCount : Nat
  /-- Outstanding polls sent without a group before routing was available. -/
  blankReservationCount : Nat
  groups : Array GroupSnapshot
  reservations : Array ReservationSnapshot
  nextReservationId : Nat
deriving Repr

namespace Snapshot

/-- Return the applied version only after versioned routing has taken over. -/
def version? (snapshot : Snapshot) : Option Int64 :=
  match snapshot.mode with
  | .versioned version => some version
  | _ => none

/--
Active groups fit the configured poller bound, group identities are unique and
valid, every reservation has exactly one live owner, every in-flight count is
exact, and drained removed groups are absent.
-/
def valid (snapshot : Snapshot) : Bool :=
  let groupIds := snapshot.groups.map (·.id)
  let reservationIds := snapshot.reservations.map (·.reservationId)
  let activeGroupCount := (snapshot.groups.filter (·.active)).size
  let blankReservationCount :=
    (snapshot.reservations.filter (·.groupId.isEmpty)).size
  snapshot.nextReservationId != 0 &&
    (match snapshot.mode with
      | .uninitialized => snapshot.groups.isEmpty
      | _ => true) &&
    snapshot.activeGroupCount == activeGroupCount &&
    snapshot.blankReservationCount == blankReservationCount &&
    activeGroupCount <= snapshot.maxPollerCount &&
    unique groupIds &&
    snapshot.groups.all (fun group =>
      validGroupId group.id && validWeight group.weight &&
        (group.active || group.inFlight != 0) &&
        (snapshot.reservations.filter
          (·.groupId == group.id)).size == group.inFlight) &&
    unique reservationIds &&
    snapshot.reservations.all (fun reservation =>
      reservation.reservationId != 0 &&
        reservation.reservationId < snapshot.nextReservationId &&
        (reservation.groupId.isEmpty || groupIds.contains reservation.groupId))

end Snapshot

inductive Error where
  | tooManyGroups (count maximum : Nat)
  | invalidGroupId (index : Nat)
  | duplicateGroupId (id : String)
  | invalidWeight (id : String)
  | invariantViolation (context : String)
  | staleReservation (groupId : String)
deriving BEq, Repr

inductive ApplyResult where
  | applied
  | ignored
deriving BEq, Repr

/-- Optional routing fields extracted from one successful poll response. -/
structure PollResponseUpdate where
  /-- Preferred whenever present, even if the legacy field is also present. -/
  versioned : Option PollerGroupsInfo := none
  /-- Explicit local presence; decoded legacy empty arrays are treated as absent. -/
  legacy : Option (Array PollerGroupInfo) := none

private structure GroupState where
  id : String
  weight : Float32
  inFlight : Nat := 0
  active : Bool := true
deriving Inhabited

private structure State where
  mode : Mode := .uninitialized
  maxPollerCount : Nat
  groups : Array GroupState := #[]
  reservations : Array ReservationSnapshot := #[]
  nextReservationId : Nat := 1

private def State.snapshot (state : State) : Snapshot := {
  mode := state.mode
  maxPollerCount := state.maxPollerCount
  activeGroupCount := (state.groups.filter (·.active)).size
  blankReservationCount :=
    (state.reservations.filter (·.groupId.isEmpty)).size
  groups := state.groups.map fun group => {
    id := group.id
    weight := group.weight
    inFlight := group.inFlight
    active := group.active
  }
  reservations := state.reservations
  nextReservationId := state.nextReservationId
}

private def State.valid (state : State) : Bool :=
  state.snapshot.valid

/-- Mutex owner for one task-queue-specific routing state. -/
structure Router where
  private mk ::
  private state : Std.Mutex State
  private ticketSource : IO Nat

/-- Opaque ownership of exactly one atomically counted outbound poll. -/
structure Reservation where
  private mk ::
  private router : Router
  private reservationId : Nat
  private groupIdValue : String

namespace Reservation

/-- Poller group ID to place on the owned outbound poll request. -/
def groupId (reservation : Reservation) : String :=
  reservation.groupIdValue

end Reservation

private def validateGroups
    (maximum : Nat) (groups : Array PollerGroupInfo) : Except Error Unit := do
  if groups.size > maximum then
    throw (.tooManyGroups groups.size maximum)
  let mut seen : Array String := #[]
  for index in [0:groups.size] do
    let group := groups[index]!
    unless validGroupId group.id do
      throw (.invalidGroupId index)
    if seen.contains group.id then
      throw (.duplicateGroupId group.id)
    unless validWeight group.weight do
      throw (.invalidWeight group.id)
    seen := seen.push group.id

private def State.replaceGroups
    (state : State) (mode : Mode) (incoming : Array PollerGroupInfo) :
    Except Error State := do
  validateGroups state.maxPollerCount incoming
  let incomingIds := incoming.map (·.id)
  let mut active : Array GroupState := #[]
  for group in incoming do
    let inFlight := state.groups.find? (·.id == group.id)
      |>.map (·.inFlight) |>.getD 0
    active := active.push {
      id := group.id
      weight := group.weight
      inFlight
      active := true
    }
  let retired := state.groups.filter fun group =>
    !incomingIds.contains group.id && group.inFlight != 0
  let candidate : State := {
    state with
    mode
    groups := active ++ retired.map fun group => { group with active := false }
  }
  if !candidate.valid then
    throw (.invariantViolation "poller-group replacement")
  pure candidate

private def State.applyVersioned
    (state : State) (wire : PollerGroupsInfo) :
    Except Error (ApplyResult × State) :=
  match state.mode with
  | .versioned version =>
      if wire.version <= version then
        .ok (.ignored, state)
      else
        (state.replaceGroups (.versioned wire.version) wire.poller_groups).map
          fun candidate => (.applied, candidate)
  | _ =>
      (state.replaceGroups (.versioned wire.version) wire.poller_groups).map
        fun candidate => (.applied, candidate)

private def State.applyLegacy
    (state : State) (groups : Array PollerGroupInfo) :
    Except Error (ApplyResult × State) :=
  match state.mode with
  | .versioned _ => .ok (.ignored, state)
  | _ =>
      (state.replaceGroups .legacy groups).map
        fun candidate => (.applied, candidate)

private def State.applyResponse
    (state : State) (update : Option PollResponseUpdate) :
    Except Error (Option ApplyResult × State) :=
  match update with
  | none => .ok (none, state)
  | some update =>
      match update.versioned with
      | some wire => (state.applyVersioned wire).map fun (result, next) =>
          (some result, next)
      | none =>
          match update.legacy with
          | some groups => (state.applyLegacy groups).map fun (result, next) =>
              (some result, next)
          | none => .ok (none, state)

private def activeIndices (groups : Array GroupState) : Array Nat :=
  (Array.range groups.size).filter fun index => groups[index]!.active

/-- Encode a positive finite IEEE-754 weight in exact units of `2^-149`. -/
private def exactWeight (weight : Float32) : Nat :=
  let bits := weight.toBits
  let exponent := ((bits >>> 23) &&& 0xff).toNat
  let fraction := (bits &&& 0x007fffff).toNat
  if exponent == 0 then
    fraction
  else
    (0x00800000 + fraction) * 2 ^ (exponent - 1)

private def weightedIndex?
    (groups : Array GroupState) (active : Array Nat) (ticket : Nat) :
    Option Nat :=
  if active.isEmpty then
    none
  else
    let rawWeights := active.map fun index => exactWeight groups[index]!.weight
    let divisor := rawWeights.foldl Nat.gcd 0
    let weights := rawWeights.map (· / divisor)
    let total := weights.foldl (· + ·) 0
    let position := ticket % total
    Id.run do
      let mut cumulative := 0
      for index in [0:active.size] do
        cumulative := cumulative + weights[index]!
        if position < cumulative then
          return some active[index]!
      pure active[active.size - 1]?

/-- Vacant groups take precedence; otherwise sample only from configured weights. -/
private def chooseGroup?
    (state : State) (ticket : Nat) : Option Nat := do
  let active := activeIndices state.groups
  let some first := active[0]? | none
  match active.find? fun index => state.groups[index]!.inFlight == 0 with
  | some vacant => some vacant
  | none => (weightedIndex? state.groups active ticket).orElse fun _ => some first

private def State.reserve
    (state : State) (ticket : Nat) :
    Except Error ((Nat × String) × State) := do
  if !state.valid then
    throw (.invariantViolation "poller-group reservation source")
  let groupIndex? := chooseGroup? state ticket
  let groupId := groupIndex?.map (state.groups[·]!.id) |>.getD ""
  let reservationId := state.nextReservationId
  let groups := match groupIndex? with
    | none => state.groups
    | some groupIndex => state.groups.modify groupIndex fun current => {
        current with inFlight := current.inFlight + 1
      }
  let candidate : State := {
    state with
    groups
    reservations := state.reservations.push {
      reservationId
      groupId
    }
    nextReservationId := reservationId + 1
  }
  if !candidate.valid then
    throw (.invariantViolation "poller-group reservation")
  pure ((reservationId, groupId), candidate)

private def State.release
    (state : State) (reservationId : Nat) (expectedGroupId : String) :
    Except Error State := do
  if !state.valid then
    throw (.invariantViolation "poller-group release source")
  let some outstanding := state.reservations.find?
      (·.reservationId == reservationId)
    | throw (.staleReservation expectedGroupId)
  unless outstanding.groupId == expectedGroupId do
    throw (.staleReservation expectedGroupId)
  if outstanding.groupId.isEmpty then
    let candidate : State := {
      state with
      reservations := state.reservations.filter
        (·.reservationId != reservationId)
    }
    if !candidate.valid then
      throw (.invariantViolation "blank poller-group release")
    return candidate
  let some groupIndex := state.groups.findIdx? (·.id == outstanding.groupId)
    | throw (.invariantViolation "poller-group release omitted its group")
  let group := state.groups[groupIndex]!
  if group.inFlight == 0 then
    throw (.invariantViolation "poller-group release underflow")
  let remaining := group.inFlight - 1
  let groups := state.groups.modify groupIndex fun current => {
    current with inFlight := remaining
  }
  let groups := if !group.active && remaining == 0 then
      groups.filter (·.id != group.id)
    else
      groups
  let candidate : State := {
    state with
    groups
    reservations := state.reservations.filter
      (·.reservationId != reservationId)
  }
  if !candidate.valid then
    throw (.invariantViolation "poller-group release")
  pure candidate

/-- Production entropy kept outside the routing mutex. -/
private def randomTicket : IO Nat := do
  let bytes ← IO.getRandomBytes 64
  let mut ticket := 0
  for byte in bytes do
    ticket := ticket * 256 + byte.toNat
  pure ticket

namespace Router

/--
Allocate an initially blank router. `maxPollerCount` bounds every applied active
group list. Tests may inject a deterministic raw ticket source; production uses
host entropy.
-/
def create
    (maxPollerCount : Nat) (ticketSource : IO Nat := randomTicket) : IO Router := do
  pure (.mk (← Std.Mutex.new { maxPollerCount }) ticketSource)

/-- Apply a valid snapshot only when its version is strictly newer. -/
def apply
    (router : Router) (wire : PollerGroupsInfo) :
    IO (Except Error ApplyResult) :=
  router.state.atomically do
    let state ← get
    if !state.valid then
      return .error (.invariantViolation "poller-group update source")
    match state.applyVersioned wire with
    | .error error => pure (.error error)
    | .ok (result, candidate) =>
        set candidate
        pure (.ok result)

/--
Replace the unversioned view while routing is uninitialized or legacy. Once a
versioned snapshot has arrived, every legacy replacement is ignored forever.
-/
def applyLegacy
    (router : Router) (groups : Array PollerGroupInfo) :
    IO (Except Error ApplyResult) :=
  router.state.atomically do
    let state ← get
    if !state.valid then
      return .error (.invariantViolation "legacy poller-group update source")
    match state.applyLegacy groups with
    | .error error => pure (.error error)
    | .ok (result, candidate) =>
        set candidate
        pure (.ok result)

/--
Atomically select and count one active group. A raw entropy ticket is obtained
before taking the mutex. Zero-in-flight groups are selected first; once every
group is occupied, the ticket is sampled against the exact positive wire
weights.
-/
def reserve (router : Router) : IO (Except Error Reservation) := do
  let ticket ← router.ticketSource
  let result : Except Error (Nat × String) ← router.state.atomically do
    let state ← get
    match state.reserve ticket with
    | .error error => pure (.error error)
    | .ok (reserved, candidate) =>
        set candidate
        pure (.ok reserved)
  pure <| result.map fun (reservationId, groupId) =>
    .mk router reservationId groupId

private def releaseReservation
    (router : Router) (reservationId : Nat) (expectedGroupId : String) :
    IO (Except Error Unit) :=
  router.state.atomically do
    let state ← get
    match state.release reservationId expectedGroupId with
    | .error error => pure (.error error)
    | .ok candidate =>
        set candidate
        pure (.ok ())

private def settleReservation
    (router : Router) (reservationId : Nat) (expectedGroupId : String)
    (update : Option PollResponseUpdate) :
    IO (Except Error (Option ApplyResult)) :=
  router.state.atomically do
    let state ← get
    if !state.valid then
      return .error (.invariantViolation "poller-group settlement source")
    let some outstanding := state.reservations.find?
        (·.reservationId == reservationId)
      | return .error (.staleReservation expectedGroupId)
    unless outstanding.groupId == expectedGroupId do
      return .error (.staleReservation expectedGroupId)
    let updateResult := state.applyResponse update
    let stateToRelease := match updateResult with
      | .ok (_, candidate) => candidate
      | .error _ => state
    match stateToRelease.release reservationId expectedGroupId with
    | .error error => pure (.error error)
    | .ok candidate =>
        set candidate
        match updateResult with
        | .error error => pure (.error error)
        | .ok (result, _) => pure (.ok result)

/-- Obtain immutable evidence for the complete routing invariant. -/
def snapshot (router : Router) : IO Snapshot :=
  router.state.atomically do
    pure (← get).snapshot

end Router

namespace Reservation

/--
Release this reservation exactly once after an RPC error or exception. Any
copied or repeated release is rejected without decrementing a count again.
-/
def release (reservation : Reservation) : IO (Except Error Unit) :=
  reservation.router.releaseReservation reservation.reservationId
    reservation.groupIdValue

/--
Atomically apply the optional successful-response update and release this poll.
A versioned field takes precedence over a legacy field. An invalid or
over-capacity update is rejected while the reservation is still consumed and
the last good routing view is retained.
-/
def settle
    (reservation : Reservation) (update : Option PollResponseUpdate := none) :
    IO (Except Error (Option ApplyResult)) :=
  reservation.router.settleReservation reservation.reservationId
    reservation.groupIdValue update

end Reservation

end Temporal.Worker.PollerGroups
