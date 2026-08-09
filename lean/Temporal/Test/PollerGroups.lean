import Temporal.Worker.PollerGroups

namespace Temporal.Test.PollerGroups

open Temporal.Worker.PollerGroups

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def group (id : String) (weight : Float32) : PollerGroupInfo := {
  id
  weight
}

private def groups
    (version : Int64) (pollerGroups : Array PollerGroupInfo) :
    PollerGroupsInfo := {
  version
  poller_groups := pollerGroups
}

private def cyclicTickets (values : Array Nat) : IO (IO Nat) := do
  let cursor ← IO.mkRef 0
  pure do
    let index ← cursor.modifyGet fun current => (current, current + 1)
    pure values[index % values.size]!

private def expectApplied
    (router : Router) (wire : PollerGroupsInfo) (detail : String) : IO Unit := do
  match ← router.apply wire with
  | .ok .applied => pure ()
  | .ok result => fail s!"{detail}: {repr result}"
  | .error error => fail s!"{detail}: {repr error}"

private def expectLegacyApplied
    (router : Router) (wire : Array PollerGroupInfo) (detail : String) : IO Unit := do
  match ← router.applyLegacy wire with
  | .ok .applied => pure ()
  | .ok result => fail s!"{detail}: {repr result}"
  | .error error => fail s!"{detail}: {repr error}"

private def reserveOne (router : Router) (detail : String) : IO Reservation := do
  match ← router.reserve with
  | .ok reservation => pure reservation
  | .error error => fail s!"{detail}: {repr error}"

private def releaseOne (reservation : Reservation) (detail : String) : IO Unit := do
  match ← reservation.release with
  | .ok () => pure ()
  | .error error => fail s!"{detail}: {repr error}"

private def groupSnapshot?
    (snapshot : Snapshot) (id : String) : Option GroupSnapshot :=
  snapshot.groups.find? (·.id == id)

private def testBlankCapacityVersioningAndValidation : IO Unit := do
  let router ← Router.create 2 (pure 0)
  let initial ← router.snapshot
  expect (initial.valid && initial.mode == .uninitialized &&
      initial.version?.isNone && initial.activeGroupCount == 0 &&
      initial.blankReservationCount == 0 && initial.groups.isEmpty &&
      initial.reservations.isEmpty)
    "new poller-group routing was not blank and valid"
  let blank ← reserveOne router "blank routing reservation failed"
  expectEq blank.groupId "" "blank routing attached a group ID"
  let blankOwned ← router.snapshot
  expect (blankOwned.valid && blankOwned.mode == .uninitialized &&
      blankOwned.blankReservationCount == 1 &&
      blankOwned.reservations.size == 1)
    "blank poll was not tracked as owned"
  releaseOne blank "blank routing reservation release failed"

  match ← router.apply (groups 1 #[
      group "a" 1.0, group "b" 1.0, group "c" 1.0
    ]) with
  | .error (.tooManyGroups 3 2) => pure ()
  | .error error => fail s!"capacity returned the wrong error: {repr error}"
  | .ok result => fail s!"over-capacity snapshot was accepted: {repr result}"
  let afterCapacity ← router.snapshot
  expect (afterCapacity.valid && afterCapacity.mode == .uninitialized)
    "capacity rejection changed blank routing"

  expectApplied router (groups 7 #[group "alpha" 1.0, group "beta" 2.0])
    "first versioned snapshot was not applied"
  match ← router.apply (groups 7 #[group "" 0.0]) with
  | .ok .ignored => pure ()
  | .ok result => fail s!"equal malformed snapshot was applied: {repr result}"
  | .error error => fail s!"equal malformed snapshot was inspected: {repr error}"
  match ← router.apply (groups 6 #[group "older" 1.0]) with
  | .ok .ignored => pure ()
  | .ok result => fail s!"older snapshot was applied: {repr result}"
  | .error error => fail s!"older snapshot failed: {repr error}"

  for (wire, expected) in #[
      (groups 8 #[group "   " 1.0], Error.invalidGroupId 0),
      (groups 8 #[group "alpha" 1.0, group "alpha" 2.0],
        Error.duplicateGroupId "alpha"),
      (groups 8 #[group "zero" 0.0], Error.invalidWeight "zero"),
      (groups 8 #[group "negative" (-1.0)], Error.invalidWeight "negative"),
      (groups 8 #[group "nan" (Float32.ofBits 0x7fc00000)],
        Error.invalidWeight "nan"),
      (groups 8 #[group "infinite" (Float32.ofBits 0x7f800000)],
        Error.invalidWeight "infinite")
    ] do
    match ← router.apply wire with
    | .error error => do
        expectEq error expected "invalid group snapshot changed its error"
    | .ok result => fail s!"invalid group snapshot was accepted: {repr result}"

  let unchanged ← router.snapshot
  expect (unchanged.valid && unchanged.mode == .versioned 7 &&
      unchanged.version? == some 7 && unchanged.activeGroupCount == 2 &&
      unchanged.groups.map (·.id) == #["alpha", "beta"])
    "ignored or invalid snapshots changed routing state"
  expectApplied router (groups 8 #[]) "newer blank snapshot was not applied"
  let blank ← router.snapshot
  expect (blank.valid && blank.mode == .versioned 8 &&
      blank.activeGroupCount == 0 && blank.groups.isEmpty)
    "newer blank snapshot did not clear future routing"

private def testLegacyPrecedence : IO Unit := do
  let router ← Router.create 2 (pure 0)
  expectLegacyApplied router #[group "legacy-a" 1.0, group "legacy-b" 2.0]
    "initial legacy snapshot was not applied"
  let first ← router.snapshot
  expect (first.valid && first.mode == .legacy && first.version?.isNone &&
      first.activeGroupCount == 2)
    "legacy snapshot did not establish legacy mode"
  expectLegacyApplied router #[group "legacy-c" 3.0]
    "later legacy snapshot did not replace the first"
  let replaced ← router.snapshot
  expect (replaced.valid && replaced.groups.map (·.id) == #["legacy-c"])
    "legacy replacement did not become current"

  expectApplied router (groups 4 #[group "versioned" 1.0])
    "versioned snapshot did not supersede legacy mode"
  match ← router.applyLegacy #[group "" 0.0, group "x" 1.0, group "y" 1.0] with
  | .ok .ignored => pure ()
  | .ok result => fail s!"legacy snapshot regained ownership: {repr result}"
  | .error error => fail s!"superseded legacy snapshot was inspected: {repr error}"
  let final ← router.snapshot
  expect (final.valid && final.mode == .versioned 4 &&
      final.groups.map (·.id) == #["versioned"])
    "legacy update changed versioned routing"

private def testZeroFirstAndWeightedTickets : IO Unit := do
  let tickets ← cyclicTickets #[0, 1, 2, 3]
  let router ← Router.create 2 tickets
  expectApplied router (groups 1 #[group "one" 1.0, group "three" 3.0])
    "weighted snapshot was not applied"
  let mut reservations : Array Reservation := #[]
  for _ in [0:40] do
    reservations := reservations.push (← reserveOne router
      "weighted reservation failed")
  expectEq (reservations.take 2 |>.map Reservation.groupId)
    #["one", "three"]
    "zero-in-flight groups were not selected before weighted reuse"
  let ids := reservations.map Reservation.groupId
  expectEq (ids.filter (· == "one")).size 10
    "weight-one group received the wrong deterministic ticket share"
  expectEq (ids.filter (· == "three")).size 30
    "weight-three group received the wrong deterministic ticket share"
  let occupied ← router.snapshot
  expect (occupied.valid && occupied.reservations.size == 40 &&
      (groupSnapshot? occupied "one").map (·.inFlight) == some 10 &&
      (groupSnapshot? occupied "three").map (·.inFlight) == some 30)
    "weighted reservations did not atomically update exact counts"
  for reservation in reservations do
    releaseOne reservation "weighted reservation release failed"
  let some firstReservation := reservations[0]?
    | fail "weighted test omitted its first reservation"
  match ← firstReservation.release with
  | .error (.staleReservation "one") => pure ()
  | .error error => fail s!"duplicate release changed its error: {repr error}"
  | .ok () => fail "duplicate release was accepted"
  let released ← router.snapshot
  expect (released.valid && released.reservations.isEmpty &&
      released.groups.all (·.inFlight == 0))
    "weighted reservation release left in-flight ownership"

private def testRemovedGroupsDrainWithinCapacity : IO Unit := do
  let router ← Router.create 2 (pure 0)
  expectApplied router (groups 1 #[group "alpha" 1.0, group "beta" 1.0])
    "draining snapshot was not applied"
  let alpha ← reserveOne router "alpha reservation failed"
  let beta ← reserveOne router "beta reservation failed"
  expectEq alpha.groupId "alpha" "first vacant group changed"
  expectEq beta.groupId "beta" "second vacant group changed"

  expectApplied router (groups 2 #[group "gamma" 1.0, group "delta" 4.0])
    "group-removal snapshot was not applied"
  let draining ← router.snapshot
  let some oldAlpha := groupSnapshot? draining "alpha"
    | fail "removed in-flight alpha group disappeared before release"
  let some oldBeta := groupSnapshot? draining "beta"
    | fail "removed in-flight beta group disappeared before release"
  expect (draining.valid && !oldAlpha.active && !oldBeta.active &&
      draining.groups.size == 4 && draining.activeGroupCount == 2 &&
      draining.maxPollerCount == 2)
    "draining groups were incorrectly counted against active capacity"
  let next ← reserveOne router "post-removal reservation failed"
  expectEq next.groupId "gamma" "removed group received a new reservation"
  releaseOne alpha "removed alpha release failed"
  releaseOne beta "removed beta release failed"
  let afterRemoved ← router.snapshot
  expect (afterRemoved.valid && (groupSnapshot? afterRemoved "alpha").isNone &&
      (groupSnapshot? afterRemoved "beta").isNone)
    "drained removed groups remained resident"
  releaseOne next "new active group release failed"

private def testAtomicSettlement : IO Unit := do
  let router ← Router.create 1 (pure 0)
  let legacy ← reserveOne router "initial blank settlement reservation failed"
  expectEq legacy.groupId "" "initial poll did not reserve blank routing"
  match ← legacy.settle (some {
      legacy := some #[group "legacy-next" 2.0]
    }) with
  | .ok (some .applied) => pure ()
  | .ok _ => fail "legacy settlement did not report an applied update"
  | .error error => fail s!"legacy settlement failed: {repr error}"
  let afterLegacy ← router.snapshot
  expect (afterLegacy.valid && afterLegacy.mode == .legacy &&
      afterLegacy.groups.map (·.id) == #["legacy-next"] &&
      afterLegacy.reservations.isEmpty &&
      afterLegacy.groups.all (·.inFlight == 0))
    "legacy update and release were not one valid transition"

  let takeover ← reserveOne router "versioned takeover reservation failed"
  match ← takeover.settle (some {
      versioned := some (groups 5 #[group "versioned" 1.0])
      legacy := some #[group "ignored-legacy" 1.0]
    }) with
  | .ok (some .applied) => pure ()
  | .ok _ => fail "versioned settlement did not report an applied update"
  | .error error => fail s!"versioned settlement failed: {repr error}"
  let afterTakeover ← router.snapshot
  expect (afterTakeover.valid && afterTakeover.mode == .versioned 5 &&
      afterTakeover.groups.map (·.id) == #["versioned"] &&
      afterTakeover.reservations.isEmpty)
    "versioned response did not take precedence during settlement"

  let malformed ← reserveOne router "malformed settlement reservation failed"
  match ← malformed.settle (some {
      versioned := some (groups 6 #[group "" 1.0])
      legacy := some #[group "must-not-apply" 1.0]
    }) with
  | .error (.invalidGroupId 0) => pure ()
  | .error error => fail s!"malformed settlement changed its error: {repr error}"
  | .ok _ => fail "malformed settlement update was accepted"
  let afterMalformed ← router.snapshot
  expect (afterMalformed.valid && afterMalformed.mode == .versioned 5 &&
      afterMalformed.groups.map (·.id) == #["versioned"] &&
      afterMalformed.reservations.isEmpty &&
      afterMalformed.groups.all (·.inFlight == 0))
    "invalid settlement did not release while preserving the last good view"
  match ← malformed.release with
  | .error (.staleReservation "versioned") => pure ()
  | .error error => fail s!"settled reservation changed stale error: {repr error}"
  | .ok () => fail "invalid-update settlement did not consume its reservation"

  let excessive ← reserveOne router "capacity settlement reservation failed"
  match ← excessive.settle (some {
      versioned := some (groups 6 #[group "a" 1.0, group "b" 1.0])
    }) with
  | .error (.tooManyGroups 2 1) => pure ()
  | .error error => fail s!"capacity settlement changed its error: {repr error}"
  | .ok _ => fail "over-capacity settlement update was accepted"
  let afterExcessive ← router.snapshot
  expect (afterExcessive.valid && afterExcessive.mode == .versioned 5 &&
      afterExcessive.activeGroupCount == 1 &&
      afterExcessive.reservations.isEmpty &&
      afterExcessive.groups.all (·.inFlight == 0))
    "capacity rejection did not release while preserving the last good view"

private def waitReservationTask
    (task : Task (Except IO.Error (Except Error Reservation))) :
    IO Reservation := do
  match ← IO.wait task with
  | .ok (.ok reservation) => pure reservation
  | .ok (.error error) => fail s!"concurrent reservation failed: {repr error}"
  | .error _ => fail "concurrent reservation task raised"

private def testConcurrentOwnership : IO Unit := do
  let router ← Router.create 4 (pure 0)
  expectApplied router (groups 1 #[
      group "a" 1.0, group "b" 1.0, group "c" 1.0, group "d" 1.0
    ]) "concurrency snapshot was not applied"
  let mut tasks := #[]
  for _ in [0:64] do
    tasks := tasks.push (← IO.asTask router.reserve Task.Priority.dedicated)
  let mut reservations : Array Reservation := #[]
  for task in tasks do
    reservations := reservations.push (← waitReservationTask task)
  let occupied ← router.snapshot
  expect (occupied.valid && occupied.reservations.size == 64 &&
      occupied.groups.all (·.inFlight != 0) &&
      occupied.groups.foldl (fun count entry => count + entry.inFlight) 0 == 64)
    "concurrent weighted reservations lost atomic ownership"

  let some contested := reservations[0]?
    | fail "concurrency test omitted its first reservation"
  let first ← IO.asTask contested.release Task.Priority.dedicated
  let second ← IO.asTask contested.release Task.Priority.dedicated
  let outcomes := #[← IO.wait first, ← IO.wait second]
  let successes := outcomes.filter fun outcome => match outcome with
    | .ok (.ok ()) => true
    | _ => false
  let stale := outcomes.filter fun outcome => match outcome with
    | .ok (.error (.staleReservation _)) => true
    | _ => false
  expect (successes.size == 1 && stale.size == 1)
    "concurrent copied releases did not settle exactly once"

  let mut releases := #[]
  for reservation in reservations.extract 1 reservations.size do
    releases := releases.push
      (← IO.asTask reservation.release Task.Priority.dedicated)
  for release in releases do
    match ← IO.wait release with
    | .ok (.ok ()) => pure ()
    | .ok (.error error) =>
        fail s!"concurrent release failed: {repr error}"
    | .error _ => fail "concurrent release task raised"
  let final ← router.snapshot
  expect (final.valid && final.reservations.isEmpty &&
      final.groups.all (·.inFlight == 0))
    "concurrent releases left routing ownership"

def run : IO Unit := do
  testBlankCapacityVersioningAndValidation
  testLegacyPrecedence
  testZeroFirstAndWeightedTickets
  testRemovedGroupsDrainWithinCapacity
  testAtomicSettlement
  testConcurrentOwnership
  IO.println "Temporal poller-group routing tests passed"

end Temporal.Test.PollerGroups

def main : IO Unit :=
  Temporal.Test.PollerGroups.run
