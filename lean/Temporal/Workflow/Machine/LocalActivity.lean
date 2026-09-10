module

public import Temporal.Identifiers
public import Temporal.Workflow.LocalActivity

public section

/-!
# Local Activity state machine

This pure retained machine owns one generated SDK Core Local Activity request.
Live requests are drained exactly once for worker execution and resolve exactly
once with a canonical `core_local_activity` marker command. Replayed requests
consume one already-indexed marker, retain its event identity for ordered
command matching, advance Workflow time from its canonical completion time,
and deliver the same generated SDK Core resolution without executing the body.

Durable retry backoff is deliberately a resolution, not an internal machine
timer. The Workflow layer can use that resolution to schedule an ordinary
durable timer and then create a new Local Activity operation.
-/

namespace Temporal.Workflow.Machine.LocalActivity

open Temporal.Workflow

abbrev Request := Workflow.LocalActivity.Request
abbrev Work := Workflow.LocalActivity.Work
abbrev Completion := Workflow.LocalActivity.Completion
abbrev Recorded := Workflow.LocalActivity.Recorded
abbrev Timestamp := Workflow.LocalActivity.Timestamp
abbrev ActivityResolution := Workflow.LocalActivity.ActivityResolution
abbrev RecordMarkerAttributes :=
  Workflow.LocalActivity.RecordMarkerAttributes

/-- The retained phases of one Local Activity operation. -/
inductive State where
  /-- Replay must consume the corresponding indexed marker. -/
  | replayWaiting
  /-- Replay observed cancellation, but remains marker-driven. -/
  | replayCancellationWaiting
  /-- Live execution has not yet been admitted by the worker. -/
  | queued
  /-- Live cancellation was requested before worker admission. -/
  | cancellationQueued
  /-- The worker owns the one in-flight execution. -/
  | executing
  /-- Cancellation of worker-owned execution awaits one control transfer. -/
  | cancellationRequested
  /-- The worker owns synthetic completion of a pre-dispatch cancellation. -/
  | cancellationExecuting
  /-- The worker owns policy-specific cancellation of accepted execution. -/
  | cancellationWaiting
  /-- The frontend resolution has been delivered exactly once. -/
  | resolved
deriving BEq, DecidableEq, Repr

/-- State-sensitive operations accepted by the machine. -/
inductive Operation where
  | cancel
  | drain
  | complete
  | replay
  | reachLive
deriving BEq, DecidableEq, Repr

inductive Error where
  | nonPositiveSequence
  | nonPositiveAttempt
  | invalidActivityId (value : String)
  | invalidActivityType (value : String)
  | invalidRecordedEventId (value : Int64)
  | illegalTransition (operation : Operation) (state : State)
  | invalidCompletion (error : Workflow.LocalActivity.Error)
  | cancellationDidNotCancel
  | cancellationCompleteTimeMismatch
  | replayMismatch (error : Workflow.LocalActivity.Error)
deriving BEq, DecidableEq, Repr

/-- Retained deterministic identity and lifecycle for one operation. -/
structure Machine where
  private mk ::
  request : Request
  state : State
  /-- Whether cancellation completion fills an exact command-plan position. -/
  cancellationMarkerReserved : Bool := false

/--
Effects of one pure transition. Live completion carries canonical marker
attributes for emission. Replay instead retains the exact marker event ID;
the activation ledger owns that recorded marker outside generic command
matching.
-/
structure Transition where
  machine : Machine
  work : Option Work := none
  cancellationQueued : Bool := false
  replayCancellationRemembered : Bool := false
  cancellationMarkerReserved : Bool := false
  markerAttributes : Option RecordMarkerAttributes := none
  recordedEventId : Option Int64 := none
  advanceTime : Option Timestamp := none
  resolution : Option ActivityResolution := none

private def validateRequest (request : Request) : Except Error Unit := do
  if request.seq == 0 then
    throw .nonPositiveSequence
  if request.attempt == 0 then
    throw .nonPositiveAttempt
  unless Temporal.Identifiers.isSafeNonBlank request.activity_id do
    throw (.invalidActivityId request.activity_id)
  unless Temporal.Identifiers.isSafeNonBlank request.activity_type do
    throw (.invalidActivityType request.activity_type)

/-- Create a live queued machine or a replay machine waiting for its marker. -/
def create
    (request : Request) (replaying : Bool := false) : Except Error Machine := do
  validateRequest request
  pure {
    request
    state := if replaying then .replayWaiting else .queued
  }

/-- Create a live Local Activity awaiting worker admission. -/
def createLive (request : Request) : Except Error Machine :=
  create request false

/-- Create a replayed Local Activity awaiting its indexed marker. -/
def createReplay (request : Request) : Except Error Machine :=
  create request true

def isResolved (machine : Machine) : Bool :=
  machine.state == .resolved

/--
Replay reached the first live Workflow Task without finding a committed marker.
An ordinary waiter must therefore execute again; a waiter with remembered
cancellation instead becomes pre-dispatch cancellation work. This transition
does not cross the worker-ownership boundary; the ordinary drain still performs
that single transfer.
-/
def reachLive (machine : Machine) : Except Error Transition := do
  match machine.state with
  | .replayWaiting =>
      pure { machine := { machine with state := .queued } }
  | .replayCancellationWaiting =>
      pure {
        machine := {
          machine with
          state := .cancellationQueued
          cancellationMarkerReserved := true
        }
        cancellationQueued := true
        cancellationMarkerReserved := true
      }
  | state => throw (.illegalTransition .reachLive state)

/--
Request cancellation without manufacturing nondeterministic completion data.
A live request still owned by the Workflow becomes pre-dispatch cancellation
work. Worker-owned execution instead queues one exact-sequence control. Replay
remembers the request without performing live work so a markerless heartbeat
can reproduce cancellation if crash recovery later reaches the live frontier.
Repeated cancellation and cancellation after resolution are idempotent.
-/
def cancel (machine : Machine) : Except Error Transition := do
  match machine.state with
  | .queued =>
      pure {
        machine := {
          machine with
          state := .cancellationQueued
          cancellationMarkerReserved := true
        }
        cancellationQueued := true
        cancellationMarkerReserved := true
      }
  | .executing =>
      let reserveMarker :=
        machine.request.cancellation_type != .WAIT_CANCELLATION_COMPLETED
      pure {
        machine := {
          machine with
          state := .cancellationRequested
          cancellationMarkerReserved := reserveMarker
        }
        cancellationQueued := true
        cancellationMarkerReserved := reserveMarker
      }
  | .replayWaiting =>
      pure {
        machine := { machine with state := .replayCancellationWaiting }
        replayCancellationRemembered := true
      }
  | .replayCancellationWaiting | .cancellationQueued |
      .cancellationRequested | .cancellationExecuting |
      .cancellationWaiting | .resolved =>
      pure { machine }

/--
Transfer one live queued request to the execution owner. A request canceled
before admission becomes synthetic-cancellation work instead of body-execution
work, while a request canceled after admission becomes an exact-sequence Worker
control. Repeated drains are rejected so Store integration cannot launch or
cancel the same request twice.
-/
def drain (machine : Machine) : Except Error Transition := do
  match machine.state with
  | .queued =>
      pure {
        machine := { machine with state := .executing }
        work := some (.execute machine.request)
      }
  | .cancellationQueued =>
      pure {
        machine := { machine with state := .cancellationExecuting }
        work := some (.cancelBeforeStart machine.request)
      }
  | .cancellationRequested =>
      pure {
        machine := { machine with state := .cancellationWaiting }
        work := some (.cancelAfterStart machine.request)
      }
  | state => throw (.illegalTransition .drain state)

private def completionResolution
    (completion : Completion) : Except Error ActivityResolution :=
  match completion.toResolution with
  | .ok resolution => pure resolution
  | .error error => throw (.invalidCompletion error)

/--
Finish one live execution. Marker validation happens before the state changes;
the resulting intent therefore always contains canonical attributes joined to
this machine's sequence and deterministic identity.
-/
def complete
    (machine : Machine) (completion : Completion) : Except Error Transition := do
  let (cancellationMarkerReserved, cancellationMustCancel,
      validateCancellationTime) ←
    match machine.state with
    | .executing => pure (false, false, false)
    | .cancellationExecuting =>
        pure (machine.cancellationMarkerReserved, true, true)
    | .cancellationWaiting =>
      pure (machine.cancellationMarkerReserved,
          machine.request.cancellation_type != .WAIT_CANCELLATION_COMPLETED,
          true)
    | state => throw (.illegalTransition .complete state)
  if cancellationMustCancel then
    match completion.result.status with
    | some (.cancelled _) => pure ()
    | _ => throw .cancellationDidNotCancel
  if validateCancellationTime &&
      completion.data.complete_time.isSome !=
        (machine.request.cancellation_type == .WAIT_CANCELLATION_COMPLETED) then
    throw .cancellationCompleteTimeMismatch
  -- The worker executor assigns the wall-clock origin at admission when the
  -- deterministic request did not already carry one. Adopt that one value
  -- before marker validation; a preassigned origin remains authoritative and
  -- `markerAttributes` rejects any disagreement.
  let request :=
    if machine.request.original_schedule_time.isNone then
      { machine.request with
        original_schedule_time := completion.data.original_schedule_time
      }
    else
      machine.request
  let attributes ←
    match Workflow.LocalActivity.markerAttributes request completion with
    | .ok attributes => pure attributes
    | .error error => throw (.invalidCompletion error)
  let resolution ← completionResolution completion
  pure {
    machine := { machine with request, state := .resolved }
    markerAttributes := some attributes
    cancellationMarkerReserved
    advanceTime :=
      Workflow.LocalActivity.canonicalTimestamp? completion.data.complete_time
    resolution := some resolution
  }

/--
Consume exactly one indexed Local Activity marker during replay. Sequence is
always checked; activity ID and type checking can be disabled only for the
legacy compatibility mode represented by `checkIdentity`.

Replay does not reconstruct durable marker bytes. The indexed event is the
source of truth, and historical Core markers accepted by the compatibility
decoder need not satisfy today's stricter emission rules.
-/
def replay
    (machine : Machine) (recorded : Recorded)
    (checkIdentity : Bool := true)
    (expectedUserMetadata : Option _root_.temporal.api.sdk.v1.UserMetadata := none) :
    Except Error Transition := do
  unless machine.state == .replayWaiting ||
      machine.state == .replayCancellationWaiting do
    throw (.illegalTransition .replay machine.state)
  unless recorded.eventId > 0 do
    throw (.invalidRecordedEventId recorded.eventId)
  let resolution ←
    match recorded.completionFor machine.request checkIdentity
        expectedUserMetadata with
    | .ok resolution => pure resolution
    | .error error => throw (.replayMismatch error)
  pure {
    machine := { machine with state := .resolved }
    recordedEventId := some recorded.eventId
    advanceTime :=
      Workflow.LocalActivity.canonicalTimestamp? recorded.data.complete_time
    resolution := some resolution
  }

end Temporal.Workflow.Machine.LocalActivity
