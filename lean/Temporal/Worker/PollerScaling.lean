module

public import Temporal.Proto.WorkerWire
public import Std.Sync.Mutex

public section

/-!
# Server-advised poller scaling

This controller applies Temporal's canonical signed poll-count suggestions to
one bounded poll stream. It owns no tasks and performs no polling; the Worker
runtime uses its desired count to decide which pre-owned poll loops may issue
their next long poll.
-/

namespace Temporal.Worker.PollerScaling

abbrev Decision := _root_.temporal.api.taskqueue.v1.PollerScalingDecision

structure Snapshot where
  minimum : Nat
  maximum : Nat
  desired : Nat
deriving BEq, Repr

namespace Snapshot

def valid (snapshot : Snapshot) : Bool :=
  snapshot.minimum > 0 && snapshot.minimum <= snapshot.maximum &&
    snapshot.desired >= snapshot.minimum &&
    snapshot.desired <= snapshot.maximum

end Snapshot

inductive Error where
  | invalidBounds (minimum maximum : Nat)
  | invariantViolation
deriving BEq, Repr

structure Change where
  previous : Nat
  desired : Nat
deriving BEq, Repr

private structure State where
  minimum : Nat
  maximum : Nat
  desired : Nat
  sawServerDecision : Bool := false

private def State.snapshot (state : State) : Snapshot := {
  minimum := state.minimum
  maximum := state.maximum
  desired := state.desired
}

structure Controller where
  private mk ::
  private state : Std.Mutex State

namespace Controller

def createWithInitial
    (minimum maximum initial : Nat) : IO (Except Error Controller) := do
  if minimum == 0 || minimum > maximum || initial < minimum || initial > maximum then
    pure (.error (.invalidBounds minimum maximum))
  else
    pure (.ok (.mk (← Std.Mutex.new { minimum, maximum, desired := initial })))

def create (minimum maximum : Nat) : IO (Except Error Controller) :=
  createWithInitial minimum maximum minimum

def snapshot (controller : Controller) : IO Snapshot :=
  controller.state.atomically do
    pure (← get).snapshot

/-- Poller indices are zero-based and active below the desired count. -/
def active (controller : Controller) (index : Nat) : IO Bool :=
  controller.state.atomically do
    pure (index < (← get).desired)

private def applyDelta (state : State) (delta : Int32) : State :=
  let signed := delta.toInt
  let desired :=
    if signed >= 0 then
      min state.maximum (state.desired + signed.toNat)
    else
      max state.minimum (state.desired - (-signed).toNat)
  { state with desired }

/-- Apply one complete signed server suggestion, clamped to configured bounds. -/
def apply (controller : Controller) (decision : Decision) : IO (Except Error Change) :=
  controller.state.atomically do
    let previous := (← get).desired
    let candidate := {
      applyDelta (← get) decision.poll_request_delta_suggestion with
      sawServerDecision := true
    }
    unless candidate.snapshot.valid do
      return .error .invariantViolation
    set candidate
    pure (.ok { previous, desired := candidate.desired })

/--
Reclaim one poller after an empty long poll when scale-up remains provable:
either this server advertises native autoscaling or it has already sent this
controller a scaling decision.
-/
def scaleDownAfterEmpty
    (controller : Controller) (serverSupportsAutoscaling : Bool) :
    IO (Except Error Change) :=
  controller.state.atomically do
    let state ← get
    let candidate := if serverSupportsAutoscaling || state.sawServerDecision then
        applyDelta state (-1)
      else
        state
    unless candidate.snapshot.valid do
      return .error .invariantViolation
    set candidate
    pure (.ok { previous := state.desired, desired := candidate.desired })

end Controller

end Temporal.Worker.PollerScaling
