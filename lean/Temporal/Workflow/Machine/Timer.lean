module

public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# Timer operation machine

This module owns the deterministic lifecycle of one Workflow timer.  It keeps
the frontend operation sequence separate from the durable timer and History
identities, and produces only typed command intents and activation jobs.

The start timeout is deliberately not compared with `TimerStarted` history.
Temporal may normalize it, and replay compatibility is determined by the
stable timer ID.
-/

namespace Temporal.Workflow.Machine.Timer

open Temporal.Workflow

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev EventType := _root_.temporal.api.enums.v1.EventType

/-- The durable lifecycle states of one timer operation. -/
inductive State where
  | created
  | startCommandPending
  | started
  | cancelCommandPending
  | canceled
  | fired
deriving BEq, DecidableEq, Repr

/-- Timer history variants accepted by this machine. -/
inductive EventKind where
  | timerStarted
  | timerFired
  | timerCanceled
  | other (eventType : Int32)
deriving BEq, DecidableEq, Repr

/-- Frontend operations whose legality depends on the current state. -/
inductive Action where
  | prepareStart
deriving BEq, DecidableEq, Repr

/-- A replay disagreement with the timer operation selected by Workflow code. -/
inductive Nondeterminism where
  | illegalAction (state : State) (action : Action)
  | illegalEvent
      (state : State) (eventId : Int64) (eventKind : EventKind)
  | timerIdMismatch
      (eventId : Int64) (expected actual : String)
deriving BEq, DecidableEq, Repr

/-- A History reference which cannot identify the required durable event. -/
inductive ReferenceField where
  | eventId
  | workflowTaskCompletedEventId
  | startedEventId
deriving BEq, DecidableEq, Repr

inductive MalformedReference where
  | nonpositive
      (eventId : Int64) (field : ReferenceField) (actual : Int64)
  | mismatch
      (eventId : Int64) (field : ReferenceField)
      (expected actual : Int64)
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidCommand (error : Command.Error)
  | malformedEvent (eventId : Int64) (eventKind : EventKind)
  | malformedReference (reference : MalformedReference)
  | nondeterminism (detail : Nondeterminism)
deriving BEq, DecidableEq, Repr

/--
The state retained for one timer.  `startedEventId` is populated exactly once
by `TimerStarted` and remains stable through cancellation or firing.
-/
structure Machine where
  private mk ::
  seq : Activation.OperationSeq
  timerId : String
  startAttributes : Command.StartTimerAttributes
  state : State
  startedEventId : Option Activation.EventId

/-- Effects produced by one machine transition. -/
structure Transition where
  machine : Machine
  commands : Array Command.Intent := #[]
  jobs : Array Activation.Job := #[]
  /-- The buffered start command must be removed instead of being sent. -/
  elidePendingStart : Bool := false

private def eventKind (eventType : EventType) : EventKind :=
  if eventType == Temporal.Proto.eventTimerStarted then
    .timerStarted
  else if eventType == Temporal.Proto.eventTimerFired then
    .timerFired
  else if eventType == Temporal.Proto.eventTimerCanceled then
    .timerCanceled
  else
    .other eventType.toInt32

private def timerJob
    (machine : Machine) (resolution : Activation.TimerResolution)
    (sourceEventId : Option Activation.EventId := none) : Activation.Job := {
  sourceEventId
  variant := .resolveTimer {
    seq := machine.seq
    resolution
  }
}

private def requireEventId (event : Event) : Except Error Activation.EventId :=
  match Activation.EventId.ofInt64? event.event_id with
  | some eventId => pure eventId
  | none =>
      throw (.malformedReference (.nonpositive
        event.event_id .eventId event.event_id))

private def requirePositiveReference
    (event : Event) (field : ReferenceField) (value : Int64) :
    Except Error Unit := do
  unless value > 0 do
    throw (.malformedReference (.nonpositive event.event_id field value))

private def requireStartedReference
    (machine : Machine) (event : Event) (actual : Int64) :
    Except Error Unit := do
  requirePositiveReference event .startedEventId actual
  let some expected := machine.startedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id
        (eventKind event.event_type)))
  let expectedValue := expected.toInt64
  unless actual == expectedValue do
    throw (.malformedReference (.mismatch event.event_id .startedEventId
      expectedValue actual))

private def requireTimerId
    (machine : Machine) (event : Event) (actual : String) :
    Except Error Unit := do
  unless actual == machine.timerId do
    throw (.nondeterminism (.timerIdMismatch event.event_id
      machine.timerId actual))

/-- Create a timer without yet buffering its start command. -/
def create
    (seq : Activation.OperationSeq)
    (attributes : Command.StartTimerAttributes) : Except Error Machine := do
  match Command.validate (.startTimer attributes) with
  | .ok () => pure ()
  | .error error => throw (.invalidCommand error)
  pure {
    seq
    timerId := attributes.timer_id
    startAttributes := attributes
    state := .created
    startedEventId := none
  }

/-- Whether the timer can no longer produce a new resolution. -/
def isTerminal (machine : Machine) : Bool :=
  machine.state == .canceled || machine.state == .fired

/-- Buffer the start intent.  Preparing it twice is nondeterministic. -/
def prepareStart (machine : Machine) : Except Error Transition := do
  unless machine.state == .created do
    throw (.nondeterminism (.illegalAction machine.state .prepareStart))
  pure {
    machine := { machine with state := .startCommandPending }
    commands := #[.startTimer machine.startAttributes]
  }

/--
Cancel the timer from Workflow code.  A buffered-but-unsent start is elided;
an acknowledged start emits `CancelTimer`; all later cancellations are
idempotent.  Every first local cancellation resolves the frontend operation.
-/
def cancel (machine : Machine) : Except Error Transition :=
  match machine.state with
  | .created => pure {
      machine := { machine with state := .canceled }
      jobs := #[timerJob machine .canceled]
    }
  | .startCommandPending => pure {
      machine := { machine with state := .canceled }
      jobs := #[timerJob machine .canceled]
      elidePendingStart := true
    }
  | .started => pure {
      machine := { machine with state := .cancelCommandPending }
      commands := #[.cancelTimer { timer_id := machine.timerId }]
      jobs := #[timerJob machine .canceled]
    }
  | .cancelCommandPending | .canceled | .fired => pure { machine }

private def applyTimerStarted
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .startCommandPending do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .timerStarted))
  let eventId ← requireEventId event
  let some (.timer_started_event_attributes attributes) := event.attributes
    | throw (.malformedEvent event.event_id .timerStarted)
  requireTimerId machine event attributes.timer_id
  requirePositiveReference event .workflowTaskCompletedEventId
    attributes.workflow_task_completed_event_id
  pure {
    machine := {
      machine with
      state := .started
      startedEventId := some eventId
    }
  }

private def applyTimerFired
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .timerFired))
  let eventId ← requireEventId event
  let some (.timer_fired_event_attributes attributes) := event.attributes
    | throw (.malformedEvent event.event_id .timerFired)
  requireTimerId machine event attributes.timer_id
  requireStartedReference machine event attributes.started_event_id
  pure {
    machine := { machine with state := .fired }
    jobs := #[timerJob machine .fired (some eventId)]
  }

private def applyTimerCanceled
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .cancelCommandPending do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .timerCanceled))
  let _ ← requireEventId event
  let some (.timer_canceled_event_attributes attributes) := event.attributes
    | throw (.malformedEvent event.event_id .timerCanceled)
  requireTimerId machine event attributes.timer_id
  requireStartedReference machine event attributes.started_event_id
  requirePositiveReference event .workflowTaskCompletedEventId
    attributes.workflow_task_completed_event_id
  pure { machine := { machine with state := .canceled } }

/-- Apply one routed timer History Event to this machine. -/
def applyEvent (machine : Machine) (event : Event) : Except Error Transition :=
  match eventKind event.event_type with
  | .timerStarted => applyTimerStarted machine event
  | .timerFired => applyTimerFired machine event
  | .timerCanceled => applyTimerCanceled machine event
  | kind =>
      throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))

end Temporal.Workflow.Machine.Timer
