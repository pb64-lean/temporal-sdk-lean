module

public import Coresdk.WorkflowCommands.workflow_commands
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# Activity operation state machine

This pure machine owns one durable Activity operation from the language
frontend's schedule intent through its terminal History Event.  It validates
all server references before mutating state and keeps immediately-resolved
cancellations alive until their late terminal event is consumed.

The engine calls `sendSchedule` only after the current activation's command
buffer is frozen.  Workflow code cannot run in the resulting `scheduled none`
state: the next activation first records `ActivityTaskScheduled`, supplying the
event ID needed by `RequestCancelActivityTask`.  Cancellation while Workflow
code can still alter the buffer therefore occurs in `commandPending` and
elides the schedule; cancellation in a later activation occurs after the
durable schedule event is known.
-/

namespace Temporal.Workflow.Machine.Activity

open Temporal.Workflow

abbrev OperationSeq := Activation.OperationSeq
abbrev EventId := Activation.EventId
abbrev Failure := Activation.Failure
abbrev Payloads := Activation.Payloads
abbrev Job := Activation.Job
abbrev RetryState := _root_.temporal.api.enums.v1.RetryState
abbrev Intent := Command.Intent
abbrev ScheduleAttributes := Command.ScheduleActivityAttributes
abbrev ScheduledAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskScheduledEventAttributes
abbrev StartedAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskStartedEventAttributes
abbrev CancelRequestedAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskCancelRequestedEventAttributes
abbrev CompletedAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskCompletedEventAttributes
abbrev FailedAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskFailedEventAttributes
abbrev TimedOutAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskTimedOutEventAttributes
abbrev CanceledAttributes :=
  _root_.temporal.api.history.v1.ActivityTaskCanceledEventAttributes

abbrev CancellationPolicy :=
  _root_.coresdk.workflow_commands.ActivityCancellationType

structure CancelState where
  scheduledEventId : EventId
  startedEventId : Option EventId
  /-- False only for `ABANDON`, which never sends a cancel command. -/
  requestCommandSent : Bool
  /-- The durable `ACTIVITY_TASK_CANCEL_REQUESTED` event, once observed. -/
  requestEventId : Option EventId := none
deriving Repr

inductive State where
  /-- The schedule intent can still be elided by local cancellation. -/
  | commandPending
  /-- `none` means the schedule command was emitted but not yet recorded. -/
  | scheduled (scheduledEventId : Option EventId)
  | started (scheduledEventId startedEventId : EventId)
  | cancelRequested (cancellation : CancelState)
  /-- `none` is a cancellation completed before any command was sent. -/
  | terminal (sourceEventId : Option EventId)
deriving Repr

inductive StateKind where
  | commandPending
  | scheduled
  | started
  | cancelRequested
  | terminal
deriving BEq, DecidableEq, Repr

def State.kind : State → StateKind
  | .commandPending => .commandPending
  | .scheduled _ => .scheduled
  | .started _ _ => .started
  | .cancelRequested _ => .cancelRequested
  | .terminal _ => .terminal

inductive EventKind where
  | scheduled
  | started
  | cancelRequested
  | completed
  | failed
  | timedOut
  | canceled
deriving BEq, DecidableEq, Repr

inductive Operation where
  | sendSchedule
  | requestCancellation
  | applyEvent (kind : EventKind)
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidSchedule (error : Command.Error)
  | invalidCancellationPolicy (value : Int32)
  | invalidEventId (kind : EventKind) (value : Int64)
  | duplicateScheduleCommand
  | duplicateCancellation
  | duplicateEvent (kind : EventKind)
  | illegalTransition (operation : Operation) (state : StateKind)
  /-- Workflow code was invoked in the server round-trip between activations. -/
  | scheduleEventNotRecorded
  | abandonedCancellationRecorded
  | missingCancelRequestedEvent
  | activityIdMismatch (expected actual : String)
  | activityTypeMismatch (expected : String) (actual : Option String)
  | scheduledReferenceMismatch
      (kind : EventKind) (expected actual : Int64)
  | startedReferenceMismatch
      (kind : EventKind) (expected actual : Int64)
  | latestCancelReferenceMismatch (expected actual : Int64)
  | missingFailure (kind : EventKind) (eventId : Int64)
deriving BEq, DecidableEq, Repr

structure Machine where
  seq : OperationSeq
  policy : CancellationPolicy
  schedule : ScheduleAttributes
  state : State := .commandPending
  /-- True after the frontend future has received its single resolution. -/
  resolutionDelivered : Bool := false

structure Step where
  machine : Machine
  commands : Array Intent := #[]
  jobs : Array Job := #[]

namespace Machine

def create
    (seq : OperationSeq) (policy : CancellationPolicy)
    (schedule : ScheduleAttributes) : Except Error Machine := do
  unless policy.isKnown do
    throw (.invalidCancellationPolicy policy.toInt32)
  match Command.validate (.scheduleActivity schedule) with
  | .error error => throw (.invalidSchedule error)
  | .ok () => pure { seq, policy, schedule }

def isTerminal (machine : Machine) : Bool :=
  match machine.state with
  | .terminal _ => true
  | _ => false

private def eventId
    (kind : EventKind) (value : Int64) : Except Error EventId :=
  match Activation.EventId.ofInt64? value with
  | some eventId => pure eventId
  | none => throw (.invalidEventId kind value)

private def expectedActivityType (machine : Machine) : String :=
  machine.schedule.activity_type.map (·.name) |>.getD ""

private def actualActivityType
    (attributes : ScheduledAttributes) : Option String :=
  attributes.activity_type.map (·.name)

private def checkScheduledIdentity
    (machine : Machine) (attributes : ScheduledAttributes) :
    Except Error Unit := do
  unless attributes.activity_id == machine.schedule.activity_id do
    throw (.activityIdMismatch machine.schedule.activity_id
      attributes.activity_id)
  let expected := expectedActivityType machine
  let actual := actualActivityType attributes
  unless actual == some expected do
    throw (.activityTypeMismatch expected actual)

private def checkScheduledReference
    (kind : EventKind) (expected : EventId) (actual : Int64) :
    Except Error Unit := do
  let expectedValue := Activation.EventId.toInt64 expected
  unless actual == expectedValue do
    throw (.scheduledReferenceMismatch kind expectedValue actual)

private def checkStartedReference
    (kind : EventKind) (expected : Option EventId) (actual : Int64) :
    Except Error Unit := do
  let expectedValue := expected.map Activation.EventId.toInt64 |>.getD 0
  unless actual == expectedValue do
    throw (.startedReferenceMismatch kind expectedValue actual)

private def resolutionJob
    (machine : Machine) (sourceEventId : Option EventId)
    (resolution : Activation.ActivityResolution) : Job := {
  sourceEventId
  variant := .resolveActivity { seq := machine.seq, resolution }
}

private def activityFailure
    (machine : Machine) (detail : String)
    (scheduledEventId startedEventId : Int64) (identity : String)
    (retryState : RetryState) (cause : Option Failure) : Failure := {
  «message» := detail
  cause
  failure_info := some (.activity_failure_info {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
    identity
    activity_type := machine.schedule.activity_type
    activity_id := machine.schedule.activity_id
    retry_state := retryState
  })
}

private def canceledCause (details : Option Payloads) : Failure := {
  failure_info := some (.canceled_failure_info { details })
}

private def canceledFailure
    (machine : Machine) (scheduledEventId startedEventId : Int64)
    (identity : String) (details : Option Payloads) : Failure :=
  activityFailure machine "Activity cancelled" scheduledEventId startedEventId
    identity .RETRY_STATE_CANCEL_REQUESTED (some (canceledCause details))

private def resolve
    (machine : Machine) (state : State)
    (sourceEventId : Option EventId)
    (resolution : Activation.ActivityResolution) : Step :=
  if machine.resolutionDelivered then
    { machine := { machine with state } }
  else
    {
      machine := { machine with state, resolutionDelivered := true }
      jobs := #[resolutionJob machine sourceEventId resolution]
    }

/--
Emit the one pending schedule command as the activation completion is frozen.
No Workflow code may run again before `applyScheduled` records its event ID.
-/
def sendSchedule (machine : Machine) : Except Error Step :=
  match machine.state with
  | .commandPending =>
      pure {
        machine := { machine with state := .scheduled none }
        commands := #[.scheduleActivity machine.schedule]
      }
  | .scheduled none => throw .duplicateScheduleCommand
  | state => throw (.illegalTransition .sendSchedule state.kind)

/--
Request cancellation from Workflow code.  Before `sendSchedule`, every policy
elides the schedule and resolves locally.  After the schedule is durable,
`TRY_CANCEL` resolves while sending a request, `WAIT_CANCELLATION_COMPLETED`
defers resolution, and `ABANDON` resolves without sending a request.
-/
def requestCancellation
    (machine : Machine) (details : Option Payloads := none) :
    Except Error Step := do
  unless machine.policy.isKnown do
    throw (.invalidCancellationPolicy machine.policy.toInt32)
  match machine.state with
  | .commandPending =>
      pure <| resolve machine (.terminal none) none
        (.canceled (canceledFailure machine 0 0 "" details))
  | .scheduled none => throw .scheduleEventNotRecorded
  | .scheduled (some scheduledEventId) =>
      beginCancellation machine scheduledEventId none details
  | .started scheduledEventId startedEventId =>
      beginCancellation machine scheduledEventId (some startedEventId) details
  | .cancelRequested _ => throw .duplicateCancellation
  | .terminal _ =>
      throw (.illegalTransition .requestCancellation .terminal)
where
  beginCancellation
      (machine : Machine) (scheduledEventId : EventId)
      (startedEventId : Option EventId) (details : Option Payloads) :
      Except Error Step := do
    let sendsRequest := machine.policy != .ABANDON
    let nextState := .cancelRequested {
      scheduledEventId
      startedEventId
      requestCommandSent := sendsRequest
    }
    let commands :=
      if sendsRequest then
        #[.requestCancelActivity {
          scheduled_event_id := Activation.EventId.toInt64 scheduledEventId
        }]
      else
        #[]
    if machine.policy == .WAIT_CANCELLATION_COMPLETED then
      pure {
        machine := { machine with state := nextState }
        commands
      }
    else
      let step := resolve machine nextState none
        (.canceled (canceledFailure machine 0 0 "" details))
      pure { step with commands }

/-- Match the durable schedule event against the exact stable command IDs. -/
def applyScheduled
    (machine : Machine) (sourceEventId : Int64)
    (attributes : ScheduledAttributes)
    (checkIdentity : Bool := true) : Except Error Step := do
  let sourceEventId ← eventId .scheduled sourceEventId
  match machine.state with
  | .scheduled none =>
      if checkIdentity then
        checkScheduledIdentity machine attributes
      pure { machine := {
        machine with state := .scheduled (some sourceEventId)
      } }
  | .scheduled (some _) => throw (.duplicateEvent .scheduled)
  | state =>
      throw (.illegalTransition (.applyEvent .scheduled) state.kind)

/-- Record the Activity start and validate its schedule reference. -/
def applyStarted
    (machine : Machine) (sourceEventId : Int64)
    (attributes : StartedAttributes) : Except Error Step := do
  let sourceEventId ← eventId .started sourceEventId
  match machine.state with
  | .scheduled (some scheduledEventId) =>
      checkScheduledReference .started scheduledEventId
        attributes.scheduled_event_id
      pure { machine := {
        machine with state := .started scheduledEventId sourceEventId
      } }
  | .scheduled none => throw .scheduleEventNotRecorded
  | .cancelRequested cancellation =>
      if cancellation.startedEventId.isSome then
        throw (.duplicateEvent .started)
      checkScheduledReference .started cancellation.scheduledEventId
        attributes.scheduled_event_id
      pure { machine := { machine with state := .cancelRequested {
        cancellation with startedEventId := some sourceEventId
      } } }
  | .started _ _ => throw (.duplicateEvent .started)
  | state => throw (.illegalTransition (.applyEvent .started) state.kind)

/-- Record the server acknowledgement of a sent Activity cancellation. -/
def applyCancelRequested
    (machine : Machine) (sourceEventId : Int64)
    (attributes : CancelRequestedAttributes) : Except Error Step := do
  let sourceEventId ← eventId .cancelRequested sourceEventId
  match machine.state with
  | .cancelRequested cancellation =>
      unless cancellation.requestCommandSent do
        throw .abandonedCancellationRecorded
      if cancellation.requestEventId.isSome then
        throw (.duplicateEvent .cancelRequested)
      checkScheduledReference .cancelRequested
        cancellation.scheduledEventId attributes.scheduled_event_id
      pure { machine := { machine with state := .cancelRequested {
        cancellation with requestEventId := some sourceEventId
      } } }
  | state =>
      throw (.illegalTransition (.applyEvent .cancelRequested) state.kind)

private def terminalReferences
    (machine : Machine) (kind : EventKind) (allowUnstarted : Bool) :
    Except Error (EventId × Option EventId) := do
  match machine.state with
  | .started scheduledEventId startedEventId =>
      pure (scheduledEventId, some startedEventId)
  | .scheduled (some scheduledEventId) =>
      if allowUnstarted then pure (scheduledEventId, none)
      else throw (.illegalTransition (.applyEvent kind) .scheduled)
  | .cancelRequested cancellation =>
      if allowUnstarted || cancellation.startedEventId.isSome then
        pure (cancellation.scheduledEventId, cancellation.startedEventId)
      else
        throw (.illegalTransition (.applyEvent kind) .cancelRequested)
  | state => throw (.illegalTransition (.applyEvent kind) state.kind)

private def finish
    (machine : Machine) (kind : EventKind) (sourceEventId : Int64)
    (scheduledEventId startedEventId : Int64) (allowUnstarted : Bool)
    (resolution : Activation.ActivityResolution) : Except Error Step := do
  let sourceEventId ← eventId kind sourceEventId
  let (expectedScheduled, expectedStarted) ←
    terminalReferences machine kind allowUnstarted
  checkScheduledReference kind expectedScheduled scheduledEventId
  checkStartedReference kind expectedStarted startedEventId
  pure <| resolve machine (.terminal (some sourceEventId))
    (some sourceEventId) resolution

def applyCompleted
    (machine : Machine) (sourceEventId : Int64)
    (attributes : CompletedAttributes) : Except Error Step :=
  finish machine .completed sourceEventId attributes.scheduled_event_id
    attributes.started_event_id false (.completed attributes.result)

def applyFailed
    (machine : Machine) (sourceEventId : Int64)
    (attributes : FailedAttributes) : Except Error Step := do
  let some cause := attributes.failure
    | throw (.missingFailure .failed sourceEventId)
  let failure := activityFailure machine "Activity task failed"
    attributes.scheduled_event_id attributes.started_event_id
    attributes.identity attributes.retry_state (some cause)
  finish machine .failed sourceEventId attributes.scheduled_event_id
    attributes.started_event_id false (.failed failure)

def applyTimedOut
    (machine : Machine) (sourceEventId : Int64)
    (attributes : TimedOutAttributes) : Except Error Step :=
  let failure := activityFailure machine "Activity task timed out"
    attributes.scheduled_event_id attributes.started_event_id ""
    attributes.retry_state attributes.failure
  finish machine .timedOut sourceEventId attributes.scheduled_event_id
    attributes.started_event_id true (.timedOut failure)

def applyCanceled
    (machine : Machine) (sourceEventId : Int64)
    (attributes : CanceledAttributes) : Except Error Step := do
  let sourceEventId ← eventId .canceled sourceEventId
  let cancellation ← match machine.state with
    | .cancelRequested cancellation => pure cancellation
    | state =>
        throw (.illegalTransition (.applyEvent .canceled) state.kind)
  unless cancellation.requestCommandSent do
    throw .abandonedCancellationRecorded
  let some requestEventId := cancellation.requestEventId
    | throw .missingCancelRequestedEvent
  checkScheduledReference .canceled cancellation.scheduledEventId
    attributes.scheduled_event_id
  checkStartedReference .canceled cancellation.startedEventId
    attributes.started_event_id
  unless attributes.latest_cancel_requested_event_id ==
      Activation.EventId.toInt64 requestEventId do
    throw (.latestCancelReferenceMismatch
      (Activation.EventId.toInt64 requestEventId)
      attributes.latest_cancel_requested_event_id)
  let failure := canceledFailure machine attributes.scheduled_event_id
    attributes.started_event_id attributes.identity attributes.details
  pure <| resolve machine (.terminal (some sourceEventId))
    (some sourceEventId) (.canceled failure)

end Machine

end Temporal.Workflow.Machine.Activity
