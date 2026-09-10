module

public import Coresdk.Nexus.nexus
public import Coresdk.WorkflowActivation.workflow_activation
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# Nexus operation machine

This pure machine owns one Workflow-originated Nexus operation from its
buffered schedule command through its physical terminal event. It uses the
canonical SDK Core activation and result types while emitting Temporal API
commands directly.

Start and result settlement are tracked separately from History custody.
Synchronous operations resolve both waiters from one event, while immediate
cancellation policies may settle the result before a later start or terminal
event is consumed and validated.
-/

namespace Temporal.Workflow.Machine.Nexus

open Temporal.Workflow

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev EventType := _root_.temporal.api.enums.v1.EventType
abbrev Failure := Activation.Failure
abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev CancellationType :=
  _root_.coresdk.nexus.NexusOperationCancellationType
abbrev StartStatus :=
  _root_.coresdk.workflow_activation.ResolveNexusOperationStart.status_Type
abbrev Result := _root_.coresdk.nexus.NexusOperationResult
abbrev ResultStatus := _root_.coresdk.nexus.NexusOperationResult.status_Type
abbrev ScheduleAttributes := Command.ScheduleNexusOperationAttributes

inductive TerminalKind where
  | completed
  | failed
  | canceled
  | timedOut
deriving BEq, DecidableEq, Repr

/-- The durable event-consumption phase of one Nexus operation. -/
inductive State where
  | created
  | scheduleCommandPending
  | scheduled
  | started
  | canceledBeforeSchedule
  | closed (kind : TerminalKind)
deriving BEq, DecidableEq, Repr

inductive EventKind where
  | scheduled
  | started
  | completed
  | failed
  | canceled
  | timedOut
  | cancelRequested
  | cancelRequestCompleted
  | cancelRequestFailed
  | other (eventType : Int32)
deriving BEq, DecidableEq, Repr

inductive Action where
  | prepareSchedule
deriving BEq, DecidableEq, Repr

inductive ReferenceField where
  | eventId
  | workflowTaskCompletedEventId
  | scheduledEventId
  | requestedEventId
  | requestId
deriving BEq, DecidableEq, Repr

inductive MalformedReference where
  | nonpositive
      (eventId : Int64) (field : ReferenceField) (actual : Int64)
  | mismatch
      (eventId : Int64) (field : ReferenceField)
      (expected actual : Int64)
  | stringMismatch
      (eventId : Int64) (field : ReferenceField)
      (expected actual : String)
deriving BEq, DecidableEq, Repr

inductive RequiredField where
  | attributes
  | requestId
deriving BEq, DecidableEq, Repr

inductive Nondeterminism where
  | illegalAction (state : State) (action : Action)
  | illegalEvent (state : State) (eventId : Int64) (kind : EventKind)
  | endpointMismatch (eventId : Int64) (expected actual : String)
  | serviceMismatch (eventId : Int64) (expected actual : String)
  | operationMismatch (eventId : Int64) (expected actual : String)
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidCommand (error : Command.Error)
  | invalidCancellationType (value : Int32)
  | invalidSequence (value : Nat)
  | malformedEvent
      (eventId : Int64) (kind : EventKind) (field : RequiredField)
  | malformedReference (reference : MalformedReference)
  | nondeterminism (detail : Nondeterminism)
deriving BEq, DecidableEq, Repr

/-- Stable identity, correlation references, and settlement state. -/
structure Machine where
  seq : Activation.OperationSeq
  /-- Checked SDK Core sequence representation retained without truncation. -/
  wireSeq : UInt32
  scheduleAttributes : ScheduleAttributes
  state : State := .created
  scheduledEventId : Option Activation.EventId := none
  originatingWorkflowTaskCompletedEventId : Option Activation.EventId := none
  requestId : String := ""
  operationToken : String := ""
  cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED
  cancellationRequested : Bool := false
  cancelCommandIssued : Bool := false
  cancelRequestedEventId : Option Activation.EventId := none
  cancelWorkflowTaskCompletedEventId : Option Activation.EventId := none
  cancelRequestResolutionSettled : Bool := false
  startResolutionSettled : Bool := false
  resultResolutionSettled : Bool := false

structure Transition where
  machine : Machine
  commands : Array Command.Intent := #[]
  jobs : Array Activation.Job := #[]
  /-- Remove the buffered schedule command from this completion. -/
  elidePendingSchedule : Bool := false

private def eventKind : EventType → EventKind
  | .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED => .scheduled
  | .EVENT_TYPE_NEXUS_OPERATION_STARTED => .started
  | .EVENT_TYPE_NEXUS_OPERATION_COMPLETED => .completed
  | .EVENT_TYPE_NEXUS_OPERATION_FAILED => .failed
  | .EVENT_TYPE_NEXUS_OPERATION_CANCELED => .canceled
  | .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT => .timedOut
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED => .cancelRequested
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED =>
      .cancelRequestCompleted
  | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED => .cancelRequestFailed
  | eventType => .other eventType.toInt32

private def requireEventId
    (event : Event) : Except Error Activation.EventId :=
  match Activation.EventId.ofInt64? event.event_id with
  | some eventId => pure eventId
  | none =>
      throw (.malformedReference (.nonpositive
        event.event_id .eventId event.event_id))

private def requirePositiveReference
    (event : Event) (field : ReferenceField) (actual : Int64) :
    Except Error Activation.EventId :=
  match Activation.EventId.ofInt64? actual with
  | some eventId => pure eventId
  | none =>
      throw (.malformedReference (.nonpositive event.event_id field actual))

private def requireReference
    (event : Event) (field : ReferenceField)
    (expected : Activation.EventId) (actual : Int64) : Except Error Unit := do
  let _ ← requirePositiveReference event field actual
  unless actual == expected.toInt64 do
    throw (.malformedReference (.mismatch event.event_id field
      expected.toInt64 actual))

private def requireRequestId
    (machine : Machine) (event : Event) (actual : String) : Except Error Unit := do
  if actual.isEmpty then
    throw (.malformedEvent event.event_id (eventKind event.event_type)
      .requestId)
  unless actual == machine.requestId do
    throw (.malformedReference (.stringMismatch event.event_id .requestId
      machine.requestId actual))

private def requireScheduledReference
    (machine : Machine) (event : Event) (actual : Int64) : Except Error Unit := do
  let some expected := machine.scheduledEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id
        (eventKind event.event_type)))
  requireReference event .scheduledEventId expected actual

private def scheduledValue (machine : Machine) : Int64 :=
  machine.scheduledEventId.map (·.toInt64) |>.getD 0

private def nexusFailureInfo
    (machine : Machine) :
    _root_.temporal.api.failure.v1.NexusOperationFailureInfo := {
  scheduled_event_id := scheduledValue machine
  endpoint := machine.scheduleAttributes.endpoint
  service := machine.scheduleAttributes.service
  operation := machine.scheduleAttributes.operation
  operation_token := machine.operationToken
}

private def nexusFailure
    (machine : Machine) (detail : String) (cause : Failure) : Failure := {
  «message» := detail
  cause := some cause
  failure_info := some (.nexus_operation_execution_failure_info
    (nexusFailureInfo machine))
}

private def canceledFailure (machine : Machine) (detail : String) : Failure :=
  nexusFailure machine detail {
    failure_info := some (.canceled_failure_info {})
  }

private def startJob
    (machine : Machine) (sourceEventId : Option Activation.EventId)
    (status : StartStatus) : Activation.Job := {
  sourceEventId
  variant := .resolveNexusStart {
    seq := machine.wireSeq
    status := some status
  }
}

private def resultJob
    (machine : Machine) (sourceEventId : Option Activation.EventId)
    (status : ResultStatus) : Activation.Job := {
  sourceEventId
  variant := .resolveNexus {
    seq := machine.wireSeq
    result := some { status := some status }
  }
}

def create
    (seq : Activation.OperationSeq) (attributes : ScheduleAttributes)
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    Except Error Machine := do
  match Command.validate (.scheduleNexusOperation attributes) with
  | .ok () => pure ()
  | .error error => throw (.invalidCommand error)
  unless cancellationType.isKnown do
    throw (.invalidCancellationType cancellationType.toInt32)
  if seq.value == 0 || seq.value > 4_294_967_295 then
    throw (.invalidSequence seq.value)
  pure {
    seq
    wireSeq := UInt32.ofNat seq.value
    scheduleAttributes := attributes
    cancellationType
  }

def isEventTerminal (machine : Machine) : Bool :=
  match machine.state with
  | .canceledBeforeSchedule | .closed _ => true
  | _ => false

/-- Buffer the exact schedule intent for the next Workflow Task completion. -/
def prepareSchedule (machine : Machine) : Except Error Transition := do
  unless machine.state == .created do
    throw (.nondeterminism (.illegalAction machine.state .prepareSchedule))
  pure {
    machine := { machine with state := .scheduleCommandPending }
    commands := #[.scheduleNexusOperation machine.scheduleAttributes]
  }

/-- Apply the generated SDK Core cancellation policy. -/
def cancel (machine : Machine) : Except Error Transition := do
  unless machine.cancellationType.isKnown do
    throw (.invalidCancellationType machine.cancellationType.toInt32)
  match machine.state with
  | .created | .scheduleCommandPending =>
      let wasPending := machine.state == .scheduleCommandPending
      let failure := canceledFailure machine
        "Nexus Operation cancelled before scheduled"
      pure {
        machine := {
          machine with
          state := .canceledBeforeSchedule
          cancellationRequested := true
          startResolutionSettled := true
        }
        jobs := #[startJob machine none (.failed failure)]
        elidePendingSchedule := wasPending
      }
  | .scheduled | .started =>
      if machine.cancellationRequested then
        pure { machine }
      else
        let sendsRequest := machine.cancellationType != .ABANDON
        let resolvesImmediately :=
          machine.cancellationType == .ABANDON ||
            machine.cancellationType == .TRY_CANCEL
        let failure := canceledFailure machine
          "Nexus operation cancelled after starting"
        pure {
          machine := {
            machine with
            cancellationRequested := true
            cancelCommandIssued := sendsRequest
            resultResolutionSettled := resolvesImmediately
          }
          commands := if sendsRequest then
            #[.requestCancelNexusOperation {
              scheduled_event_id := scheduledValue machine
            }]
          else
            #[]
          jobs := if resolvesImmediately then
            #[resultJob machine none (.cancelled failure)]
          else
            #[]
        }
  | .canceledBeforeSchedule | .closed _ =>
      pure { machine }

private def applyScheduled
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .scheduleCommandPending do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id .scheduled))
  let sourceEventId ← requireEventId event
  let some (.nexus_operation_scheduled_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .scheduled .attributes)
  unless attributes.endpoint == machine.scheduleAttributes.endpoint do
    throw (.nondeterminism (.endpointMismatch event.event_id
      machine.scheduleAttributes.endpoint attributes.endpoint))
  unless attributes.service == machine.scheduleAttributes.service do
    throw (.nondeterminism (.serviceMismatch event.event_id
      machine.scheduleAttributes.service attributes.service))
  unless attributes.operation == machine.scheduleAttributes.operation do
    throw (.nondeterminism (.operationMismatch event.event_id
      machine.scheduleAttributes.operation attributes.operation))
  let completionEventId ← requirePositiveReference event
    .workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  if attributes.request_id.isEmpty then
    throw (.malformedEvent event.event_id .scheduled .requestId)
  pure {
    machine := {
      machine with
      state := .scheduled
      scheduledEventId := some sourceEventId
      originatingWorkflowTaskCompletedEventId := some completionEventId
      requestId := attributes.request_id
    }
  }

private def applyStarted
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .scheduled do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id .started))
  let sourceEventId ← requireEventId event
  let some (.nexus_operation_started_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .started .attributes)
  requireScheduledReference machine event attributes.scheduled_event_id
  requireRequestId machine event attributes.request_id
  let next := {
    machine with
    state := .started
    operationToken := attributes.operation_token
  }
  if machine.startResolutionSettled then
    pure { machine := next }
  else
    pure {
      machine := { next with startResolutionSettled := true }
      jobs := #[startJob machine (some sourceEventId)
        (.operation_token attributes.operation_token)]
    }

private def validateTerminal
    (machine : Machine) (event : Event) (kind : EventKind)
    (scheduledEventId : Int64) (requestId : String) :
    Except Error Activation.EventId := do
  unless machine.state == .scheduled || machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let sourceEventId ← requireEventId event
  requireScheduledReference machine event scheduledEventId
  requireRequestId machine event requestId
  pure sourceEventId

private def applyCompleted
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_completed_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .completed .attributes)
  let sourceEventId ← validateTerminal machine event .completed
    attributes.scheduled_event_id attributes.request_id
  let wasScheduled := machine.state == .scheduled
  let startJobs := if wasScheduled && !machine.startResolutionSettled then
    #[startJob machine (some sourceEventId) (.started_sync true)]
  else
    #[]
  let resultJobs := if machine.resultResolutionSettled then
    #[]
  else
    #[resultJob machine (some sourceEventId)
      (.completed (attributes.result.getD {}))]
  pure {
    machine := {
      machine with
      state := .closed .completed
      startResolutionSettled := true
      resultResolutionSettled := true
    }
    jobs := startJobs ++ resultJobs
  }

private def applyFailureTerminal
    (machine : Machine) (event : Event) (kind : EventKind)
    (terminalKind : TerminalKind) (scheduledEventId : Int64)
    (requestId : String) (failure : Failure) (status : ResultStatus) :
    Except Error Transition := do
  let sourceEventId ← validateTerminal machine event kind
    scheduledEventId requestId
  let wasScheduled := machine.state == .scheduled
  let jobs := if wasScheduled then
    if machine.startResolutionSettled then #[]
    else #[startJob machine (some sourceEventId) (.failed failure)]
  else if machine.resultResolutionSettled then
    #[]
  else
    #[resultJob machine (some sourceEventId) status]
  pure {
    machine := {
      machine with
      state := .closed terminalKind
      startResolutionSettled := true
      resultResolutionSettled := true
    }
    jobs
  }

private def applyFailed
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_failed_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .failed .attributes)
  let failure := attributes.failure.getD {
    «message» :=
      "Nexus operation failed but failure field was not populated"
  }
  applyFailureTerminal machine event .failed .failed
    attributes.scheduled_event_id attributes.request_id failure (.failed failure)

private def applyCanceled
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_canceled_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .canceled .attributes)
  let failure := attributes.failure.getD {
    «message» :=
      "Nexus operation was cancelled but failure field was not populated"
  }
  applyFailureTerminal machine event .canceled .canceled
    attributes.scheduled_event_id attributes.request_id failure
    (.cancelled failure)

private def applyTimedOut
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_timed_out_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .timedOut .attributes)
  let failure := attributes.failure.getD {
    «message» :=
      "Nexus operation timed out but failure field was not populated"
  }
  applyFailureTerminal machine event .timedOut .timedOut
    attributes.scheduled_event_id attributes.request_id failure
    (.timed_out failure)

private def applyCancelRequested
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless (machine.state == .scheduled || machine.state == .started) &&
      machine.cancelCommandIssued && machine.cancelRequestedEventId.isNone do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .cancelRequested))
  let sourceEventId ← requireEventId event
  let some (.nexus_operation_cancel_requested_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .cancelRequested .attributes)
  requireScheduledReference machine event attributes.scheduled_event_id
  let completionEventId ← requirePositiveReference event
    .workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  pure {
    machine := {
      machine with
      cancelRequestedEventId := some sourceEventId
      cancelWorkflowTaskCompletedEventId := some completionEventId
    }
  }

private def validateCancelRequestResolution
    (machine : Machine) (event : Event) (kind : EventKind)
    (requestedEventId workflowTaskCompletedEventId scheduledEventId : Int64) :
    Except Error Activation.EventId := do
  unless machine.cancelCommandIssued do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  if machine.cancelRequestResolutionSettled then
    throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let sourceEventId ← requireEventId event
  let some expectedRequest := machine.cancelRequestedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let some expectedCompletion := machine.cancelWorkflowTaskCompletedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  requireReference event .requestedEventId expectedRequest requestedEventId
  requireReference event .workflowTaskCompletedEventId expectedCompletion
    workflowTaskCompletedEventId
  requireScheduledReference machine event scheduledEventId
  pure sourceEventId

private def applyCancelRequestCompleted
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_cancel_request_completed_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent event.event_id .cancelRequestCompleted .attributes)
  let sourceEventId ← validateCancelRequestResolution machine event
    .cancelRequestCompleted attributes.requested_event_id
    attributes.workflow_task_completed_event_id attributes.scheduled_event_id
  if machine.cancellationType == .WAIT_CANCELLATION_REQUESTED &&
      !machine.resultResolutionSettled then
    let failure := canceledFailure machine
      "Nexus operation cancellation request completed"
    pure {
      machine := {
        machine with
        cancelRequestResolutionSettled := true
        resultResolutionSettled := true
      }
      jobs := #[resultJob machine (some sourceEventId) (.cancelled failure)]
    }
  else
    pure { machine := { machine with cancelRequestResolutionSettled := true } }

private def applyCancelRequestFailed
    (machine : Machine) (event : Event) : Except Error Transition := do
  let some (.nexus_operation_cancel_request_failed_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent event.event_id .cancelRequestFailed .attributes)
  let sourceEventId ← validateCancelRequestResolution machine event
    .cancelRequestFailed attributes.requested_event_id
    attributes.workflow_task_completed_event_id attributes.scheduled_event_id
  if machine.cancellationType == .WAIT_CANCELLATION_REQUESTED &&
      !machine.resultResolutionSettled then
    let cause := attributes.failure.getD {
      «message» := "Nexus operation cancellation request failed"
    }
    let failure := nexusFailure machine
      "Nexus operation cancellation request failed" cause
    pure {
      machine := {
        machine with
        cancelRequestResolutionSettled := true
        resultResolutionSettled := true
      }
      jobs := #[resultJob machine (some sourceEventId) (.failed failure)]
    }
  else
    pure { machine := { machine with cancelRequestResolutionSettled := true } }

/-- Apply one routed Nexus operation History Event. -/
def applyEvent (machine : Machine) (event : Event) : Except Error Transition :=
  match eventKind event.event_type with
  | .scheduled => applyScheduled machine event
  | .started => applyStarted machine event
  | .completed => applyCompleted machine event
  | .failed => applyFailed machine event
  | .canceled => applyCanceled machine event
  | .timedOut => applyTimedOut machine event
  | .cancelRequested => applyCancelRequested machine event
  | .cancelRequestCompleted => applyCancelRequestCompleted machine event
  | .cancelRequestFailed => applyCancelRequestFailed machine event
  | kind =>
      throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))

end Temporal.Workflow.Machine.Nexus
