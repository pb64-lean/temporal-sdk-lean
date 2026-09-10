module

public import Coresdk.ChildWorkflow.child_workflow
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# Child Workflow operation machine

This pure machine owns one Child Workflow operation from its buffered start
command through the final child event.  Durable event references are checked
before state changes, while Workflow ID and type disagreements are reported as
replay nondeterminism.

Cancellation before initiation removes the buffered start. Once initiation is
durable, the generated SDK Core cancellation policy determines whether the
child is abandoned, resolved immediately after requesting cancellation, held
until the request is acknowledged, or held until the child closes. Lifecycle
state remains retained so racing start and terminal events are validated and
consumed without delivering a second resolution.
-/

namespace Temporal.Workflow.Machine.Child

open Temporal.Workflow

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev Failure := Activation.Failure
abbrev Payloads := Activation.Payloads
abbrev CancellationType :=
  _root_.coresdk.child_workflow.ChildWorkflowCancellationType
abbrev StartStatus :=
  _root_.coresdk.workflow_activation.ResolveChildWorkflowExecutionStart.status_Type
abbrev StartFailureCause :=
  _root_.coresdk.child_workflow.StartChildWorkflowExecutionFailedCause
abbrev Result := _root_.coresdk.child_workflow.ChildWorkflowResult
abbrev ResultStatus :=
  _root_.coresdk.child_workflow.ChildWorkflowResult.status_Type
abbrev RetryState := _root_.temporal.api.enums.v1.RetryState
abbrev StartAttributes := Command.StartChildWorkflowAttributes
abbrev InitiatedAttributes :=
  _root_.temporal.api.history.v1.StartChildWorkflowExecutionInitiatedEventAttributes
abbrev StartFailedAttributes :=
  _root_.temporal.api.history.v1.StartChildWorkflowExecutionFailedEventAttributes
abbrev StartedAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionStartedEventAttributes
abbrev CompletedAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionCompletedEventAttributes
abbrev FailedAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionFailedEventAttributes
abbrev TimedOutAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionTimedOutEventAttributes
abbrev CanceledAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionCanceledEventAttributes
abbrev TerminatedAttributes :=
  _root_.temporal.api.history.v1.ChildWorkflowExecutionTerminatedEventAttributes

inductive TerminalKind where
  | completed
  | failed
  | timedOut
  | canceled
  | terminated
deriving BEq, DecidableEq, Repr

/-- The durable event-consumption phase of one child operation. -/
inductive State where
  | created
  | startCommandPending
  | initiated
  | started
  | startFailed
  | canceledBeforeStart
  | closed (kind : TerminalKind)
deriving BEq, DecidableEq, Repr

inductive EventKind where
  | startInitiated
  | startFailed
  | childStarted
  | completed
  | failed
  | timedOut
  | canceled
  | terminated
  | other (eventType : Int32)
deriving BEq, DecidableEq, Repr

inductive Action where
  | prepareStart
deriving BEq, DecidableEq, Repr

inductive ReferenceField where
  | eventId
  | workflowTaskCompletedEventId
  | initiatedEventId
  | startedEventId
deriving BEq, DecidableEq, Repr

inductive MalformedReference where
  | nonpositive
      (eventId : Int64) (field : ReferenceField) (actual : Int64)
  | mismatch
      (eventId : Int64) (field : ReferenceField)
      (expected actual : Int64)
deriving BEq, DecidableEq, Repr

inductive RequiredField where
  | attributes
  | workflowExecution
  | workflowType
  | runId
  | result
  | failure
  | cause
deriving BEq, DecidableEq, Repr

inductive Nondeterminism where
  | illegalAction (state : State) (action : Action)
  | illegalEvent (state : State) (eventId : Int64) (kind : EventKind)
  | workflowIdMismatch
      (eventId : Int64) (expected actual : String)
  | workflowTypeMismatch
      (eventId : Int64) (expected actual : String)
  | runIdMismatch
      (eventId : Int64) (expected actual : String)
  | namespaceMismatch
      (eventId : Int64) (expected actual : String)
  | commandIdMismatch
      (eventId : Int64) (expected actual : String)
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

/--
Stable identity and durable references for one Child Workflow.  Resolution
flags are separate from `state`: a locally canceled operation must continue
consuming its racing History Events.
-/
structure Machine where
  seq : Activation.OperationSeq
  /-- Checked SDK Core sequence representation retained without truncation. -/
  wireSeq : UInt32
  startAttributes : StartAttributes
  temporalNamespace : String
  workflowId : String
  workflowType : String
  /-- Durable identity recorded by the initiating History event. -/
  historyIdentityRecorded : Bool := false
  historyWorkflowId : String := ""
  historyWorkflowType : Option String := none
  state : State := .created
  initiatedEventId : Option Activation.EventId := none
  startedEventId : Option Activation.EventId := none
  originatingWorkflowTaskCompletedEventId : Option Activation.EventId := none
  runId : String := ""
  cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED
  cancellationRequested : Bool := false
  startResolutionSettled : Bool := false
  resultResolutionSettled : Bool := false

structure Transition where
  machine : Machine
  commands : Array Command.Intent := #[]
  jobs : Array Activation.Job := #[]
  /-- Remove the buffered StartChildWorkflow command from this completion. -/
  elidePendingStart : Bool := false

private def eventKind (eventType : Int32) : EventKind :=
  if eventType ==
      Temporal.Proto.eventStartChildWorkflowExecutionInitiated.toInt32 then
    .startInitiated
  else if eventType ==
      Temporal.Proto.eventStartChildWorkflowExecutionFailed.toInt32 then
    .startFailed
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionStarted.toInt32 then
    .childStarted
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionCompleted.toInt32 then
    .completed
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionFailed.toInt32 then
    .failed
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionTimedOut.toInt32 then
    .timedOut
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionCanceled.toInt32 then
    .canceled
  else if eventType == Temporal.Proto.eventChildWorkflowExecutionTerminated.toInt32 then
    .terminated
  else
    .other eventType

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
  let expectedValue := expected.toInt64
  unless actual == expectedValue do
    throw (.malformedReference (.mismatch event.event_id field
      expectedValue actual))

private def requireWorkflowType
    (machine : Machine) (event : Event) (kind : EventKind)
    (actual : Option _root_.temporal.api.common.v1.WorkflowType) :
    Except Error Unit := do
  if machine.historyIdentityRecorded then
    let actual := actual.map (·.name)
    unless actual == machine.historyWorkflowType do
      throw (.nondeterminism (.workflowTypeMismatch event.event_id
        (machine.historyWorkflowType.getD "") (actual.getD "")))
  else
    let some actual := actual
      | throw (.malformedEvent event.event_id kind .workflowType)
    unless actual.name == machine.workflowType do
      throw (.nondeterminism (.workflowTypeMismatch event.event_id
        machine.workflowType actual.name))

private def requireWorkflowId
    (machine : Machine) (event : Event) (actual : String) :
    Except Error Unit := do
  let expected := if machine.historyIdentityRecorded then
    machine.historyWorkflowId
  else
    machine.workflowId
  unless actual == expected do
    throw (.nondeterminism (.workflowIdMismatch event.event_id
      expected actual))

private def requireInitiatingIdentity
    (machine : Machine) (event : Event)
    (temporalNamespace commandId : String) : Except Error Unit := do
  unless machine.temporalNamespace.isEmpty do
    unless temporalNamespace == machine.temporalNamespace do
      throw (.nondeterminism (.namespaceMismatch event.event_id
        machine.temporalNamespace temporalNamespace))
  unless commandId == machine.startAttributes.control do
    throw (.nondeterminism (.commandIdMismatch event.event_id
      machine.startAttributes.control commandId))

private def requireExecution
    (machine : Machine) (event : Event) (kind : EventKind)
    (actual : Option _root_.temporal.api.common.v1.WorkflowExecution)
    (expectedRunId : Option String) : Except Error String := do
  let some actual := actual
    | throw (.malformedEvent event.event_id kind .workflowExecution)
  requireWorkflowId machine event actual.workflow_id
  if actual.run_id.isEmpty then
    throw (.malformedEvent event.event_id kind .runId)
  if let some expected := expectedRunId then
    unless actual.run_id == expected do
      throw (.nondeterminism (.runIdMismatch event.event_id expected
        actual.run_id))
  pure actual.run_id

private def initiatedValue (machine : Machine) : Int64 :=
  machine.initiatedEventId.map (·.toInt64) |>.getD 0

private def startedValue (machine : Machine) : Int64 :=
  machine.startedEventId.map (·.toInt64) |>.getD 0

private def childFailureInfo
    (machine : Machine) (retryState : RetryState) :
    _root_.temporal.api.failure.v1.ChildWorkflowExecutionFailureInfo := {
  «namespace» := machine.temporalNamespace
  workflow_execution := some {
    workflow_id := machine.workflowId
    run_id := machine.runId
  }
  workflow_type := some { name := machine.workflowType }
  initiated_event_id := initiatedValue machine
  started_event_id := startedValue machine
  retry_state := retryState
}

private def childFailure
    (machine : Machine) (detail : String) (retryState : RetryState)
    (cause : Option Failure := none) : Failure := {
  «message» := detail
  cause := cause
  failure_info := some (.child_workflow_execution_failure_info
    (childFailureInfo machine retryState))
}

private def canceledCause : Failure := {
  failure_info := some (.canceled_failure_info {})
}

private def canceledFailure
    (machine : Machine)
    (detail : String := "Child Workflow execution cancelled") : Failure :=
  childFailure machine detail .RETRY_STATE_NON_RETRYABLE_FAILURE
    (some canceledCause)

private def childStartJob
    (machine : Machine) (sourceEventId : Option Activation.EventId)
    (status : StartStatus) : Activation.Job := {
  sourceEventId := sourceEventId
  variant := .resolveChildStart {
    seq := machine.wireSeq
    status := some status
  }
}

private def childResultJob
    (machine : Machine) (sourceEventId : Option Activation.EventId)
    (status : ResultStatus) : Activation.Job := {
  sourceEventId := sourceEventId
  variant := .resolveChild {
    seq := machine.wireSeq
    result := some { status := some status }
  }
}

private def startFailureCause
    (cause : _root_.temporal.api.enums.v1.StartChildWorkflowExecutionFailedCause) :
    StartFailureCause :=
  _root_.coresdk.child_workflow.StartChildWorkflowExecutionFailedCause.fromInt32
    cause.toInt32

def create
    (seq : Activation.OperationSeq) (attributes : StartAttributes)
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    Except Error Machine := do
  match Command.validate (.startChildWorkflow attributes) with
  | .ok () => pure ()
  | .error error => throw (.invalidCommand error)
  unless cancellationType.isKnown do
    throw (.invalidCancellationType cancellationType.toInt32)
  if seq.value == 0 || seq.value > 4_294_967_295 then
    throw (.invalidSequence seq.value)
  let workflowType := attributes.workflow_type.map (·.name) |>.getD ""
  pure {
    seq := seq
    wireSeq := UInt32.ofNat seq.value
    startAttributes := attributes
    temporalNamespace := attributes.«namespace»
    workflowId := attributes.workflow_id
    workflowType := workflowType
    cancellationType := cancellationType
  }

def isEventTerminal (machine : Machine) : Bool :=
  match machine.state with
  | .startFailed | .canceledBeforeStart | .closed _ => true
  | _ => false

/-- Buffer the exact start intent for the next Workflow Task completion. -/
def prepareStart (machine : Machine) : Except Error Transition := do
  unless machine.state == .created do
    throw (.nondeterminism (.illegalAction machine.state .prepareStart))
  pure {
    machine := { machine with state := .startCommandPending }
    commands := #[.startChildWorkflow machine.startAttributes]
  }

/-- Apply the generated SDK Core cancellation policy without closing History custody. -/
def cancel
    (machine : Machine) (reason : String := "") : Except Error Transition := do
  unless machine.cancellationType.isKnown do
    throw (.invalidCancellationType machine.cancellationType.toInt32)
  match machine.state with
  | .created | .startCommandPending =>
      let wasPending := machine.state == .startCommandPending
      let failure := canceledFailure machine
        s!"Child Workflow Execution cancelled before scheduled: {reason}"
      pure {
        machine := {
          machine with
          state := .canceledBeforeStart
          startResolutionSettled := true
        }
        jobs := #[childStartJob machine none (.cancelled {
          failure := some failure
        })]
        elidePendingStart := wasPending
      }
  | .initiated | .started =>
      if machine.cancellationRequested then
        pure { machine := machine }
      else
        let failure := canceledFailure machine
        let sendsRequest := machine.cancellationType != .ABANDON
        let resolvesImmediately :=
          machine.cancellationType == .ABANDON ||
            machine.cancellationType == .TRY_CANCEL
        pure {
          machine := {
            machine with
            cancellationRequested := true
            startResolutionSettled :=
              machine.startResolutionSettled || resolvesImmediately
            resultResolutionSettled := resolvesImmediately
          }
          commands := if sendsRequest then
            #[.requestCancelExternalWorkflow {
              «namespace» := machine.temporalNamespace
              workflow_id := machine.workflowId
              run_id := machine.runId
              child_workflow_only := true
              reason := reason
            }]
          else
            #[]
          jobs := if resolvesImmediately then
            #[childResultJob machine none (.cancelled {
              failure := some failure
            })]
          else
            #[]
        }
  | .startFailed | .canceledBeforeStart | .closed _ =>
      pure { machine := machine }

/--
Consume the terminal resolution of the Child-owned external cancellation
request. Only `WAIT_CANCELLATION_REQUESTED` resolves on the positive
acknowledgment; a failed request leaves the actual Child terminal event in
control of the result.
-/
def applyCancellationRequestResolution
    (machine : Machine) (sourceEventId : Option Activation.EventId)
    (resolution : Activation.ExternalResolution) : Except Error Transition := do
  unless machine.cancellationType.isKnown do
    throw (.invalidCancellationType machine.cancellationType.toInt32)
  if !machine.cancellationRequested || machine.resultResolutionSettled then
    pure { machine := machine }
  else
    match machine.state, machine.cancellationType, resolution with
    | .initiated, .WAIT_CANCELLATION_REQUESTED, .succeeded
    | .started, .WAIT_CANCELLATION_REQUESTED, .succeeded =>
        let failure := canceledFailure machine
        pure {
          machine := {
            machine with
            startResolutionSettled :=
              machine.startResolutionSettled || machine.state == .initiated
            resultResolutionSettled := true
          }
          jobs := #[childResultJob machine sourceEventId (.cancelled {
            failure := some failure
          })]
        }
    | _, _, _ => pure { machine := machine }

private def requireInitiatedState
    (machine : Machine) (event : Event) (kind : EventKind) :
    Except Error Activation.EventId := do
  unless machine.state == .initiated do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let some initiatedEventId := machine.initiatedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  pure initiatedEventId

private def requireStartedState
    (machine : Machine) (event : Event) (kind : EventKind) :
    Except Error (Activation.EventId × Activation.EventId) := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let some initiatedEventId := machine.initiatedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  let some startedEventId := machine.startedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))
  pure (initiatedEventId, startedEventId)

private def applyStartInitiated
    (machine : Machine) (event : Event)
    (checkIdentity : Bool) : Except Error Transition := do
  unless machine.state == .startCommandPending do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .startInitiated))
  let sourceEventId ← requireEventId event
  let some (.start_child_workflow_execution_initiated_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent event.event_id .startInitiated .attributes)
  if checkIdentity then
    requireWorkflowId machine event attributes.workflow_id
  requireInitiatingIdentity machine event attributes.«namespace»
    attributes.control
  if checkIdentity then
    requireWorkflowType machine event .startInitiated attributes.workflow_type
  let completionEventId ← requirePositiveReference event
    .workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  pure {
    machine := {
      machine with
      state := .initiated
      initiatedEventId := some sourceEventId
      originatingWorkflowTaskCompletedEventId := some completionEventId
      historyIdentityRecorded := true
      historyWorkflowId := attributes.workflow_id
      historyWorkflowType := attributes.workflow_type.map (·.name)
    }
  }

private def applyStartFailed
    (machine : Machine) (event : Event) : Except Error Transition := do
  let initiatedEventId ← requireInitiatedState machine event .startFailed
  let sourceEventId ← requireEventId event
  let some (.start_child_workflow_execution_failed_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent event.event_id .startFailed .attributes)
  requireReference event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  let completionEventId ← requirePositiveReference event
    .workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  let some expectedCompletionEventId :=
      machine.originatingWorkflowTaskCompletedEventId
    | throw (.nondeterminism (.illegalEvent machine.state event.event_id
        .startFailed))
  unless completionEventId == expectedCompletionEventId do
    throw (.malformedReference (.mismatch event.event_id
      .workflowTaskCompletedEventId expectedCompletionEventId.toInt64
      completionEventId.toInt64))
  requireWorkflowId machine event attributes.workflow_id
  requireInitiatingIdentity machine event attributes.«namespace»
    attributes.control
  requireWorkflowType machine event .startFailed attributes.workflow_type
  match attributes.cause with
  | .«Unknown.Value» _ =>
      throw (.malformedEvent event.event_id .startFailed .cause)
  | _ => pure ()
  let next := { machine with state := .startFailed }
  if machine.startResolutionSettled then
    pure { machine := next }
  else
    pure {
      machine := { next with startResolutionSettled := true }
      jobs := #[childStartJob machine (some sourceEventId) (.failed {
        workflow_id := machine.workflowId
        workflow_type := machine.workflowType
        cause := startFailureCause attributes.cause
      })]
    }

private def applyChildStarted
    (machine : Machine) (event : Event) : Except Error Transition := do
  let initiatedEventId ← requireInitiatedState machine event .childStarted
  let sourceEventId ← requireEventId event
  let some (.child_workflow_execution_started_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .childStarted .attributes)
  requireReference event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  requireWorkflowType machine event .childStarted attributes.workflow_type
  let runId ← requireExecution machine event .childStarted
    attributes.workflow_execution none
  let next := {
    machine with
    state := .started
    startedEventId := some sourceEventId
    runId := runId
  }
  if machine.startResolutionSettled then
    pure { machine := next }
  else
    pure {
      machine := { next with startResolutionSettled := true }
      jobs := #[childStartJob machine (some sourceEventId) (.succeeded {
        run_id := runId
      })]
    }

private def finish
    (machine : Machine) (event : Event) (kind : EventKind)
    (terminalKind : TerminalKind)
    (initiatedEventId startedEventId : Int64)
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution)
    (workflowType : Option _root_.temporal.api.common.v1.WorkflowType)
    (resolution : ResultStatus) : Except Error Transition := do
  let (expectedInitiated, expectedStarted) ←
    requireStartedState machine event kind
  let sourceEventId ← requireEventId event
  requireReference event .initiatedEventId expectedInitiated initiatedEventId
  requireReference event .startedEventId expectedStarted startedEventId
  requireWorkflowType machine event kind workflowType
  let _ ← requireExecution machine event kind execution (some machine.runId)
  let next := { machine with state := .closed terminalKind }
  if machine.resultResolutionSettled then
    pure { machine := next }
  else
    pure {
      machine := { next with resultResolutionSettled := true }
      jobs := #[childResultJob machine (some sourceEventId) resolution]
    }

private def applyCompleted
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .completed))
  let some (.child_workflow_execution_completed_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .completed .attributes)
  let result ← match attributes.result with
    | none => pure none
    | some payloads =>
        if payloads.payloads.size == 1 then
          pure payloads.payloads[0]?
        else
          throw (.malformedEvent event.event_id .completed .result)
  finish machine event .completed .completed attributes.initiated_event_id
    attributes.started_event_id attributes.workflow_execution
    attributes.workflow_type (.completed { result })

private def applyFailed
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id .failed))
  let some (.child_workflow_execution_failed_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .failed .attributes)
  let some cause := attributes.failure
    | throw (.malformedEvent event.event_id .failed .failure)
  let failure := childFailure machine "Child Workflow execution failed"
    attributes.retry_state (some cause)
  finish machine event .failed .failed attributes.initiated_event_id
    attributes.started_event_id attributes.workflow_execution
    attributes.workflow_type (.failed { failure := some failure })

private def applyTimedOut
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .timedOut))
  let some (.child_workflow_execution_timed_out_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .timedOut .attributes)
  let cause : Failure := {
    «message» := "Timed out"
    failure_info := some (.timeout_failure_info {
      timeout_type := .TIMEOUT_TYPE_START_TO_CLOSE
    })
  }
  let failure := childFailure machine "Child Workflow execution timed out"
    attributes.retry_state (some cause)
  finish machine event .timedOut .timedOut attributes.initiated_event_id
    attributes.started_event_id attributes.workflow_execution
    attributes.workflow_type (.failed { failure := some failure })

private def applyCanceled
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .canceled))
  let some (.child_workflow_execution_canceled_event_attributes attributes) :=
      event.attributes
    | throw (.malformedEvent event.event_id .canceled .attributes)
  let failure := canceledFailure machine
  finish machine event .canceled .canceled attributes.initiated_event_id
    attributes.started_event_id attributes.workflow_execution
    attributes.workflow_type (.cancelled { failure := some failure })

private def applyTerminated
    (machine : Machine) (event : Event) : Except Error Transition := do
  unless machine.state == .started do
    throw (.nondeterminism (.illegalEvent machine.state event.event_id
      .terminated))
  let some (.child_workflow_execution_terminated_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent event.event_id .terminated .attributes)
  let cause : Failure := {
    «message» := "Terminated"
    failure_info := some (.terminated_failure_info {})
  }
  let failure := childFailure machine "Child Workflow execution terminated"
    .RETRY_STATE_NON_RETRYABLE_FAILURE
    (some cause)
  finish machine event .terminated .terminated attributes.initiated_event_id
    attributes.started_event_id attributes.workflow_execution
    attributes.workflow_type (.failed { failure := some failure })

/-- Apply one routed Child Workflow History Event. -/
def applyEvent
    (machine : Machine) (event : Event)
    (checkInitiatedIdentity : Bool := true) : Except Error Transition :=
  match eventKind event.event_type.toInt32 with
  | .startInitiated =>
      applyStartInitiated machine event checkInitiatedIdentity
  | .startFailed => applyStartFailed machine event
  | .childStarted => applyChildStarted machine event
  | .completed => applyCompleted machine event
  | .failed => applyFailed machine event
  | .timedOut => applyTimedOut machine event
  | .canceled => applyCanceled machine event
  | .terminated => applyTerminated machine event
  | kind =>
      throw (.nondeterminism (.illegalEvent machine.state event.event_id kind))

end Temporal.Workflow.Machine.Child
