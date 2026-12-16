module

public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# External Workflow operation machines

External Signals and external cancellation requests have similar durable
shapes but remain separate operations.  Each command is first recorded by an
initiated event and is then resolved by exactly one success or failure event.
The machines retain the initiated Event ID, originating Workflow Task
completion, command control ID, and target Workflow identity needed to check
those correlations deterministically.
-/

namespace Temporal.Workflow.Machine.External

open Temporal.Workflow

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent

/-- The target identity requested by Workflow code.  Empty namespace and run
ID fields intentionally mean that the server may resolve them. -/
structure Target where
  «namespace» : String
  workflowId : String
  runId : String
deriving BEq, DecidableEq, Repr

inductive MachineKind where
  | signal
  | cancelRequest
deriving BEq, DecidableEq, Repr

inductive StateKind where
  | created
  | commandPending
  | initiated
  | succeeded
  | failed
  | canceled
deriving BEq, DecidableEq, Repr

inductive EventKind where
  | signalInitiated
  | signalSucceeded
  | signalFailed
  | cancelInitiated
  | cancelRequested
  | cancelFailed
  | other (eventType : Int32)
deriving BEq, DecidableEq, Repr

inductive Action where
  | prepareCommand
deriving BEq, DecidableEq, Repr

inductive IdentityField where
  | commandId
  | temporalNamespace
  | workflowId
  | runId
  | signalName
deriving BEq, DecidableEq, Repr

inductive ReferenceField where
  | eventId
  | workflowTaskCompletedEventId
  | initiatedEventId
deriving BEq, DecidableEq, Repr

/-- A valid event which disagrees with deterministic Workflow intent. -/
inductive Nondeterminism where
  | illegalAction
      (machine : MachineKind) (state : StateKind) (action : Action)
  | illegalEvent
      (machine : MachineKind) (state : StateKind)
      (eventId : Int64) (eventKind : EventKind)
  | identityMismatch
      (machine : MachineKind) (eventId : Int64) (field : IdentityField)
      (expected actual : String)
deriving BEq, DecidableEq, Repr

/-- A History reference which cannot identify the required durable event. -/
inductive MalformedReference where
  | nonpositive
      (machine : MachineKind) (eventId : Int64)
      (field : ReferenceField) (actual : Int64)
  | mismatch
      (machine : MachineKind) (eventId : Int64)
      (field : ReferenceField) (expected actual : Int64)
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidCommand (machine : MachineKind) (error : Command.Error)
  | malformedEvent
      (machine : MachineKind) (eventId : Int64) (eventKind : EventKind)
  | malformedReference (reference : MalformedReference)
  | nondeterminism (detail : Nondeterminism)
deriving BEq, DecidableEq, Repr

def kindOfEvent (eventType : Int32) : EventKind :=
  if eventType ==
      Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated.toInt32 then
    .signalInitiated
  else if eventType ==
      Temporal.Proto.eventExternalWorkflowExecutionSignaled.toInt32 then
    .signalSucceeded
  else if eventType ==
      Temporal.Proto.eventSignalExternalWorkflowExecutionFailed.toInt32 then
    .signalFailed
  else if eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated.toInt32 then
    .cancelInitiated
  else if eventType ==
      Temporal.Proto.eventExternalWorkflowExecutionCancelRequested.toInt32 then
    .cancelRequested
  else if eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed.toInt32 then
    .cancelFailed
  else
    .other eventType

private def requireEventId
    (machine : MachineKind) (event : Event) :
    Except Error Activation.EventId :=
  match Activation.EventId.ofInt64? event.event_id with
  | some eventId => pure eventId
  | none => throw (.malformedReference (.nonpositive machine event.event_id
      .eventId event.event_id))

private def requirePositiveReference
    (machine : MachineKind) (event : Event) (field : ReferenceField)
    (actual : Int64) : Except Error Activation.EventId :=
  match Activation.EventId.ofInt64? actual with
  | some eventId => pure eventId
  | none => throw (.malformedReference (.nonpositive machine event.event_id
      field actual))

private def requireReference
    (machine : MachineKind) (event : Event) (field : ReferenceField)
    (expected : Activation.EventId) (actual : Int64) : Except Error Unit := do
  let _ ← requirePositiveReference machine event field actual
  let expectedValue := expected.toInt64
  unless actual == expectedValue do
    throw (.malformedReference (.mismatch machine event.event_id field
      expectedValue actual))

private def checkIdentity
    (machine : MachineKind) (event : Event) (field : IdentityField)
    (expected actual : String) : Except Error Unit := do
  unless actual == expected do
    throw (.nondeterminism (.identityMismatch machine event.event_id field
      expected actual))

private def checkOptionalIdentity
    (machine : MachineKind) (event : Event) (field : IdentityField)
    (expected actual : String) : Except Error Unit := do
  unless expected.isEmpty do
    checkIdentity machine event field expected actual

private def targetOf?
    (temporalNamespace : String)
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Option Target :=
  execution.map fun execution => {
    «namespace» := temporalNamespace
    workflowId := execution.workflow_id
    runId := execution.run_id
  }

private def checkTarget
    (machine : MachineKind) (event : Event)
    (expected actual : Target) : Except Error Unit := do
  checkOptionalIdentity machine event .temporalNamespace
    expected.«namespace» actual.«namespace»
  checkIdentity machine event .workflowId expected.workflowId actual.workflowId
  checkOptionalIdentity machine event .runId expected.runId actual.runId

/-- Prefer server-resolved optional identity fields once an initiated event
supplies them, while retaining the original stable Workflow ID. -/
private def resolvedTarget (requested observed : Target) : Target := {
  «namespace» :=
    if observed.«namespace».isEmpty then requested.«namespace»
    else observed.«namespace»
  workflowId := requested.workflowId
  runId := if observed.runId.isEmpty then requested.runId else observed.runId
}

private def failure
    (operation : String) (cause : Int32) : Activation.Failure := {
  «message» := s!"{operation} failed with cause {cause}"
  failure_info := some (.application_failure_info {
    «type» := s!"temporal.external.{operation}.{cause}"
    non_retryable := true
  })
}

private def canceledFailure : Activation.Failure := {
  «message» := "External signal was canceled before its command was sent"
  failure_info := some (.canceled_failure_info {})
}

/-!
## External Signal
-/

namespace Signal

abbrev Attributes := Command.SignalExternalWorkflowAttributes

inductive State where
  | created
  | commandPending
  | initiated
  | signaled
  | failed
  | canceled
deriving BEq, DecidableEq, Repr

def State.kind : State → StateKind
  | .created => .created
  | .commandPending => .commandPending
  | .initiated => .initiated
  | .signaled => .succeeded
  | .failed => .failed
  | .canceled => .canceled

structure Machine where
  private mk ::
  seq : Activation.OperationSeq
  commandId : String
  target : Target
  signalName : String
  attributes : Attributes
  state : State
  initiatedEventId : Option Activation.EventId
  workflowTaskCompletedEventId : Option Activation.EventId
  observedTarget : Option Target

structure Step where
  machine : Machine
  commands : Array Command.Intent := #[]
  jobs : Array Activation.Job := #[]
  /-- The buffered Signal command must be removed instead of being sent. -/
  elidePendingCommand : Bool := false

private def job
    (machine : Machine) (resolution : Activation.ExternalResolution)
    (sourceEventId : Option Activation.EventId := none) : Activation.Job := {
  sourceEventId
  variant := .resolveExternalSignal { seq := machine.seq, resolution }
}

def create
    (seq : Activation.OperationSeq) (attributes : Attributes) :
    Except Error Machine := do
  match Command.validate (.signalExternalWorkflow attributes) with
  | .ok () => pure ()
  | .error error => throw (.invalidCommand .signal error)
  let some target := targetOf? attributes.«namespace» attributes.execution
    | throw (.invalidCommand .signal (.missingIdentity .workflowId))
  pure {
    seq
    commandId := attributes.control
    target
    signalName := attributes.signal_name
    attributes
    state := .created
    initiatedEventId := none
    workflowTaskCompletedEventId := none
    observedTarget := none
  }

def isTerminal (machine : Machine) : Bool :=
  machine.state == .signaled || machine.state == .failed ||
    machine.state == .canceled

/-- Buffer the external Signal command. -/
def prepare (machine : Machine) : Except Error Step := do
  unless machine.state == .created do
    throw (.nondeterminism (.illegalAction .signal machine.state.kind
      .prepareCommand))
  pure {
    machine := { machine with state := .commandPending }
    commands := #[.signalExternalWorkflow machine.attributes]
  }

/--
Cancel before send by eliding the pending command and resolving locally.
After initiation the server operation wins the race, so cancellation is an
idempotent no-op and the later success or failure still resolves the Signal.
-/
def cancel (machine : Machine) : Except Error Step :=
  match machine.state with
  | .created => pure {
      machine := { machine with state := .canceled }
      jobs := #[job machine (.canceled canceledFailure)]
    }
  | .commandPending => pure {
      machine := { machine with state := .canceled }
      jobs := #[job machine (.canceled canceledFailure)]
      elidePendingCommand := true
    }
  | .initiated | .signaled | .failed | .canceled => pure { machine }

private def effectiveTarget (machine : Machine) : Target :=
  match machine.observedTarget with
  | none => machine.target
  | some observed => resolvedTarget machine.target observed

private def requireInitiatedState
    (machine : Machine) (event : Event) (kind : EventKind) :
    Except Error (Activation.EventId × Activation.EventId) := do
  unless machine.state == .initiated do
    throw (.nondeterminism (.illegalEvent .signal machine.state.kind
      event.event_id kind))
  let some initiatedEventId := machine.initiatedEventId
    | throw (.nondeterminism (.illegalEvent .signal machine.state.kind
        event.event_id kind))
  let some workflowTaskCompletedEventId :=
      machine.workflowTaskCompletedEventId
    | throw (.nondeterminism (.illegalEvent .signal machine.state.kind
        event.event_id kind))
  pure (initiatedEventId, workflowTaskCompletedEventId)

private def applyInitiated
    (machine : Machine) (event : Event) : Except Error Step := do
  unless machine.state == .commandPending do
    throw (.nondeterminism (.illegalEvent .signal machine.state.kind
      event.event_id .signalInitiated))
  let sourceEventId ← requireEventId .signal event
  let some (.signal_external_workflow_execution_initiated_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .signal event.event_id .signalInitiated)
  let workflowTaskCompletedEventId ← requirePositiveReference .signal event
    .workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  let some observedTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .signal event.event_id .signalInitiated)
  checkTarget .signal event machine.target observedTarget
  checkIdentity .signal event .commandId machine.commandId attributes.control
  checkIdentity .signal event .signalName machine.signalName
    attributes.signal_name
  pure {
    machine := {
      machine with
      state := .initiated
      initiatedEventId := some sourceEventId
      workflowTaskCompletedEventId := some workflowTaskCompletedEventId
      observedTarget := some observedTarget
    }
  }

private def applySucceeded
    (machine : Machine) (event : Event) : Except Error Step := do
  let (initiatedEventId, _) ←
    requireInitiatedState machine event .signalSucceeded
  let sourceEventId ← requireEventId .signal event
  let some (.external_workflow_execution_signaled_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .signal event.event_id .signalSucceeded)
  requireReference .signal event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  let some actualTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .signal event.event_id .signalSucceeded)
  checkTarget .signal event (effectiveTarget machine) actualTarget
  checkIdentity .signal event .commandId machine.commandId attributes.control
  pure {
    machine := { machine with state := .signaled }
    jobs := #[job machine .succeeded (some sourceEventId)]
  }

private def applyFailed
    (machine : Machine) (event : Event) : Except Error Step := do
  let (initiatedEventId, workflowTaskCompletedEventId) ←
    requireInitiatedState machine event .signalFailed
  let sourceEventId ← requireEventId .signal event
  let some (.signal_external_workflow_execution_failed_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .signal event.event_id .signalFailed)
  requireReference .signal event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  if attributes.workflow_task_completed_event_id != 0 then
    requireReference .signal event .workflowTaskCompletedEventId
      workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  let some actualTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .signal event.event_id .signalFailed)
  checkTarget .signal event (effectiveTarget machine) actualTarget
  checkIdentity .signal event .commandId machine.commandId attributes.control
  pure {
    machine := { machine with state := .failed }
    jobs := #[job machine (.failed (failure "signal" attributes.cause.toInt32))
      (some sourceEventId)]
  }

def applyEvent (machine : Machine) (event : Event) : Except Error Step :=
  match kindOfEvent event.event_type.toInt32 with
  | .signalInitiated => applyInitiated machine event
  | .signalSucceeded => applySucceeded machine event
  | .signalFailed => applyFailed machine event
  | kind => throw (.nondeterminism (.illegalEvent .signal machine.state.kind
      event.event_id kind))

end Signal

/-!
## External cancellation request
-/

namespace CancelRequest

abbrev Attributes := Command.RequestCancelExternalWorkflowAttributes

inductive State where
  | created
  | commandPending
  | initiated
  | requested
  | failed
deriving BEq, DecidableEq, Repr

def State.kind : State → StateKind
  | .created => .created
  | .commandPending => .commandPending
  | .initiated => .initiated
  | .requested => .succeeded
  | .failed => .failed

structure Machine where
  private mk ::
  seq : Activation.OperationSeq
  commandId : String
  target : Target
  attributes : Attributes
  state : State
  initiatedEventId : Option Activation.EventId
  workflowTaskCompletedEventId : Option Activation.EventId
  observedTarget : Option Target

structure Step where
  machine : Machine
  commands : Array Command.Intent := #[]
  jobs : Array Activation.Job := #[]

private def job
    (machine : Machine) (resolution : Activation.ExternalResolution)
    (sourceEventId : Option Activation.EventId) : Activation.Job := {
  sourceEventId
  variant := .resolveExternalCancellation { seq := machine.seq, resolution }
}

def create
    (seq : Activation.OperationSeq) (attributes : Attributes) :
    Except Error Machine := do
  match Command.validate (.requestCancelExternalWorkflow attributes) with
  | .ok () => pure ()
  | .error error => throw (.invalidCommand .cancelRequest error)
  pure {
    seq
    commandId := attributes.control
    target := {
      «namespace» := attributes.«namespace»
      workflowId := attributes.workflow_id
      runId := attributes.run_id
    }
    attributes
    state := .created
    initiatedEventId := none
    workflowTaskCompletedEventId := none
    observedTarget := none
  }

def isTerminal (machine : Machine) : Bool :=
  machine.state == .requested || machine.state == .failed

/-- Buffer the request-cancellation command. -/
def prepare (machine : Machine) : Except Error Step := do
  unless machine.state == .created do
    throw (.nondeterminism (.illegalAction .cancelRequest machine.state.kind
      .prepareCommand))
  pure {
    machine := { machine with state := .commandPending }
    commands := #[.requestCancelExternalWorkflow machine.attributes]
  }

private def effectiveTarget (machine : Machine) : Target :=
  match machine.observedTarget with
  | none => machine.target
  | some observed => resolvedTarget machine.target observed

private def requireInitiatedState
    (machine : Machine) (event : Event) (kind : EventKind) :
    Except Error (Activation.EventId × Activation.EventId) := do
  unless machine.state == .initiated do
    throw (.nondeterminism (.illegalEvent .cancelRequest machine.state.kind
      event.event_id kind))
  let some initiatedEventId := machine.initiatedEventId
    | throw (.nondeterminism (.illegalEvent .cancelRequest machine.state.kind
        event.event_id kind))
  let some workflowTaskCompletedEventId :=
      machine.workflowTaskCompletedEventId
    | throw (.nondeterminism (.illegalEvent .cancelRequest machine.state.kind
        event.event_id kind))
  pure (initiatedEventId, workflowTaskCompletedEventId)

private def applyInitiated
    (machine : Machine) (event : Event) : Except Error Step := do
  unless machine.state == .commandPending do
    throw (.nondeterminism (.illegalEvent .cancelRequest machine.state.kind
      event.event_id .cancelInitiated))
  let sourceEventId ← requireEventId .cancelRequest event
  let some (.request_cancel_external_workflow_execution_initiated_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .cancelRequest event.event_id .cancelInitiated)
  let workflowTaskCompletedEventId ← requirePositiveReference
    .cancelRequest event .workflowTaskCompletedEventId
    attributes.workflow_task_completed_event_id
  let some observedTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .cancelRequest event.event_id .cancelInitiated)
  checkTarget .cancelRequest event machine.target observedTarget
  checkIdentity .cancelRequest event .commandId machine.commandId
    attributes.control
  pure {
    machine := {
      machine with
      state := .initiated
      initiatedEventId := some sourceEventId
      workflowTaskCompletedEventId := some workflowTaskCompletedEventId
      observedTarget := some observedTarget
    }
  }

private def applyRequested
    (machine : Machine) (event : Event) : Except Error Step := do
  let (initiatedEventId, _) ←
    requireInitiatedState machine event .cancelRequested
  let sourceEventId ← requireEventId .cancelRequest event
  let some (.external_workflow_execution_cancel_requested_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .cancelRequest event.event_id .cancelRequested)
  requireReference .cancelRequest event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  let some actualTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .cancelRequest event.event_id .cancelRequested)
  checkTarget .cancelRequest event (effectiveTarget machine) actualTarget
  pure {
    machine := { machine with state := .requested }
    jobs := #[job machine .succeeded (some sourceEventId)]
  }

private def applyFailed
    (machine : Machine) (event : Event) : Except Error Step := do
  let (initiatedEventId, workflowTaskCompletedEventId) ←
    requireInitiatedState machine event .cancelFailed
  let sourceEventId ← requireEventId .cancelRequest event
  let some (.request_cancel_external_workflow_execution_failed_event_attributes
      attributes) := event.attributes
    | throw (.malformedEvent .cancelRequest event.event_id .cancelFailed)
  requireReference .cancelRequest event .initiatedEventId initiatedEventId
    attributes.initiated_event_id
  if attributes.workflow_task_completed_event_id != 0 then
    requireReference .cancelRequest event .workflowTaskCompletedEventId
      workflowTaskCompletedEventId attributes.workflow_task_completed_event_id
  let some actualTarget :=
      targetOf? attributes.«namespace» attributes.workflow_execution
    | throw (.malformedEvent .cancelRequest event.event_id .cancelFailed)
  checkTarget .cancelRequest event (effectiveTarget machine) actualTarget
  if !attributes.control.isEmpty then
    checkIdentity .cancelRequest event .commandId machine.commandId
      attributes.control
  pure {
    machine := { machine with state := .failed }
    jobs := #[job machine
      (.failed (failure "cancel-request" attributes.cause.toInt32))
      (some sourceEventId)]
  }

def applyEvent (machine : Machine) (event : Event) : Except Error Step :=
  match kindOfEvent event.event_type.toInt32 with
  | .cancelInitiated => applyInitiated machine event
  | .cancelRequested => applyRequested machine event
  | .cancelFailed => applyFailed machine event
  | kind => throw (.nondeterminism (.illegalEvent .cancelRequest
      machine.state.kind event.event_id kind))

end CancelRequest

end Temporal.Workflow.Machine.External
