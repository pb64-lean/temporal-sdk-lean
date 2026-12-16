module

public import Temporal.Workflow.Machine.Store
public import Temporal.Workflow.CancellationScope
public import Temporal.Workflow.Scheduler
public import Temporal.Logging

public section

/-!
# Deterministic Workflow machine actions

This module is the narrow, pure bridge from scheduler-owned operation
allocation to the retained command/event machine store.  The scheduler assigns
one global `OperationSeq`; interpreting the corresponding action requires the
store to allocate that exact sequence.  A disagreement is an SDK invariant
failure rather than a value that can be sent to Temporal.
-/

namespace Temporal.Workflow.Action

open Temporal.Workflow

abbrev OperationSeq := Activation.OperationSeq
abbrev OperationFamily := Scheduler.OperationFamily
abbrev Store := Machine.Store.Store

/-- One synchronous mutation requested by deterministic Workflow code. -/
inductive Action where
  /--
  Non-durable observation emitted by Workflow code. `emitDuringReplay` is
  decided by registration policy, not by application branching. The machine
  interpreter intentionally treats this action as a no-op.
  -/
  | log
      (event : Temporal.Logging.Event)
      (emitDuringReplay : Bool)
  | createActivity
      (seq : OperationSeq)
      (policy : Machine.Activity.CancellationPolicy)
      (attributes : Command.ScheduleActivityAttributes)
      (cancellationScope : CancellationScope := .inherit)
  | createActivityWithMetadata
      (seq : OperationSeq)
      (policy : Machine.Activity.CancellationPolicy)
      (attributes : Command.ScheduleActivityAttributes)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
  | createLocalActivity
      (seq : OperationSeq)
      (request : Workflow.LocalActivity.Request)
      (cancellationScope : CancellationScope := .inherit)
  | createLocalActivityWithMetadata
      (seq : OperationSeq)
      (request : Workflow.LocalActivity.Request)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
  | cancelLocalActivity (seq : OperationSeq)
  | cancelActivity
      (seq : OperationSeq) (details : Option Activation.Payloads := none)
  | createTimer
      (seq : OperationSeq) (attributes : Command.StartTimerAttributes)
      (cancellationScope : CancellationScope := .inherit)
  | createTimerWithMetadata
      (seq : OperationSeq) (attributes : Command.StartTimerAttributes)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
  | cancelTimer (seq : OperationSeq)
  | createChild
      (seq : OperationSeq)
      (attributes : Command.StartChildWorkflowAttributes)
      (cancellationScope : CancellationScope := .inherit)
      (cancellationType : Machine.Child.CancellationType :=
        .WAIT_CANCELLATION_COMPLETED)
  | createChildWithMetadata
      (seq : OperationSeq)
      (attributes : Command.StartChildWorkflowAttributes)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
      (cancellationType : Machine.Child.CancellationType :=
        .WAIT_CANCELLATION_COMPLETED)
  | createChildPreservingControl
      (seq : OperationSeq)
      (attributes : Command.StartChildWorkflowAttributes)
      (cancellationScope : CancellationScope := .inherit)
      (cancellationType : Machine.Child.CancellationType :=
        .WAIT_CANCELLATION_COMPLETED)
  | cancelChild
      (seq : OperationSeq) (reason : String := "")
  | createNexus
      (seq : OperationSeq)
      (attributes : Command.ScheduleNexusOperationAttributes)
      (cancellationScope : CancellationScope := .inherit)
      (cancellationType : Machine.Nexus.CancellationType :=
        .WAIT_CANCELLATION_COMPLETED)
  | createNexusWithMetadata
      (seq : OperationSeq)
      (attributes : Command.ScheduleNexusOperationAttributes)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
      (cancellationType : Machine.Nexus.CancellationType :=
        .WAIT_CANCELLATION_COMPLETED)
  | cancelNexus (seq : OperationSeq)
  | createExternalSignal
      (seq : OperationSeq)
      (attributes : Command.SignalExternalWorkflowAttributes)
      (cancellationScope : CancellationScope := .inherit)
  | createExternalSignalWithMetadata
      (seq : OperationSeq)
      (attributes : Command.SignalExternalWorkflowAttributes)
      (metadata : Command.UserMetadata)
      (cancellationScope : CancellationScope := .inherit)
  | cancelExternalSignal (seq : OperationSeq)
  | cancelLocalScope
      (id : Nat) (cancellation : Activation.WorkflowCancellation)
  | createExternalCancellation
      (seq : OperationSeq)
      (attributes : Command.RequestCancelExternalWorkflowAttributes)
  | emitImmediate (intent : Command.Intent)
  | emitProtocol (effect : Command.ProtocolEffect)
  | selectTerminal (intent : Command.Intent)

/-- Transform outbound requests with Temporal Headers, retaining any summary,
cancellation policy, scope and operation sequence. -/
def mapRequestsM {m : Type → Type} [Monad m] (action : Action)
    (activity : Command.ScheduleActivityAttributes →
      m Command.ScheduleActivityAttributes := pure)
    (localActivity : Workflow.LocalActivity.Request →
      m Workflow.LocalActivity.Request := pure)
    (child : Command.StartChildWorkflowAttributes →
      m Command.StartChildWorkflowAttributes := pure)
    (signal : Command.SignalExternalWorkflowAttributes →
      m Command.SignalExternalWorkflowAttributes := pure) : m Action := do
  match action with
  | .createActivity seq policy attrs scope =>
      pure (.createActivity seq policy (← activity attrs) scope)
  | .createActivityWithMetadata seq policy attrs metadata scope =>
      pure (.createActivityWithMetadata seq policy (← activity attrs) metadata scope)
  | .createLocalActivity seq request scope =>
      pure (.createLocalActivity seq (← localActivity request) scope)
  | .createLocalActivityWithMetadata seq request metadata scope =>
      pure (.createLocalActivityWithMetadata seq (← localActivity request) metadata scope)
  | .createChild seq attrs scope kind =>
      pure (.createChild seq (← child attrs) scope kind)
  | .createChildWithMetadata seq attrs metadata scope kind =>
      pure (.createChildWithMetadata seq (← child attrs) metadata scope kind)
  | .createChildPreservingControl seq attrs scope kind =>
      pure (.createChildPreservingControl seq (← child attrs) scope kind)
  | .createExternalSignal seq attrs scope =>
      pure (.createExternalSignal seq (← signal attrs) scope)
  | .createExternalSignalWithMetadata seq attrs metadata scope =>
      pure (.createExternalSignalWithMetadata seq (← signal attrs) metadata scope)
  | _ => pure action

inductive Error where
  | store (error : Machine.Store.Error)
  | operationSequenceMismatch
      (family : OperationFamily) (expected actual : OperationSeq)
deriving BEq, DecidableEq, Repr

private def fromStore : Except Machine.Store.Error α → Except Error α
  | .ok value => .ok value
  | .error error => .error (.store error)

private def acceptAllocation
    (family : OperationFamily) (expected : OperationSeq)
    (allocation : Except Machine.Store.Error Machine.Store.Allocation) :
    Except Error Store := do
  let allocation ← fromStore allocation
  unless allocation.seq == expected do
    throw (.operationSequenceMismatch family expected allocation.seq)
  pure allocation.store

/-- Interpret one action without performing I/O or finalizing commands. -/
def apply (store : Store) : Action → Except Error Store
  | .log _ _ => pure store
  | .createActivity seq policy attributes cancellationScope =>
      acceptAllocation .activity seq
        (Machine.Store.createActivity store policy attributes cancellationScope)
  | .createActivityWithMetadata seq policy attributes metadata cancellationScope =>
      acceptAllocation .activity seq
        (Machine.Store.createActivity store policy attributes cancellationScope
          (some metadata))
  | .createLocalActivity seq request cancellationScope =>
      acceptAllocation .localActivity seq
        (Machine.Store.createLocalActivity store request cancellationScope)
  | .createLocalActivityWithMetadata seq request metadata cancellationScope =>
      acceptAllocation .localActivity seq
        (Machine.Store.createLocalActivity store request cancellationScope
          (some metadata))
  | .cancelLocalActivity seq =>
      fromStore (Machine.Store.cancelLocalActivity store seq)
  | .cancelActivity seq details =>
      fromStore (Machine.Store.cancelActivity store seq details)
  | .createTimer seq attributes cancellationScope =>
      acceptAllocation .timer seq
        (Machine.Store.createTimer store attributes cancellationScope)
  | .createTimerWithMetadata seq attributes metadata cancellationScope =>
      acceptAllocation .timer seq
        (Machine.Store.createTimer store attributes cancellationScope
          (some metadata))
  | .cancelTimer seq => fromStore (Machine.Store.cancelTimer store seq)
  | .createChild seq attributes cancellationScope cancellationType =>
      acceptAllocation .child seq
        (Machine.Store.createChild store attributes cancellationScope
          cancellationType)
  | .createChildWithMetadata seq attributes metadata cancellationScope
      cancellationType =>
      acceptAllocation .child seq
        (Machine.Store.createChild store attributes cancellationScope
          cancellationType (some metadata))
  | .createChildPreservingControl seq attributes cancellationScope
      cancellationType =>
      acceptAllocation .child seq
        (Machine.Store.createChildPreservingControl store attributes
          cancellationScope cancellationType)
  | .cancelChild seq reason =>
      fromStore (Machine.Store.cancelChild store seq reason)
  | .createNexus seq attributes cancellationScope cancellationType =>
      acceptAllocation .nexus seq
        (Machine.Store.createNexus store attributes cancellationScope
          cancellationType)
  | .createNexusWithMetadata seq attributes metadata cancellationScope
      cancellationType =>
      acceptAllocation .nexus seq
        (Machine.Store.createNexus store attributes cancellationScope
          cancellationType (some metadata))
  | .cancelNexus seq =>
      fromStore (Machine.Store.cancelNexus store seq)
  | .createExternalSignal seq attributes cancellationScope =>
      acceptAllocation .externalSignal seq
        (Machine.Store.createExternalSignal store attributes cancellationScope)
  | .createExternalSignalWithMetadata seq attributes metadata cancellationScope =>
      acceptAllocation .externalSignal seq
        (Machine.Store.createExternalSignal store attributes cancellationScope
          (some metadata))
  | .cancelExternalSignal seq =>
      fromStore (Machine.Store.cancelExternalSignal store seq)
  | .cancelLocalScope id cancellation =>
      fromStore (Machine.Store.cancelLocalScopeOperations store id cancellation)
  | .createExternalCancellation seq attributes =>
      acceptAllocation .externalCancellation seq
        (Machine.Store.createExternalCancel store attributes)
  | .emitImmediate intent => fromStore (Machine.Store.emitImmediate store intent)
  | .emitProtocol effect => fromStore (Machine.Store.emitProtocol store effect)
  | .selectTerminal intent => fromStore (Machine.Store.selectTerminal store intent)

private def applyList (store : Store) : List Action → Except Error Store
  | [] => pure store
  | action :: rest => do
      let store ← apply store action
      applyList store rest

/-- Interpret one scheduler turn in its exact FIFO action order. -/
def applyAll (store : Store) (actions : Array Action) : Except Error Store :=
  applyList store actions.toList

/-- Extract observable records without exposing them to the machine store. -/
def logs (actions : Array Action) : Array Temporal.Logging.Event :=
  actions.filterMap fun
    | .log event emitDuringReplay =>
        if event.replaying && !emitDuringReplay then none else some event
    | _ => none

end Temporal.Workflow.Action
