module

public import Temporal.Identifiers
public import Temporal.Workflow.CancellationScope
public import Temporal.Workflow.EventJobs
public import Temporal.Workflow.Machine.Activity
public import Temporal.Workflow.Machine.Child
public import Temporal.Workflow.Machine.External
public import Temporal.Workflow.Machine.LocalActivity
public import Temporal.Workflow.Machine.Nexus
public import Temporal.Workflow.Machine.Terminal
public import Temporal.Workflow.Machine.Timer

public section

/-!
# Deterministic Workflow operation store

The store owns every retained operation machine for one Workflow execution.
Language calls allocate one global operation sequence and append placeholders
to an explicit command plan.  Initial commands are materialized only when the
completion is finalized, allowing same-activation cancellation to remove a
buffered Activity, Timer, Child Workflow, Nexus operation, or external Signal without changing
the order of any surviving command.

History routing binds initiating events in emitted command order and validates
their command identities, then uses durable scheduled/initiated references.
Machines remain retained after resolution so duplicate and late events are
still checked.
-/

namespace Temporal.Workflow.Machine.Store

open Temporal.Workflow

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev EventType := _root_.temporal.api.enums.v1.EventType

inductive OperationKind where
  | activity
  | localActivity
  | timer
  | child
  | nexus
  | externalSignal
  | externalCancel
deriving BEq, DecidableEq, Repr

/-- The operation that receives an External cancellation-request resolution. -/
inductive CancelResolutionOwner where
  | workflow
  | child (seq : Activation.OperationSeq)
deriving BEq, DecidableEq, Repr

/-- A globally ordered command-plan entry. -/
inductive PlannedCommand where
  | activityStart (seq : Activation.OperationSeq)
  | timerStart (seq : Activation.OperationSeq)
  | childStart (seq : Activation.OperationSeq)
  | nexusStart (seq : Activation.OperationSeq)
  | externalSignal (seq : Activation.OperationSeq)
  | externalCancel (seq : Activation.OperationSeq)
  | reservedLocalActivityCancellation (seq : Activation.OperationSeq)
  | reservedUpdateAcceptance (protocolInstanceId : String)
  | reservedUpdateCompletion (protocolInstanceId : String)
  | ready (intent : Command.Intent)

structure ActivityEntry where
  machine : Activity.Machine
  scheduledEventId : Option Activation.EventId := none
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

structure LocalActivityEntry where
  seq : Activation.OperationSeq
  machine : LocalActivity.Machine
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

private structure LocalActivityActivation where
  replaying : Bool
  recorded : Array Workflow.LocalActivity.Recorded
  nextRecorded : Nat := 0
  checkIdentity : Bool
  created : Bool := false

structure TimerEntry where
  machine : Timer.Machine
  timerId : String
  startedEventId : Option Activation.EventId := none
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

structure ChildEntry where
  machine : Child.Machine
  workflowId : String
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

structure NexusEntry where
  machine : Nexus.Machine
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

structure SignalEntry where
  machine : External.Signal.Machine
  commandId : String
  cancellationScope : CancellationScope := .inherit
  userMetadata : Option Command.UserMetadata := none

structure CancelEntry where
  machine : External.CancelRequest.Machine
  commandId : String
  resolutionOwner : CancelResolutionOwner := .workflow

structure Store where
  private mk ::
  nextOperationSeq : Nat
  activities : Array ActivityEntry
  localActivities : Array LocalActivityEntry
  timers : Array TimerEntry
  children : Array ChildEntry
  nexusOperations : Array NexusEntry
  externalSignals : Array SignalEntry
  externalCancels : Array CancelEntry
  terminal : Terminal.State
  commandPlan : Array PlannedCommand
  outboundMessages : Array Command.ProtocolMessage
  pendingJobs : Array Activation.Job
  rootCancellation : Option Activation.WorkflowCancellation
  localCancellations : List (Nat × Activation.WorkflowCancellation)
  lastHistoryEventId : Option Activation.EventId
  lastWorkflowTaskCompletedEventId : Option Activation.EventId
  private localActivityActivation : Option LocalActivityActivation
  pendingLocalActivityCancellations : Array Activation.OperationSeq
  /-- Replay cancellation actions retained in their original action order. -/
  replayLocalActivityCancellations : Array Activation.OperationSeq

structure Allocation where
  store : Store
  seq : Activation.OperationSeq

structure Finalization where
  store : Store
  commands : Array Command.Intent
  messages : Array Command.ProtocolMessage

structure JobDrain where
  store : Store
  jobs : Array Activation.Job

/-- Live work transferred exactly once to a Worker execution owner. -/
structure LocalActivityDrain where
  store : Store
  work : Array Workflow.LocalActivity.Work

/-- Evidence returned when one Local Activity activation ledger is settled. -/
structure LocalActivityFinish where
  store : Store
  created : Bool
  /-- Exact replay marker events owned outside generic command matching. -/
  replayedEventIds : Array Int64 := #[]

inductive Error where
  | missingCancellationTarget (seq : Activation.OperationSeq)
  | command (error : Command.Error)
  | activity (error : Activity.Error)
  | localActivity (error : LocalActivity.Error)
  | timer (error : Timer.Error)
  | child (error : Child.Error)
  | nexus (error : Nexus.Error)
  | external (error : External.Error)
  | terminal (error : Terminal.Error)
  | eventJobs (error : EventJobs.Error)
  | duplicateStableId (kind : OperationKind) (value : String)
  | missingOperation (kind : OperationKind) (seq : Activation.OperationSeq)
  | planStateMismatch (kind : OperationKind) (seq : Activation.OperationSeq)
  | unexpectedComponentCommand (kind : OperationKind)
  | unexpectedComponentJobs (kind : OperationKind) (count : Nat)
  | unexpectedComponentJob (kind : OperationKind)
  | componentJobSequenceMismatch
      (kind : OperationKind)
      (expected actual : Activation.OperationSeq)
  | notTerminalIntent
  | notImmediateIntent
  | terminalAlreadyFinalized
  | localActivityActivationAlreadyOpen
  | localActivityActivationNotOpen
  | localActivityMarkersOnLiveActivation (count : Nat)
  | localActivityReplayMarkerMissing (seq : Activation.OperationSeq)
  | localActivityReplayMarkersRemaining (count : Nat)
  | localActivitySequenceOverflow (seq : Activation.OperationSeq)
  | localActivitySequenceMismatch
      (seq : Activation.OperationSeq) (request : UInt32)
  | localActivityCompletionMissing (seq : UInt32)
  | duplicateLocalActivityCompletion (seq : UInt32)
  | localActivityOutstanding (count : Nat)
  | unresolvedLocalActivityCancellationReservation
      (seq : Activation.OperationSeq)
  | duplicateUpdateAcceptanceReservation (protocolInstanceId : String)
  | duplicateUpdateCompletionReservation (protocolInstanceId : String)
  | unresolvedUpdateAcceptanceReservation (protocolInstanceId : String)
  | unresolvedUpdateCompletionReservation (protocolInstanceId : String)
  | invalidHistoryEventId (value : Int64)
  | historyEventOutOfOrder (previous actual : Int64)
  | missingWorkflowTaskCompletion (terminalEventId : Int64)
  | unroutableKnownMachineEvent (eventId : Int64) (eventType : Int32)
  | unsupportedSemanticEvent (eventId : Int64) (eventType : Int32)
deriving BEq, DecidableEq, Repr

def empty : Store := {
  nextOperationSeq := 1
  activities := #[]
  localActivities := #[]
  timers := #[]
  children := #[]
  nexusOperations := #[]
  externalSignals := #[]
  externalCancels := #[]
  terminal := .open
  commandPlan := #[]
  outboundMessages := #[]
  pendingJobs := #[]
  rootCancellation := none
  localCancellations := []
  lastHistoryEventId := none
  lastWorkflowTaskCompletedEventId := none
  localActivityActivation := none
  pendingLocalActivityCancellations := #[]
  replayLocalActivityCancellations := #[]
}

/-- Number of positions currently reserved in the deferred command plan. -/
def commandPlanSize (store : Store) : Nat :=
  store.commandPlan.size

private def isReservedUpdateAcceptance
    (protocolInstanceId : String) : PlannedCommand → Bool
  | .reservedUpdateAcceptance reserved => reserved == protocolInstanceId
  | _ => false

private def isReservedUpdateCompletion
    (protocolInstanceId : String) : PlannedCommand → Bool
  | .reservedUpdateCompletion reserved => reserved == protocolInstanceId
  | _ => false

private def isReservedLocalActivityCancellation
    (seq : Activation.OperationSeq) : PlannedCommand → Bool
  | .reservedLocalActivityCancellation reserved => reserved == seq
  | _ => false

private def validateUpdateReservationId
    (protocolInstanceId : String) : Except Error Unit := do
  if protocolInstanceId.isEmpty then
    throw (.command (.missingIdentity .protocolInstanceId))
  unless Temporal.Identifiers.isSafeNonBlank protocolInstanceId do
    throw (.command (.invalidIdentity .protocolInstanceId protocolInstanceId))

/--
Reserve the exact deferred-plan position at which a newly admitted Update must
be accepted. The matching canonical acceptance effect may be emitted after its
handler has run; `emitProtocol` replaces this slot instead of appending a later
command.
-/
def reserveUpdateAcceptance
    (store : Store) (protocolInstanceId : String) : Except Error Store := do
  validateUpdateReservationId protocolInstanceId
  if store.commandPlan.any (isReservedUpdateAcceptance protocolInstanceId) then
    throw (.duplicateUpdateAcceptanceReservation protocolInstanceId)
  pure { store with
    commandPlan :=
      store.commandPlan.push (.reservedUpdateAcceptance protocolInstanceId)
  }

/--
Reserve the deferred-plan position at which an accepted Update completed.
Encoding may occur after the frontend turn; the matching completion effect
fills this slot without crossing later protocol admissions or commands.
-/
def reserveUpdateCompletion
    (store : Store) (protocolInstanceId : String) : Except Error Store := do
  validateUpdateReservationId protocolInstanceId
  if store.commandPlan.any (isReservedUpdateCompletion protocolInstanceId) then
    throw (.duplicateUpdateCompletionReservation protocolInstanceId)
  pure { store with
    commandPlan :=
      store.commandPlan.push (.reservedUpdateCompletion protocolInstanceId)
  }

private def findIndexFrom
    (predicate : α → Bool) (index : Nat) : List α → Option Nat
  | [] => none
  | value :: rest =>
      if predicate value then some index
      else findIndexFrom predicate (index + 1) rest

private def findIndex? (values : Array α) (predicate : α → Bool) : Option Nat :=
  findIndexFrom predicate 0 values.toList

private def appendReady
    (plan : Array PlannedCommand) (commands : Array Command.Intent) :
    Array PlannedCommand :=
  commands.foldl (fun result command => result.push (.ready command)) plan

private def enqueueJobs (store : Store) (jobs : Array Activation.Job) : Store :=
  { store with pendingJobs := store.pendingJobs ++ jobs }

private def allocate (store : Store) : Store × Activation.OperationSeq :=
  let seq := Activation.OperationSeq.ofNat store.nextOperationSeq
  ({ store with nextOperationSeq := store.nextOperationSeq + 1 }, seq)

private def generatedCommandId
    (kind : String) (seq : Activation.OperationSeq) : String :=
  s!"temporal-lean-{kind}-{seq.value}"

private def normalizeSignalAttributes
    (seq : Activation.OperationSeq)
    (attributes : Command.SignalExternalWorkflowAttributes) :
    Command.SignalExternalWorkflowAttributes :=
  if attributes.control.isEmpty then
    { attributes with control := generatedCommandId "signal" seq }
  else
    attributes

private def normalizeCancelAttributes
    (seq : Activation.OperationSeq)
    (attributes : Command.RequestCancelExternalWorkflowAttributes) :
    Command.RequestCancelExternalWorkflowAttributes :=
  if attributes.control.isEmpty then
    { attributes with control := generatedCommandId "cancel" seq }
  else
    attributes

private def normalizeChildAttributes
    (seq : Activation.OperationSeq)
    (attributes : Command.StartChildWorkflowAttributes) :
    Command.StartChildWorkflowAttributes :=
  if attributes.control.isEmpty then
    { attributes with control := generatedCommandId "child" seq }
  else
    attributes

private def activityIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.activities (fun entry => entry.machine.seq == seq)

private def localActivityIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.localActivities (fun entry => entry.seq == seq)

private def localActivityIndexByWireSeq?
    (store : Store) (seq : UInt32) : Option Nat :=
  findIndex? store.localActivities fun entry => entry.machine.request.seq == seq

private def timerIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.timers (fun entry => entry.machine.seq == seq)

private def childIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.children (fun entry => entry.machine.seq == seq)

private def nexusIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.nexusOperations (fun entry => entry.machine.seq == seq)

private def signalIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.externalSignals (fun entry => entry.machine.seq == seq)

private def cancelIndexBySeq?
    (store : Store) (seq : Activation.OperationSeq) : Option Nat :=
  findIndex? store.externalCancels (fun entry => entry.machine.seq == seq)

private def terminalIsOpen (store : Store) : Bool :=
  match store.terminal with
  | .open => true
  | _ => false

private def isPlannedTerminal : PlannedCommand → Bool
  | .ready intent => (Terminal.TerminalIntent.ofCommand? intent).isSome
  | _ => false

/--
Whether Workflow code has selected a terminal command, or History has already
advanced the terminal machine beyond its open state.
-/
def isTerminating (store : Store) : Bool :=
  !terminalIsOpen store || store.commandPlan.any isPlannedTerminal

private def localActivityJobs
    (seq : Activation.OperationSeq)
    (transition : Temporal.Workflow.Machine.LocalActivity.Transition) :
    Except Error (Array Activation.Job) := do
  let some resolution := transition.resolution
    | throw (.planStateMismatch .localActivity seq)
  let sourceEventId :=
    transition.recordedEventId.bind Activation.EventId.ofInt64?
  let jobs : Array Activation.Job := match transition.advanceTime with
    | none => #[]
    | some timestamp =>
        match Activation.WorkflowTimestamp.ofProto? timestamp with
        | none => #[]
        | some workflowTime => #[{
            sourceEventId
            variant := .advanceWorkflowTime workflowTime
          }]
  pure (jobs.push {
    sourceEventId
    variant := .resolveLocalActivity { seq, resolution }
  })

private def assignedLocalActivityRequest
    (seq : Activation.OperationSeq)
    (request : Workflow.LocalActivity.Request) : Except Error Workflow.LocalActivity.Request := do
  if seq.value == 0 || seq.value > 4_294_967_295 then
    throw (.localActivitySequenceOverflow seq)
  let assigned := UInt32.ofNat seq.value
  unless request.seq == 0 || request.seq == assigned do
    throw (.localActivitySequenceMismatch seq request.seq)
  pure {
    request with
    seq := assigned
    attempt := if request.attempt == 0 then 1 else request.attempt
  }

private def projectReplayLocalActivityHead
    (store : Store) : Except Error (Option Store) := do
  let some activation := store.localActivityActivation
    | throw .localActivityActivationNotOpen
  if !activation.replaying then
    return none
  let some recorded := activation.recorded[activation.nextRecorded]?
    | return none
  let some index := findIndex? store.localActivities fun entry =>
      (entry.machine.state == .replayWaiting ||
        entry.machine.state == .replayCancellationWaiting) &&
        entry.machine.request.seq == recorded.data.seq
    | return none
  let some entry := store.localActivities[index]?
    | throw (.localActivityCompletionMissing recorded.data.seq)
  let transition ← match Temporal.Workflow.Machine.LocalActivity.replay
      entry.machine recorded activation.checkIdentity entry.userMetadata with
    | .ok transition => pure transition
    | .error error => throw (.localActivity error)
  let jobs ← localActivityJobs entry.seq transition
  let projected := {
    store with
    localActivities := store.localActivities.set! index {
      entry with machine := transition.machine
    }
    localActivityActivation := some {
      activation with nextRecorded := activation.nextRecorded + 1
    }
    replayLocalActivityCancellations :=
      store.replayLocalActivityCancellations.filter (· != entry.seq)
  }
  pure (some (enqueueJobs projected jobs))

private def projectReplayLocalActivitiesLoop :
    Nat → Store → Except Error Store
  | 0, store => pure store
  | fuel + 1, store => do
      match ← projectReplayLocalActivityHead store with
      | none => pure store
      | some projected =>
          projectReplayLocalActivitiesLoop fuel projected

/--
Project the maximal recorded-order prefix whose Local Activity requests have
already been recreated, including requests with remembered replay cancellation.
The ledger length is an explicit recursion bound, so each successful step
consumes exactly one marker and malformed input cannot turn projection into an
unbounded search.
-/
private def projectReplayLocalActivities
    (store : Store) : Except Error Store := do
  let some activation := store.localActivityActivation
    | throw .localActivityActivationNotOpen
  projectReplayLocalActivitiesLoop
    (activation.recorded.size - activation.nextRecorded) store

private def queueUnresolvedReplayLocalActivities
    (store : Store) : Except Error Store := do
  let remembered := store.replayLocalActivityCancellations
  let store := { store with replayLocalActivityCancellations := #[] }
  let store ← remembered.foldlM (fun current seq => do
    let some index := localActivityIndexBySeq? current seq
      | throw (.missingOperation .localActivity seq)
    let some entry := current.localActivities[index]?
      | throw (.missingOperation .localActivity seq)
    match entry.machine.state with
    | .resolved => pure current
    | .replayCancellationWaiting =>
        let transition ← match
            Temporal.Workflow.Machine.LocalActivity.reachLive entry.machine with
          | .ok transition => pure transition
          | .error error => throw (.localActivity error)
        unless transition.cancellationQueued &&
            transition.cancellationMarkerReserved do
          throw (.planStateMismatch .localActivity seq)
        pure {
          current with
          localActivities := current.localActivities.set! index {
            entry with machine := transition.machine
          }
          pendingLocalActivityCancellations :=
            current.pendingLocalActivityCancellations.push seq
          commandPlan :=
            current.commandPlan.push (.reservedLocalActivityCancellation seq)
        }
    | _ => throw (.planStateMismatch .localActivity seq)) store
  let localActivities ← store.localActivities.mapM fun entry => do
    match entry.machine.state with
    | .replayWaiting =>
        let transition ← match
            Temporal.Workflow.Machine.LocalActivity.reachLive entry.machine with
          | .ok transition => pure transition
          | .error error => throw (.localActivity error)
        pure { entry with machine := transition.machine }
    | .replayCancellationWaiting =>
        throw (.planStateMismatch .localActivity entry.seq)
    | _ => pure entry
  pure { store with localActivities }

/--
Open the physical Workflow Task's Local Activity ledger. Replay first projects
markers onto operations retained from an earlier heartbeat task. Reaching the
live task without such a marker queues every remaining replay waiter for crash
redispatch. A live activation can never receive recorded replay markers.
-/
def beginLocalActivityActivation
    (store : Store)
    (replaying : Bool)
    (recorded : Array Workflow.LocalActivity.Recorded := #[])
    (checkIdentity : Bool := true) : Except Error Store := do
  if store.localActivityActivation.isSome then
    throw .localActivityActivationAlreadyOpen
  if !replaying && !recorded.isEmpty then
    throw (.localActivityMarkersOnLiveActivation recorded.size)
  let store := { store with
    localActivityActivation := some {
      replaying
      recorded
      checkIdentity
    }
  }
  if replaying then
    projectReplayLocalActivities store
  else
    queueUnresolvedReplayLocalActivities store

/--
Allocate one Local Activity in the global operation namespace. Replay first
retains a waiting machine and then consumes the maximal recorded-order marker
prefix whose sequence has already been recreated; a missing later request
stops projection without allowing another marker to skip the head. Live
execution queues the generated Core request without emitting a server command.
-/
private def createLocalActivityUnbound
    (store : Store)
    (request : Workflow.LocalActivity.Request)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation := do
  let some activation := store.localActivityActivation
    | throw .localActivityActivationNotOpen
  let (store, seq) := allocate store
  let request ← assignedLocalActivityRequest seq request
  if store.localActivities.any fun entry =>
      !Temporal.Workflow.Machine.LocalActivity.isResolved entry.machine &&
        entry.machine.request.activity_id == request.activity_id then
    throw (.duplicateStableId .localActivity request.activity_id)
  if activation.replaying then
    let machine ← match Temporal.Workflow.Machine.LocalActivity.createReplay request with
      | .ok machine => pure machine
      | .error error => throw (.localActivity error)
    let store := {
      store with
      localActivities := store.localActivities.push {
        seq
        machine
        cancellationScope
        userMetadata
      }
      localActivityActivation := some { activation with created := true }
    }
    let store ← projectReplayLocalActivities store
    pure {
      store
      seq
    }
  else
    let machine ← match Temporal.Workflow.Machine.LocalActivity.createLive request with
      | .ok machine => pure machine
      | .error error => throw (.localActivity error)
    pure {
      store := {
        store with
        localActivities := store.localActivities.push {
          seq
          machine
          cancellationScope
          userMetadata
        }
        localActivityActivation := some { activation with created := true }
      }
      seq
    }

/--
Request cancellation of one retained Local Activity. A live request that has
not crossed the execution boundary produces synthetic-cancellation work. A
request already owned by the Worker produces one exact-sequence cancellation
control, with marker reservation determined by its cancellation policy. Replay
remembers cancellation action order without producing live work; a recorded
marker still wins, while a markerless request is canceled before redispatch at
the live frontier.
-/
def cancelLocalActivity
    (store : Store) (seq : Activation.OperationSeq) : Except Error Store := do
  let some index := localActivityIndexBySeq? store seq
    | throw (.missingOperation .localActivity seq)
  let some entry := store.localActivities[index]?
    | throw (.missingOperation .localActivity seq)
  let transition ← match Temporal.Workflow.Machine.LocalActivity.cancel
      entry.machine with
    | .ok transition => pure transition
    | .error error => throw (.localActivity error)
  pure {
    store with
    localActivities := store.localActivities.set! index {
      entry with machine := transition.machine
    }
    pendingLocalActivityCancellations :=
      if transition.cancellationQueued then
        store.pendingLocalActivityCancellations.push seq
      else
        store.pendingLocalActivityCancellations
    replayLocalActivityCancellations :=
      if transition.replayCancellationRemembered then
        store.replayLocalActivityCancellations.push seq
      else
        store.replayLocalActivityCancellations
    commandPlan :=
      if transition.cancellationMarkerReserved then
        store.commandPlan.push (.reservedLocalActivityCancellation seq)
      else
        store.commandPlan
  }

/-- Allocate an Activity and reserve its schedule position in API-call order. -/
private def createActivityUnbound
    (store : Store) (policy : Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation := do
  let (store, seq) := allocate store
  let machine ← match Activity.Machine.create seq policy attributes with
    | .ok machine => pure machine
    | .error error => throw (.activity error)
  pure {
    store := {
      store with
      activities := store.activities.push {
        machine := machine
        cancellationScope
        userMetadata
      }
      commandPlan := store.commandPlan.push (.activityStart seq)
    }
    seq := seq
  }

/-- Allocate a Timer and reserve its start position in API-call order. -/
private def createTimerUnbound
    (store : Store) (attributes : Command.StartTimerAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation := do
  if store.timers.any (fun entry => entry.timerId == attributes.timer_id) then
    throw (.duplicateStableId .timer attributes.timer_id)
  let (store, seq) := allocate store
  let machine ← match Timer.create seq attributes with
    | .ok machine => pure machine
    | .error error => throw (.timer error)
  pure {
    store := {
      store with
      timers := store.timers.push {
        machine := machine
        timerId := attributes.timer_id
        cancellationScope
        userMetadata
      }
      commandPlan := store.commandPlan.push (.timerStart seq)
    }
    seq := seq
  }

/-- Allocate a Child Workflow and reserve its start position. -/
private def createChildUnbound
    (store : Store) (attributes : Command.StartChildWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : Child.CancellationType :=
      .WAIT_CANCELLATION_COMPLETED)
    (userMetadata : Option Command.UserMetadata := none)
    (preserveControl : Bool := false) :
    Except Error Allocation := do
  if store.children.any (fun entry =>
      entry.workflowId == attributes.workflow_id) then
    throw (.duplicateStableId .child attributes.workflow_id)
  let (store, seq) := allocate store
  let attributes :=
    if preserveControl then attributes else normalizeChildAttributes seq attributes
  let machine ← match Child.create seq attributes cancellationType with
    | .ok machine => pure machine
    | .error error => throw (.child error)
  pure {
    store := {
      store with
      children := store.children.push {
        machine := machine
        workflowId := attributes.workflow_id
        cancellationScope
        userMetadata
      }
      commandPlan := store.commandPlan.push (.childStart seq)
    }
    seq := seq
  }

/-- Allocate a Nexus operation and reserve its schedule position. -/
private def createNexusUnbound
    (store : Store) (attributes : Command.ScheduleNexusOperationAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : Nexus.CancellationType :=
      .WAIT_CANCELLATION_COMPLETED)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation := do
  let (store, seq) := allocate store
  let machine ← match Nexus.create seq attributes cancellationType with
    | .ok machine => pure machine
    | .error error => throw (.nexus error)
  pure {
    store := {
      store with
      nexusOperations := store.nexusOperations.push {
        machine
        cancellationScope
        userMetadata
      }
      commandPlan := store.commandPlan.push (.nexusStart seq)
    }
    seq
  }

/-- Allocate an external Signal, assigning a deterministic control ID if absent. -/
private def createExternalSignalUnbound
    (store : Store)
    (attributes : Command.SignalExternalWorkflowAttributes)
    (cancellationScope : CancellationScope)
    (userMetadata : Option Command.UserMetadata) :
    Except Error Allocation := do
  let (store, seq) := allocate store
  let attributes := normalizeSignalAttributes seq attributes
  if store.externalSignals.any (fun entry =>
      entry.commandId == attributes.control) then
    throw (.duplicateStableId .externalSignal attributes.control)
  let machine ← match External.Signal.create seq attributes with
    | .ok machine => pure machine
    | .error error => throw (.external error)
  pure {
    store := {
      store with
      externalSignals := store.externalSignals.push {
        machine := machine
        commandId := attributes.control
        cancellationScope
        userMetadata
      }
      commandPlan := store.commandPlan.push (.externalSignal seq)
    }
    seq := seq
  }

private def addExternalCancelAt
    (store : Store)
    (seq : Activation.OperationSeq)
    (attributes : Command.RequestCancelExternalWorkflowAttributes)
    (resolutionOwner : CancelResolutionOwner) : Except Error Store := do
  let attributes := normalizeCancelAttributes seq attributes
  if store.externalCancels.any (fun entry =>
      entry.commandId == attributes.control) then
    throw (.duplicateStableId .externalCancel attributes.control)
  let machine ← match External.CancelRequest.create seq attributes with
    | .ok machine => pure machine
    | .error error => throw (.external error)
  pure {
    store with
    externalCancels := store.externalCancels.push {
      machine := machine
      commandId := attributes.control
      resolutionOwner := resolutionOwner
    }
    commandPlan := store.commandPlan.push (.externalCancel seq)
  }

private def addExternalCancel
    (store : Store)
    (attributes : Command.RequestCancelExternalWorkflowAttributes)
    (resolutionOwner : CancelResolutionOwner) : Except Error Allocation := do
  let (store, seq) := allocate store
  let store ← addExternalCancelAt store seq attributes resolutionOwner
  pure { store, seq }

/-- Allocate a user-visible external cancellation request. -/
def createExternalCancel
    (store : Store)
    (attributes : Command.RequestCancelExternalWorkflowAttributes) :
    Except Error Allocation :=
  addExternalCancel store attributes .workflow

private def absorbActivityStep
    (store : Store) (index : Nat) (entry : ActivityEntry)
    (step : Activity.Step) : Store :=
  let store := { store with
    activities := store.activities.set! index { entry with
      machine := step.machine
    }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def absorbTimerStep
    (store : Store) (index : Nat) (entry : TimerEntry)
    (step : Timer.Transition) : Store :=
  let store := { store with
    timers := store.timers.set! index { entry with machine := step.machine }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def absorbChildStep
    (store : Store) (index : Nat) (entry : ChildEntry)
    (step : Child.Transition) : Store :=
  let store := { store with
    children := store.children.set! index { entry with machine := step.machine }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def absorbNexusStep
    (store : Store) (index : Nat) (entry : NexusEntry)
    (step : Nexus.Transition) : Store :=
  let store := { store with
    nexusOperations := store.nexusOperations.set! index {
      entry with machine := step.machine
    }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def absorbSignalStep
    (store : Store) (index : Nat) (entry : SignalEntry)
    (step : External.Signal.Step) : Store :=
  let store := { store with
    externalSignals := store.externalSignals.set! index {
      entry with machine := step.machine
    }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

/-- Request cancellation of one retained Activity. -/
def cancelActivity
    (store : Store) (seq : Activation.OperationSeq)
    (details : Option Activation.Payloads := none) : Except Error Store := do
  let some index := activityIndexBySeq? store seq
    | throw (.missingOperation .activity seq)
  let some entry := store.activities[index]?
    | throw (.missingOperation .activity seq)
  let step ← match entry.machine.requestCancellation details with
    | .ok step => pure step
    | .error error => throw (.activity error)
  pure (absorbActivityStep store index entry step)

/-- Request cancellation of one retained Timer. -/
def cancelTimer
    (store : Store) (seq : Activation.OperationSeq) : Except Error Store := do
  let some index := timerIndexBySeq? store seq
    | throw (.missingOperation .timer seq)
  let some entry := store.timers[index]?
    | throw (.missingOperation .timer seq)
  let step ← match Timer.cancel entry.machine with
    | .ok step => pure step
    | .error error => throw (.timer error)
  pure (absorbTimerStep store index entry step)

private def addChildCancellationCommands
    (store : Store) (childSeq : Activation.OperationSeq)
    (commands : Array Command.Intent) : Except Error Store :=
  commands.foldlM (fun store command =>
    match command with
    | .requestCancelExternalWorkflow attributes =>
        addExternalCancelAt store childSeq attributes (.child childSeq)
    | _ => throw (.unexpectedComponentCommand .child)) store

/--
Request cancellation of a Child Workflow.  Its child-only external
cancellation command is represented by an internally routed External
CancelRequest machine so acknowledgment and failure events remain under exact
History custody without exposing a separate public operation.
-/
def cancelChild
    (store : Store) (seq : Activation.OperationSeq)
    (reason : String := "") : Except Error Store := do
  let some index := childIndexBySeq? store seq
    | throw (.missingOperation .child seq)
  let some entry := store.children[index]?
    | throw (.missingOperation .child seq)
  let step ← match Child.cancel entry.machine reason with
    | .ok step => pure step
    | .error error => throw (.child error)
  let store := { store with
    children := store.children.set! index { entry with machine := step.machine }
  }
  let store := enqueueJobs store step.jobs
  addChildCancellationCommands store seq step.commands

/-- Request cancellation of one retained Nexus operation. -/
def cancelNexus
    (store : Store) (seq : Activation.OperationSeq) : Except Error Store := do
  let some index := nexusIndexBySeq? store seq
    | throw (.missingOperation .nexus seq)
  let some entry := store.nexusOperations[index]?
    | throw (.missingOperation .nexus seq)
  let step ← match Nexus.cancel entry.machine with
    | .ok step => pure step
    | .error error => throw (.nexus error)
  pure (absorbNexusStep store index entry step)

/-- Cancel an external Signal while its command is still locally buffered. -/
def cancelExternalSignal
    (store : Store) (seq : Activation.OperationSeq) : Except Error Store := do
  let some index := signalIndexBySeq? store seq
    | throw (.missingOperation .externalSignal seq)
  let some entry := store.externalSignals[index]?
    | throw (.missingOperation .externalSignal seq)
  let step ← match External.Signal.cancel entry.machine with
    | .ok step => pure step
    | .error error => throw (.external error)
  pure (absorbSignalStep store index entry step)

/-- One root-cancellable operation in global allocation order. -/
private inductive CancellationTarget where
  | activity (seq : Activation.OperationSeq)
  | localActivity (seq : Activation.OperationSeq)
  | timer (seq : Activation.OperationSeq)
  | child (seq : Activation.OperationSeq)
  | nexus (seq : Activation.OperationSeq)
  | externalSignal (seq : Activation.OperationSeq)

namespace CancellationTarget

private def seq : CancellationTarget → Activation.OperationSeq
  | .activity seq | .localActivity seq | .timer seq | .child seq |
      .nexus seq | .externalSignal seq => seq

private def less (left right : CancellationTarget) : Bool :=
  left.seq.value < right.seq.value

end CancellationTarget

private def cancellationScopeMatches
    (selected actual : CancellationScope) : Bool :=
  match selected with
  | .inherit => actual.followsRoot
  | .detached => actual == .detached
  | .local selectedId _ =>
      match actual with
      | .local actualId _ => selectedId == actualId
      | _ => false

private def cancellationTargets
    (store : Store) (scope : CancellationScope) : List CancellationTarget :=
  let activities := store.activities.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.activity entry.machine.seq)
    else
      none
  let localActivities := store.localActivities.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.localActivity entry.seq)
    else
      none
  let timers := store.timers.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.timer entry.machine.seq)
    else
      none
  let children := store.children.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.child entry.machine.seq)
    else
      none
  let nexusOperations := store.nexusOperations.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.nexus entry.machine.seq)
    else
      none
  let signals := store.externalSignals.toList.filterMap fun entry =>
    if cancellationScopeMatches scope entry.cancellationScope then
      some (.externalSignal entry.machine.seq)
    else
      none
  (activities ++ localActivities ++ timers ++ children ++ nexusOperations ++
    signals).mergeSort CancellationTarget.less

private def cancelTarget
    (cancellation : Activation.WorkflowCancellation)
    (store : Store) : CancellationTarget → Except Error Store
  | .activity seq => do
      let some index := activityIndexBySeq? store seq
        | throw (.missingOperation .activity seq)
      let some entry := store.activities[index]?
        | throw (.missingOperation .activity seq)
      match entry.machine.state with
      | .commandPending | .scheduled (some _) | .started _ _ =>
          cancelActivity store seq
      | .scheduled none | .cancelRequested _ | .terminal _ => pure store
  | .localActivity seq => cancelLocalActivity store seq
  | .timer seq => cancelTimer store seq
  | .child seq => cancelChild store seq cancellation.reason
  | .nexus seq => cancelNexus store seq
  | .externalSignal seq => cancelExternalSignal store seq

/--
Cancel every operation which inherits the Workflow's root cancellation scope.
The global operation sequence determines transition and command order across
operation families. Detached operations and external cancellation requests are
left untouched.
-/
def cancelRootOperations
    (store : Store) (cancellation : Activation.WorkflowCancellation) :
    Except Error Store := do
  let cancellation := store.rootCancellation.getD cancellation
  let store := { store with rootCancellation := some cancellation }
  (cancellationTargets store .inherit).foldlM
    (cancelTarget cancellation) store

/-- Cancel every retained operation bound to one reusable local scope. -/
def cancelLocalScopeOperations
    (store : Store) (id : Nat)
    (cancellation : Activation.WorkflowCancellation) : Except Error Store := do
  if store.localCancellations.any (·.1 == id) then return store
  let store := {
    store with localCancellations := store.localCancellations ++ [(id, cancellation)]
  }
  (cancellationTargets store (.local id false)).foldlM
    (cancelTarget cancellation) store

private def bindCancellation
    (cancellationScope : CancellationScope)
    (allocation : Except Error Allocation) : Except Error Allocation := do
  let allocation ← allocation
  match cancellationScope with
  | .detached => pure allocation
  | .inherit =>
      match allocation.store.rootCancellation with
      | none => pure allocation
      | some cancellation => do
          let store ← cancelRootOperations allocation.store cancellation
          pure { allocation with store }
  | .local id inheritsRoot =>
      match allocation.store.localCancellations.find? (·.1 == id) with
      | none =>
          if inheritsRoot then
            match allocation.store.rootCancellation with
            | none => pure allocation
            | some cancellation => do
                let some target :=
                    (cancellationTargets allocation.store .inherit).find?
                      (fun target => target.seq == allocation.seq)
                  | throw (.missingCancellationTarget allocation.seq)
                let store ← cancelTarget cancellation allocation.store target
                pure { allocation with store }
          else pure allocation
      | some (_, cancellation) => do
          let some target :=
              (cancellationTargets allocation.store (.local id false)).find?
              (fun target => target.seq == allocation.seq)
            | throw (.missingCancellationTarget allocation.seq)
          let store ← cancelTarget cancellation allocation.store target
          pure { allocation with store }

/-- Allocate a Local Activity and bind it to the selected cancellation scope. -/
def createLocalActivity
    (store : Store)
    (request : Workflow.LocalActivity.Request)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createLocalActivityUnbound store request cancellationScope userMetadata

/-- Allocate an Activity and bind it to the selected cancellation scope. -/
def createActivity
    (store : Store) (policy : Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createActivityUnbound store policy attributes cancellationScope userMetadata

/-- Allocate a Timer and bind it to the selected cancellation scope. -/
def createTimer
    (store : Store) (attributes : Command.StartTimerAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createTimerUnbound store attributes cancellationScope userMetadata

/-- Allocate a Child Workflow and bind it to the selected cancellation scope. -/
def createChild
    (store : Store) (attributes : Command.StartChildWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : Child.CancellationType :=
      .WAIT_CANCELLATION_COMPLETED)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createChildUnbound store attributes cancellationScope cancellationType
      userMetadata

/--
Allocate a Child while preserving the deprecated `control` field exactly,
including an empty value used by current cross-SDK histories.
-/
def createChildPreservingControl
    (store : Store) (attributes : Command.StartChildWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : Child.CancellationType :=
      .WAIT_CANCELLATION_COMPLETED)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createChildUnbound store attributes cancellationScope cancellationType
      userMetadata true

/-- Allocate a Nexus operation and bind it to the selected cancellation scope. -/
def createNexus
    (store : Store) (attributes : Command.ScheduleNexusOperationAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : Nexus.CancellationType :=
      .WAIT_CANCELLATION_COMPLETED)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createNexusUnbound store attributes cancellationScope cancellationType
      userMetadata

/-- Allocate an external Signal and bind it to the selected cancellation scope. -/
def createExternalSignal
    (store : Store)
    (attributes : Command.SignalExternalWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (userMetadata : Option Command.UserMetadata := none) :
    Except Error Allocation :=
  bindCancellation cancellationScope <|
    createExternalSignalUnbound store attributes cancellationScope userMetadata

/-- Reserve one of the four language terminal intents in API-call order. -/
def selectTerminal
    (store : Store) (intent : Command.Intent) : Except Error Store := do
  unless terminalIsOpen store do throw .terminalAlreadyFinalized
  let some _ := Terminal.TerminalIntent.ofCommand? intent
    | throw .notTerminalIntent
  match Command.validate intent with
  | .ok () => pure ()
  | .error error => throw (.command error)
  pure { store with commandPlan := store.commandPlan.push (.ready intent) }

/--
Append a synchronous command that has no retained operation future.  Markers,
Search Attribute updates, and Memo updates still occupy their exact position
in the command plan, so replay observes their ordering relative to Activities,
Timers, children, external operations, and terminal commands.
-/
def emitImmediate
    (store : Store) (intent : Command.Intent) : Except Error Store := do
  match intent with
  | .withUserMetadata _ (.recordMarker _)
  | .withUserMetadata _ (.setPatchMarker _)
  | .withUserMetadata _ (.upsertSearchAttributes _)
  | .withUserMetadata _ (.modifyWorkflowProperties _) => pure ()
  | .recordMarker _ | .setPatchMarker _ | .upsertSearchAttributes _
  | .modifyWorkflowProperties _ => pure ()
  | _ => throw .notImmediateIntent
  match Command.validate intent with
  | .ok () => pure ()
  | .error error => throw (.command error)
  pure { store with commandPlan := store.commandPlan.push (.ready intent) }

/-- Insert a late durable command without moving a selected terminal from last. -/
private def insertBeforeTerminal
    (planned : PlannedCommand) : List PlannedCommand → List PlannedCommand
  | [] => [planned]
  | current :: rest =>
      match current with
      | .ready intent =>
          if (Terminal.TerminalIntent.ofCommand? intent).isSome then
            planned :: current :: rest
          else
            current :: insertBeforeTerminal planned rest
      | _ => current :: insertBeforeTerminal planned rest

private def fillReservedUpdateAcceptance?
    (protocolInstanceId : String) (planned : PlannedCommand)
    (commandPlan : Array PlannedCommand) : Option (Array PlannedCommand) := do
  let index ← findIndex? commandPlan
    (isReservedUpdateAcceptance protocolInstanceId)
  some (commandPlan.set! index planned)

private def fillReservedUpdateCompletion?
    (protocolInstanceId : String) (planned : PlannedCommand)
    (commandPlan : Array PlannedCommand) : Option (Array PlannedCommand) := do
  let index ← findIndex? commandPlan
    (isReservedUpdateCompletion protocolInstanceId)
  some (commandPlan.set! index planned)

private def fillReservedLocalActivityCancellation?
    (seq : Activation.OperationSeq) (planned : PlannedCommand)
    (commandPlan : Array PlannedCommand) : Option (Array PlannedCommand) := do
  let index ← findIndex? commandPlan
    (isReservedLocalActivityCancellation seq)
  some (commandPlan.set! index planned)

private def emitProtocolUsing
    (insert : PlannedCommand → Array PlannedCommand →
      Except Error (Array PlannedCommand))
    (store : Store) (effect : Command.ProtocolEffect) : Except Error Store := do
  if effect.envelope.id.isEmpty then
    throw (.command (.missingIdentity .protocolMessageId))
  unless Temporal.Identifiers.isSafeNonBlank effect.envelope.id do
    throw (.command (.invalidIdentity .protocolMessageId effect.envelope.id))
  if effect.envelope.protocol_instance_id.isEmpty then
    throw (.command (.missingIdentity .protocolInstanceId))
  unless Temporal.Identifiers.isSafeNonBlank
      effect.envelope.protocol_instance_id do
    throw (.command (.invalidIdentity .protocolInstanceId
      effect.envelope.protocol_instance_id))
  if store.outboundMessages.any (·.id == effect.envelope.id) then
    throw (.command (.invalidIdentity .protocolMessageId effect.envelope.id))
  let commandPlan ← match effect.intent with
    | none => pure store.commandPlan
    | some protocol =>
        unless protocol.attributes.message_id == effect.envelope.id do
          throw (.command (.invalidIdentity .protocolMessageId
            protocol.attributes.message_id))
        let expectedProtocolInstanceId := match protocol.expectedEvent with
          | .updateAccepted protocolInstanceId _ _ => protocolInstanceId
          | .updateCompleted updateId => updateId
        unless expectedProtocolInstanceId ==
            effect.envelope.protocol_instance_id do
          throw (.command (.invalidIdentity .protocolInstanceId
            expectedProtocolInstanceId))
        let intent := Command.Intent.protocolMessage protocol
        match Command.validate intent with
        | .error error => throw (.command error)
        | .ok () =>
            let planned := PlannedCommand.ready intent
            match protocol.expectedEvent with
            | .updateAccepted protocolInstanceId _ _ =>
                match fillReservedUpdateAcceptance? protocolInstanceId planned
                    store.commandPlan with
                | some filled => pure filled
                | none => insert planned store.commandPlan
            | .updateCompleted protocolInstanceId =>
                match fillReservedUpdateCompletion? protocolInstanceId planned
                    store.commandPlan with
                | some filled => pure filled
                | none => insert planned store.commandPlan
  pure {
    store with
    commandPlan
    outboundMessages := store.outboundMessages.push effect.envelope
  }

def emitProtocol
    (store : Store) (effect : Command.ProtocolEffect) : Except Error Store :=
  emitProtocolUsing (fun planned commandPlan =>
    pure <| insertBeforeTerminal planned commandPlan.toList |>.toArray)
    store effect

/-!
## Local Activity execution boundary
-/

/--
Number of Local Activities which still block Workflow Task completion. Once a
terminal command is selected, only a synthetic cancellation whose marker has
already reserved a command-plan position remains blocking; ordinary queued or
worker-owned execution is abandoned with the Workflow execution.
-/
def outstandingLocalActivityCount (store : Store) : Nat :=
  store.localActivities.foldl (fun count entry =>
    if Temporal.Workflow.Machine.LocalActivity.isResolved entry.machine ||
        (isTerminating store && !store.commandPlan.any
          (isReservedLocalActivityCancellation entry.seq)) then
      count
    else
      count + 1) 0

/--
Transfer every newly queued live operation to one external owner. Cancellations
are returned first in cancellation-action order, followed by body executions
in scheduling order. Entries already executing are never returned again, and
resolved entries remain retained for duplicate-completion diagnosis. Once a
terminal command is selected, only cancellation work backed by an existing
marker reservation is transferred; ordinary bodies and unreserved controls no
longer affect the closing execution.
-/
def drainLocalActivityWork (store : Store) : Except Error LocalActivityDrain := do
  let terminating := isTerminating store
  let pendingCancellations := store.pendingLocalActivityCancellations
  let store := { store with pendingLocalActivityCancellations := #[] }
  let (store, cancellationWork) ← pendingCancellations.foldlM
    (fun (current : Store × Array Workflow.LocalActivity.Work) seq => do
      if terminating && !current.1.commandPlan.any
          (isReservedLocalActivityCancellation seq) then
        return current
      let some index := localActivityIndexBySeq? current.1 seq
        | throw (.missingOperation .localActivity seq)
      let some entry := current.1.localActivities[index]?
        | throw (.missingOperation .localActivity seq)
      let transition ← match Temporal.Workflow.Machine.LocalActivity.drain
          entry.machine with
        | .ok transition => pure transition
        | .error error => throw (.localActivity error)
      let some work := transition.work
        | throw (.planStateMismatch .localActivity entry.seq)
      match work with
      | .execute _ => throw (.planStateMismatch .localActivity entry.seq)
      | .cancelBeforeStart _ | .cancelAfterStart _ =>
          let updated := { current.1 with
            localActivities := current.1.localActivities.set! index {
              entry with machine := transition.machine
            }
          }
          pure (updated, current.2.push work)) (store, #[])
  let (store, work) ← store.localActivities.foldlM
    (fun (current : Store × Array Workflow.LocalActivity.Work) entry => do
      if terminating || entry.machine.state != .queued then
        pure current
      else
        let transition ← match Temporal.Workflow.Machine.LocalActivity.drain
            entry.machine with
          | .ok transition => pure transition
          | .error error => throw (.localActivity error)
        let some work := transition.work
          | throw (.planStateMismatch .localActivity entry.seq)
        match work with
        | .cancelBeforeStart _ | .cancelAfterStart _ =>
            throw (.planStateMismatch .localActivity entry.seq)
        | .execute _ =>
            let some index := localActivityIndexBySeq? current.1 entry.seq
              | throw (.missingOperation .localActivity entry.seq)
            let updated := { current.1 with
              localActivities := current.1.localActivities.set! index {
                entry with machine := transition.machine
              }
            }
            pure (updated, current.2.push work)) (store, cancellationWork)
  pure { store, work }

private def completeOneLocalActivity
    (store : Store)
    (completion : Workflow.LocalActivity.Completion) : Except Error Store := do
  let some index := localActivityIndexByWireSeq? store completion.data.seq
    | throw (.localActivityCompletionMissing completion.data.seq)
  let some entry := store.localActivities[index]?
    | throw (.localActivityCompletionMissing completion.data.seq)
  let transition ← match Temporal.Workflow.Machine.LocalActivity.complete
      entry.machine completion with
    | .ok transition => pure transition
    | .error error => throw (.localActivity error)
  let some marker := transition.markerAttributes
    | throw (.planStateMismatch .localActivity entry.seq)
  let jobs ← localActivityJobs entry.seq transition
  let markerIntent := match entry.userMetadata with
    | none => Command.Intent.recordMarker marker
    | some metadata => .withUserMetadata metadata (.recordMarker marker)
  let planned := PlannedCommand.ready markerIntent
  let commandPlan ←
    if transition.cancellationMarkerReserved then
      match fillReservedLocalActivityCancellation? entry.seq planned
          store.commandPlan with
      | some commandPlan => pure commandPlan
      | none => throw (.unresolvedLocalActivityCancellationReservation entry.seq)
    else
      pure <| insertBeforeTerminal planned store.commandPlan.toList |>.toArray
  let store := {
    store with
    localActivities := store.localActivities.set! index {
      entry with machine := transition.machine
    }
    commandPlan
  }
  pure (enqueueJobs store jobs)

private def firstDuplicateCompletionSeq?
    (completions : Array Workflow.LocalActivity.Completion) : Option UInt32 :=
  let rec loop (seen : Array UInt32) : List Workflow.LocalActivity.Completion →
      Option UInt32
    | [] => none
    | completion :: rest =>
        if seen.contains completion.data.seq then
          some completion.data.seq
        else
          loop (seen.push completion.data.seq) rest
  loop #[] completions.toList

/--
Apply any unique subset of worker-owned completions in observed completion
order. Unmentioned executions remain owned and may be delivered by a later
call, including after a Workflow Task heartbeat checkpoint.
-/
def completeLocalActivitiesPartial
    (store : Store)
    (completions : Array Workflow.LocalActivity.Completion) : Except Error Store := do
  if let some seq := firstDuplicateCompletionSeq? completions then
    throw (.duplicateLocalActivityCompletion seq)
  completions.foldlM completeOneLocalActivity store

/--
Compatibility helper for callers which settle one complete execution batch.
Use `completeLocalActivitiesPartial` for streaming delivery.
-/
def completeLocalActivities
    (store : Store)
    (completions : Array Workflow.LocalActivity.Completion) : Except Error Store := do
  let outstanding := outstandingLocalActivityCount store
  unless completions.size == outstanding do
    throw (.localActivityOutstanding outstanding)
  completeLocalActivitiesPartial store completions

/--
Close one physical Workflow Task ledger while Local Activities remain
unresolved. Every marker attributed to this task must already be consumed, but
the retained machines deliberately survive for the replacement task.
-/
def checkpointLocalActivityActivation
    (store : Store) : Except Error LocalActivityFinish := do
  let some activation := store.localActivityActivation
    | throw .localActivityActivationNotOpen
  let remaining := activation.recorded.size - activation.nextRecorded
  unless remaining == 0 do
    throw (.localActivityReplayMarkersRemaining remaining)
  pure {
    store := { store with localActivityActivation := none }
    created := activation.created
    replayedEventIds :=
      if activation.replaying then
        activation.recorded.map Workflow.LocalActivity.Recorded.eventId
      else
        #[]
  }

/--
Close the current ledger after Workflow code and all required live executions
settle. Every replay marker must have been consumed. A terminal selection may
abandon unresolved Local Activities, except that a previously reserved
synthetic cancellation marker must be filled before closure.
-/
def finishLocalActivityActivation
    (store : Store) : Except Error LocalActivityFinish := do
  let some activation := store.localActivityActivation
    | throw .localActivityActivationNotOpen
  let remaining := activation.recorded.size - activation.nextRecorded
  unless remaining == 0 do
    throw (.localActivityReplayMarkersRemaining remaining)
  if activation.replaying && !isTerminating store then
    if let some entry := store.localActivities.find? fun entry =>
        entry.machine.state == .replayWaiting ||
          entry.machine.state == .replayCancellationWaiting then
      throw (.localActivityReplayMarkerMissing entry.seq)
  let outstanding := outstandingLocalActivityCount store
  unless outstanding == 0 do
    throw (.localActivityOutstanding outstanding)
  checkpointLocalActivityActivation store

/-!
## Deferred command-plan materialization
-/

private def attachUserMetadata
    (metadata : Option Command.UserMetadata)
    (commands : Array Command.Intent) : Array Command.Intent :=
  match metadata with
  | none => commands
  | some metadata => commands.map (.withUserMetadata metadata)

private def materializeActivity
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := activityIndexBySeq? store seq
    | throw (.missingOperation .activity seq)
  let some entry := store.activities[index]?
    | throw (.missingOperation .activity seq)
  match entry.machine.state with
  | .commandPending =>
      let step ← match entry.machine.sendSchedule with
        | .ok step => pure step
        | .error error => throw (.activity error)
      let store := { store with activities := store.activities.set! index {
        entry with machine := step.machine
      } }
      pure (enqueueJobs store step.jobs,
        attachUserMetadata entry.userMetadata step.commands)
  | .terminal none => pure (store, #[])
  | _ => throw (.planStateMismatch .activity seq)

private def materializeTimer
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := timerIndexBySeq? store seq
    | throw (.missingOperation .timer seq)
  let some entry := store.timers[index]?
    | throw (.missingOperation .timer seq)
  match entry.machine.state with
  | .created =>
      let step ← match Timer.prepareStart entry.machine with
        | .ok step => pure step
        | .error error => throw (.timer error)
      let store := { store with timers := store.timers.set! index {
        entry with machine := step.machine
      } }
      pure (enqueueJobs store step.jobs,
        attachUserMetadata entry.userMetadata step.commands)
  | .canceled => pure (store, #[])
  | _ => throw (.planStateMismatch .timer seq)

private def materializeChild
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := childIndexBySeq? store seq
    | throw (.missingOperation .child seq)
  let some entry := store.children[index]?
    | throw (.missingOperation .child seq)
  match entry.machine.state with
  | .created =>
      let step ← match Child.prepareStart entry.machine with
        | .ok step => pure step
        | .error error => throw (.child error)
      let store := { store with children := store.children.set! index {
        entry with machine := step.machine
      } }
      pure (enqueueJobs store step.jobs,
        attachUserMetadata entry.userMetadata step.commands)
  | .canceledBeforeStart => pure (store, #[])
  | _ => throw (.planStateMismatch .child seq)

private def materializeNexus
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := nexusIndexBySeq? store seq
    | throw (.missingOperation .nexus seq)
  let some entry := store.nexusOperations[index]?
    | throw (.missingOperation .nexus seq)
  match entry.machine.state with
  | .created =>
      let step ← match Nexus.prepareSchedule entry.machine with
        | .ok step => pure step
        | .error error => throw (.nexus error)
      let store := { store with
        nexusOperations := store.nexusOperations.set! index {
          entry with machine := step.machine
        }
      }
      pure (enqueueJobs store step.jobs,
        attachUserMetadata entry.userMetadata step.commands)
  | .canceledBeforeSchedule => pure (store, #[])
  | _ => throw (.planStateMismatch .nexus seq)

private def materializeSignal
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := signalIndexBySeq? store seq
    | throw (.missingOperation .externalSignal seq)
  let some entry := store.externalSignals[index]?
    | throw (.missingOperation .externalSignal seq)
  match entry.machine.state with
  | .created =>
      let step ← match External.Signal.prepare entry.machine with
        | .ok step => pure step
        | .error error => throw (.external error)
      let store := { store with
        externalSignals := store.externalSignals.set! index {
          entry with machine := step.machine
        }
      }
      pure (enqueueJobs store step.jobs,
        attachUserMetadata entry.userMetadata step.commands)
  | .canceled => pure (store, #[])
  | _ => throw (.planStateMismatch .externalSignal seq)

private def materializeCancel
    (store : Store) (seq : Activation.OperationSeq) :
    Except Error (Store × Array Command.Intent) := do
  let some index := cancelIndexBySeq? store seq
    | throw (.missingOperation .externalCancel seq)
  let some entry := store.externalCancels[index]?
    | throw (.missingOperation .externalCancel seq)
  match entry.machine.state with
  | .created =>
      let step ← match External.CancelRequest.prepare entry.machine with
        | .ok step => pure step
        | .error error => throw (.external error)
      let store := { store with
        externalCancels := store.externalCancels.set! index {
          entry with machine := step.machine
        }
      }
      pure (enqueueJobs store step.jobs, step.commands)
  | _ => throw (.planStateMismatch .externalCancel seq)

private def materializeOne
    (store : Store) : PlannedCommand →
    Except Error (Store × Array Command.Intent)
  | .activityStart seq => materializeActivity store seq
  | .timerStart seq => materializeTimer store seq
  | .childStart seq => materializeChild store seq
  | .nexusStart seq => materializeNexus store seq
  | .externalSignal seq => materializeSignal store seq
  | .externalCancel seq => materializeCancel store seq
  | .reservedLocalActivityCancellation seq =>
      throw (.unresolvedLocalActivityCancellationReservation seq)
  | .reservedUpdateAcceptance protocolInstanceId =>
      throw (.unresolvedUpdateAcceptanceReservation protocolInstanceId)
  | .reservedUpdateCompletion protocolInstanceId =>
      throw (.unresolvedUpdateCompletionReservation protocolInstanceId)
  | .ready intent => pure (store, #[intent])

private def materializeList
    (store : Store) (commands : Array Command.Intent) :
    List PlannedCommand → Except Error (Store × Array Command.Intent)
  | [] => pure (store, commands)
  | planned :: rest => do
      let (store, emitted) ← materializeOne store planned
      materializeList store (commands ++ emitted) rest

/-- Materialize the surviving plan exactly once, preserving API call order. -/
def finalizeCommands (store : Store) : Except Error Finalization := do
  let (store, commands) ← materializeList store #[] store.commandPlan.toList
  let terminal ← match store.terminal with
    | .open =>
        match Terminal.prepare commands with
        | .ok terminal => pure terminal
        | .error error => throw (.terminal error)
    | terminal =>
        if commands.isEmpty then pure terminal
        else throw .terminalAlreadyFinalized
  pure {
    store := {
      store with
      terminal := terminal
      commandPlan := #[]
      outboundMessages := #[]
    }
    commands := commands
    messages := store.outboundMessages
  }

/-- Drain all local and History-derived jobs without changing their order. -/
def drainJobs (store : Store) : JobDrain := {
  store := { store with pendingJobs := #[] }
  jobs := store.pendingJobs
}

/-!
## Ordered History routing
-/

private def beginEvent (store : Store) (event : Event) : Except Error Store := do
  let some eventId := Activation.EventId.ofInt64? event.event_id
    | throw (.invalidHistoryEventId event.event_id)
  if let some previous := store.lastHistoryEventId then
    unless previous.toInt64 < event.event_id do
      throw (.historyEventOutOfOrder previous.toInt64 event.event_id)
  pure { store with lastHistoryEventId := some eventId }

private def unroutable (event : Event) : Except Error α :=
  throw (.unroutableKnownMachineEvent event.event_id event.event_type.toInt32)

private def absorbActivityEvent
    (store : Store) (index : Nat) (entry : ActivityEntry)
    (step : Activity.Step) (scheduledEventId : Option Activation.EventId := none) :
    Store :=
  let entry := {
    entry with
    machine := step.machine
    scheduledEventId := scheduledEventId.orElse (fun _ => entry.scheduledEventId)
  }
  let store := { store with
    activities := store.activities.set! index entry
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def routeActivity
    (store : Store) (event : Event)
    (checkIdAndTypeIdentity : Bool) : Except Error Store := do
  if event.event_type == Temporal.Proto.eventActivityTaskScheduled then
    let some (.activity_task_scheduled_event_attributes attributes) :=
        event.attributes
      | unroutable event
    let some index := findIndex? store.activities (fun entry =>
        match entry.machine.state with
        | .scheduled none => true
        | _ => false)
      | unroutable event
    let some entry := store.activities[index]? | unroutable event
    let step ← match entry.machine.applyScheduled event.event_id attributes
        checkIdAndTypeIdentity with
      | .ok step => pure step
      | .error error => throw (.activity error)
    let some sourceEventId := Activation.EventId.ofInt64? event.event_id
      | throw (.invalidHistoryEventId event.event_id)
    let store := absorbActivityEvent store index entry step (some sourceEventId)
    if entry.cancellationScope == .inherit then
      match store.rootCancellation with
      | some _ => cancelActivity store entry.machine.seq
      | none => pure store
    else
      pure store
  else
    let scheduledEventId? := match event.event_type, event.attributes with
      | .EVENT_TYPE_ACTIVITY_TASK_STARTED,
          some (.activity_task_started_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | .EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
          some (.activity_task_completed_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | .EVENT_TYPE_ACTIVITY_TASK_FAILED,
          some (.activity_task_failed_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | .EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
          some (.activity_task_timed_out_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | .EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
          some (.activity_task_cancel_requested_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | .EVENT_TYPE_ACTIVITY_TASK_CANCELED,
          some (.activity_task_canceled_event_attributes attributes) =>
          some attributes.scheduled_event_id
      | _, _ => none
    let some scheduledEventId := scheduledEventId? | unroutable event
    let some index := findIndex? store.activities (fun entry =>
        entry.scheduledEventId.map (·.toInt64) == some scheduledEventId)
      | unroutable event
    let some entry := store.activities[index]? | unroutable event
    let step ← match event.event_type, event.attributes with
      | .EVENT_TYPE_ACTIVITY_TASK_STARTED,
          some (.activity_task_started_event_attributes attributes) =>
        match entry.machine.applyStarted event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | .EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
          some (.activity_task_completed_event_attributes attributes) =>
        match entry.machine.applyCompleted event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | .EVENT_TYPE_ACTIVITY_TASK_FAILED,
          some (.activity_task_failed_event_attributes attributes) =>
        match entry.machine.applyFailed event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | .EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
          some (.activity_task_timed_out_event_attributes attributes) =>
        match entry.machine.applyTimedOut event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | .EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED,
          some (.activity_task_cancel_requested_event_attributes attributes) =>
        match entry.machine.applyCancelRequested event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | .EVENT_TYPE_ACTIVITY_TASK_CANCELED,
          some (.activity_task_canceled_event_attributes attributes) =>
        match entry.machine.applyCanceled event.event_id attributes with
        | .ok step => pure step
        | .error error => throw (.activity error)
      | _, _ => unroutable event
    pure (absorbActivityEvent store index entry step)

private def absorbTimerEvent
    (store : Store) (index : Nat) (entry : TimerEntry)
    (step : Timer.Transition) (startedEventId : Option Activation.EventId := none) :
    Store :=
  let entry := {
    entry with
    machine := step.machine
    startedEventId := startedEventId.orElse (fun _ => entry.startedEventId)
  }
  let store := { store with
    timers := store.timers.set! index entry
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def routeTimer (store : Store) (event : Event) : Except Error Store := do
  let index? := match event.event_type, event.attributes with
    | .EVENT_TYPE_TIMER_STARTED,
        some (.timer_started_event_attributes attributes) =>
        findIndex? store.timers (fun (entry : TimerEntry) =>
          entry.timerId == attributes.timer_id)
    | .EVENT_TYPE_TIMER_FIRED,
        some (.timer_fired_event_attributes attributes) =>
        findIndex? store.timers (fun (entry : TimerEntry) =>
          entry.startedEventId.map Activation.EventId.toInt64 ==
            some attributes.started_event_id)
    | .EVENT_TYPE_TIMER_CANCELED,
        some (.timer_canceled_event_attributes attributes) =>
        findIndex? store.timers (fun (entry : TimerEntry) =>
          entry.startedEventId.map Activation.EventId.toInt64 ==
            some attributes.started_event_id)
    | _, _ => none
  let some index := index? | unroutable event
  let some entry := store.timers[index]? | unroutable event
  let step ← match Timer.applyEvent entry.machine event with
    | .ok step => pure step
    | .error error => throw (.timer error)
  let startedEventId :=
    if event.event_type == Temporal.Proto.eventTimerStarted then
      Activation.EventId.ofInt64? event.event_id
    else
      none
  pure (absorbTimerEvent store index entry step startedEventId)

private def absorbChildEvent
    (store : Store) (index : Nat) (entry : ChildEntry)
    (step : Child.Transition) : Store :=
  let store := { store with
    children := store.children.set! index { entry with machine := step.machine }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def routeChild
    (store : Store) (event : Event)
    (checkIdAndTypeIdentity : Bool) : Except Error Store := do
  let index? := match event.event_type, event.attributes with
    | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED,
        some (.start_child_workflow_execution_initiated_event_attributes
          attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.state == Child.State.startCommandPending)
    | .EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
        some (.start_child_workflow_execution_failed_event_attributes
          attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
        some (.child_workflow_execution_started_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
        some (.child_workflow_execution_completed_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
        some (.child_workflow_execution_failed_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
        some (.child_workflow_execution_timed_out_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
        some (.child_workflow_execution_canceled_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
        some (.child_workflow_execution_terminated_event_attributes attributes) =>
        findIndex? store.children (fun (entry : ChildEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | _, _ => none
  let some index := index? | unroutable event
  let some entry := store.children[index]? | unroutable event
  let step ← match Child.applyEvent entry.machine event
      checkIdAndTypeIdentity with
    | .ok step => pure step
    | .error error => throw (.child error)
  pure (absorbChildEvent store index entry step)

private def routeNexus (store : Store) (event : Event) : Except Error Store := do
  let index? := match event.event_type, event.attributes with
    | .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED,
        some (.nexus_operation_scheduled_event_attributes _) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.state == Nexus.State.scheduleCommandPending)
    | .EVENT_TYPE_NEXUS_OPERATION_STARTED,
        some (.nexus_operation_started_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
        some (.nexus_operation_completed_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_FAILED,
        some (.nexus_operation_failed_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_CANCELED,
        some (.nexus_operation_canceled_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
        some (.nexus_operation_timed_out_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED,
        some (.nexus_operation_cancel_requested_event_attributes attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
        some (.nexus_operation_cancel_request_completed_event_attributes
          attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
        some (.nexus_operation_cancel_request_failed_event_attributes
          attributes) =>
        findIndex? store.nexusOperations (fun (entry : NexusEntry) =>
          entry.machine.scheduledEventId.map Activation.EventId.toInt64 ==
            some attributes.scheduled_event_id)
    | _, _ => none
  let some index := index? | unroutable event
  let some entry := store.nexusOperations[index]? | unroutable event
  let step ← match Nexus.applyEvent entry.machine event with
    | .ok step => pure step
    | .error error => throw (Error.nexus error)
  let store := absorbNexusStep store index entry step
  if event.event_type ==
      _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED &&
      entry.cancellationScope == CancellationScope.inherit then
    match store.rootCancellation with
    | some _ => cancelNexus store entry.machine.seq
    | none => pure store
  else
    pure store

private def absorbSignalEvent
    (store : Store) (index : Nat) (entry : SignalEntry)
    (step : External.Signal.Step) : Store :=
  let store := { store with
    externalSignals := store.externalSignals.set! index {
      entry with machine := step.machine
    }
    commandPlan := appendReady store.commandPlan step.commands
  }
  enqueueJobs store step.jobs

private def routeExternalSignal
    (store : Store) (event : Event) : Except Error Store := do
  let index? := match event.event_type, event.attributes with
    | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        some (.signal_external_workflow_execution_initiated_event_attributes
          attributes) =>
        findIndex? store.externalSignals (fun (entry : SignalEntry) =>
          entry.commandId == attributes.control)
    | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
        some (.external_workflow_execution_signaled_event_attributes
          attributes) =>
        findIndex? store.externalSignals (fun (entry : SignalEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
        some (.signal_external_workflow_execution_failed_event_attributes
          attributes) =>
        findIndex? store.externalSignals (fun (entry : SignalEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | _, _ => none
  let some index := index? | unroutable event
  let some entry := store.externalSignals[index]? | unroutable event
  let step ← match External.Signal.applyEvent entry.machine event with
    | .ok step => pure step
    | .error error => throw (.external error)
  pure (absorbSignalEvent store index entry step)

private def absorbCancelEvent
    (store : Store) (index : Nat) (entry : CancelEntry)
    (step : External.CancelRequest.Step) : Except Error Store := do
  let store := { store with
    externalCancels := store.externalCancels.set! index {
      entry with machine := step.machine
    }
    commandPlan := appendReady store.commandPlan step.commands
  }
  match entry.resolutionOwner with
  | .workflow => pure (enqueueJobs store step.jobs)
  | .child childSeq =>
      if step.jobs.isEmpty then
        if step.machine.state == .initiated then
          pure store
        else
          throw (.unexpectedComponentJobs .child 0)
      else
        unless step.jobs.size == 1 do
          throw (.unexpectedComponentJobs .child step.jobs.size)
        let some job := step.jobs[0]?
          | throw (.unexpectedComponentJobs .child step.jobs.size)
        let resolution ← match job.variant with
          | .resolveExternalCancellation resolution => pure resolution
          | _ => throw (.unexpectedComponentJob .child)
        unless resolution.seq == childSeq do
          throw (.componentJobSequenceMismatch .child childSeq resolution.seq)
        let some childIndex := childIndexBySeq? store childSeq
          | throw (.missingOperation .child childSeq)
        let some childEntry := store.children[childIndex]?
          | throw (.missingOperation .child childSeq)
        let childStep ← match Child.applyCancellationRequestResolution
            childEntry.machine job.sourceEventId resolution.resolution with
          | .ok childStep => pure childStep
          | .error error => throw (.child error)
        pure (absorbChildEvent store childIndex childEntry childStep)

private def routeExternalCancel
    (store : Store) (event : Event) : Except Error Store := do
  let index? := match event.event_type, event.attributes with
    | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        some
          (.request_cancel_external_workflow_execution_initiated_event_attributes
            attributes) =>
        findIndex? store.externalCancels (fun (entry : CancelEntry) =>
          entry.commandId == attributes.control)
    | .EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        some (.external_workflow_execution_cancel_requested_event_attributes
          attributes) =>
        findIndex? store.externalCancels (fun (entry : CancelEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
        some
          (.request_cancel_external_workflow_execution_failed_event_attributes
            attributes) =>
        findIndex? store.externalCancels (fun (entry : CancelEntry) =>
          entry.machine.initiatedEventId.map Activation.EventId.toInt64 ==
            some attributes.initiated_event_id)
    | _, _ => none
  let some index := index? | unroutable event
  let some entry := store.externalCancels[index]? | unroutable event
  let step ← match External.CancelRequest.applyEvent entry.machine event with
    | .ok step => pure step
    | .error error => throw (.external error)
  absorbCancelEvent store index entry step

private def routeTerminal (store : Store) (event : Event) : Except Error Store := do
  let workflowTaskCompletedEventId ← match store.terminal with
    | .pending _ =>
        let some eventId := store.lastWorkflowTaskCompletedEventId
          | throw (.missingWorkflowTaskCompletion event.event_id)
        pure eventId.toInt64
    | .open | .closed _ =>
        pure (store.lastWorkflowTaskCompletedEventId.map (·.toInt64) |>.getD 0)
  let terminal ← match Terminal.applyEvent workflowTaskCompletedEventId
      store.terminal event with
    | .ok terminal => pure terminal
    | .error error => throw (.terminal error)
  pure { store with terminal := terminal }

private def isActivityEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventActivityTaskScheduled ||
    eventType == Temporal.Proto.eventActivityTaskStarted ||
    eventType == Temporal.Proto.eventActivityTaskCompleted ||
    eventType == Temporal.Proto.eventActivityTaskFailed ||
    eventType == Temporal.Proto.eventActivityTaskTimedOut ||
    eventType == Temporal.Proto.eventActivityTaskCancelRequested ||
    eventType == Temporal.Proto.eventActivityTaskCanceled

private def isTimerEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventTimerStarted ||
    eventType == Temporal.Proto.eventTimerFired ||
    eventType == Temporal.Proto.eventTimerCanceled

private def isChildEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventStartChildWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventStartChildWorkflowExecutionFailed ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionStarted ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionCompleted ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionFailed ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionTimedOut ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionCanceled ||
    eventType == Temporal.Proto.eventChildWorkflowExecutionTerminated

private def isNexusEvent (eventType : EventType) : Bool :=
  eventType == .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_STARTED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_FAILED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED ||
    eventType == .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED

private def isExternalSignalEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventExternalWorkflowExecutionSignaled ||
    eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionFailed

private def isExternalCancelEvent (eventType : EventType) : Bool :=
  eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventExternalWorkflowExecutionCancelRequested ||
    eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed

private def isTerminalEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
    eventType == Temporal.Proto.eventWorkflowExecutionFailed ||
    eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
    eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
    eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
    eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew

private def isStructuralEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventWorkflowTaskScheduled ||
    eventType == Temporal.Proto.eventWorkflowTaskStarted ||
    eventType == Temporal.Proto.eventWorkflowTaskFailed ||
    eventType == Temporal.Proto.eventWorkflowTaskTimedOut

private def isImmediateCommandEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventMarkerRecorded ||
    eventType == Temporal.Proto.eventUpsertWorkflowSearchAttributes ||
    eventType == Temporal.Proto.eventWorkflowPropertiesModified

private def isUpdateProtocolEvent (eventType : EventType) : Bool :=
  eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED

private def routeImmediateCommand
    (store : Store) (event : Event) : Except Error Store :=
  match event.event_type, event.attributes with
  | .EVENT_TYPE_MARKER_RECORDED,
      some (.marker_recorded_event_attributes _) => pure store
  | .EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      some (.upsert_workflow_search_attributes_event_attributes _) => pure store
  | .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED,
      some (.workflow_properties_modified_event_attributes _) => pure store
  | _, _ => unroutable event

private def isServerOwnedInformationalEvent (eventType : EventType) : Bool :=
  eventType == .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY ||
    eventType == .EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED ||
    eventType == .EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED

private def routeServerOwnedInformationalEvent
    (store : Store) (event : Event) : Except Error Store :=
  match event.event_type, event.attributes with
  | .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY,
      some (.workflow_properties_modified_externally_event_attributes _) =>
      pure store
  | .EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY,
      some (.activity_properties_modified_externally_event_attributes _) =>
      pure store
  | .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
      some (.workflow_execution_options_updated_event_attributes _) => pure store
  | .EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
      some (.workflow_execution_paused_event_attributes _) => pure store
  | .EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
      some (.workflow_execution_unpaused_event_attributes _) => pure store
  | .EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
      some (.workflow_execution_time_skipping_transitioned_event_attributes _) =>
      pure store
  | _, _ => unroutable event

private def applyOneEvent
    (store : Store) (event : Event)
    (checkIdAndTypeIdentity : Bool) : Except Error Store := do
  let store ← beginEvent store event
  let directJob? ← match EventJobs.fromEvent event with
    | .ok job => pure job
    | .error error => throw (.eventJobs error)
  if let some job := directJob? then
    pure (enqueueJobs store #[job])
  else if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
    let some eventId := Activation.EventId.ofInt64? event.event_id
      | throw (.invalidHistoryEventId event.event_id)
    pure { store with lastWorkflowTaskCompletedEventId := some eventId }
  else if isActivityEvent event.event_type then
    routeActivity store event checkIdAndTypeIdentity
  else if isTimerEvent event.event_type then
    routeTimer store event
  else if isChildEvent event.event_type then
    routeChild store event checkIdAndTypeIdentity
  else if isNexusEvent event.event_type then
    routeNexus store event
  else if isExternalSignalEvent event.event_type then
    routeExternalSignal store event
  else if isExternalCancelEvent event.event_type then
    routeExternalCancel store event
  else if isTerminalEvent event.event_type then
    routeTerminal store event
  else if isStructuralEvent event.event_type then
    pure store
  else if isImmediateCommandEvent event.event_type then
    routeImmediateCommand store event
  else if isUpdateProtocolEvent event.event_type then
    pure store
  else if isServerOwnedInformationalEvent event.event_type then
    routeServerOwnedInformationalEvent store event
  else if event.worker_may_ignore then
    pure store
  else
    throw (.unsupportedSemanticEvent event.event_id event.event_type.toInt32)

private def applyEventList
    (checkIdAndTypeIdentity : Bool)
    (store : Store) : List Event → Except Error Store
  | [] => pure store
  | event :: rest => do
      let store ← applyOneEvent store event checkIdAndTypeIdentity
      applyEventList checkIdAndTypeIdentity store rest

/-- Route an ordered History slice and enqueue its jobs in exact event order. -/
def applyEvents
    (store : Store) (events : Array Event)
    (checkIdAndTypeIdentity : Bool := true) : Except Error Store :=
  applyEventList checkIdAndTypeIdentity store events.toList

end Temporal.Workflow.Machine.Store
