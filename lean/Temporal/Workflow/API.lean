import Temporal.Payloads
import Temporal.Workflow.Deterministic
import Temporal.Workflow.SideEffect

namespace Temporal.Workflow

namespace Internal

/-!
The instruction language interpreted by `Scheduler`. Public workflows are represented
in continuation-passing style below, so this result type is always the result of the
root workflow rather than the result of an individual operation.
-/
inductive Program (Result : Type) where
  | done (result : Result)
  | fail (failure : Activation.Failure)
  | sideEffect
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Result))
  | sideEffectAt
      (sequence : Nat)
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Result))
  | now (resume : Activation.WorkflowTimestamp → Program Result)
  | yieldNow (next : Program Result)
  | quiesce (next : Program Result)
  | allocateOperation
      (family : Scheduler.OperationFamily)
      (resume : Activation.OperationSeq → Program Result)
  | emit (action : Action.Action) (next : Program Result)
  | waitSignal
      (name : String)
      (resume : Activation.WorkflowSignal → Program Result)
  | waitCancellation
      (resume : Activation.WorkflowCancellation → Program Result)
  | waitActivity
      (seq : Activation.OperationSeq)
      (resume : Activation.ActivityResolution → Program Result)
  | waitTimer
      (seq : Activation.OperationSeq)
      (resume : Activation.TimerResolution → Program Result)
  | waitChildStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildStartResolution → Program Result)
  | waitChildResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildResolution → Program Result)
  | waitExternalSignal
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program Result)
  | waitExternalCancellation
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program Result)

private def unavailableTimeFailure : Activation.Failure := {
  «message» := "workflow time is unavailable"
}

structure Context where
  replaying : Bool := false
  markers : Array Activation.SideEffectMarker := #[]
  provider : SideEffect.Provider := SideEffect.Provider.pure

private def recordedMarker?
    (markers : Array Activation.SideEffectMarker)
    (sequence : Nat) : Option Activation.SideEffectMarker :=
  markers.find? fun marker => marker.sequence == sequence

def driver
    (context : Context) :
    Scheduler.Driver (Program Result) Action.Action Result :=
  fun _fiberId timestamp program =>
    match program with
    | .done result => .complete result
    | .fail failure => .fail failure
    | .sideEffect snapshot resume =>
        .allocateSideEffect fun sequence =>
          .sideEffectAt sequence snapshot resume
    | .sideEffectAt sequence snapshot resume =>
        if context.replaying then
          match recordedMarker? context.markers sequence with
          | none =>
              .abort (.nondeterminism
                s!"side effect {sequence}: recorded marker is missing")
          | some marker =>
              match resume marker.value with
              | .error error =>
                  .abort (.malformedData
                    s!"side effect {sequence}: recorded data is invalid: {repr error}")
              | .ok next =>
                  .emit (.emitImmediate (.recordMarker
                    (SideEffect.markerAttributes marker.value)))
                    next
        else
          match context.provider.capture sequence snapshot with
          | .error detail =>
              .abort (.handlerFailure
                s!"side effect {sequence}: capture provider failed: {detail}")
          | .ok payloads =>
              match resume payloads with
              | .error error =>
                  .abort (.malformedData
                    s!"side effect {sequence}: captured data is invalid: {repr error}")
              | .ok next =>
                  .emit (.emitImmediate (.recordMarker
                    (SideEffect.markerAttributes payloads))) next
    | .now resume =>
        match timestamp with
        | some value => .yieldNow (resume value)
        | none => .fail unavailableTimeFailure
    | .yieldNow next => .yieldNow next
    | .quiesce next => .quiesce next
    | .allocateOperation family resume => .allocateOperation family resume
    | .emit action next => .emit action next
    | .waitSignal name resume => .waitSignal name resume
    | .waitCancellation resume => .waitCancellation resume
    | .waitActivity seq resume => .waitActivity seq resume
    | .waitTimer seq resume => .waitTimer seq resume
    | .waitChildStart seq resume => .waitChildStart seq resume
    | .waitChildResult seq resume => .waitChildResult seq resume
    | .waitExternalSignal seq resume => .waitExternalSignal seq resume
    | .waitExternalCancellation seq resume => .waitExternalCancellation seq resume

end Internal

/-!
A deterministic workflow computation. Effects are suspended in an internal program
and interpreted only by the workflow scheduler.
-/
structure Workflow (α : Type) where
  private mk ::
  run : {Result : Type} → (α → Internal.Program Result) → Internal.Program Result

namespace Workflow

def pure (value : α) : Workflow α :=
  ⟨fun next => next value⟩

def bind (workflow : Workflow α) (next : α → Workflow β) : Workflow β :=
  ⟨fun done => workflow.run fun value => (next value).run done⟩

instance : Monad Workflow where
  pure := pure
  bind := bind

def now : Workflow Activation.WorkflowTimestamp :=
  ⟨fun next => .now next⟩

def yieldNow : Workflow Unit :=
  ⟨fun next => .yieldNow (next ())⟩

def quiesce : Workflow Unit :=
  ⟨fun next => .quiesce (next ())⟩

def waitSignal (name : String) : Workflow Activation.WorkflowSignal :=
  ⟨fun next => .waitSignal name next⟩

def waitCancellation : Workflow Activation.WorkflowCancellation :=
  ⟨fun next => .waitCancellation next⟩

def fail (failure : Activation.Failure) : Workflow α :=
  ⟨fun _next => .fail failure⟩

def failMessage (detail : String) : Workflow α :=
  fail { «message» := detail }

/--
Lazily snapshot one pure value into durable `SideEffect` marker data. The
default provider evaluates `snapshot` exactly once during current execution.
It cannot perform IO; replay decodes the recorded value without invoking the
snapshot or the provider.
-/
def sideEffect
    (codec : Payloads.Codec α) (snapshot : Unit → α) : Workflow α :=
  ⟨fun next => .sideEffect
    (fun _ => codec.encode (snapshot ()))
    (fun payloads => (codec.decode payloads).map next)⟩

def recordMarker (attributes : Command.RecordMarkerAttributes) : Workflow Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.recordMarker attributes)) (next ())⟩

def upsertSearchAttributes
    (attributes : Command.UpsertSearchAttributes) : Workflow Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.upsertSearchAttributes attributes)) (next ())⟩

def modifyProperties
    (attributes : Command.ModifyWorkflowPropertiesAttributes) : Workflow Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.modifyWorkflowProperties attributes)) (next ())⟩

end Workflow

namespace Timer

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def start (attributes : Command.StartTimerAttributes) : Workflow Handle :=
  ⟨fun next =>
    .allocateOperation .timer fun seq =>
      .emit (.createTimer seq attributes) (next ⟨seq⟩)⟩

def cancel (handle : Handle) : Workflow Unit :=
  ⟨fun next => .emit (.cancelTimer handle.seq) (next ())⟩

def await (handle : Handle) : Workflow Activation.TimerResolution :=
  ⟨fun next => .waitTimer handle.seq next⟩

def sleep (attributes : Command.StartTimerAttributes) : Workflow Activation.TimerResolution := do
  let handle ← start attributes
  await handle

end Timer

namespace Activity

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def start
    (cancellationPolicy : Machine.Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes) : Workflow Handle :=
  ⟨fun next =>
    .allocateOperation .activity fun seq =>
      .emit (.createActivity seq cancellationPolicy attributes) (next ⟨seq⟩)⟩

def cancel
    (handle : Handle)
    (details : Option Activation.Payloads := none) : Workflow Unit :=
  ⟨fun next => .emit (.cancelActivity handle.seq details) (next ())⟩

def await (handle : Handle) : Workflow Activation.ActivityResolution :=
  ⟨fun next => .waitActivity handle.seq next⟩

def execute
    (cancellationPolicy : Machine.Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes) : Workflow Activation.ActivityResolution := do
  let handle ← start cancellationPolicy attributes
  await handle

end Activity

namespace Child

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def start (attributes : Command.StartChildWorkflowAttributes) : Workflow Handle :=
  ⟨fun next =>
    .allocateOperation .child fun seq =>
      .emit (.createChild seq attributes) (next ⟨seq⟩)⟩

def cancel
    (handle : Handle)
    (reason : String := "")
    (details : Option Activation.Payloads := none) : Workflow Unit :=
  ⟨fun next => .emit (.cancelChild handle.seq reason details) (next ())⟩

def awaitStarted (handle : Handle) : Workflow Activation.ChildStartResolution :=
  ⟨fun next => .waitChildStart handle.seq next⟩

def awaitResult (handle : Handle) : Workflow Activation.ChildResolution :=
  ⟨fun next => .waitChildResult handle.seq next⟩

end Child

namespace External

structure SignalHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

structure CancellationHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def signal (attributes : Command.SignalExternalWorkflowAttributes) : Workflow SignalHandle :=
  ⟨fun next =>
    .allocateOperation .externalSignal fun seq =>
      .emit (.createExternalSignal seq attributes) (next ⟨seq⟩)⟩

def cancelSignal (handle : SignalHandle) : Workflow Unit :=
  ⟨fun next => .emit (.cancelExternalSignal handle.seq) (next ())⟩

def awaitSignal (handle : SignalHandle) : Workflow Activation.ExternalResolution :=
  ⟨fun next => .waitExternalSignal handle.seq next⟩

def requestCancellation
    (attributes : Command.RequestCancelExternalWorkflowAttributes) : Workflow CancellationHandle :=
  ⟨fun next =>
    .allocateOperation .externalCancellation fun seq =>
      .emit (.createExternalCancellation seq attributes) (next ⟨seq⟩)⟩

def awaitCancellation
    (handle : CancellationHandle) : Workflow Activation.ExternalResolution :=
  ⟨fun next => .waitExternalCancellation handle.seq next⟩

end External

inductive RegistrationError where
  | inputDecode (error : Payloads.Error)
  | query (detail : String)
deriving Repr

abbrev QueryHandler (Result : Type) :=
  Scheduler.Scheduler (Internal.Program Result) Result →
    Activation.WorkflowQuery →
    Except String Activation.QueryOutcome

/-!
A codec-backed workflow registration. The input codec decodes the workflow-start
arguments and the result codec constructs the workflow-completion command.
-/
structure Registered (Input Result : Type) where
  inputCodec : Payloads.Codec Input
  resultCodec : Payloads.Codec Result
  workflow : Input → Workflow Result
  query : Option (QueryHandler Result) := none
  sideEffectProvider : SideEffect.Provider := SideEffect.Provider.pure
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100

namespace Registered

def definition
    (registered : Registered Input Result) :
    Deterministic.Definition (Internal.Program Result) Result RegistrationError := {
  start := fun start => do
    let arguments := start.arguments.getD { payloads := #[] }
    let input ← registered.inputCodec.decode arguments
      |>.mapError RegistrationError.inputDecode
    pure ((registered.workflow input).run .done)
  driver := Internal.driver { provider := registered.sideEffectProvider }
  driverForActivation := some fun activation => Internal.driver {
    replaying := activation.metadata.replaying
    markers := activation.sideEffects
    provider := registered.sideEffectProvider
  }
  terminal := fun result =>
    pure (.completeWorkflow {
      result := some (registered.resultCodec.encode result)
    })
  query := registered.query.map fun handler scheduler query =>
    handler scheduler query |>.mapError RegistrationError.query
  queryFailure := fun
    | .query detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow query failed: {repr error}"
  schedulerConfig := registered.schedulerConfig
  maxLocalTurns := registered.maxLocalTurns
}

def frontend
    (registered : Registered Input Result) :
    Engine.Frontend
      (Deterministic.State (Internal.Program Result) Result)
      (Deterministic.Error RegistrationError) :=
  registered.definition.frontend

end Registered

end Temporal.Workflow
