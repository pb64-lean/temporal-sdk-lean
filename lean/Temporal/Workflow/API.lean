import Temporal.Payloads
import Temporal.Workflow.Deterministic
import Temporal.Workflow.SideEffect

namespace Temporal.Workflow

namespace Internal

/-!
The instruction language interpreted by `Scheduler`. Every fiber uses the same
encoded result envelope, which lets the scheduler remain untyped internally while
the public `Fiber` API restores the child result type through its codec.
-/
inductive RootTerminal where
  | cancel (attributes : Command.CancelWorkflowAttributes)
  | continueAsNew (attributes : Command.ContinueAsNewAttributes)

inductive ResultEnvelope where
  | value (payloads : Activation.Payloads)
  | terminal (terminal : RootTerminal)

inductive Program where
  | done (result : ResultEnvelope)
  | fail (failure : Activation.Failure)
  | abort (abort : Scheduler.DriverAbort)
  | rootTerminal (terminal : RootTerminal)
  | sideEffect
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error Program)
  | sideEffectAt
      (sequence : Nat)
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error Program)
  | patch
      (id : String) (deprecated : Bool)
      (resume : Bool → Program)
  | now (resume : Activation.WorkflowTimestamp → Program)
  | yieldNow (next : Program)
  | quiesce (next : Program)
  | allocateOperation
      (family : Scheduler.OperationFamily)
      (resume : Activation.OperationSeq → Program)
  | emit (action : Action.Action) (next : Program)
  | spawn (child : Program) (resume : Scheduler.FiberId → Program)
  | join
      (fiberId : Scheduler.FiberId)
      (resume : Scheduler.FiberExit ResultEnvelope → Program)
  | waitSignal
      (name : String)
      (resume : Activation.WorkflowSignal → Program)
  | waitCancellation
      (resume : Activation.WorkflowCancellation → Program)
  | waitActivity
      (seq : Activation.OperationSeq)
      (resume : Activation.ActivityResolution → Program)
  | waitTimer
      (seq : Activation.OperationSeq)
      (resume : Activation.TimerResolution → Program)
  | waitChildStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildStartResolution → Program)
  | waitChildResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildResolution → Program)
  | waitExternalSignal
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program)
  | waitExternalCancellation
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program)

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
    Scheduler.Driver Program Action.Action ResultEnvelope :=
  fun fiberId timestamp program =>
    match program with
    | .done result => .complete result
    | .fail failure => .fail failure
    | .abort abort => .abort abort
    | .rootTerminal terminal =>
        if fiberId == Scheduler.FiberId.root then
          .complete (.terminal terminal)
        else
          .abort (.nondeterminism
            s!"fiber {fiberId.value} attempted a root-only terminal operation")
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
    | .patch id deprecated resume =>
        .resolvePatch id (!context.replaying) fun resolution =>
          let next := resume resolution.enabled
          if resolution.firstInvocation && resolution.enabled &&
              (!context.replaying || resolution.notified) then
            .emit (.emitImmediate (.setPatchMarker { id, deprecated })) next
          else
            next
    | .now resume =>
        match timestamp with
        | some value => .yieldNow (resume value)
        | none => .fail unavailableTimeFailure
    | .yieldNow next => .yieldNow next
    | .quiesce next => .quiesce next
    | .allocateOperation family resume => .allocateOperation family resume
    | .emit action next => .emit action next
    | .spawn child resume => .spawn child resume
    | .join fiberId resume => .join fiberId resume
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
  run : (α → Internal.Program) → Internal.Program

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

/-- Cancel this Workflow execution. This terminal operation never resumes. -/
def cancel
    (attributes : Command.CancelWorkflowAttributes := {}) : Workflow α :=
  ⟨fun _next => .rootTerminal (.cancel attributes)⟩

/-- Continue this Workflow as a new execution. This terminal operation never resumes. -/
def continueAsNew
    (attributes : Command.ContinueAsNewAttributes) : Workflow α :=
  ⟨fun _next => .rootTerminal (.continueAsNew attributes)⟩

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

/--
Return whether this execution uses `id`.  A new execution records the
canonical patch marker and returns `true`; replay of history without that
marker returns `false`.  The first decision is memoized for the entire run.
-/
def patched (id : String) : Workflow Bool :=
  ⟨fun next => .patch id false next⟩

/--
Mark an established patch as safe to remove.  New executions record a
deprecated marker, while replay permits histories both with and without it.
The returned decision has the same memoized semantics as `patched`.
-/
def deprecatePatch (id : String) : Workflow Bool :=
  ⟨fun next => .patch id true next⟩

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

namespace Fiber

/-- A typed handle to a deterministic child fiber. -/
structure Handle (α : Type) where
  private mk ::
  id : Scheduler.FiberId
  codec : Payloads.Codec α

/-- The application-level result of joining a child fiber. -/
inductive Exit (α : Type) where
  | completed (value : α)
  | failed (failure : Activation.Failure)

/-- Spawn a child workflow and enqueue it deterministically. -/
def spawn (codec : Payloads.Codec α) (child : Workflow α) :
    Workflow (Handle α) :=
  ⟨fun next =>
    .spawn
      (child.run fun value => .done (.value (codec.encode value)))
      (fun id => next ⟨id, codec⟩)⟩

private def malformedResult
    (fiberId : Scheduler.FiberId) (error : Payloads.Error) : Internal.Program :=
  .abort (.malformedData
    s!"fiber {fiberId.value}: result data is invalid: {repr error}")

private def invalidTerminalResult
    (fiberId : Scheduler.FiberId) : Internal.Program :=
  .abort (.nondeterminism
    s!"fiber {fiberId.value} returned a root-only terminal result")

/-- Join a child fiber, preserving an application failure as a typed value. -/
def join (handle : Handle α) : Workflow (Exit α) :=
  ⟨fun next =>
    .join handle.id fun exit =>
      match exit with
      | .failed failure => next (.failed failure)
      | .completed (.value payloads) =>
          match handle.codec.decode payloads with
          | .ok value => next (.completed value)
          | .error error => malformedResult handle.id error
      | .completed (.terminal _) => invalidTerminalResult handle.id⟩

/-- Join a child fiber and propagate its application failure in this fiber. -/
def joinOrFail (handle : Handle α) : Workflow α := do
  match ← join handle with
  | .completed value => pure value
  | .failed failure => Workflow.fail failure

end Fiber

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
  | update (detail : String)
deriving Repr

abbrev QueryHandler :=
  Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
    Activation.WorkflowQuery →
    Except String Activation.QueryOutcome

abbrev UpdateHandlerResult := Deterministic.UpdateHandlerResult

/--
A synchronous Update handler over the settled deterministic Workflow snapshot.
Every invocation rejects or completes in the activation that delivered it.
Use `AsyncUpdateHandler` when accepted work needs to suspend.
-/
abbrev UpdateHandler :=
  Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
    Activation.WorkflowUpdate →
    Except String UpdateHandlerResult

abbrev UpdateValidation := Deterministic.AsyncUpdateValidation

/--
Validator and handler for an asynchronous Workflow Update. Validation runs
only for a live admission. The handler is reconstructed on both live execution
and replay, then runs in the deterministic scheduler with ordinary Workflow
effects.
-/
structure AsyncUpdateHandler where
  validate :
    Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Activation.WorkflowUpdate → Except String UpdateValidation :=
    fun _ _ => pure .accept
  handle :
    Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Activation.WorkflowUpdate →
        Except String (Workflow Activation.Payloads)

namespace AsyncUpdateHandler

/-- Encode the successful result of a typed asynchronous Update Workflow. -/
def resultWith
    (codec : Payloads.Codec α) (workflow : Workflow α) :
    Workflow Activation.Payloads := do
  pure (codec.encode (← workflow))

end AsyncUpdateHandler

/-!
A codec-backed workflow registration. The input codec decodes the workflow-start
arguments and the result codec constructs the workflow-completion command.
-/
structure Registered (Input Result : Type) where
  inputCodec : Payloads.Codec Input
  resultCodec : Payloads.Codec Result
  workflow : Input → Workflow Result
  query : Option QueryHandler := none
  update : Option UpdateHandler := none
  /-- Retained accept-now/complete-later handler; takes precedence over `update`. -/
  asyncUpdate : Option AsyncUpdateHandler := none
  sideEffectProvider : SideEffect.Provider := SideEffect.Provider.pure
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100

namespace Registered

def definition
    (registered : Registered Input Result) :
    Deterministic.Definition
      Internal.Program Internal.ResultEnvelope RegistrationError := {
  start := fun start => do
    let arguments := start.arguments.getD { payloads := #[] }
    let input ← registered.inputCodec.decode arguments
      |>.mapError RegistrationError.inputDecode
    pure ((registered.workflow input).run fun result =>
      .done (.value (registered.resultCodec.encode result)))
  driver := Internal.driver { provider := registered.sideEffectProvider }
  driverForActivation := some fun activation => Internal.driver {
    replaying := activation.metadata.replaying
    markers := activation.sideEffects
    provider := registered.sideEffectProvider
  }
  terminal := fun
    | .value payloads =>
        pure (.completeWorkflow { result := some payloads })
    | .terminal (.cancel attributes) =>
        pure (.cancelWorkflow attributes)
    | .terminal (.continueAsNew attributes) =>
        pure (.continueAsNew attributes)
  query := registered.query.map fun handler scheduler query =>
    handler scheduler query |>.mapError RegistrationError.query
  update := registered.update.map fun handler scheduler update =>
    handler scheduler update
      |>.mapError RegistrationError.update
  asyncUpdate := registered.asyncUpdate.map fun handler => {
    validate := fun scheduler update =>
      handler.validate scheduler update
        |>.mapError RegistrationError.update
    start := fun scheduler update => do
      let workflow ← handler.handle scheduler update
        |>.mapError RegistrationError.update
      pure {
        program := workflow.run fun payloads => .done (.value payloads)
        complete := fun
          | .value payloads => pure payloads
          | .terminal _ => throw <| Payloads.failureOf
              "Workflow Update returned a root-only terminal result"
      }
  }
  queryFailure := fun
    | .query detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow query failed: {repr error}"
    | .update detail => Payloads.failureOf detail
  updateFailure := fun
    | .update detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow update failed: {repr error}"
    | .query detail => Payloads.failureOf detail
  schedulerConfig := registered.schedulerConfig
  maxLocalTurns := registered.maxLocalTurns
}

def frontend
    (registered : Registered Input Result) :
    Engine.Frontend
      (Deterministic.State Internal.Program Internal.ResultEnvelope)
      (Deterministic.Error RegistrationError) :=
  registered.definition.frontend

end Registered

end Temporal.Workflow
