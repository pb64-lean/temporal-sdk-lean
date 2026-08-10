import Temporal.Activity
import Temporal.Payloads
import Temporal.Workflow.CancellationScope
import Temporal.Workflow.Deterministic
import Temporal.Workflow.ProtoReplay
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

inductive Program (Shared : Type := Unit) where
  | done (result : ResultEnvelope)
  | fail (failure : Activation.Failure)
  | abort (abort : Scheduler.DriverAbort)
  | rootTerminal (terminal : RootTerminal)
  | sideEffect
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | sideEffectAt
      (sequence : Nat)
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | patch
      (id : String) (deprecated : Bool)
      (resume : Bool → Program Shared)
  | now (resume : Activation.WorkflowTimestamp → Program Shared)
  | yieldNow (next : Program Shared)
  | quiesce (next : Program Shared)
  | modifyState
      (transition : Shared → Shared × Program Shared)
  | allocateOperation
      (family : Scheduler.OperationFamily)
      (resume : Activation.OperationSeq → Program Shared)
  | emit (action : Action.Action) (next : Program Shared)
  | spawn
      (child : Program Shared)
      (resume : Scheduler.FiberId → Program Shared)
  | join
      (fiberId : Scheduler.FiberId)
      (resume : Scheduler.FiberExit ResultEnvelope → Program Shared)
  | waitSignal
      (name : String)
      (resume : Activation.WorkflowSignal → Program Shared)
  | waitCancellation
      (resume : Activation.WorkflowCancellation → Program Shared)
  | waitActivity
      (seq : Activation.OperationSeq)
      (resume : Activation.ActivityResolution → Program Shared)
  | waitLocalActivity
      (seq : Activation.OperationSeq)
      (resume : Activation.LocalActivityResolution → Program Shared)
  | waitTimer
      (seq : Activation.OperationSeq)
      (resume : Activation.TimerResolution → Program Shared)
  | waitChildStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildStartResolution → Program Shared)
  | waitChildResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildResolution → Program Shared)
  | waitNexusStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveNexusStart → Program Shared)
  | waitNexusResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveNexus → Program Shared)
  | waitExternalSignal
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program Shared)
  | waitExternalCancellation
      (seq : Activation.OperationSeq)
      (resume : Activation.ExternalResolution → Program Shared)

/-- Explicit name for a typed-state internal program. -/
abbrev StatefulProgram (Shared : Type) := Program Shared

private def unavailableTimeFailure : Activation.Failure := {
  «message» := "workflow time is unavailable"
}

structure Context where
  replaying : Bool := false
  markers : Array Activation.SideEffectMarker := #[]
  provider : SideEffect.Provider := SideEffect.Provider.pure
  workflowTaskQueue : String := ""

private def inheritActivityTaskQueue
    (workflowTaskQueue : String) : Action.Action → Action.Action
  | .createActivity seq policy attributes cancellationScope =>
      if attributes.task_queue.isNone && !workflowTaskQueue.isEmpty then
        .createActivity seq policy {
          attributes with
          task_queue := some {
            name := workflowTaskQueue
            kind := Temporal.Proto.taskQueueKindNormal
          }
        } cancellationScope
      else
        .createActivity seq policy attributes cancellationScope
  | action => action

private def recordedMarker?
    (markers : Array Activation.SideEffectMarker)
    (sequence : Nat) : Option Activation.SideEffectMarker :=
  markers.find? fun marker => marker.sequence == sequence

def statefulDriver
    (context : Context) :
    Scheduler.StatefulDriver
      (StatefulProgram Shared) Action.Action ResultEnvelope Shared :=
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
    | .modifyState transition => .modifyState transition
    | .allocateOperation family resume => .allocateOperation family resume
    | .emit action next =>
        .emit (inheritActivityTaskQueue context.workflowTaskQueue action) next
    | .spawn child resume => .spawn child resume
    | .join fiberId resume => .join fiberId resume
    | .waitSignal name resume => .waitSignal name resume
    | .waitCancellation resume => .waitCancellation resume
    | .waitActivity seq resume => .waitActivity seq resume
    | .waitLocalActivity seq resume => .waitLocalActivity seq resume
    | .waitTimer seq resume => .waitTimer seq resume
    | .waitChildStart seq resume => .waitChildStart seq resume
    | .waitChildResult seq resume => .waitChildResult seq resume
    | .waitNexusStart seq resume => .waitNexusStart seq resume
    | .waitNexusResult seq resume => .waitNexusResult seq resume
    | .waitExternalSignal seq resume => .waitExternalSignal seq resume
    | .waitExternalCancellation seq resume => .waitExternalCancellation seq resume

/-- Stateless compatibility driver. -/
def driver
    (context : Context) :
    Scheduler.Driver Program Action.Action ResultEnvelope :=
  fun fiberId workflowTime program =>
    (statefulDriver context fiberId workflowTime program).toStateless

end Internal

/-!
A deterministic workflow computation. Effects are suspended in an internal program
and interpreted only by the workflow scheduler.
-/
structure StatefulWorkflow (Shared α : Type) where
  private mk ::
  run :
    (α → Internal.StatefulProgram Shared) → Internal.StatefulProgram Shared

/-- A deterministic Workflow without explicit application state. -/
abbrev Workflow (α : Type) := StatefulWorkflow Unit α

namespace Workflow

/-- Compatibility spelling for the original stateless program projection. -/
abbrev run (workflow : Workflow α) := StatefulWorkflow.run workflow

def pure (value : α) : StatefulWorkflow Shared α :=
  ⟨fun next => next value⟩

def bind
    (workflow : StatefulWorkflow Shared α)
    (next : α → StatefulWorkflow Shared β) : StatefulWorkflow Shared β :=
  ⟨fun done => workflow.run fun value => (next value).run done⟩

instance : Monad (StatefulWorkflow Shared) where
  pure := pure
  bind := bind

/-- Preserve typeclass lookup through the default stateless type spelling. -/
instance (priority := high) : Monad Workflow where
  pure := pure
  bind := bind

def now : StatefulWorkflow Shared Activation.WorkflowTimestamp :=
  ⟨fun next => .now next⟩

def yieldNow : StatefulWorkflow Shared Unit :=
  ⟨fun next => .yieldNow (next ())⟩

def quiesce : StatefulWorkflow Shared Unit :=
  ⟨fun next => .quiesce (next ())⟩

def waitSignal
    (name : String) : StatefulWorkflow Shared Activation.WorkflowSignal :=
  ⟨fun next => .waitSignal name next⟩

def waitCancellation :
    StatefulWorkflow Shared Activation.WorkflowCancellation :=
  ⟨fun next => .waitCancellation next⟩

def fail (failure : Activation.Failure) : StatefulWorkflow Shared α :=
  ⟨fun _next => .fail failure⟩

def failMessage (detail : String) : StatefulWorkflow Shared α :=
  fail { «message» := detail }

/-- Cancel this Workflow execution. This terminal operation never resumes. -/
def cancel
    (attributes : Command.CancelWorkflowAttributes := {}) :
    StatefulWorkflow Shared α :=
  ⟨fun _next => .rootTerminal (.cancel attributes)⟩

/-- Continue this Workflow as a new execution. This terminal operation never resumes. -/
def continueAsNew
    (attributes : Command.ContinueAsNewAttributes) :
    StatefulWorkflow Shared α :=
  ⟨fun _next => .rootTerminal (.continueAsNew attributes)⟩

/--
Lazily snapshot one pure value into durable `SideEffect` marker data. The
default provider evaluates `snapshot` exactly once during current execution.
It cannot perform IO; replay decodes the recorded value without invoking the
snapshot or the provider.
-/
def sideEffect
    (codec : Payloads.Codec α) (snapshot : Unit → α) :
    StatefulWorkflow Shared α :=
  ⟨fun next => .sideEffect
    (fun _ => codec.encode (snapshot ()))
    (fun payloads => (codec.decode payloads).map next)⟩

/--
Return whether this execution uses `id`.  A new execution records the
canonical patch marker and returns `true`; replay of history without that
marker returns `false`.  The first decision is memoized for the entire run.
-/
def patched (id : String) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .patch id false next⟩

/--
Mark an established patch as safe to remove.  New executions record a
deprecated marker, while replay permits histories both with and without it.
The returned decision has the same memoized semantics as `patched`.
-/
def deprecatePatch (id : String) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .patch id true next⟩

def recordMarker (attributes : Command.RecordMarkerAttributes) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.recordMarker attributes)) (next ())⟩

def upsertSearchAttributes
    (attributes : Command.UpsertSearchAttributes) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.upsertSearchAttributes attributes)) (next ())⟩

def modifyProperties
    (attributes : Command.ModifyWorkflowPropertiesAttributes) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.modifyWorkflowProperties attributes)) (next ())⟩

end Workflow

/-!
Typed application state is an instruction in the deterministic scheduler, not
a host-language reference. Each transition is one scheduler step, so reads and
writes are replay-safe and atomic with respect to Workflow fibers.
-/
namespace WorkflowState

def get : StatefulWorkflow Shared Shared :=
  ⟨fun next => .modifyState fun shared => (shared, next shared)⟩

def set (replacement : Shared) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .modifyState fun _ => (replacement, next ())⟩

def modify (transition : Shared → Shared) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .modifyState fun shared =>
    (transition shared, next ())⟩

/-- Atomically replace the state and return a value derived from its old value. -/
def modifyGet
    (transition : Shared → Shared × α) : StatefulWorkflow Shared α :=
  ⟨fun next => .modifyState fun shared =>
    let (replacement, value) := transition shared
    (replacement, next value)⟩

end WorkflowState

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
def spawn
    (codec : Payloads.Codec α) (child : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared (Handle α) :=
  ⟨fun next =>
    .spawn
      (child.run fun value => .done (.value (codec.encode value)))
      (fun id => next ⟨id, codec⟩)⟩

private def malformedResult
    (fiberId : Scheduler.FiberId) (error : Payloads.Error) :
    Internal.StatefulProgram Shared :=
  .abort (.malformedData
    s!"fiber {fiberId.value}: result data is invalid: {repr error}")

private def invalidTerminalResult
    (fiberId : Scheduler.FiberId) : Internal.StatefulProgram Shared :=
  .abort (.nondeterminism
    s!"fiber {fiberId.value} returned a root-only terminal result")

/-- Join a child fiber, preserving an application failure as a typed value. -/
def join (handle : Handle α) : StatefulWorkflow Shared (Exit α) :=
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
def joinOrFail (handle : Handle α) : StatefulWorkflow Shared α := do
  match ← join handle with
  | .completed value => pure value
  | .failed failure => Workflow.fail failure

end Fiber

namespace Timer

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def start
    (attributes : Command.StartTimerAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  ⟨fun next =>
    .allocateOperation .timer fun seq =>
      .emit (.createTimer seq attributes cancellationScope) (next ⟨seq⟩)⟩

def cancel (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelTimer handle.seq) (next ())⟩

def await (handle : Handle) :
    StatefulWorkflow Shared Activation.TimerResolution :=
  ⟨fun next => .waitTimer handle.seq next⟩

def sleep
    (attributes : Command.StartTimerAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.TimerResolution := do
  let handle ← start attributes cancellationScope
  await handle

end Timer

namespace Activity

abbrev Duration := _root_.google.protobuf.Duration
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev Priority := _root_.temporal.api.common.v1.Priority

/--
The required close-timeout portion of an Activity schedule. Temporal requires
at least one of schedule-to-close and start-to-close; this type makes an
invalid empty choice unrepresentable. Execution also rejects zero, negative,
or non-canonical protobuf durations before allocating the operation.
-/
inductive CloseTimeouts where
  | scheduleToClose (timeout : Duration)
  | startToClose (timeout : Duration)
  | both (scheduleToClose startToClose : Duration)

/-- Workflow-side policy for one server Activity invocation. -/
structure Options where
  closeTimeouts : CloseTimeouts
  activityId : String := ""
  taskQueue : Option String := none
  header : Option Activation.Header := none
  scheduleToStartTimeout : Option Duration := none
  heartbeatTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  requestEagerExecution : Bool := true
  useWorkflowBuildId : Bool := false
  priority : Option Priority := none
  cancellationPolicy : Machine.Activity.CancellationPolicy := .TRY_CANCEL
  cancellationScope : CancellationScope := .inherit

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def start
    (cancellationPolicy : Machine.Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  ⟨fun next =>
    .allocateOperation .activity fun seq =>
      .emit (.createActivity seq cancellationPolicy attributes cancellationScope)
        (next ⟨seq⟩)⟩

def cancel
    (handle : Handle)
    (details : Option Activation.Payloads := none) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelActivity handle.seq details) (next ())⟩

def await (handle : Handle) :
    StatefulWorkflow Shared Activation.ActivityResolution :=
  ⟨fun next => .waitActivity handle.seq next⟩

def execute
    (cancellationPolicy : Machine.Activity.CancellationPolicy)
    (attributes : Command.ScheduleActivityAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.ActivityResolution := do
  let handle ← start cancellationPolicy attributes cancellationScope
  await handle

/-- A typed future for the successful result of one server Activity. -/
structure TypedHandle (Output : Type) where
  private mk ::
  raw : Handle
  activityName : String
  outputCodec : Payloads.Codec Output

/--
The typed Activity result. Application, timeout, and cancellation failures
remain values so a Workflow can choose whether to recover or propagate them.
-/
inductive Result (Output : Type) where
  | completed (value : Output)
  | failed (failure : Activation.Failure)
  | timedOut (failure : Activation.Failure)
  | canceled (failure : Activation.Failure)

private def closeTimeoutValues :
    CloseTimeouts → Option Duration × Option Duration
  | .scheduleToClose timeout => (some timeout, none)
  | .startToClose timeout => (none, some timeout)
  | .both scheduleToClose startToClose =>
      (some scheduleToClose, some startToClose)

private def positiveCanonicalDuration (timeout : Duration) : Bool :=
  timeout.seconds >= 0 && timeout.seconds <= 315_576_000_000 &&
    timeout.nanos >= 0 && timeout.nanos < 1_000_000_000 &&
    (timeout.seconds > 0 || timeout.nanos > 0)

private def validCloseTimeouts : CloseTimeouts → Bool
  | .scheduleToClose timeout | .startToClose timeout =>
      positiveCanonicalDuration timeout
  | .both scheduleToClose startToClose =>
      positiveCanonicalDuration scheduleToClose &&
        positiveCanonicalDuration startToClose

private def typedAttributes
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options)
    (seq : Activation.OperationSeq) : Command.ScheduleActivityAttributes :=
  let (scheduleToClose, startToClose) :=
    closeTimeoutValues options.closeTimeouts
  {
    activity_id :=
      if options.activityId.isEmpty then toString seq.value
      else options.activityId
    activity_type := some { name := definition.name }
    task_queue := options.taskQueue.map fun name => {
      name
      kind := Temporal.Proto.taskQueueKindNormal
    }
    header := options.header
    input := some (definition.inputCodec.encode input)
    schedule_to_close_timeout := scheduleToClose
    schedule_to_start_timeout := options.scheduleToStartTimeout
    start_to_close_timeout := startToClose
    heartbeat_timeout := options.heartbeatTimeout
    retry_policy := options.retryPolicy
    request_eager_execution := options.requestEagerExecution
    use_workflow_build_id := options.useWorkflowBuildId
    priority := options.priority
  }

/-- Schedule a typed server Activity in deterministic Workflow order. -/
def startTyped
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (TypedHandle Output) :=
  if validCloseTimeouts options.closeTimeouts then
    ⟨fun next =>
      .allocateOperation .activity fun seq =>
        let attributes := typedAttributes definition input options seq
        .emit (.createActivity seq options.cancellationPolicy attributes
          options.cancellationScope)
          (next ⟨⟨seq⟩, definition.name, definition.outputCodec⟩)⟩
  else
    ⟨fun _ => .abort (.handlerFailure
      s!"Activity '{definition.name}' close timeouts must be positive canonical protobuf durations")⟩

/-- Request cancellation of a typed Activity future. -/
def cancelTyped
    (handle : TypedHandle Output)
    (details : Option Activation.Payloads := none) :
    StatefulWorkflow Shared Unit :=
  cancel handle.raw details

private def malformedTypedResult
    (handle : TypedHandle Output) (error : Payloads.Error) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData
    s!"Activity '{handle.activityName}' result data is invalid: {repr error}")⟩

/-- Await a typed Activity while preserving every server result family. -/
def awaitTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (Result Output) := do
  match ← await handle.raw with
  | .completed result =>
      let payloads := result.getD { payloads := #[] }
      match handle.outputCodec.decode payloads with
      | .ok value => pure (.completed value)
      | .error error => malformedTypedResult handle error
  | .failed failure => pure (.failed failure)
  | .timedOut failure => pure (.timedOut failure)
  | .canceled failure => pure (.canceled failure)

/-- Schedule and await one typed Activity, retaining failures as values. -/
def executeTyped
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (Result Output) := do
  let handle ← startTyped definition input options
  awaitTyped handle

/-- Await a typed Activity and propagate any non-success result. -/
def awaitTypedOrFail (handle : TypedHandle Output) :
    StatefulWorkflow Shared Output := do
  match ← awaitTyped handle with
  | .completed value => pure value
  | .failed failure | .timedOut failure | .canceled failure =>
      Workflow.fail failure

/-- Schedule and await a typed Activity, propagating any non-success result. -/
def executeTypedOrFail
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared Output := do
  let handle ← startTyped definition input options
  awaitTypedOrFail handle

end Activity

namespace LocalActivity

/-- A deterministic future for one worker-local Activity execution. -/
structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/--
Queue one generated SDK Core Local Activity request. The operation sequence is
owned by the Workflow scheduler, and the SDK-owned cancellation argument uses
SDK Core's `TRY_CANCEL` language default. Callers should leave the generated
`seq` and `cancellation_type` fields at zero and select non-default policy here.
-/
def start
    (request : Request)
    (cancellationType : CancellationType := .TRY_CANCEL)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  let request := { request with cancellation_type := cancellationType }
  ⟨fun next =>
    .allocateOperation .localActivity fun seq =>
      .emit (.createLocalActivity seq request cancellationScope) (next ⟨seq⟩)⟩

/--
Request cancellation of a Local Activity through its Core policy. The Worker
applies the policy both before and after execution handoff. In-flight WAIT and
TRY signal the exact body, while ABANDON detaches the Workflow result without
signaling it.
-/
def cancel (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelLocalActivity handle.seq) (next ())⟩

def await (handle : Handle) :
    StatefulWorkflow Shared Activation.LocalActivityResolution :=
  ⟨fun next => .waitLocalActivity handle.seq next⟩

/-- Execute one attempt group, exposing a durable-backoff resolution directly. -/
def executeOnce
    (request : Request)
    (cancellationType : CancellationType := .TRY_CANCEL)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.LocalActivityResolution := do
  let handle ← start request cancellationType cancellationScope
  await handle

private def malformedResolution (detail : String) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData s!"Local Activity resolution: {detail}")⟩

private def canceledDuringBackoff : Activation.LocalActivityResolution := {
  status := some (.cancelled {
    failure := some (Payloads.failureOfError (.canceled none))
  })
}

private def backoffTimerAttributes
    (handle : Handle)
    (attempt : UInt32)
    (duration : _root_.google.protobuf.Duration) :
    Command.StartTimerAttributes := {
  timer_id :=
    s!"temporal-lean-local-activity-backoff-{handle.seq.value}-{attempt}"
  start_to_fire_timeout := some duration
}

/--
Execute a Local Activity through any durable backoff requested by SDK Core.
Each durable wait is an ordinary Temporal Timer, followed by a fresh global
operation sequence carrying Core's next attempt and original schedule time.
Cancellation during that Timer returns a direct canceled Core resolution and
does not create another attempt.
-/
partial def execute
    (request : Request)
    (cancellationType : CancellationType := .TRY_CANCEL)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.LocalActivityResolution := do
  let handle ← start request cancellationType cancellationScope
  let resolution ← await handle
  match resolution.status with
  | some (.backoff backoff) =>
      if backoff.attempt == 0 then
        malformedResolution "durable backoff omitted its next attempt"
      else
        let some duration := backoff.backoff_duration
          | malformedResolution "durable backoff omitted its duration"
        let timer ← Timer.sleep
          (backoffTimerAttributes handle backoff.attempt duration)
          cancellationScope
        match timer with
        | .fired =>
            execute {
                request with
                seq := 0
                attempt := backoff.attempt
                original_schedule_time := backoff.original_schedule_time
              } cancellationType
              cancellationScope
        | .canceled =>
            pure canceledDuringBackoff
  | some (.completed _) | some (.failed _) | some (.cancelled _) =>
      pure resolution
  | none => malformedResolution "status is missing"

end LocalActivity

namespace Child

abbrev CancellationType := Machine.Child.CancellationType

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/--
Start one Child Workflow. The language default waits for the Child to finish
after cancellation. Set the trailing named `cancellationType` argument to
`TRY_CANCEL`, `ABANDON`, or `WAIT_CANCELLATION_REQUESTED` for the other
generated SDK Core policies.
-/
def start
    (attributes : Command.StartChildWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    StatefulWorkflow Shared Handle :=
  ⟨fun next =>
    .allocateOperation .child fun seq =>
      .emit (.createChild seq attributes cancellationScope cancellationType)
        (next ⟨seq⟩)⟩

def cancel
    (handle : Handle)
    (reason : String := "")
    (details : Option Activation.Payloads := none) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelChild handle.seq reason details) (next ())⟩

def awaitStarted (handle : Handle) :
    StatefulWorkflow Shared Activation.ChildStartResolution :=
  ⟨fun next => .waitChildStart handle.seq next⟩

def awaitResult (handle : Handle) :
    StatefulWorkflow Shared Activation.ChildResolution :=
  ⟨fun next => .waitChildResult handle.seq next⟩

end Child

namespace Nexus

/-- Canonical Temporal API attributes for one Workflow-originated Nexus call. -/
abbrev ScheduleAttributes := Command.ScheduleNexusOperationAttributes
/-- Canonical SDK Core cancellation behavior for a Nexus operation. -/
abbrev CancellationType := Machine.Nexus.CancellationType
/-- Canonical SDK Core asynchronous, synchronous, or failed start status. -/
abbrev StartStatus := Machine.Nexus.StartStatus
/-- Canonical SDK Core start-resolution message. -/
abbrev StartResolution := Activation.ResolveNexusStart
/-- Canonical Temporal API failure returned when an operation does not start. -/
abbrev Failure := Activation.Failure
/-- Canonical SDK Core terminal-result status. -/
abbrev ResultStatus := Machine.Nexus.ResultStatus
/-- Canonical SDK Core terminal result carried by a resolution message. -/
abbrev OperationResult := Machine.Nexus.Result
/-- Canonical SDK Core terminal-resolution message. -/
abbrev Resolution := Activation.ResolveNexus

/-- A deterministic handle to one retained Workflow-side Nexus operation. -/
structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/--
Evidence that a Nexus operation started successfully. The private constructor
keeps result waiting behind a successful canonical start resolution.
-/
structure Started where
  private mk ::
  handle : Handle
  resolution : StartResolution

/--
Schedule one Nexus operation. Cancellation waits for the operation to finish by
default; callers may select any generated SDK Core policy and cancellation
scope explicitly.
-/
def start
    (attributes : ScheduleAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    StatefulWorkflow Shared Handle :=
  ⟨fun next =>
    .allocateOperation .nexus fun seq =>
      .emit (.createNexus seq attributes cancellationScope cancellationType)
        (next ⟨seq⟩)⟩

/-- Request cancellation through the policy retained when the call was started. -/
def cancel (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelNexus handle.seq) (next ())⟩

private def awaitStartResolution (handle : Handle) :
    StatefulWorkflow Shared StartResolution :=
  ⟨fun next => .waitNexusStart handle.seq next⟩

/--
Await the generated start status. A failed start returns its canonical Failure;
only asynchronous or synchronous success yields a result-wait capability.
-/
def awaitStarted (handle : Handle) :
    StatefulWorkflow Shared (Except Failure Started) := do
  let resolution ← awaitStartResolution handle
  match resolution.status with
  | some (.failed failure) => pure (.error failure)
  | some (.operation_token _) | some (.started_sync true) =>
      pure (.ok ⟨handle, resolution⟩)
  | some (.started_sync false) | none =>
      ⟨fun _ => .abort (.malformedData
        "Nexus start resolution did not identify a successful start")⟩

/-- Await the generated terminal result after the operation has started. -/
def awaitResult (started : Started) : StatefulWorkflow Shared Resolution :=
  ⟨fun next => .waitNexusResult started.handle.seq next⟩

end Nexus

namespace External

structure SignalHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

structure CancellationHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

def signal
    (attributes : Command.SignalExternalWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared SignalHandle :=
  ⟨fun next =>
    .allocateOperation .externalSignal fun seq =>
      .emit (.createExternalSignal seq attributes cancellationScope)
        (next ⟨seq⟩)⟩

def cancelSignal (handle : SignalHandle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelExternalSignal handle.seq) (next ())⟩

def awaitSignal (handle : SignalHandle) :
    StatefulWorkflow Shared Activation.ExternalResolution :=
  ⟨fun next => .waitExternalSignal handle.seq next⟩

def requestCancellation
    (attributes : Command.RequestCancelExternalWorkflowAttributes) :
    StatefulWorkflow Shared CancellationHandle :=
  ⟨fun next =>
    .allocateOperation .externalCancellation fun seq =>
      .emit (.createExternalCancellation seq attributes) (next ⟨seq⟩)⟩

def awaitCancellation
    (handle : CancellationHandle) :
    StatefulWorkflow Shared Activation.ExternalResolution :=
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

/-- Read-only query access to the settled typed application state. -/
abbrev StatefulQueryHandler (Shared : Type) :=
  Scheduler.Scheduler
      (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
    Shared → Activation.WorkflowQuery →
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

/--
Atomic synchronous Update over typed application state. A returned state is
committed only with an accepted completion; rejection or callback failure
retains the prior state.
-/
abbrev StatefulUpdateHandler (Shared : Type) :=
  Scheduler.Scheduler
      (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
    Shared → Activation.WorkflowUpdate →
    Except String (Shared × UpdateHandlerResult)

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

/-- Retained asynchronous Update handler for a stateful Workflow. -/
structure StatefulAsyncUpdateHandler (Shared : Type) where
  validate :
    Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Activation.WorkflowUpdate → Except String UpdateValidation :=
    fun _ _ _ => pure .accept
  handle :
    Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Activation.WorkflowUpdate →
        Except String (StatefulWorkflow Shared Activation.Payloads)

namespace AsyncUpdateHandler

/-- Encode the successful result of a typed asynchronous Update Workflow. -/
def resultWith
    (codec : Payloads.Codec α) (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads := do
  pure (codec.encode (← workflow))

end AsyncUpdateHandler

namespace StatefulAsyncUpdateHandler

/-- Encode the successful result of a typed stateful Update Workflow. -/
def resultWith
    (codec : Payloads.Codec α) (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads :=
  AsyncUpdateHandler.resultWith codec workflow

end StatefulAsyncUpdateHandler

/-- Initial state and root computation constructed together from decoded input. -/
structure StatefulWorkflowStart (Shared Result : Type) where
  state : Shared
  workflow : StatefulWorkflow Shared Result

/-!
A codec-backed stateful Workflow registration. The application state is a
typed replay value, never an `IO.Ref`; every mutation crosses the deterministic
scheduler boundary.
-/
structure StatefulRegistered (Input Shared Result : Type) where
  inputCodec : Payloads.Codec Input
  resultCodec : Payloads.Codec Result
  workflow : Input → StatefulWorkflowStart Shared Result
  query : Option (StatefulQueryHandler Shared) := none
  update : Option (StatefulUpdateHandler Shared) := none
  asyncUpdate : Option (StatefulAsyncUpdateHandler Shared) := none
  sideEffectProvider : SideEffect.Provider := SideEffect.Provider.pure
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100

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

/-- Deterministic engine state retained for this stateless registration form. -/
abbrev EngineState :=
  Deterministic.State Internal.Program Internal.ResultEnvelope

/-- Opaque incremental execution session for a registered Workflow. -/
abbrev Session :=
  Engine.Session EngineState (Deterministic.Error RegistrationError)

/-- One registered Workflow completion and its next retained session. -/
abbrev SessionResult :=
  Engine.SessionResult EngineState (Deterministic.Error RegistrationError)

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
    workflowTaskQueue := activation.metadata.workflowTaskQueue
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

/-- Execute a full-history task and retain its deterministic engine state. -/
def startSession
    (registered : Registered Input Result)
    (temporalNamespace : String)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      SessionResult :=
  Engine.startSession temporalNamespace registered.frontend task

/-- Answer a direct legacy Query from an immutable retained Workflow session. -/
def querySession
    (temporalNamespace : String)
    (session : Session)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (Engine.Result EngineState) :=
  Engine.querySession temporalNamespace session task

/--
Advance a retained registered Workflow with the exact frontend captured when
the session started.
-/
def advanceSession
    (temporalNamespace : String)
    (session : Session)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      SessionResult :=
  Engine.advanceSession temporalNamespace session task

/-- Replay a closed canonical History through this registered Workflow. -/
def replayClosed
    (registered : Registered Input Result)
    (temporalNamespace : String)
    (closed : Engine.ClosedHistory) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (Engine.ClosedResult
        (Deterministic.State Internal.Program Internal.ResultEnvelope)) :=
  Engine.replayClosed temporalNamespace registered.frontend closed

/-- Decode and replay a bounded canonical History through this Workflow. -/
def replayClosedProto
    (registered : Registered Input Result)
    (temporalNamespace : String)
    (execution : Activation.WorkflowExecution)
    (workflowType : Engine.WireWorkflowType)
    (encodedHistory : ByteArray)
    (limits : Engine.ClosedProtoLimits) :
    Except
      (Engine.ClosedProtoError (Deterministic.Error RegistrationError))
      (Engine.ClosedResult
        (Deterministic.State Internal.Program Internal.ResultEnvelope)) :=
  Engine.replayClosedProto temporalNamespace registered.frontend execution
    workflowType encodedHistory limits

end Registered

namespace StatefulRegistered

/-- Deterministic engine state retained for a typed-state registration. -/
abbrev EngineState (Shared : Type) :=
  Deterministic.StatefulState
    (Internal.StatefulProgram Shared) Internal.ResultEnvelope Shared

/-- Opaque incremental execution session for a typed-state Workflow. -/
abbrev Session (Shared : Type) :=
  Engine.Session (EngineState Shared)
    (Deterministic.Error RegistrationError)

/-- One typed-state completion and its next retained session. -/
abbrev SessionResult (Shared : Type) :=
  Engine.SessionResult (EngineState Shared)
    (Deterministic.Error RegistrationError)

def definition
    (registered : StatefulRegistered Input Shared Result) :
    Deterministic.StatefulDefinition
      (Internal.StatefulProgram Shared) Internal.ResultEnvelope Shared
      RegistrationError := {
  start := fun start => do
    let arguments := start.arguments.getD { payloads := #[] }
    let input ← registered.inputCodec.decode arguments
      |>.mapError RegistrationError.inputDecode
    let initialized := registered.workflow input
    pure {
      shared := initialized.state
      program := initialized.workflow.run fun result =>
        .done (.value (registered.resultCodec.encode result))
    }
  driver := Internal.statefulDriver {
    provider := registered.sideEffectProvider
  }
  driverForActivation := some fun activation => Internal.statefulDriver {
    replaying := activation.metadata.replaying
    markers := activation.sideEffects
    provider := registered.sideEffectProvider
    workflowTaskQueue := activation.metadata.workflowTaskQueue
  }
  terminal := fun
    | .value payloads =>
        pure (.completeWorkflow { result := some payloads })
    | .terminal (.cancel attributes) =>
        pure (.cancelWorkflow attributes)
    | .terminal (.continueAsNew attributes) =>
        pure (.continueAsNew attributes)
  query := registered.query.map fun handler scheduler shared query =>
    handler scheduler shared query |>.mapError RegistrationError.query
  update := registered.update.map fun handler scheduler shared update =>
    handler scheduler shared update |>.mapError RegistrationError.update
  asyncUpdate := registered.asyncUpdate.map fun handler => {
    validate := fun scheduler shared update =>
      handler.validate scheduler shared update
        |>.mapError RegistrationError.update
    start := fun scheduler shared update => do
      let workflow ← handler.handle scheduler shared update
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
    (registered : StatefulRegistered Input Shared Result) :
    Engine.Frontend
      (Deterministic.StatefulState
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope Shared)
      (Deterministic.Error RegistrationError) :=
  registered.definition.frontend

/-- Execute a full-history task and retain its typed deterministic state. -/
def startSession
    (registered : StatefulRegistered Input Shared Result)
    (temporalNamespace : String)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (SessionResult Shared) :=
  Engine.startSession temporalNamespace registered.frontend task

/-- Answer a direct legacy Query from an immutable typed-state session. -/
def querySession
    (temporalNamespace : String)
    (session : Session Shared)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (Engine.Result (EngineState Shared)) :=
  Engine.querySession temporalNamespace session task

/--
Advance a retained typed-state Workflow with the exact frontend captured when
the session started.
-/
def advanceSession
    (temporalNamespace : String)
    (session : Session Shared)
    (task : Engine.WorkflowTask) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (SessionResult Shared) :=
  Engine.advanceSession temporalNamespace session task

/-- Replay a closed canonical History through this typed-state Workflow. -/
def replayClosed
    (registered : StatefulRegistered Input Shared Result)
    (temporalNamespace : String)
    (closed : Engine.ClosedHistory) :
    Except
      (Engine.Error (Deterministic.Error RegistrationError))
      (Engine.ClosedResult
        (Deterministic.StatefulState
          (Internal.StatefulProgram Shared) Internal.ResultEnvelope Shared)) :=
  Engine.replayClosed temporalNamespace registered.frontend closed

/-- Decode and replay a bounded canonical History through this Workflow. -/
def replayClosedProto
    (registered : StatefulRegistered Input Shared Result)
    (temporalNamespace : String)
    (execution : Activation.WorkflowExecution)
    (workflowType : Engine.WireWorkflowType)
    (encodedHistory : ByteArray)
    (limits : Engine.ClosedProtoLimits) :
    Except
      (Engine.ClosedProtoError (Deterministic.Error RegistrationError))
      (Engine.ClosedResult
        (Deterministic.StatefulState
          (Internal.StatefulProgram Shared) Internal.ResultEnvelope Shared)) :=
  Engine.replayClosedProto temporalNamespace registered.frontend execution
    workflowType encodedHistory limits

end StatefulRegistered

end Temporal.Workflow
