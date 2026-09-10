module

public import Temporal.Activity
public import Temporal.Failure
public import Temporal.Identifiers
public import Temporal.Logging
public import Temporal.Memo
public import Temporal.Nexus
public import Temporal.Payloads
public import Temporal.PayloadCodec
public import Temporal.SearchAttributes
public import Temporal.Workflow.CancellationScope
public import Temporal.Workflow.Deterministic
public import Temporal.Workflow.Definition
public import Temporal.Workflow.ProtoReplay
public import Temporal.Workflow.MutableSideEffect
public import Temporal.Workflow.SideEffect

public section

namespace Temporal.Workflow

private def operationUserMetadata
    (summary : String) (details : String := "") : Option Command.UserMetadata :=
  if summary.isEmpty && details.isEmpty then none
  else some {
    summary := if summary.isEmpty then none
      else some (Payloads.stringPayload summary)
    details := if details.isEmpty then none
      else some (Payloads.stringPayload details)
  }

/-- Outcome of racing a typed Workflow-state predicate against a Timer. -/
inductive ConditionWaitResult where
  | satisfied
  | timedOut
  | canceled
deriving BEq, DecidableEq, Repr

/--
Immutable information for the physical Workflow activation currently driving
the computation. Identity comes from the validated poll envelope, while the
frontier and advisories come from canonical History. Except for `isReplaying`,
which is diagnostic only, these values are replay-stable inputs.
-/
abbrev Context := Activation.WorkflowContext

/--
One replay-safe Workflow-language interceptor. Every callback is pure; the
same ordered chain therefore runs during live execution and replay.
-/
structure Interceptor where
  start : Activation.WorkflowStart → Except String Activation.WorkflowStart := pure
  signal : Activation.WorkflowSignal → Except String Activation.WorkflowSignal := pure
  query : Activation.WorkflowQuery → Except String Activation.WorkflowQuery := pure
  validateUpdate : Activation.WorkflowUpdate →
    Except String Activation.WorkflowUpdate := pure
  handleUpdate : Activation.WorkflowUpdate →
    Except String Activation.WorkflowUpdate := pure
  outbound : Action.Action → Except String Action.Action := pure
  terminal : Command.Intent → Except String Command.Intent := pure

namespace Interceptor

private def apply
    (select : Interceptor → α → Except String α)
    (interceptors : Array Interceptor) (value : α) : Except String α :=
  interceptors.foldlM (fun value interceptor => select interceptor value) value

def interceptStart := apply (fun interceptor => interceptor.start)
def interceptSignal := apply (fun interceptor => interceptor.signal)
def interceptQuery := apply (fun interceptor => interceptor.query)
def interceptUpdateValidation :=
  apply (fun interceptor => interceptor.validateUpdate)
def interceptUpdateHandling := apply (fun interceptor => interceptor.handleUpdate)
def interceptOutbound := apply (fun interceptor => interceptor.outbound)
def interceptTerminal := apply (fun interceptor => interceptor.terminal)

end Interceptor

namespace Internal

/-!
The instruction language interpreted by `Scheduler`. Every fiber uses the same
encoded result envelope, which lets the scheduler remain untyped internally while
the public `Fiber` API restores the child result type through its codec.
-/
inductive RootTerminal where
  | cancel (attributes : Command.CancelWorkflowAttributes)
  | continueAsNew (attributes : Command.ContinueAsNewAttributes)
  | continueAsNewRequest (request : Command.ContinueAsNewRequest)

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
  | sideEffectWithMetadata
      (metadata : Command.UserMetadata)
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | sideEffectAtWithMetadata
      (sequence : Nat) (metadata : Command.UserMetadata)
      (snapshot : Unit → Activation.Payloads)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | mutableSideEffect
      (id : String)
      (snapshot : Unit → Activation.Payloads)
      (changed : Activation.Payloads → Activation.Payloads →
        Except Payloads.Error Bool)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | mutableSideEffectWithMetadata
      (id : String) (metadata : Command.UserMetadata)
      (snapshot : Unit → Activation.Payloads)
      (changed : Activation.Payloads → Activation.Payloads →
        Except Payloads.Error Bool)
      (resume : Activation.Payloads →
        Except Payloads.Error (Program Shared))
  | patch
      (id : String) (deprecated : Bool)
      (resume : Bool → Program Shared)
  | randomUInt64 (resume : UInt64 → Program Shared)
  | context
      (resume : Temporal.Workflow.Context → Program Shared)
  | log
      (event : Temporal.Workflow.Context → Option Scheduler.UpdateInfo →
        Activation.WorkflowTimestamp → Temporal.Logging.Event)
      (next : Program Shared)
  | now (resume : Activation.WorkflowTimestamp → Program Shared)
  | yieldNow (next : Program Shared)
  | quiesce (next : Program Shared)
  | modifyState
      (transition : Shared → Shared × Program Shared)
  | waitCondition
      (predicate : Shared → Bool) (next : Program Shared)
  | waitConditionOrTimer
      (predicate : Shared → Bool) (seq : Activation.OperationSeq)
      (next : ConditionWaitResult → Program Shared)
  | allocateOperation
      (family : Scheduler.OperationFamily)
      (resume : Activation.OperationSeq → Program Shared)
  | emit (action : Action.Action) (next : Program Shared)
  | spawn
      (child : Program Shared)
      (resume : Scheduler.FiberId → Program Shared)
  | spawnWaitGroup
      (waitGroupId : Scheduler.WaitGroupId) (child : Program Shared)
      (resume : Scheduler.FiberId → Program Shared)
  | fiberFinished
      (fiberId : Scheduler.FiberId) (resume : Bool → Program Shared)
  | allocatePromise (resume : Scheduler.PromiseId → Program Shared)
  | resolvePromise
      (promiseId : Scheduler.PromiseId)
      (exit : Scheduler.FiberExit ResultEnvelope) (next : Program Shared)
  | promiseReady
      (promiseId : Scheduler.PromiseId) (resume : Bool → Program Shared)
  | waitPromise
      (promiseId : Scheduler.PromiseId)
      (resume : Scheduler.FiberExit ResultEnvelope → Program Shared)
  | waitFirstPromise
      (promiseIds : List Scheduler.PromiseId)
      (resume : Scheduler.PromiseId →
        Scheduler.FiberExit ResultEnvelope → Program Shared)
  | allocateCancellationScope (resume : Nat → Program Shared)
  | currentUpdateInfo (resume : Option Scheduler.UpdateInfo → Program Shared)
  | currentDetails (resume : String → Program Shared)
  | setCurrentDetails (details : String) (next : Program Shared)
  | lastCompletionResult
      (resume : Option Activation.Payloads → Program Shared)
  | lastError (resume : Option Activation.Failure → Program Shared)
  | unhandledSignalNames (resume : Array String → Program Shared)
  | currentSearchAttributes
      (resume : Activation.SearchAttributes → Program Shared)
  | mergeSearchAttributes
      (updates : Activation.SearchAttributes) (next : Program Shared)
  | currentMemo (resume : Activation.Memo → Program Shared)
  | mergeMemo (updates : Activation.Memo) (next : Program Shared)
  | allocateMutex (resume : Scheduler.MutexId → Program Shared)
  | lockMutex (mutexId : Scheduler.MutexId) (next : Program Shared)
  | tryLockMutex
      (mutexId : Scheduler.MutexId) (resume : Bool → Program Shared)
  | mutexLocked
      (mutexId : Scheduler.MutexId) (resume : Bool → Program Shared)
  | unlockMutex (mutexId : Scheduler.MutexId) (next : Program Shared)
  | handlersFinished (resume : Bool → Program Shared)
  | waitHandlersFinished (next : Program Shared)
  | allocateSemaphore
      (capacity : Nat) (resume : Scheduler.SemaphoreId → Program Shared)
  | acquireSemaphore
      (semaphoreId : Scheduler.SemaphoreId) (weight : Nat)
      (next : Program Shared)
  | tryAcquireSemaphore
      (semaphoreId : Scheduler.SemaphoreId) (weight : Nat)
      (resume : Bool → Program Shared)
  | releaseSemaphore
      (semaphoreId : Scheduler.SemaphoreId) (weight : Nat)
      (next : Program Shared)
  | allocateWaitGroup
      (initial : Nat) (resume : Scheduler.WaitGroupId → Program Shared)
  | addWaitGroup
      (waitGroupId : Scheduler.WaitGroupId) (delta : Nat)
      (next : Program Shared)
  | doneWaitGroup
      (waitGroupId : Scheduler.WaitGroupId) (delta : Nat)
      (next : Program Shared)
  | waitWaitGroup
      (waitGroupId : Scheduler.WaitGroupId) (next : Program Shared)
  | allocateChannel
      (capacity : Nat) (resume : Scheduler.ChannelId → Program Shared)
  | sendChannel
      (channelId : Scheduler.ChannelId) (value : ResultEnvelope)
      (next onClosed : Program Shared)
  | trySendChannel
      (channelId : Scheduler.ChannelId) (value : ResultEnvelope)
      (resume : Scheduler.ChannelSendStatus → Program Shared)
  | receiveChannel
      (channelId : Scheduler.ChannelId)
      (resume : Scheduler.ChannelReceive ResultEnvelope → Program Shared)
  | tryReceiveChannel
      (channelId : Scheduler.ChannelId)
      (resume : Scheduler.ChannelPoll ResultEnvelope → Program Shared)
  | channelLength
      (channelId : Scheduler.ChannelId) (resume : Nat → Program Shared)
  | receiveChannelOrTimer
      (channelId : Scheduler.ChannelId) (seq : Activation.OperationSeq)
      (resume : Scheduler.ChannelTimerResult ResultEnvelope → Program Shared)
  | receiveFirstChannel
      (channelIds : List Scheduler.ChannelId)
      (resume : Scheduler.ChannelId →
        Scheduler.ChannelReceive ResultEnvelope → Program Shared)
  | select
      (cases : List (Scheduler.SelectCase (Program Shared) ResultEnvelope))
  | closeChannel (channelId : Scheduler.ChannelId) (next : Program Shared)
  | join
      (fiberId : Scheduler.FiberId)
      (resume : Scheduler.FiberExit ResultEnvelope → Program Shared)
  | joinFirst
      (fiberIds : List Scheduler.FiberId)
      (resume : Scheduler.FiberId →
        Scheduler.FiberExit ResultEnvelope → Program Shared)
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
      (resume : Activation.ResolveChildStart → Program Shared)
  | waitChildResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveChild → Program Shared)
  | waitChildInitial
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildInitialResolution → Program Shared)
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

private def unavailableContextFailure : Activation.Failure := {
  «message» := "workflow context is unavailable"
}

structure Context where
  replaying : Bool := false
  markers : Array Activation.SideEffectMarker := #[]
  provider : SideEffect.Provider := SideEffect.Provider.pure
  mutableMarkers : Array Activation.MutableSideEffectMarker := #[]
  mutableProvider : MutableSideEffect.Provider := MutableSideEffect.Provider.pure
  workflowTaskQueue : String := ""
  workflowContext : Option Temporal.Workflow.Context := none
  interceptors : Array Interceptor := #[]
  /-- Explicit diagnostic override; ordinary replay logs are suppressed. -/
  emitReplayLogs : Bool := false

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
  | .createChild seq attributes cancellationScope cancellationType =>
      if attributes.task_queue.isNone && !workflowTaskQueue.isEmpty then
        .createChild seq {
          attributes with
          task_queue := some {
            name := workflowTaskQueue
            kind := Temporal.Proto.taskQueueKindNormal
          }
        } cancellationScope cancellationType
      else
        .createChild seq attributes cancellationScope cancellationType
  | .createChildPreservingControl seq attributes cancellationScope
      cancellationType =>
      if attributes.task_queue.isNone && !workflowTaskQueue.isEmpty then
        .createChildPreservingControl seq {
          attributes with
          task_queue := some {
            name := workflowTaskQueue
            kind := Temporal.Proto.taskQueueKindNormal
          }
        } cancellationScope cancellationType
      else
        .createChildPreservingControl seq attributes cancellationScope
          cancellationType
  | action => action

private def recordedMarker?
    (markers : Array Activation.SideEffectMarker)
    (sequence : Nat) : Option Activation.SideEffectMarker :=
  markers.find? fun marker => marker.sequence == sequence

private def sameUserMetadata
    (expected : Command.UserMetadata)
    (actual : Option Command.UserMetadata) : Bool :=
  match actual with
  | none => false
  | some actual =>
      match _root_.temporal.api.sdk.v1.UserMetadata.encode expected,
          _root_.temporal.api.sdk.v1.UserMetadata.encode actual with
      | .ok expected, .ok actual => expected == actual
      | _, _ => false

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
    | .sideEffectWithMetadata metadata snapshot resume =>
        .allocateSideEffect fun sequence =>
          .sideEffectAtWithMetadata sequence metadata snapshot resume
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
    | .sideEffectAtWithMetadata sequence metadata snapshot resume =>
        if context.replaying then
          match recordedMarker? context.markers sequence with
          | none =>
              .abort (.nondeterminism
                s!"side effect {sequence}: recorded marker is missing")
          | some marker =>
              if !sameUserMetadata metadata marker.userMetadata then
                .abort (.nondeterminism
                  s!"side effect {sequence}: recorded summary changed")
              else
                match resume marker.value with
                | .error error =>
                    .abort (.malformedData
                      s!"side effect {sequence}: recorded data is invalid: {repr error}")
                | .ok next =>
                    .emit (.emitImmediate (.withUserMetadata metadata
                      (.recordMarker (SideEffect.markerAttributes marker.value))))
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
                  .emit (.emitImmediate (.withUserMetadata metadata
                    (.recordMarker (SideEffect.markerAttributes payloads)))) next
    | .mutableSideEffect id snapshot changed resume =>
        .resolveMutableSideEffect id context.replaying context.mutableMarkers
          (fun _ => pure ())
          (fun prior => do
            let candidate ← match context.mutableProvider.capture id snapshot with
              | .ok value => pure value
              | .error detail => throw (.handlerFailure
                  s!"mutable side effect '{id}': capture provider failed: {detail}")
            match prior with
            | none => pure (candidate, true)
            | some previous =>
                let differs ← match changed candidate previous with
                  | .ok value => pure value
                  | .error error => throw (.malformedData
                      s!"mutable side effect '{id}': comparison failed: {repr error}")
                if differs then pure (candidate, true)
                else pure (previous, false))
          (fun payloads => match resume payloads with
            | .ok next => pure next
            | .error error => throw (.malformedData
                s!"mutable side effect '{id}': data is invalid: {repr error}"))
          (fun skipCount payloads => .emitImmediate (.recordMarker
            (MutableSideEffect.markerAttributes id skipCount payloads)))
          .abort
    | .mutableSideEffectWithMetadata id metadata snapshot changed resume =>
        .resolveMutableSideEffect id context.replaying context.mutableMarkers
          (fun marker =>
            unless sameUserMetadata metadata marker.userMetadata do
              throw (.nondeterminism
                s!"mutable side effect '{id}': recorded summary changed"))
          (fun prior => do
            let candidate ← match context.mutableProvider.capture id snapshot with
              | .ok value => pure value
              | .error detail => throw (.handlerFailure
                  s!"mutable side effect '{id}': capture provider failed: {detail}")
            match prior with
            | none => pure (candidate, true)
            | some previous =>
                let differs ← match changed candidate previous with
                  | .ok value => pure value
                  | .error error => throw (.malformedData
                      s!"mutable side effect '{id}': comparison failed: {repr error}")
                if differs then pure (candidate, true)
                else pure (previous, false))
          (fun payloads => match resume payloads with
            | .ok next => pure next
            | .error error => throw (.malformedData
                s!"mutable side effect '{id}': data is invalid: {repr error}"))
          (fun skipCount payloads => .emitImmediate
            (.withUserMetadata metadata (.recordMarker
              (MutableSideEffect.markerAttributes id skipCount payloads))))
          .abort
    | .patch id deprecated resume =>
        .resolvePatch id (!context.replaying) fun resolution =>
          let next := resume resolution.enabled
          if resolution.firstInvocation && resolution.enabled &&
              (!context.replaying || resolution.notified) then
            .emit (.emitImmediate (.setPatchMarker { id, deprecated })) next
          else
            next
    | .randomUInt64 resume => .randomUInt64 resume
    | .context resume =>
        match context.workflowContext with
        | some value => .yieldNow (resume value)
        | none => .fail unavailableContextFailure
    | .log event next =>
        match context.workflowContext, timestamp with
        | some workflowContext, some timestamp =>
            .observe (fun update =>
              .log (event workflowContext update timestamp)
                context.emitReplayLogs) next
        | none, _ => .fail unavailableContextFailure
        | _, none => .fail unavailableTimeFailure
    | .now resume =>
        match timestamp with
        | some value => .yieldNow (resume value)
        | none => .fail unavailableTimeFailure
    | .yieldNow next => .yieldNow next
    | .quiesce next => .quiesce next
    | .modifyState transition => .modifyState transition
    | current@(.waitCondition predicate next) =>
        .waitCondition predicate current next
    | current@(.waitConditionOrTimer predicate seq next) =>
        .waitConditionOrTimer predicate current seq (next .satisfied)
          (fun
            | .fired => next .timedOut
            | .canceled => next .canceled)
    | .allocateOperation family resume => .allocateOperation family resume
    | .emit action next =>
        match Interceptor.interceptOutbound context.interceptors
            (inheritActivityTaskQueue context.workflowTaskQueue action) with
        | .ok action => .emit action next
        | .error detail => .abort (.handlerFailure
            s!"Workflow outbound interceptor rejected action: {detail}")
    | .spawn child resume => .spawn child resume
    | .spawnWaitGroup waitGroupId child resume =>
        .spawnWaitGroup waitGroupId child resume
    | .fiberFinished fiberId resume => .fiberFinished fiberId resume
    | .allocatePromise resume => .allocatePromise resume
    | .resolvePromise promiseId exit next =>
        .resolvePromise promiseId exit next
    | .promiseReady promiseId resume => .promiseReady promiseId resume
    | .waitPromise promiseId resume => .waitPromise promiseId resume
    | .waitFirstPromise promiseIds resume =>
        .waitFirstPromise promiseIds resume
    | .allocateCancellationScope resume => .allocateCancellationScope resume
    | .currentUpdateInfo resume => .currentUpdateInfo resume
    | .currentDetails resume => .currentDetails resume
    | .setCurrentDetails details next => .setCurrentDetails details next
    | .lastCompletionResult resume => .lastCompletionResult resume
    | .lastError resume => .lastError resume
    | .unhandledSignalNames resume => .unhandledSignalNames resume
    | .currentSearchAttributes resume => .currentSearchAttributes resume
    | .mergeSearchAttributes updates next =>
        .mergeSearchAttributes updates next
    | .currentMemo resume => .currentMemo resume
    | .mergeMemo updates next => .mergeMemo updates next
    | .allocateMutex resume => .allocateMutex resume
    | .lockMutex mutexId next => .lockMutex mutexId next
    | .tryLockMutex mutexId resume => .tryLockMutex mutexId resume
    | .mutexLocked mutexId resume => .mutexLocked mutexId resume
    | .unlockMutex mutexId next => .unlockMutex mutexId next
    | .handlersFinished resume => .handlersFinished resume
    | .waitHandlersFinished next => .waitHandlersFinished next
    | .allocateSemaphore capacity resume => .allocateSemaphore capacity resume
    | .acquireSemaphore semaphoreId weight next =>
        .acquireSemaphore semaphoreId weight next
    | .tryAcquireSemaphore semaphoreId weight resume =>
        .tryAcquireSemaphore semaphoreId weight resume
    | .releaseSemaphore semaphoreId weight next =>
        .releaseSemaphore semaphoreId weight next
    | .allocateWaitGroup initial resume => .allocateWaitGroup initial resume
    | .addWaitGroup waitGroupId delta next =>
        .addWaitGroup waitGroupId delta next
    | .doneWaitGroup waitGroupId delta next =>
        .doneWaitGroup waitGroupId delta next
    | .waitWaitGroup waitGroupId next => .waitWaitGroup waitGroupId next
    | .allocateChannel capacity resume => .allocateChannel capacity resume
    | .sendChannel channelId value next onClosed =>
        .sendChannel channelId value next onClosed
    | .trySendChannel channelId value resume =>
        .trySendChannel channelId value resume
    | .receiveChannel channelId resume => .receiveChannel channelId resume
    | .tryReceiveChannel channelId resume =>
        .tryReceiveChannel channelId resume
    | .channelLength channelId resume => .channelLength channelId resume
    | .receiveChannelOrTimer channelId seq resume =>
        .receiveChannelOrTimer channelId seq resume
    | .receiveFirstChannel channelIds resume =>
        .receiveFirstChannel channelIds resume
    | .select cases => .select cases
    | .closeChannel channelId next => .closeChannel channelId next
    | .join fiberId resume => .join fiberId resume
    | .joinFirst fiberIds resume => .joinFirst fiberIds resume
    | .waitSignal name resume => .waitSignal name fun signal =>
        match Interceptor.interceptSignal context.interceptors signal with
        | .ok signal => resume signal
        | .error detail => .abort (.handlerFailure
            s!"Workflow Signal interceptor rejected delivery: {detail}")
    | .waitCancellation resume => .waitCancellation resume
    | .waitActivity seq resume => .waitActivity seq resume
    | .waitLocalActivity seq resume => .waitLocalActivity seq resume
    | .waitTimer seq resume => .waitTimer seq resume
    | .waitChildStart seq resume => .waitChildStart seq resume
    | .waitChildResult seq resume => .waitChildResult seq resume
    | .waitChildInitial seq resume => .waitChildInitial seq resume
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

/-- A decoded Signal value together with its canonical delivery metadata. -/
structure ReceivedSignal (Input : Type) where
  value : Input
  headers : Option Activation.Header
  identity : String
  externalExecution : Option Activation.WorkflowExecution

/-!
## Structured application failures
-/

/--
Language-facing application failure specification. `details` already carries
the complete positional payload envelope; `withDetails` applies a fallible
Data Converter when a typed value is more convenient.
-/
structure ApplicationFailure where
  typeName : String
  «message» : String := ""
  nonRetryable : Bool := false
  details : Option Activation.Payloads := none
  cause : Option Temporal.Failure.View := none
  nextRetryDelay : Option _root_.google.protobuf.Duration := none
  category : Temporal.Failure.ApplicationErrorCategory :=
    .APPLICATION_ERROR_CATEGORY_UNSPECIFIED
  source : String := "temporal-sdk-lean"
  stackTrace : String := ""
  limits : Temporal.Failure.Limits := Temporal.Failure.defaultLimits

namespace ApplicationFailure

/-- Construction failures remain distinct from payload-codec failures. -/
inductive Error where
  | payloadCodec (error : Temporal.PayloadCodec.Error)
  | invalidNextRetryDelay (seconds : Int64) (nanos : Int32)
  | invalidFailure (error : Temporal.Failure.Error)
deriving BEq, Repr

private def validNextRetryDelay
    (delay : _root_.google.protobuf.Duration) : Bool :=
  delay.seconds >= 0 && delay.seconds <= 315_576_000_000 &&
    delay.nanos >= 0 && delay.nanos < 1_000_000_000

private partial def validateCauseRetryDelays
    (failure : Temporal.Failure.View) : Except Error Unit := do
  match failure.info with
  | .application application =>
      if let some delay := application.nextRetryDelay then
        unless validNextRetryDelay delay do
          throw (.invalidNextRetryDelay delay.seconds delay.nanos)
  | _ => pure ()
  if let some cause := failure.cause then
    validateCauseRetryDelays cause

/-- Encode and attach one typed details value through the complete converter. -/
def withDetails
    (failure : ApplicationFailure)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) : Except Error ApplicationFailure := do
  let encoded ← converter.encode details |>.mapError Error.payloadCodec
  pure { failure with details := some encoded }

/--
Validate the specification and construct the canonical generated protobuf
Failure, including its application-info oneof and recursive cause field.
-/
def toFailure
    (failure : ApplicationFailure) : Except Error Activation.Failure := do
  let view ← Temporal.Failure.application
      failure.«message» failure.typeName failure.cause failure.source
      failure.stackTrace none failure.details failure.nonRetryable
      failure.nextRetryDelay failure.category failure.limits
    |>.mapError Error.invalidFailure
  -- `Failure.application` establishes the configured cause-depth and aggregate
  -- bounds before this recursive semantic check walks caller-supplied causes.
  validateCauseRetryDelays view
  Temporal.Failure.toWire view failure.limits
    |>.mapError Error.invalidFailure

end ApplicationFailure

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

/-- Draw one value from the run-scoped deterministic random stream. -/
def randomUInt64 : StatefulWorkflow Shared UInt64 :=
  ⟨fun next => .randomUInt64 next⟩

private def uint64BigEndianBytes (value : UInt64) : Array UInt8 :=
  (#[56, 48, 40, 32, 24, 16, 8, 0] : Array UInt64).map fun shift =>
    UInt8.ofNat (((value >>> shift) &&& 0xff).toNat)

/--
Draw and format a deterministic lower-case RFC 4122 UUIDv4. The word ordering
matches the pinned Rust `rand` `StandardUniform<u128>` implementation: the
first draw forms the low 64 bits, the second draw forms the high 64 bits, and
the resulting `u128` is formatted in big-endian byte order before UUID version
and variant masking.
-/
def uuid4 : StatefulWorkflow Shared String := do
  let low ← randomUInt64
  let high ← randomUInt64
  let bytes := ByteArray.mk
    (uint64BigEndianBytes high ++ uint64BigEndianBytes low)
  match Temporal.Identifiers.uuidV4OfBytes? bytes with
  | some uuid => pure uuid
  | none =>
      ⟨fun _ => .fail {
        «message» := "deterministic UUID formatter rejected sixteen bytes"
      }⟩

/--
Read the immutable snapshot for the activation currently making progress as
one ordinary cooperative scheduler step. This allocates no Workflow operation,
Side Effect, or fiber identity.
-/
def context : StatefulWorkflow Shared Temporal.Workflow.Context :=
  ⟨fun next => .context next⟩

/--
Return whether the current continuation is reconstructing recorded History.
This is diagnostic state only: durable Workflow decisions must not branch on
the result because original execution and replay intentionally observe
different values.
-/
def isReplaying : StatefulWorkflow Shared Bool := do
  pure (← context).isReplaying

/-- Canonical identity of the Update handler currently running in this fiber. -/
abbrev UpdateInfo := Scheduler.UpdateInfo

/--
Return the validated Update identity inside a retained asynchronous Update
handler or any child fiber it spawns. Ordinary Workflow code returns `none`.
-/
def currentUpdateInfo : StatefulWorkflow Shared (Option UpdateInfo) :=
  ⟨fun next => .currentUpdateInfo next⟩

private def logMetadata
    (workflowContext : Temporal.Workflow.Context)
    (update : Option UpdateInfo) : Temporal.Logging.Metadata := {
  temporalNamespace := workflowContext.temporalNamespace
  taskQueue := workflowContext.taskQueue
  workflowId := workflowContext.workflowId
  runId := workflowContext.runId
  workflowType := workflowContext.workflowType
  workflowAttempt := workflowContext.attempt
  updateId := update.map (·.id) |>.getD ""
  updateName := update.map (·.name) |>.getD ""
}

private def logTimestamp
    (timestamp : Activation.WorkflowTimestamp) : Temporal.Logging.Timestamp := {
  seconds := timestamp.seconds
  nanos := timestamp.nanos
}

/--
Emit one structured, non-durable Workflow record. The scheduler preserves the
call's deterministic position without yielding to another fiber, and the
record is returned separately from commands and protocol messages rather than
serialized into History. The observation consumes one per-turn scheduler step.
Replay records are suppressed unless the registration explicitly enables them.
-/
def log
    (level : Temporal.Logging.Level)
    (messageText : String)
    (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next => .log
    (fun workflowContext update timestamp => {
      level
      source := .workflow
      «message» := messageText
      fields
      metadata := logMetadata workflowContext update
      timestamp := some (logTimestamp timestamp)
      replaying := workflowContext.isReplaying
    }) (next ())⟩

def logTrace (messageText : String) (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit := log .trace messageText fields

def logDebug (messageText : String) (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit := log .debug messageText fields

def logInfo (messageText : String) (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit := log .info messageText fields

def logWarn (messageText : String) (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit := log .warn messageText fields

def logError (messageText : String) (fields : Array Temporal.Logging.Field := #[]) :
    StatefulWorkflow Shared Unit := log .error messageText fields

/-- Return the latest UI details set by this Workflow, or the empty string. -/
def currentDetails : StatefulWorkflow Shared String :=
  ⟨fun next => .currentDetails next⟩

/-- Replace the long-form UI details exposed by Workflow metadata queries. -/
def setCurrentDetails (details : String) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .setCurrentDetails details (next ())⟩

/-- Return whether a prior successful cron or scheduled run supplied a result. -/
def hasLastCompletionResult : StatefulWorkflow Shared Bool :=
  ⟨fun next => .lastCompletionResult fun result => next result.isSome⟩

/--
Decode the result of the most recent successful cron or scheduled run. A
malformed carryover payload fails the Workflow Task at the data boundary.
-/
def getLastCompletionResult
    (codec : Payloads.Codec α) : StatefulWorkflow Shared (Option α) :=
  ⟨fun next => .lastCompletionResult fun
    | none => next none
    | some payloads =>
        match codec.decode payloads with
        | .ok value => next (some value)
        | .error error => .abort (.malformedData
            s!"last completion result is invalid: {repr error}")⟩

/-- Failure of the immediately preceding cron or scheduled run, if any. -/
def getLastError : StatefulWorkflow Shared (Option Activation.Failure) :=
  ⟨fun next => .lastError next⟩

/-- Unique names of currently buffered, unconsumed Workflow Signals. -/
def unhandledSignalNames : StatefulWorkflow Shared (Array String) :=
  ⟨fun next => .unhandledSignalNames next⟩

/-- Canonical merged Search Attributes currently visible to this Workflow. -/
def currentSearchAttributes :
    StatefulWorkflow Shared Activation.SearchAttributes :=
  ⟨fun next => .currentSearchAttributes next⟩

/-- Decode one typed Search Attribute from the current merged view. -/
def getSearchAttribute
    (key : Temporal.SearchAttributes.Key α) :
    StatefulWorkflow Shared (Option α) :=
  ⟨fun next => .currentSearchAttributes fun attributes =>
    match key.get attributes with
    | .ok value => next value
    | .error error => .abort (.malformedData
        s!"current Search Attribute '{key.name}' is invalid: {repr error}")⟩

/-- Canonical merged Memo currently visible to this Workflow. -/
def currentMemo : StatefulWorkflow Shared Activation.Memo :=
  ⟨fun next => .currentMemo next⟩

/-- Decode one typed value from the current merged Memo. -/
def getMemo (key : Temporal.Memo.Key α) : StatefulWorkflow Shared (Option α) :=
  ⟨fun next => .currentMemo fun memo =>
    match key.get memo with
    | .ok value => next value
    | .error error => .abort (.malformedData
        s!"current Memo '{key.name}' is invalid: {repr error}")⟩

/--
Return map keys in caller-defined deterministic order. Workflow code must not
branch on `Std.HashMap` enumeration order because that order is not a durable
language contract.
-/
def deterministicKeysWith
    [BEq Key] [Hashable Key]
    (entries : Std.HashMap Key Value) (less : Key → Key → Bool) : Array Key :=
  (entries.toList.map (·.1) |>.mergeSort less).toArray

/-- Return map keys in deterministic ascending `Ord` order. -/
def deterministicKeys
    [BEq Key] [Hashable Key] [Ord Key]
    (entries : Std.HashMap Key Value) : Array Key :=
  deterministicKeysWith entries fun left right => compare left right == .lt

def yieldNow : StatefulWorkflow Shared Unit :=
  ⟨fun next => .yieldNow (next ())⟩

def quiesce : StatefulWorkflow Shared Unit :=
  ⟨fun next => .quiesce (next ())⟩

/-- Return whether every retained asynchronous handler has settled. -/
def allHandlersFinished : StatefulWorkflow Shared Bool :=
  ⟨fun next => .handlersFinished next⟩

/-- Suspend until every currently retained asynchronous handler has settled. -/
def waitAllHandlersFinished : StatefulWorkflow Shared Unit :=
  ⟨fun next => .waitHandlersFinished (next ())⟩

def waitSignal
    (name : String) : StatefulWorkflow Shared Activation.WorkflowSignal :=
  ⟨fun next => .waitSignal name next⟩

/--
Wait for the oldest buffered or future Signal matching a shared definition and
decode its arguments through the complete Data Converter. Delivery metadata is
retained, while malformed payloads abort deterministic task processing before
the Workflow can observe a fabricated value.
-/
def waitSignalTyped
    (definition : SignalDefinition Input) :
    StatefulWorkflow Shared (ReceivedSignal Input) := do
  let signal ← waitSignal definition.name
  let arguments := signal.arguments.getD { payloads := #[] }
  match definition.inputConverter.decode arguments with
  | .ok value => pure {
      value
      headers := signal.headers
      identity := signal.identity
      externalExecution := signal.externalExecution
    }
  | .error error =>
      ⟨fun _ => .abort (.malformedData
        s!"Workflow signal '{definition.name}' input is invalid: {repr error}")⟩

def waitCancellation :
    StatefulWorkflow Shared Activation.WorkflowCancellation :=
  ⟨fun next => .waitCancellation next⟩

/--
Abort deterministic task processing at a malformed-data boundary. This fails
the current Workflow Task and never emits a Workflow application-failure
command; it is the raw counterpart used when an application must perform
atomic admission before decoding an external payload.
-/
def abortMalformed (detail : String) : StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData detail)⟩

def fail (failure : Activation.Failure) : StatefulWorkflow Shared α :=
  ⟨fun _next => .fail failure⟩

def failMessage (detail : String) : StatefulWorkflow Shared α :=
  fail { «message» := detail }

/-- Validate and select one structured application failure as the root exit. -/
def failApplication
    (failure : ApplicationFailure) :
    Except ApplicationFailure.Error (StatefulWorkflow Shared α) :=
  match failure.toFailure with
  | .ok wireFailure => .ok (fail wireFailure)
  | .error error => .error error

/-- Encode typed details, validate, and select one application failure. -/
def failApplicationWithDetails
    (failure : ApplicationFailure)
    (converter : Temporal.PayloadCodec.DataConverter Details)
    (details : Details) :
    Except ApplicationFailure.Error (StatefulWorkflow Shared α) :=
  match failure.withDetails converter details with
  | .ok failure => failApplication failure
  | .error error => .error error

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

/-- UI metadata for a Side Effect marker. -/
structure SideEffectOptions where
  summary : String := ""

/-- Capture a Side Effect with a replay-stable marker summary. -/
def sideEffectWithOptions
    (codec : Payloads.Codec α) (snapshot : Unit → α)
    (options : SideEffectOptions) : StatefulWorkflow Shared α :=
  match operationUserMetadata options.summary with
  | none => sideEffect codec snapshot
  | some metadata =>
      ⟨fun next => .sideEffectWithMetadata metadata
        (fun _ => codec.encode (snapshot ()))
        (fun payloads => (codec.decode payloads).map next)⟩

/--
Read one dynamically captured value under a stable ID. The first value and
each value for which `equals` returns `false` are recorded; unchanged calls
reuse the preceding durable value without adding History. Replay never invokes
the snapshot, provider, or equality predicate.
-/
def mutableSideEffect
    (id : String) (codec : Payloads.Codec α)
    (snapshot : Unit → α) (equals : α → α → Bool) :
    StatefulWorkflow Shared α :=
  if !Temporal.Identifiers.isSafeNonBlank id then
    ⟨fun _ => .abort (.malformedData s!"invalid mutable side effect ID: '{id}'")⟩
  else
    ⟨fun next => .mutableSideEffect id
      (fun _ => codec.encode (snapshot ()))
      (fun candidate previous => do
        let candidate ← codec.decode candidate
        let previous ← codec.decode previous
        Except.ok (!(equals candidate previous)))
      (fun payloads => (codec.decode payloads).map next)⟩

/-- UI metadata for a Mutable Side Effect marker. -/
structure MutableSideEffectOptions where
  summary : String := ""

/-- Read a Mutable Side Effect with a replay-stable marker summary. -/
def mutableSideEffectWithOptions
    (id : String) (codec : Payloads.Codec α)
    (snapshot : Unit → α) (equals : α → α → Bool)
    (options : MutableSideEffectOptions) : StatefulWorkflow Shared α :=
  match operationUserMetadata options.summary with
  | none => mutableSideEffect id codec snapshot equals
  | some metadata =>
      if !Temporal.Identifiers.isSafeNonBlank id then
        ⟨fun _ => .abort (.malformedData
          s!"invalid mutable side effect ID: '{id}'")⟩
      else
        ⟨fun next => .mutableSideEffectWithMetadata id metadata
          (fun _ => codec.encode (snapshot ()))
          (fun candidate previous => do
            let candidate ← codec.decode candidate
            let previous ← codec.decode previous
            Except.ok (!(equals candidate previous)))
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
    .emit (.emitImmediate (.upsertSearchAttributes attributes)) <|
      match attributes.search_attributes with
      | none => next ()
      | some updates => .mergeSearchAttributes updates (next ())⟩

/-- Set or unset typed Search Attributes in deterministic Workflow order. -/
def upsertTypedSearchAttributes
    (updates : Array Temporal.SearchAttributes.Update) :
    StatefulWorkflow Shared Unit :=
  upsertSearchAttributes {
    search_attributes := some (Temporal.SearchAttributes.ofUpdates updates)
  }

def modifyProperties
    (attributes : Command.ModifyWorkflowPropertiesAttributes) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next =>
    .emit (.emitImmediate (.modifyWorkflowProperties attributes)) <|
      match attributes.upserted_memo with
      | none => next ()
      | some updates => .mergeMemo updates (next ())⟩

/-- Set or delete typed Memo fields in deterministic Workflow order. -/
def upsertMemo
    (updates : Array Temporal.Memo.Update) : StatefulWorkflow Shared Unit :=
  modifyProperties {
    upserted_memo := some (Temporal.Memo.ofUpdates updates)
  }

end Workflow

/-!
Typed Continue-As-New uses the canonical SDK Core request shape so omitted
properties retain their Core meanings until the engine has the run ledger
needed to resolve them.
-/
namespace ContinueAsNew

abbrev Duration := _root_.google.protobuf.Duration
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev Header := _root_.temporal.api.common.v1.Header
abbrev Memo := _root_.temporal.api.common.v1.Memo
abbrev SearchAttributes := _root_.temporal.api.common.v1.SearchAttributes
abbrev VersioningIntent := _root_.coresdk.common.VersioningIntent
abbrev InitialVersioningBehavior :=
  _root_.temporal.api.enums.v1.ContinueAsNewVersioningBehavior

/-- Typed overrides for the next run in the same Workflow execution chain. -/
structure Options where
  /-- `none` keeps the current normal Task Queue. -/
  taskQueue : Option String := none
  /-- Optional timeout for the new run; absence does not copy this run's value. -/
  workflowRunTimeout : Option Duration := none
  /-- Optional timeout for each Workflow Task in the new run. -/
  workflowTaskTimeout : Option Duration := none
  /-- Delay before scheduling the new run's first Workflow Task. -/
  backoffStartInterval : Option Duration := none
  /-- `none` inherits the RetryPolicy captured at this run's start. -/
  retryPolicy : Option RetryPolicy := none
  /-- Headers are never inherited from this run. -/
  header : Option Header := none
  /--
  `none` inherits the start Memo. As in SDK Core, an explicitly empty Memo is
  also treated as inheritance because the canonical Core request is a map.
  -/
  memo : Option Memo := none
  /-- `none` inherits current Search Attributes; `some {}` explicitly clears. -/
  searchAttributes : Option SearchAttributes := none
  /-- Select compatible-build or target-queue-default routing for the new run. -/
  versioningIntent : VersioningIntent := .UNSPECIFIED
  initialVersioningBehavior : InitialVersioningBehavior :=
    .CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED

private def positiveCanonicalDuration (value : Duration) : Bool :=
  value.seconds >= 0 && value.seconds <= 315_576_000_000 &&
    value.nanos >= 0 && value.nanos < 1_000_000_000 &&
    (value.seconds > 0 || value.nanos > 0)

private def nonnegativeCanonicalDuration (value : Duration) : Bool :=
  value.seconds >= 0 && value.seconds <= 315_576_000_000 &&
    value.nanos >= 0 && value.nanos < 1_000_000_000

private def validOptionalPositiveDuration : Option Duration → Bool
  | none => true
  | some value => positiveCanonicalDuration value

private def validOptionalNonnegativeDuration : Option Duration → Bool
  | none => true
  | some value => nonnegativeCanonicalDuration value

private def validWorkflowTaskTimeout : Option Duration → Bool
  | none => true
  | some value =>
      value.seconds < 120 ||
        (value.seconds == 120 && value.nanos == 0)

private def validRetryPolicyDurations : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      validOptionalPositiveDuration policy.initial_interval &&
        validOptionalPositiveDuration policy.maximum_interval

private def validRetryPolicyScalars : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      let coefficient := policy.backoff_coefficient
      (coefficient == 0.0 ||
        (coefficient.isFinite && coefficient >= 1.0)) &&
        policy.maximum_attempts >= 0

private def durationLessThan (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def validRetryPolicyOrder : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      match policy.maximum_interval with
      | none => true
      | some maximum =>
          !durationLessThan maximum
            (policy.initial_interval.getD { seconds := 1 })

private def validTimeoutFailureType (value : String) : Bool :=
  value == "TemporalTimeout:StartToClose" ||
    value == "TemporalTimeout:ScheduleToStart" ||
    value == "TemporalTimeout:ScheduleToClose" ||
    value == "TemporalTimeout:Heartbeat" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_START" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT"

private def validRetryPolicyFailureTypes : Option RetryPolicy → Bool
  | none => true
  | some policy => policy.non_retryable_error_types.all fun failureType =>
      !failureType.startsWith "TemporalTimeout:" ||
        validTimeoutFailureType failureType

/-- Build the canonical Core request whose omitted fields still mean inherit. -/
def Options.toRequest
    (options : Options)
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (input : Input) : Except String Command.ContinueAsNewRequest := do
  let encoded ← definition.inputConverter.encode input
    |>.mapError fun error => s!"Continue-As-New input encoding failed: {repr error}"
  pure {
  workflow_type := definition.name
  task_queue := options.taskQueue.getD ""
  arguments := encoded.payloads
  workflow_run_timeout := options.workflowRunTimeout
  workflow_task_timeout := options.workflowTaskTimeout
  backoff_start_interval := options.backoffStartInterval
  retry_policy := options.retryPolicy
  headers := options.header.map (·.fields) |>.getD {}
  memo := options.memo.map (·.fields) |>.getD {}
  search_attributes := options.searchAttributes
  versioning_intent := options.versioningIntent
  initial_versioning_behavior := options.initialVersioningBehavior
}

/-- Validate typed values before selecting the root terminal operation. -/
def Options.validate
    (options : Options)
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (request : Command.ContinueAsNewRequest) : Except String Unit := do
  unless _root_.Temporal.Identifiers.isSafeNonBlank definition.name do
    throw s!"Continue-As-New Workflow type '{definition.name}' is not a safe nonblank identity"
  if let some taskQueue := options.taskQueue then
    unless _root_.Temporal.Identifiers.isSafeNonBlank taskQueue do
      throw s!"Continue-As-New task queue '{taskQueue}' is not a safe nonblank identity"
  unless validOptionalPositiveDuration options.workflowRunTimeout &&
      validOptionalPositiveDuration options.workflowTaskTimeout do
    throw s!"Continue-As-New Workflow timeouts must be positive canonical protobuf durations"
  unless validWorkflowTaskTimeout options.workflowTaskTimeout do
    throw "Continue-As-New Workflow Task timeout must not exceed 120 seconds"
  match options.workflowRunTimeout, options.workflowTaskTimeout with
  | some run, some task =>
      if durationLessThan run task then
        throw "Continue-As-New Workflow Task timeout exceeds its run timeout"
  | _, _ => pure ()
  unless validOptionalNonnegativeDuration options.backoffStartInterval do
    throw s!"Continue-As-New backoff must be a nonnegative canonical protobuf duration"
  unless validRetryPolicyDurations options.retryPolicy do
    throw s!"Continue-As-New RetryPolicy durations must be positive canonical protobuf durations"
  unless validRetryPolicyScalars options.retryPolicy do
    throw "Continue-As-New RetryPolicy requires a finite backoff coefficient of zero or at least one and nonnegative maximum attempts"
  unless validRetryPolicyOrder options.retryPolicy do
    throw "Continue-As-New RetryPolicy maximum interval precedes its initial interval"
  unless validRetryPolicyFailureTypes options.retryPolicy do
    throw "Continue-As-New RetryPolicy contains an unknown Temporal timeout failure type"
  unless options.versioningIntent.isKnown do
    throw "Continue-As-New versioning intent is unknown"
  unless options.initialVersioningBehavior.isKnown do
    throw "Continue-As-New initial versioning behavior is unknown"
  match Command.validate (.continueAsNewRequest request) with
  | .ok () => pure ()
  | .error error =>
      throw s!"Continue-As-New request is invalid: {repr error}"

end ContinueAsNew

namespace Workflow

/--
Continue as the supplied typed Workflow definition with freshly encoded input.
This root-terminal operation never resumes. Omitted Memo, RetryPolicy, and
Search Attributes are resolved with SDK Core-compatible run defaults by the
engine; the raw `continueAsNew` helper remains free of implicit default
resolution.
-/
def continueAsNewTyped
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (input : Input) (options : ContinueAsNew.Options := {}) :
    StatefulWorkflow Shared α :=
  match options.toRequest definition input with
  | .error detail => ⟨fun _ => .abort (.handlerFailure detail)⟩
  | .ok request =>
      match options.validate definition request with
      | .error detail => ⟨fun _ => .abort (.handlerFailure detail)⟩
      | .ok () =>
          ⟨fun _next => .rootTerminal (.continueAsNewRequest request)⟩

end Workflow

namespace CancellationScope

/-- A reusable deterministic local cancellation capability. -/
structure Handle where
  private mk ::
  id : Nat
  detached : Bool
deriving BEq, Repr

/-- Allocate a local scope without consuming the global operation sequence. -/
def create (detached : Bool := false) : StatefulWorkflow Shared Handle :=
  ⟨fun next => .allocateCancellationScope fun id => next ⟨id, detached⟩⟩

/-- Select this local scope when starting one cancellable Workflow operation. -/
def operationScope (handle : Handle) : CancellationScope :=
  .local handle.id (!handle.detached)

/--
Cancel every current or future operation bound to this local scope. Repeated
cancellation preserves the first deterministic cancellation metadata.
-/
def cancel
    (handle : Handle) (reason : String := "") : StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelLocalScope handle.id { reason }) (next ())⟩

end CancellationScope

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

/--
Suspend until typed Workflow state satisfies `predicate`. The scheduler
rechecks parked predicates after every atomic state transition and at later
activation boundaries without emitting a command or forcing a Workflow Task.
-/
def await (predicate : Shared → Bool) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .waitCondition predicate (next ())⟩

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

/-- The typed winner of a deterministic two-fiber join race. -/
inductive First (left : Type) (right : Type) where
  | left (exit : Exit left)
  | right (exit : Exit right)

/-- The indexed result of joining an ordered homogeneous fiber list. -/
structure Selected (α : Type) where
  index : Nat
  exit : Exit α

/-- Spawn a child workflow and enqueue it deterministically. -/
def spawn
    (codec : Payloads.Codec α) (child : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared (Handle α) :=
  ⟨fun next =>
    .spawn
      (child.run fun value => .done (.value (codec.encode value)))
      (fun id => next ⟨id, codec⟩)⟩

/-- Return whether the child has exited without consuming its join result. -/
def isFinished (handle : Handle α) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .fiberFinished handle.id next⟩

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

/--
Wait for the first of two child fibers. If both are already complete, the
left handle wins deterministically. The losing handle remains independently
joinable and is not canceled or consumed.
-/
def joinFirst
    (left : Handle α) (right : Handle β) :
    StatefulWorkflow Shared (First α β) :=
  ⟨fun next =>
    .joinFirst [left.id, right.id] fun winner exit =>
      if winner == left.id then
        match exit with
        | .failed failure => next (.left (.failed failure))
        | .completed (.value payloads) =>
            match left.codec.decode payloads with
            | .ok value => next (.left (.completed value))
            | .error error => malformedResult left.id error
        | .completed (.terminal _) => invalidTerminalResult left.id
      else
        match exit with
        | .failed failure => next (.right (.failed failure))
        | .completed (.value payloads) =>
            match right.codec.decode payloads with
            | .ok value => next (.right (.completed value))
            | .error error => malformedResult right.id error
        | .completed (.terminal _) => invalidTerminalResult right.id⟩

private def findSelected?
    (handles : List (Handle α)) (selected : Scheduler.FiberId)
    (index : Nat := 0) : Option (Nat × Handle α) :=
  match handles with
  | [] => none
  | handle :: remaining =>
      if handle.id == selected then some (index, handle)
      else findSelected? remaining selected (index + 1)

/--
Join the first completed fiber in an ordered homogeneous list. Ready ties use
list order, and every unselected handle remains independently joinable. An
empty list or duplicate handle is deterministic scheduler misuse.
-/
def joinAny
    (handles : List (Handle α)) : StatefulWorkflow Shared (Selected α) :=
  ⟨fun next => .joinFirst (handles.map (·.id)) fun selected exit =>
    match findSelected? handles selected with
    | none => .abort (.nondeterminism
        s!"fiber selector returned unknown fiber {selected.value}")
    | some (index, handle) =>
        match exit with
        | .failed failure => next { index, exit := .failed failure }
        | .completed (.value payloads) =>
            match handle.codec.decode payloads with
            | .ok value => next { index, exit := .completed value }
            | .error error => malformedResult handle.id error
        | .completed (.terminal _) => invalidTerminalResult handle.id⟩

end Fiber

namespace Promise

/-- A reusable typed deterministic future. -/
structure Future (α : Type) where
  private mk ::
  id : Scheduler.PromiseId
  codec : Payloads.Codec α

/-- The exactly-once settlement capability paired with a `Future`. -/
structure Resolver (α : Type) where
  private mk ::
  id : Scheduler.PromiseId
  codec : Payloads.Codec α

inductive First (left right : Type) where
  | left (exit : Fiber.Exit left)
  | right (exit : Fiber.Exit right)

/-- The indexed result of selecting from an ordered homogeneous future list. -/
structure Selected (α : Type) where
  index : Nat
  exit : Fiber.Exit α

/-- Allocate one unresolved future and its resolver atomically. -/
def create
    (codec : Payloads.Codec α) :
    StatefulWorkflow Shared (Future α × Resolver α) :=
  ⟨fun next => .allocatePromise fun id =>
    next (⟨id, codec⟩, ⟨id, codec⟩)⟩

/-- Resolve the future successfully. A second settlement is deterministic misuse. -/
def resolve
    (resolver : Resolver α) (value : α) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .resolvePromise resolver.id
    (.completed (.value (resolver.codec.encode value))) (next ())⟩

/-- Resolve the future with an application failure. -/
def fail
    (resolver : Resolver α) (failure : Activation.Failure) :
    StatefulWorkflow Shared Unit :=
  ⟨fun next => .resolvePromise resolver.id (.failed failure) (next ())⟩

/-- Probe readiness without consuming the reusable result. -/
def isReady (future : Future α) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .promiseReady future.id next⟩

private def malformedResult
    (promiseId : Scheduler.PromiseId) (error : Payloads.Error) :
    Internal.StatefulProgram Shared :=
  .abort (.malformedData
    s!"promise {promiseId.value}: result data is invalid: {repr error}")

/-- Wait for settlement while preserving application failure as a typed value. -/
def await (future : Future α) : StatefulWorkflow Shared (Fiber.Exit α) :=
  ⟨fun next => .waitPromise future.id fun exit =>
    match exit with
    | .failed failure => next (.failed failure)
    | .completed (.value payloads) =>
        match future.codec.decode payloads with
        | .ok value => next (.completed value)
        | .error error => malformedResult future.id error
    | .completed (.terminal _) => .abort (.nondeterminism
        s!"promise {future.id.value} contained a root-only terminal result")⟩

/-- Wait for settlement and propagate an application failure in this fiber. -/
def awaitOrFail (future : Future α) : StatefulWorkflow Shared α := do
  match ← await future with
  | .completed value => pure value
  | .failed failure => Workflow.fail failure

/--
Wait for the first of two reusable futures. Ready ties use left argument order;
the losing future remains independently awaitable.
-/
def awaitFirst
    (left : Future α) (right : Future β) :
    StatefulWorkflow Shared (First α β) :=
  ⟨fun next => .waitFirstPromise [left.id, right.id] fun selected exit =>
    if selected == left.id then
      match exit with
      | .failed failure => next (.left (.failed failure))
      | .completed (.value payloads) =>
          match left.codec.decode payloads with
          | .ok value => next (.left (.completed value))
          | .error error => malformedResult left.id error
      | .completed (.terminal _) => .abort (.nondeterminism
          s!"promise {left.id.value} contained a root-only terminal result")
    else
      match exit with
      | .failed failure => next (.right (.failed failure))
      | .completed (.value payloads) =>
          match right.codec.decode payloads with
          | .ok value => next (.right (.completed value))
          | .error error => malformedResult right.id error
      | .completed (.terminal _) => .abort (.nondeterminism
          s!"promise {right.id.value} contained a root-only terminal result")⟩

private def findSelected?
    (futures : List (Future α)) (selected : Scheduler.PromiseId)
    (index : Nat := 0) : Option (Nat × Future α) :=
  match futures with
  | [] => none
  | future :: remaining =>
      if future.id == selected then some (index, future)
      else findSelected? remaining selected (index + 1)

/--
Wait for the first future in an ordered homogeneous list. Ready ties use list
order, and every unselected future remains independently awaitable. An empty
list or duplicate future is deterministic scheduler misuse.
-/
def awaitAny
    (futures : List (Future α)) : StatefulWorkflow Shared (Selected α) :=
  ⟨fun next => .waitFirstPromise (futures.map (·.id)) fun selected exit =>
    match findSelected? futures selected with
    | none => .abort (.nondeterminism
        s!"promise selector returned unknown promise {selected.value}")
    | some (index, future) =>
        match exit with
        | .failed failure => next { index, exit := .failed failure }
        | .completed (.value payloads) =>
            match future.codec.decode payloads with
            | .ok value => next { index, exit := .completed value }
            | .error error => malformedResult future.id error
        | .completed (.terminal _) => .abort (.nondeterminism
            s!"promise {future.id.value} contained a root-only terminal result")⟩

end Promise

namespace Mutex

/-- A scheduler-owned deterministic mutual-exclusion capability. -/
structure Handle where
  private mk ::
  id : Scheduler.MutexId
deriving BEq, Repr

/-- Allocate an initially unlocked deterministic mutex. -/
def create : StatefulWorkflow Shared Handle :=
  ⟨fun next => .allocateMutex fun id => next ⟨id⟩⟩

/-- Acquire the mutex, waiting in deterministic FIFO order when it is held. -/
def lock (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .lockMutex handle.id (next ())⟩

/-- Acquire the mutex without waiting, returning whether acquisition succeeded. -/
def tryLock (handle : Handle) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .tryLockMutex handle.id next⟩

/-- Observe whether any fiber currently owns the mutex. -/
def isLocked (handle : Handle) : StatefulWorkflow Shared Bool :=
  ⟨fun next => .mutexLocked handle.id next⟩

/-- Release a mutex owned by the current fiber. -/
def unlock (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .unlockMutex handle.id (next ())⟩

/-- Run one deterministic computation while holding the mutex. -/
def withLock
    (handle : Handle) (body : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared α := do
  lock handle
  let value ← body
  unlock handle
  pure value

end Mutex

namespace Semaphore

/-- A scheduler-owned deterministic weighted-semaphore capability. -/
structure Handle where
  private mk ::
  id : Scheduler.SemaphoreId
  capacity : Nat
deriving BEq, Repr

private def invalid (detail : String) : StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.handlerFailure detail)⟩

/-- Allocate a weighted semaphore with positive total capacity. -/
def create (capacity : Nat) : StatefulWorkflow Shared Handle :=
  if capacity == 0 then invalid "Semaphore capacity must be positive"
  else ⟨fun next => .allocateSemaphore capacity fun id =>
    next ⟨id, capacity⟩⟩

private def validWeight (handle : Handle) (weight : Nat) : Bool :=
  weight > 0 && weight <= handle.capacity

/-- Acquire `weight` permits in deterministic FIFO order. -/
def acquire
    (handle : Handle) (weight : Nat := 1) : StatefulWorkflow Shared Unit :=
  if !validWeight handle weight then
    invalid s!"Semaphore weight {weight} must be positive and no greater than {handle.capacity}"
  else ⟨fun next => .acquireSemaphore handle.id weight (next ())⟩

/-- Attempt to acquire permits without parking or bypassing queued waiters. -/
def tryAcquire
    (handle : Handle) (weight : Nat := 1) : StatefulWorkflow Shared Bool :=
  if !validWeight handle weight then
    invalid s!"Semaphore weight {weight} must be positive and no greater than {handle.capacity}"
  else ⟨fun next => .tryAcquireSemaphore handle.id weight next⟩

/-- Release permits held by the current fiber. -/
def release
    (handle : Handle) (weight : Nat := 1) : StatefulWorkflow Shared Unit :=
  if !validWeight handle weight then
    invalid s!"Semaphore weight {weight} must be positive and no greater than {handle.capacity}"
  else ⟨fun next => .releaseSemaphore handle.id weight (next ())⟩

/-- Run one deterministic computation while holding `weight` permits. -/
def withPermit
    (handle : Handle) (body : StatefulWorkflow Shared α) (weight : Nat := 1) :
    StatefulWorkflow Shared α := do
  acquire handle weight
  let value ← body
  release handle weight
  pure value

end Semaphore

namespace WaitGroup

/-- A scheduler-owned deterministic fan-out/fan-in counter. -/
structure Handle where
  private mk ::
  id : Scheduler.WaitGroupId
deriving BEq, Repr

/-- Allocate a wait group with an optional initial work count. -/
def create (initial : Nat := 0) : StatefulWorkflow Shared Handle :=
  ⟨fun next => .allocateWaitGroup initial fun id => next ⟨id⟩⟩

/-- Add a positive amount of work before launching the corresponding tasks. -/
def add
    (handle : Handle) (delta : Nat := 1) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .addWaitGroup handle.id delta (next ())⟩

/-- Mark a positive amount of registered work complete. -/
def done
    (handle : Handle) (delta : Nat := 1) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .doneWaitGroup handle.id delta (next ())⟩

/-- Park until the registered work count reaches zero. -/
def wait (handle : Handle) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .waitWaitGroup handle.id (next ())⟩

/--
Register and spawn one typed child atomically. The scheduler removes its count
on every child exit, including application failure.
-/
def spawn
    (handle : Handle) (codec : Payloads.Codec α)
    (child : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared (Fiber.Handle α) :=
  ⟨fun next => .spawnWaitGroup handle.id
    (child.run fun value => .done (.value (codec.encode value)))
    (fun id => next ⟨id, codec⟩)⟩

end WaitGroup

namespace Channel

/-- A codec-backed deterministic FIFO channel capability. -/
structure Handle (α : Type) where
  private mk ::
  id : Scheduler.ChannelId
  codec : Payloads.Codec α
  capacity : Nat

/-- The typed result of selecting the first readable channel. -/
inductive First (left right : Type) where
  | left (value : left)
  | right (value : right)

/-- The indexed value selected from an ordered homogeneous channel list. -/
structure Selected (α : Type) where
  index : Nat
  value : α

abbrev SendStatus := Scheduler.ChannelSendStatus

inductive Poll (α : Type) where
  | value (value : α)
  | empty
  | closed

inductive TimedReceive (α : Type) where
  | value (value : α)
  | closed
  | timedOut
  | canceled

/-- Allocate a channel; capacity zero selects rendezvous semantics. -/
def create
    (codec : Payloads.Codec α) (capacity : Nat := 0) :
    StatefulWorkflow Shared (Handle α) :=
  ⟨fun next => .allocateChannel capacity fun id => next ⟨id, codec, capacity⟩⟩

/-- Send one typed value, parking until accepted when the channel is full. -/
def send (handle : Handle α) (value : α) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .sendChannel handle.id (.value (handle.codec.encode value))
    (next ()) (.fail {
      «message» := s!"cannot send on closed channel {handle.id.value}"
    })⟩

/-- Attempt a send and preserve full-versus-closed status. -/
def trySendStatus
    (handle : Handle α) (value : α) : StatefulWorkflow Shared SendStatus :=
  ⟨fun next => .trySendChannel handle.id (.value (handle.codec.encode value))
    next⟩

/-- Attempt a send without parking. -/
def trySend
    (handle : Handle α) (value : α) : StatefulWorkflow Shared Bool :=
  do pure ((← trySendStatus handle value) == .sent)

private def decode
    (handle : Handle α) (result : Internal.ResultEnvelope)
    (next : α → Internal.StatefulProgram Shared) :
    Internal.StatefulProgram Shared :=
  match result with
  | .value payloads =>
      match handle.codec.decode payloads with
      | .ok value => next value
      | .error error => .abort (.malformedData
          s!"channel {handle.id.value}: value is invalid: {repr error}")
  | .terminal _ => .abort (.nondeterminism
      s!"channel {handle.id.value} received a root-only terminal value")

/-- Receive the oldest available typed value, parking when none is available. -/
def receive (handle : Handle α) : StatefulWorkflow Shared α :=
  ⟨fun next => .receiveChannel handle.id fun result =>
    match result with
    | .value result => decode handle result next
    | .closed => .fail {
        «message» :=
          s!"cannot receive from drained closed channel {handle.id.value}"
      }⟩

/-- Receive a value or `none` after a closed channel's buffer is drained. -/
def receiveOrClosed (handle : Handle α) : StatefulWorkflow Shared (Option α) :=
  ⟨fun next => .receiveChannel handle.id fun result =>
    match result with
    | .value result => decode handle result fun value => next (some value)
    | .closed => next none⟩

/-- Probe a channel while distinguishing empty-open from drained-closed. -/
def poll (handle : Handle α) : StatefulWorkflow Shared (Poll α) :=
  ⟨fun next => .tryReceiveChannel handle.id fun result =>
    match result with
    | .value result => decode handle result fun value => next (.value value)
    | .empty => next .empty
    | .closed => next .closed⟩

/-- Attempt to receive one value without parking. -/
def tryReceive (handle : Handle α) : StatefulWorkflow Shared (Option α) :=
  do
    match ← poll handle with
    | .value value => pure (some value)
    | .empty | .closed => pure none

/-- Return buffered values plus blocked sends, matching receive-ready depth. -/
def length (handle : Handle α) : StatefulWorkflow Shared Nat :=
  ⟨fun next => .channelLength handle.id next⟩

/--
Receive from the first of two readable channels. If both are already readable,
the left channel wins deterministically; the other channel remains untouched.
-/
def receiveFirst
    (left : Handle α) (right : Handle β) :
    StatefulWorkflow Shared (First α β) :=
  ⟨fun next => .receiveFirstChannel [left.id, right.id] fun selected result =>
    match result with
    | .closed => .fail {
        «message» := s!"selected drained closed channel {selected.value}"
      }
    | .value result =>
        if selected == left.id then
          decode left result fun value => next (.left value)
        else
          decode right result fun value => next (.right value)⟩

private def findSelected?
    (handles : List (Handle α)) (selected : Scheduler.ChannelId)
    (index : Nat := 0) : Option (Nat × Handle α) :=
  match handles with
  | [] => none
  | handle :: remaining =>
      if handle.id == selected then some (index, handle)
      else findSelected? remaining selected (index + 1)

/--
Receive from the first readable channel in an ordered homogeneous list. Ready
ties use list order and only the selected channel is consumed. An empty list or
duplicate channel is deterministic scheduler misuse.
-/
def receiveAny
    (handles : List (Handle α)) : StatefulWorkflow Shared (Selected α) :=
  ⟨fun next => .receiveFirstChannel (handles.map (·.id)) fun selected result =>
    match findSelected? handles selected with
    | none => .abort (.nondeterminism
        s!"channel selector returned unknown channel {selected.value}")
    | some (index, handle) =>
        match result with
        | .closed => .fail {
            «message» := s!"selected drained closed channel {selected.value}"
          }
        | .value result => decode handle result fun value => next { index, value }⟩

/-- Close the channel, waking blocked receivers and rejecting blocked senders. -/
def close (handle : Handle α) : StatefulWorkflow Shared Unit :=
  ⟨fun next => .closeChannel handle.id (next ())⟩

end Channel

namespace Timer

abbrev Duration := _root_.google.protobuf.Duration

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/-- UI metadata for a durable Timer. -/
structure Options where
  summary : String := ""

private def positiveCanonicalDuration (duration : Duration) : Bool :=
  duration.seconds >= 0 && duration.seconds <= 315_576_000_000 &&
    duration.nanos >= 0 && duration.nanos < 1_000_000_000 &&
    (duration.seconds > 0 || duration.nanos > 0)

private def invalidOptions (detail : String) : StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.handlerFailure detail)⟩

def start
    (attributes : Command.StartTimerAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  match Command.validate (.startTimer attributes) with
  | .error error => invalidOptions s!"Timer options are invalid: {repr error}"
  | .ok () =>
      ⟨fun next =>
        .allocateOperation .timer fun seq =>
          .emit (.createTimer seq attributes cancellationScope) (next ⟨seq⟩)⟩

/-- Start a durable Timer with an explicit protocol identity and replay-stable UI metadata. -/
def startWithOptions
    (attributes : Command.StartTimerAttributes) (options : Options)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  match Command.validate (.startTimer attributes) with
  | .error error => invalidOptions s!"Timer options are invalid: {repr error}"
  | .ok () =>
      ⟨fun next =>
        .allocateOperation .timer fun seq =>
          match operationUserMetadata options.summary with
          | none => .emit (.createTimer seq attributes cancellationScope)
              (next ⟨seq⟩)
          | some metadata =>
              .emit (.createTimerWithMetadata seq attributes metadata
                cancellationScope) (next ⟨seq⟩)⟩

/--
Start a durable Timer for one positive duration. The protocol Timer ID is
derived from the deterministic operation sequence and is therefore stable
across full and sticky replay without becoming application-owned state.
-/
def startFor
    (duration : Duration)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  if !positiveCanonicalDuration duration then
    invalidOptions
      "Timer duration must be a positive canonical protobuf duration"
  else
    ⟨fun next =>
      .allocateOperation .timer fun seq =>
        let attributes : Command.StartTimerAttributes := {
          timer_id := s!"temporal-lean-timer-{seq.value}"
          start_to_fire_timeout := some duration
        }
        .emit (.createTimer seq attributes cancellationScope) (next ⟨seq⟩)⟩

/-- Start a durable Timer with replay-stable UI metadata. -/
def startForWithOptions
    (duration : Duration) (options : Options)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Handle :=
  if !positiveCanonicalDuration duration then
    invalidOptions
      "Timer duration must be a positive canonical protobuf duration"
  else
    ⟨fun next =>
      .allocateOperation .timer fun seq =>
        let attributes : Command.StartTimerAttributes := {
          timer_id := s!"temporal-lean-timer-{seq.value}"
          start_to_fire_timeout := some duration
        }
        match operationUserMetadata options.summary with
        | none => .emit (.createTimer seq attributes cancellationScope)
            (next ⟨seq⟩)
        | some metadata =>
            .emit (.createTimerWithMetadata seq attributes metadata
              cancellationScope) (next ⟨seq⟩)⟩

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

/-- Sleep on an explicitly identified durable Timer with replay-stable UI metadata. -/
def sleepWithOptions
    (attributes : Command.StartTimerAttributes) (options : Options)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.TimerResolution := do
  let handle ← startWithOptions attributes options cancellationScope
  await handle

/-- Sleep for one validated durable duration using an SDK-owned Timer ID. -/
def sleepFor
    (duration : Duration)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.TimerResolution := do
  let handle ← startFor duration cancellationScope
  await handle

end Timer

namespace Channel

/--
Receive one value or race an empty open channel against a durable Timer. If the
channel wins, the losing Timer is canceled and consumed before this returns.
-/
def receiveFor
    (handle : Handle α) (duration : Timer.Duration)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared (TimedReceive α) := do
  match ← poll handle with
  | .value value => pure (.value value)
  | .closed => pure .closed
  | .empty =>
      let timer ← Timer.startFor duration cancellationScope
      let outcome ← ⟨fun next =>
        .receiveChannelOrTimer handle.id timer.seq next⟩
      match outcome with
      | .timer .fired => pure .timedOut
      | .timer .canceled => pure .canceled
      | .channel result =>
          Timer.cancel timer
          match ← Timer.await timer with
          | .fired =>
              ⟨fun _ => .abort (.nondeterminism
                "channel receive won after its timeout Timer fired")⟩
          | .canceled =>
              match result with
              | .closed => pure .closed
              | .value result =>
                  ⟨fun next => decode handle result fun value =>
                    next (.value value)⟩

end Channel

namespace Selector

/-- One typed branch in a deterministic mixed-resource selection. -/
inductive Case (Shared Result : Type) where
  | receive {α : Type} (channel : Channel.Handle α)
      (run : α → StatefulWorkflow Shared Result)
  | promise {α : Type} (future : Promise.Future α)
      (run : Fiber.Exit α → StatefulWorkflow Shared Result)
  | send {α : Type} (channel : Channel.Handle α) (value : α)
      (run : StatefulWorkflow Shared Result)
  | otherwise (run : StatefulWorkflow Shared Result)

private def decodeChannel
    (handle : Channel.Handle α) (result : Internal.ResultEnvelope)
    (next : α → Internal.StatefulProgram Shared) :
    Internal.StatefulProgram Shared :=
  match result with
  | .value payloads =>
      match handle.codec.decode payloads with
      | .ok value => next value
      | .error error => .abort (.malformedData
          s!"channel {handle.id.value}: value is invalid: {repr error}")
  | .terminal _ => .abort (.nondeterminism
      s!"channel {handle.id.value} received a root-only terminal value")

private def decodePromise
    (future : Promise.Future α) (exit : Scheduler.FiberExit Internal.ResultEnvelope)
    (next : Fiber.Exit α → Internal.StatefulProgram Shared) :
    Internal.StatefulProgram Shared :=
  match exit with
  | .failed failure => next (.failed failure)
  | .completed (.value payloads) =>
      match future.codec.decode payloads with
      | .ok value => next (.completed value)
      | .error error => .abort (.malformedData
          s!"promise {future.id.value}: result data is invalid: {repr error}")
  | .completed (.terminal _) => .abort (.nondeterminism
      s!"promise {future.id.value} contained a root-only terminal result")

private def compileCase
    (next : Result → Internal.StatefulProgram Shared) :
    Case Shared Result →
      Scheduler.SelectCase (Internal.StatefulProgram Shared)
        Internal.ResultEnvelope
  | .receive channel run => .receive channel.id fun result =>
      match result with
      | .closed => .fail {
          «message» := s!"selected drained closed channel {channel.id.value}"
        }
      | .value result => decodeChannel channel result fun value =>
          (run value).run next
  | .promise future run => .promise future.id fun exit =>
      decodePromise future exit fun value => (run value).run next
  | .send channel value run => .send channel.id
      (.value (channel.codec.encode value)) fun status =>
        match status with
        | .sent => run.run next
        | .closed => .fail {
            «message» := s!"cannot send on closed channel {channel.id.value}"
          }
        | .full => .abort (.nondeterminism
            s!"selected send on channel {channel.id.value} was not ready")
  | .otherwise run => .default (run.run next)

/--
Select exactly one ready branch in list order. Promise, channel receive, and
channel send cases park atomically when none is ready; `otherwise` runs only
when no resource case is ready. Losing cases are retired before the selected
branch runs.
-/
def select
    (cases : List (Case Shared Result)) : StatefulWorkflow Shared Result :=
  ⟨fun next => .select (cases.map (compileCase next))⟩

end Selector

namespace WorkflowState

/-- Options for a condition wait with one durable timeout Timer. -/
structure AwaitOptions where
  timeout : Timer.Duration
  timerOptions : Timer.Options := {}

/--
Wait until `predicate` is satisfied or one durable timeout elapses. An already
true predicate emits no Timer. When a later state transition wins, the SDK
cancels and consumes the losing Timer before returning; when the Timer wins,
the scheduler removes the parked predicate before resuming.
-/
def awaitForWithOptions
    (options : AwaitOptions) (predicate : Shared → Bool)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared ConditionWaitResult := do
  if predicate (← get) then
    pure .satisfied
  else
    let timer ← Timer.startForWithOptions options.timeout options.timerOptions
      cancellationScope
    let outcome ← ⟨fun next =>
      .waitConditionOrTimer predicate timer.seq next⟩
    match outcome with
    | .satisfied =>
        Timer.cancel timer
        match ← Timer.await timer with
        | .canceled => pure .satisfied
        | .fired =>
            ⟨fun _ => .abort (.nondeterminism
              "condition won after its timeout Timer fired")⟩
    | .timedOut => pure .timedOut
    | .canceled => pure .canceled

/-- Wait for a condition with an unannotated durable timeout Timer. -/
def awaitFor
    (duration : Timer.Duration) (predicate : Shared → Bool)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared ConditionWaitResult :=
  awaitForWithOptions { timeout := duration } predicate cancellationScope

end WorkflowState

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
  /-- Single-line UI summary for the scheduled Activity. -/
  summary : String := ""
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
  outputConverter : _root_.Temporal.PayloadCodec.DataConverter Output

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

private def validOptionalDuration : Option Duration → Bool
  | none => true
  | some timeout => positiveCanonicalDuration timeout

private def durationLessThan (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def validTimeoutFailureType (value : String) : Bool :=
  value == "TemporalTimeout:StartToClose" ||
    value == "TemporalTimeout:ScheduleToStart" ||
    value == "TemporalTimeout:ScheduleToClose" ||
    value == "TemporalTimeout:Heartbeat" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_START" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT"

private def validateTypedOptions
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (options : Options) : Except String Unit := do
  unless validCloseTimeouts options.closeTimeouts do
    throw s!"Activity '{definition.name}' close timeouts must be positive canonical protobuf durations"
  unless _root_.Temporal.Identifiers.isSafeNonBlank definition.name do
    throw s!"Activity type '{definition.name}' is not a safe nonblank identity"
  unless options.activityId.isEmpty ||
      _root_.Temporal.Identifiers.isSafeNonBlank options.activityId do
    throw s!"Activity '{definition.name}' ID '{options.activityId}' is not a safe nonblank identity"
  if let some taskQueue := options.taskQueue then
    unless _root_.Temporal.Identifiers.isSafeNonBlank taskQueue do
      throw s!"Activity '{definition.name}' task queue '{taskQueue}' is not a safe nonblank identity"
  unless validOptionalDuration options.scheduleToStartTimeout do
    throw s!"Activity '{definition.name}' schedule-to-start timeout must be a positive canonical protobuf duration"
  unless validOptionalDuration options.heartbeatTimeout do
    throw s!"Activity '{definition.name}' heartbeat timeout must be a positive canonical protobuf duration"
  if let some retryPolicy := options.retryPolicy then
    unless validOptionalDuration retryPolicy.initial_interval &&
        validOptionalDuration retryPolicy.maximum_interval do
      throw s!"Activity '{definition.name}' RetryPolicy durations must be positive canonical protobuf durations"
    let coefficient := retryPolicy.backoff_coefficient
    unless coefficient == 0.0 ||
        (coefficient.isFinite && coefficient >= 1.0) do
      throw s!"Activity '{definition.name}' RetryPolicy requires a finite backoff coefficient of zero or at least one"
    unless retryPolicy.maximum_attempts >= 0 do
      throw s!"Activity '{definition.name}' RetryPolicy maximum attempts must be nonnegative"
    if let some maximum := retryPolicy.maximum_interval then
      let initial := retryPolicy.initial_interval.getD { seconds := 1 }
      if durationLessThan maximum initial then
        throw s!"Activity '{definition.name}' RetryPolicy maximum interval precedes its initial interval"
    for failureType in retryPolicy.non_retryable_error_types do
      if failureType.startsWith "TemporalTimeout:" &&
          !validTimeoutFailureType failureType then
        throw s!"Activity '{definition.name}' RetryPolicy contains unknown timeout failure type '{failureType}'"
  if let some priority := options.priority then
    unless priority.priority_key >= 0 do
      throw s!"Activity '{definition.name}' Priority key must be nonnegative"
    if priority.fairness_key.toUTF8.size > 64 then
      throw s!"Activity '{definition.name}' Priority fairness key exceeds 64 UTF-8 bytes"
    unless priority.fairness_weight.isFinite &&
        priority.fairness_weight >= 0.0 do
      throw s!"Activity '{definition.name}' Priority fairness weight must be finite and nonnegative"

private def typedAttributes
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (encodedInput : Activation.Payloads) (options : Options)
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
    input := some encodedInput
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
  match validateTypedOptions definition options with
  | .error detail => ⟨fun _ => .abort (.handlerFailure detail)⟩
  | .ok () => match definition.inputConverter.encode input with
  | .error error =>
      ⟨fun _ => .abort (.handlerFailure
        s!"Activity '{definition.name}' input encoding failed: {repr error}")⟩
  | .ok encodedInput =>
      ⟨fun next =>
        .allocateOperation .activity fun seq =>
          let attributes := typedAttributes definition encodedInput options seq
          let continuation :=
            next ⟨⟨seq⟩, definition.name, definition.outputConverter⟩
          match operationUserMetadata options.summary with
          | none => .emit (.createActivity seq options.cancellationPolicy
              attributes options.cancellationScope) continuation
          | some metadata =>
              .emit (.createActivityWithMetadata seq
                options.cancellationPolicy attributes metadata
                options.cancellationScope) continuation⟩

/-- Request cancellation of a typed Activity future. -/
def cancelTyped
    (handle : TypedHandle Output)
    (details : Option Activation.Payloads := none) :
    StatefulWorkflow Shared Unit :=
  cancel handle.raw details

private def malformedTypedResult
    (handle : TypedHandle Output) (error : _root_.Temporal.PayloadCodec.Error) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData
    s!"Activity '{handle.activityName}' result data is invalid: {repr error}")⟩

/-- Await a typed Activity while preserving every server result family. -/
def awaitTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (Result Output) := do
  match ← await handle.raw with
  | .completed result =>
      let payloads := result.getD { payloads := #[] }
      match handle.outputConverter.decode payloads with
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

abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev CloseTimeouts := Activity.CloseTimeouts

/--
Workflow-side policy for one typed worker-local Activity invocation. Unlike
the raw Worker compatibility boundary, this typed boundary rejects malformed
timeout and RetryPolicy fields deterministically before scheduler allocation.
-/
structure Options where
  closeTimeouts : CloseTimeouts
  /-- Single-line UI summary for the Local Activity marker. -/
  summary : String := ""
  activityId : String := ""
  header : Option Activation.Header := none
  scheduleToStartTimeout : Option Duration := none
  retryPolicy : Option RetryPolicy := none
  localRetryThreshold : Option Duration := none
  cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED
  cancellationScope : CancellationScope := .inherit

/-- Duration field attribution for deterministic typed-option failures. -/
inductive DurationField where
  | scheduleToClose
  | scheduleToStart
  | startToClose
  | retryInitialInterval
  | retryMaximumInterval
  | localRetryThreshold
deriving BEq, DecidableEq, Repr

/-- A typed Local Activity option rejected before scheduler allocation. -/
inductive OptionsError where
  | invalidActivityType (value : String)
  | invalidActivityId (value : String)
  | invalidDuration (field : DurationField)
  | invalidRetryBackoffCoefficient (value : Float)
  | invalidRetryMaximumAttempts (value : Int32)
  | unknownCancellationType (value : Int32)
deriving Repr

private def positiveCanonicalDuration (value : Duration) : Bool :=
  value.seconds >= 0 && value.seconds <= 315_576_000_000 &&
    value.nanos >= 0 && value.nanos < 1_000_000_000 &&
    (value.seconds > 0 || value.nanos > 0)

private def nonnegativeCanonicalDuration (value : Duration) : Bool :=
  value.seconds >= 0 && value.seconds <= 315_576_000_000 &&
    value.nanos >= 0 && value.nanos < 1_000_000_000

private def validatePositiveDuration
    (field : DurationField) (value : Duration) : Except OptionsError Unit :=
  unless positiveCanonicalDuration value do
    throw (.invalidDuration field)

private def validateOptionalPositiveDuration
    (field : DurationField) (value : Option Duration) :
    Except OptionsError Unit := do
  if let some duration := value then
    validatePositiveDuration field duration

private def validateOptionalNonnegativeDuration
    (field : DurationField) (value : Option Duration) :
    Except OptionsError Unit := do
  if let some duration := value then
    unless nonnegativeCanonicalDuration duration do
      throw (.invalidDuration field)

/-- Validate a typed Local Activity invocation before it owns scheduler state. -/
def Options.validate
    (options : Options) (activityType : String) : Except OptionsError Unit := do
  unless _root_.Temporal.Identifiers.isSafeNonBlank activityType do
    throw (.invalidActivityType activityType)
  unless options.activityId.isEmpty ||
      _root_.Temporal.Identifiers.isSafeNonBlank options.activityId do
    throw (.invalidActivityId options.activityId)
  match options.closeTimeouts with
  | .scheduleToClose timeout =>
      validatePositiveDuration .scheduleToClose timeout
  | .startToClose timeout =>
      validatePositiveDuration .startToClose timeout
  | .both scheduleToClose startToClose =>
      validatePositiveDuration .scheduleToClose scheduleToClose
      validatePositiveDuration .startToClose startToClose
  validateOptionalPositiveDuration .scheduleToStart
    options.scheduleToStartTimeout
  validateOptionalNonnegativeDuration .localRetryThreshold
    options.localRetryThreshold
  if let some retryPolicy := options.retryPolicy then
    validateOptionalNonnegativeDuration .retryInitialInterval
      retryPolicy.initial_interval
    validateOptionalNonnegativeDuration .retryMaximumInterval
      retryPolicy.maximum_interval
    let coefficient := retryPolicy.backoff_coefficient
    unless coefficient == 0.0 ||
        (coefficient.isFinite && coefficient >= 1.0) do
      throw (.invalidRetryBackoffCoefficient coefficient)
    unless retryPolicy.maximum_attempts >= 0 do
      throw (.invalidRetryMaximumAttempts retryPolicy.maximum_attempts)
  unless options.cancellationType.isKnown do
    throw (.unknownCancellationType options.cancellationType.toInt32)

/-- A deterministic future for one worker-local Activity execution. -/
structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/--
Queue one generated SDK Core Local Activity request. The operation sequence is
owned by the Workflow scheduler. This raw compatibility API retains its
historical `TRY_CANCEL` default; the typed API uses SDK Core's recommended
`WAIT_CANCELLATION_COMPLETED` language default. Callers should leave the
generated `seq` and `cancellation_type` fields at zero and select policy here.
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

private def canonicalTimestamp
    (value : _root_.google.protobuf.Timestamp) : Bool :=
  -62_135_596_800 <= value.seconds &&
    value.seconds <= 253_402_300_799 &&
    value.nanos >= 0 && value.nanos < 1_000_000_000

private inductive BackoffValidation where
  | rawCompatible
  | strictTyped

private def checkedBackoff
    (validation : BackoffValidation)
    (backoff : _root_.coresdk.activity_result.DoBackoff) :
    Except String
      (UInt32 × Duration × Option _root_.google.protobuf.Timestamp) := do
  if backoff.attempt == 0 then
    throw "durable backoff omitted its next attempt"
  let some duration := backoff.backoff_duration
    | throw "durable backoff omitted its duration"
  match validation with
  | .rawCompatible =>
      pure (backoff.attempt, duration, backoff.original_schedule_time)
  | .strictTyped =>
      unless nonnegativeCanonicalDuration duration do
        throw "durable backoff duration is not canonical and nonnegative"
      let some originalScheduleTime := backoff.original_schedule_time
        | throw "durable backoff omitted its original schedule time"
      unless canonicalTimestamp originalScheduleTime do
        throw "durable backoff original schedule time is not canonical"
      pure (backoff.attempt, duration, some originalScheduleTime)

private partial def awaitTerminal
    (handle : Handle)
    (request : Request)
    (cancellationType : CancellationType)
    (cancellationScope : CancellationScope)
    (backoffValidation : BackoffValidation) :
    StatefulWorkflow Shared Activation.LocalActivityResolution := do
  let resolution ← await handle
  match resolution.status with
  | some (.backoff backoff) =>
      match checkedBackoff backoffValidation backoff with
      | .error detail => malformedResolution detail
      | .ok (attempt, duration, originalScheduleTime) =>
          let timer ← Timer.sleep
            (backoffTimerAttributes handle attempt duration)
            cancellationScope
          match timer with
          | .canceled => pure canceledDuringBackoff
          | .fired =>
              let nextRequest := {
                request with
                seq := 0
                attempt
                original_schedule_time := originalScheduleTime
              }
              let nextHandle ← start nextRequest cancellationType
                cancellationScope
              awaitTerminal nextHandle nextRequest cancellationType
                cancellationScope backoffValidation
  | some (.completed _) | some (.failed _) | some (.cancelled _) =>
      pure resolution
  | none => malformedResolution "status is missing"

/--
Execute a Local Activity through any durable backoff requested by SDK Core.
Each durable wait is an ordinary Temporal Timer, followed by a fresh global
operation sequence carrying Core's next attempt and original schedule time.
Cancellation during that Timer returns a direct canceled Core resolution and
does not create another attempt.
-/
def execute
    (request : Request)
    (cancellationType : CancellationType := .TRY_CANCEL)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared Activation.LocalActivityResolution := do
  let handle ← start request cancellationType cancellationScope
  awaitTerminal handle request cancellationType cancellationScope
    .rawCompatible

/-- A typed future for exactly one Local Activity attempt group. -/
structure TypedHandle (Output : Type) where
  private mk ::
  private raw : Handle
  activityName : String
  activityId : String
  private request : Request
  private cancellationScope : CancellationScope
  private outputConverter : _root_.Temporal.PayloadCodec.DataConverter Output

/--
The resolution of one Local Activity attempt group. Durable backoff remains
explicit because it starts a Timer and then a new scheduler operation.
-/
inductive AttemptResult (Output : Type) where
  | completed (value : Output)
  | failed (failure : Failure)
  | canceled (failure : Failure)
  | backoff (value : _root_.coresdk.activity_result.DoBackoff)

/-- Terminal typed Local Activity result after following durable backoff. -/
inductive Result (Output : Type) where
  | completed (value : Output)
  | failed (failure : Failure)
  | canceled (failure : Failure)
deriving Inhabited

private def durationLessThan (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def minimumDuration (left right : Duration) : Duration :=
  if durationLessThan left right then left else right

private def closeTimeoutValues :
    CloseTimeouts → Option Duration × Option Duration
  | .scheduleToClose timeout => (some timeout, none)
  | .startToClose timeout => (none, some timeout)
  | .both scheduleToClose startToClose =>
      (some scheduleToClose, some startToClose)

private def normalizedRetryPolicy : Option RetryPolicy → Option RetryPolicy
  | none => none
  | some policy =>
      let initial := policy.initial_interval.getD { seconds := 1 }
      let maximum := policy.maximum_interval.map fun value =>
        if durationLessThan value initial then initial else value
      some {
        policy with
        backoff_coefficient :=
          if policy.backoff_coefficient == 0.0 then 2.0
          else policy.backoff_coefficient
        maximum_interval := maximum
      }

private def typedRequest
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (encodedArguments : Array _root_.temporal.api.common.v1.Payload)
    (options : Options)
    (activityId : String) : Request :=
  let (scheduleToClose, requestedStartToClose) :=
    closeTimeoutValues options.closeTimeouts
  let scheduleToStart := match scheduleToClose,
      options.scheduleToStartTimeout with
    | some total, some waiting => some (minimumDuration waiting total)
    | some total, none => some total
    | none, waiting => waiting
  let startToClose := match scheduleToClose, requestedStartToClose with
    | some total, some running => some (minimumDuration running total)
    | _, running => running
  {
    activity_id := activityId
    activity_type := definition.name
    headers := options.header.map (fun header => header.fields) |>.getD {}
    arguments := encodedArguments
    schedule_to_close_timeout := scheduleToClose
    schedule_to_start_timeout := scheduleToStart
    start_to_close_timeout := startToClose
    retry_policy := normalizedRetryPolicy options.retryPolicy
    local_retry_threshold := some <|
      options.localRetryThreshold.getD { seconds := 60 }
    cancellation_type := options.cancellationType
  }

private def invalidTypedOptions
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (error : OptionsError) : StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.handlerFailure
    s!"Local Activity '{definition.name}' options are invalid: {repr error}")⟩

/-- Schedule one typed Local Activity attempt group in deterministic order. -/
def startTyped
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (TypedHandle Output) :=
  match options.validate definition.name with
  | .error error => invalidTypedOptions definition error
  | .ok () =>
      match definition.inputConverter.encode input with
      | .error error =>
          ⟨fun _ => .abort (.handlerFailure
            s!"Local Activity '{definition.name}' input encoding failed: {repr error}")⟩
      | .ok encoded =>
          ⟨fun next =>
            .allocateOperation .localActivity fun seq =>
              let activityId :=
                if options.activityId.isEmpty then toString seq.value
                else options.activityId
              let request := typedRequest definition encoded.payloads options activityId
              let continuation := next ⟨⟨seq⟩, definition.name,
                activityId, request, options.cancellationScope,
                definition.outputConverter⟩
              match operationUserMetadata options.summary with
              | none => .emit (.createLocalActivity seq request
                  options.cancellationScope) continuation
              | some metadata =>
                  .emit (.createLocalActivityWithMetadata seq request metadata
                    options.cancellationScope) continuation⟩

/-- Request cancellation of this exact typed Local Activity attempt group. -/
def cancelTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared Unit :=
  cancel handle.raw

private def malformedTypedResolution
    (handle : TypedHandle Output) (detail : String) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData
    s!"Local Activity '{handle.activityName}' ('{handle.activityId}') resolution is invalid: {detail}")⟩

private def decodeTypedResolution
    (handle : TypedHandle Output)
    (resolution : Activation.LocalActivityResolution) :
    StatefulWorkflow Shared (AttemptResult Output) := do
  match resolution.status with
  | some (.completed completed) =>
      let some payload := completed.result
        | malformedTypedResolution handle "completed result payload is missing"
      match handle.outputConverter.decode { payloads := #[payload] } with
      | .ok value => pure (.completed value)
      | .error error =>
          malformedTypedResolution handle
            s!"completed result data cannot be decoded: {repr error}"
  | some (.failed failed) =>
      let some failure := failed.failure
        | malformedTypedResolution handle "failure is missing"
      pure (.failed failure)
  | some (.cancelled canceled) =>
      let some failure := canceled.failure
        | malformedTypedResolution handle "cancellation failure is missing"
      pure (.canceled failure)
  | some (.backoff backoff) =>
      match checkedBackoff .strictTyped backoff with
      | .ok _ => pure (.backoff backoff)
      | .error detail => malformedTypedResolution handle detail
  | none => malformedTypedResolution handle "status is missing"

/-- Await one typed attempt group, retaining durable backoff as a value. -/
def awaitTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (AttemptResult Output) := do
  decodeTypedResolution handle (← await handle.raw)

/--
Schedule and await exactly one typed Local Activity attempt group. This is an
inspection/custom-control-flow API: a returned backoff is not itself a typed
continuation. Use `executeTyped` to preserve the frozen request automatically
through its Timer and later attempt.
-/
def executeOnceTyped
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (AttemptResult Output) := do
  let handle ← startTyped definition input options
  awaitTyped handle

/--
Execute a typed Local Activity through every durable backoff Timer. The
cancellation scope, stable identity, arguments, headers, and retry settings
are preserved when a later attempt receives a fresh operation sequence.
-/
def executeTyped
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (Result Output) := do
  let handle ← startTyped definition input options
  let resolution ← awaitTerminal handle.raw handle.request
    handle.request.cancellation_type handle.cancellationScope .strictTyped
  match ← decodeTypedResolution handle resolution with
  | .completed value => pure (.completed value)
  | .failed failure => pure (.failed failure)
  | .canceled failure => pure (.canceled failure)
  | .backoff _ =>
      malformedTypedResolution handle
        "terminal durable driver returned an unresolved backoff"

/-- Execute a typed Local Activity and propagate its exact terminal Failure. -/
def executeTypedOrFail
    (definition : _root_.Temporal.Activity.Definition Input Output)
    (input : Input) (options : Options) : StatefulWorkflow Shared Output := do
  match ← executeTyped definition input options with
  | .completed value => pure value
  | .failed failure | .canceled failure => Workflow.fail failure

end LocalActivity

namespace Child

abbrev CancellationType := Machine.Child.CancellationType
abbrev StartStatus :=
  _root_.coresdk.workflow_activation.ResolveChildWorkflowExecutionStart.status_Type
abbrev StartFailure :=
  _root_.coresdk.workflow_activation.ResolveChildWorkflowExecutionStartFailure
abbrev StartResolution := Activation.ResolveChildStart
abbrev ResultStatus := Machine.Child.ResultStatus
abbrev Resolution := Activation.ResolveChild
abbrev Failure := Activation.Failure

structure Handle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/-- A canonical Child start that did not produce a result-wait capability. -/
inductive StartError where
  | failed (failure : StartFailure)
  | cancelled (failure : Failure)

/-- Evidence that the Child started and can therefore produce a result job. -/
structure Started where
  private mk ::
  handle : Handle
  resolution : StartResolution

/--
The first Child phase observed by a paired wait. Immediate cancellation can
publish a terminal result before SDK Core publishes a successful start.
-/
inductive StartOrResult where
  | started (started : Started)
  | resolved (resolution : Resolution)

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

/--
Start a Child while preserving the deprecated wire `control` field exactly.
Use this for replay interoperability with producers which recorded it empty;
the ordinary `start` retains Lean's historical generated control identity.
-/
def startPreservingControl
    (attributes : Command.StartChildWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit)
    (cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED) :
    StatefulWorkflow Shared Handle :=
  ⟨fun next =>
    .allocateOperation .child fun seq =>
      .emit (.createChildPreservingControl seq attributes cancellationScope
        cancellationType) (next ⟨seq⟩)⟩

def cancel
    (handle : Handle)
    (reason : String := "") :
    StatefulWorkflow Shared Unit :=
  ⟨fun next => .emit (.cancelChild handle.seq reason) (next ())⟩

private def awaitInitialResolution (handle : Handle) :
    StatefulWorkflow Shared Activation.ChildInitialResolution :=
  ⟨fun next => .waitChildInitial handle.seq next⟩

private def decodeStarted
    (handle : Handle) (resolution : StartResolution) :
    StatefulWorkflow Shared (Except StartError Started) :=
  match resolution.status with
  | some (.succeeded _) => pure (.ok ⟨handle, resolution⟩)
  | some (.failed failure) => pure (.error (.failed failure))
  | some (.cancelled cancelled) =>
      match cancelled.failure with
      | some failure => pure (.error (.cancelled failure))
      | none => ⟨fun _ => .abort (.malformedData
          "Child start cancellation omitted its canonical Failure")⟩
  | none => ⟨fun _ => .abort (.malformedData
      "Child start resolution omitted its canonical status")⟩

/--
Await the canonical start status. Failed and cancelled starts return their
exact generated data; only success yields a result-wait capability. If an
immediate cancellation result wins the start race, its exact Failure is
reported as a cancelled start instead of stranding a direct start waiter.
-/
def awaitStarted (handle : Handle) :
    StatefulWorkflow Shared (Except StartError Started) := do
  match ← awaitInitialResolution handle with
  | .start resolution => decodeStarted handle resolution
  | .result resolution =>
      match resolution.result with
      | some result =>
          match result.status with
          | some (.cancelled cancelled) =>
              match cancelled.failure with
              | some failure => pure (.error (.cancelled failure))
              | none => ⟨fun _ => .abort (.malformedData
                  "Early Child cancellation omitted its canonical Failure")⟩
          | _ => ⟨fun _ => .abort (.malformedData
              "A non-cancellation Child result preceded its successful start")⟩
      | none => ⟨fun _ => .abort (.malformedData
          "Early Child resolution omitted its canonical result")⟩

/--
Await whichever Child phase is observable first. Use this after cancellation:
an unscheduled Child returns a start error, while an in-flight Child using an
immediate policy can return its canonical terminal result before any start
resolution. A successful start returns a result-wait capability.
-/
def awaitStartOrResult (handle : Handle) :
    StatefulWorkflow Shared (Except StartError StartOrResult) := do
  let initial ← awaitInitialResolution handle
  match initial with
  | .result resolution => pure (.ok (.resolved resolution))
  | .start resolution =>
      match ← decodeStarted handle resolution with
      | .ok started => pure (.ok (.started started))
      | .error error => pure (.error error)

/-- Await the canonical terminal result after the Child has started. -/
def awaitResult (started : Started) : StatefulWorkflow Shared Resolution :=
  ⟨fun next => .waitChildResult started.handle.seq next⟩

/--
Await a Child through start and completion while preserving immediate
result-before-start cancellation. Failed or locally cancelled starts are
returned separately from canonical terminal results.
-/
def awaitOutcome (handle : Handle) :
    StatefulWorkflow Shared (Except StartError Resolution) := do
  match ← awaitStartOrResult handle with
  | .error error => pure (.error error)
  | .ok (.resolved resolution) => pure (.ok resolution)
  | .ok (.started started) => pure (.ok (← awaitResult started))

abbrev Duration := _root_.google.protobuf.Duration
abbrev RetryPolicy := _root_.temporal.api.common.v1.RetryPolicy
abbrev Memo := _root_.temporal.api.common.v1.Memo
abbrev SearchAttributes := _root_.temporal.api.common.v1.SearchAttributes
abbrev Priority := _root_.temporal.api.common.v1.Priority
abbrev ParentClosePolicy := _root_.temporal.api.enums.v1.ParentClosePolicy
abbrev WorkflowIdReusePolicy :=
  _root_.temporal.api.enums.v1.WorkflowIdReusePolicy
abbrev VersioningOverride :=
  _root_.temporal.api.workflow.v1.VersioningOverride

/-- Typed Child Workflow start and cancellation options. -/
structure Options where
  workflowId : String
  /-- Fixed UI summary for the Child Workflow execution. -/
  staticSummary : String := ""
  /-- Fixed UI details for the Child Workflow execution. -/
  staticDetails : String := ""
  taskQueue : Option String := none
  workflowExecutionTimeout : Option Duration := none
  workflowRunTimeout : Option Duration := none
  workflowTaskTimeout : Option Duration := none
  parentClosePolicy : ParentClosePolicy :=
    .PARENT_CLOSE_POLICY_UNSPECIFIED
  workflowIdReusePolicy : WorkflowIdReusePolicy :=
    .WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
  retryPolicy : Option RetryPolicy := none
  cronSchedule : String := ""
  header : Option Activation.Header := none
  memo : Option Memo := none
  searchAttributes : Option SearchAttributes := none
  priority : Option Priority := none
  versioningOverride : Option VersioningOverride := none
  cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED
  cancellationScope : CancellationScope := .inherit

/-- A typed Child future carrying its shared result codec. -/
structure TypedHandle (Output : Type) where
  private mk ::
  raw : Handle
  workflowName : String
  workflowId : String
  resultConverter : _root_.Temporal.PayloadCodec.DataConverter Output

/-- Evidence that a typed Child has started and can produce a result. -/
structure TypedStarted (Output : Type) where
  private mk ::
  raw : Started
  handle : TypedHandle Output

/-- Typed terminal Child result; canonical failures remain recoverable values. -/
inductive Result (Output : Type) where
  | completed (value : Output)
  | failed (failure : Failure)
  | cancelled (failure : Failure)

/-- First typed phase in the start-versus-early-result race. -/
inductive TypedStartOrResult (Output : Type) where
  | started (started : TypedStarted Output)
  | resolved (result : Result Output)

private def positiveCanonicalDuration (timeout : Duration) : Bool :=
  timeout.seconds >= 0 && timeout.seconds <= 315_576_000_000 &&
    timeout.nanos >= 0 && timeout.nanos < 1_000_000_000 &&
    (timeout.seconds > 0 || timeout.nanos > 0)

private def validOptionalDuration : Option Duration → Bool
  | none => true
  | some timeout => positiveCanonicalDuration timeout

private def validWorkflowTaskTimeout : Option Duration → Bool
  | none => true
  | some timeout =>
      timeout.seconds < 120 ||
        (timeout.seconds == 120 && timeout.nanos == 0)

private def validRetryPolicyDurations : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      validOptionalDuration policy.initial_interval &&
        validOptionalDuration policy.maximum_interval

private def validRetryPolicyScalars : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      let coefficient := policy.backoff_coefficient
      (coefficient == 0.0 ||
        (coefficient.isFinite && coefficient >= 1.0)) &&
        policy.maximum_attempts >= 0

private def durationLessThan (left right : Duration) : Bool :=
  left.seconds < right.seconds ||
    (left.seconds == right.seconds && left.nanos < right.nanos)

private def validRetryPolicyOrder : Option RetryPolicy → Bool
  | none => true
  | some policy =>
      match policy.maximum_interval with
      | none => true
      | some maximum =>
          !durationLessThan maximum
            (policy.initial_interval.getD { seconds := 1 })

private def validTimeoutFailureType (value : String) : Bool :=
  value == "TemporalTimeout:StartToClose" ||
    value == "TemporalTimeout:ScheduleToStart" ||
    value == "TemporalTimeout:ScheduleToClose" ||
    value == "TemporalTimeout:Heartbeat" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_START_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_START" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_SCHEDULE_TO_CLOSE" ||
    value == "TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT"

private def validRetryPolicyFailureTypes : Option RetryPolicy → Bool
  | none => true
  | some policy => policy.non_retryable_error_types.all fun failureType =>
      !failureType.startsWith "TemporalTimeout:" ||
        validTimeoutFailureType failureType

private def validatePriority
    (workflowName : String) (priority : Option Priority) :
    Except String Unit := do
  let some priority := priority | return
  unless priority.priority_key >= 0 do
    throw s!"Child Workflow '{workflowName}' Priority key must be nonnegative"
  if priority.fairness_key.toUTF8.size > 64 then
    throw s!"Child Workflow '{workflowName}' Priority fairness key exceeds 64 UTF-8 bytes"
  unless priority.fairness_weight.isFinite &&
      priority.fairness_weight >= 0.0 do
    throw s!"Child Workflow '{workflowName}' Priority fairness weight must be finite and nonnegative"

private def validateVersioningOverride
    (workflowName : String) (versioning : Option VersioningOverride) :
    Except String Unit := do
  let some versioning := versioning | return
  let currentOnly : VersioningOverride := { override := versioning.override }
  let usesOnlyCurrentFields := match
      _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic versioning,
      _root_.temporal.api.workflow.v1.VersioningOverride.encodeWithOptions
        Protobuf.Encoding.EncodeOptions.withDeterministic currentOnly with
    | .ok versioning, .ok currentOnly => versioning == currentOnly
    | _, _ => false
  unless usesOnlyCurrentFields do
    throw s!"Child Workflow '{workflowName}' VersioningOverride uses deprecated fields"
  match versioning.override with
  | some (.pinned pinned) =>
      unless pinned.behavior.isKnown && pinned.version.any (fun version =>
          _root_.Temporal.Identifiers.isSafeNonBlank
            version.deployment_name &&
          _root_.Temporal.Identifiers.isSafeNonBlank version.build_id) do
        throw s!"Child Workflow '{workflowName}' pinned VersioningOverride requires safe deployment and build identities"
  | some (.auto_upgrade enabled) =>
      unless enabled do
        throw s!"Child Workflow '{workflowName}' auto-upgrade VersioningOverride must be enabled"
  | some (.one_time oneTime) =>
      unless oneTime.target_deployment_version.any (fun version =>
          _root_.Temporal.Identifiers.isSafeNonBlank
            version.deployment_name &&
          _root_.Temporal.Identifiers.isSafeNonBlank version.build_id) do
        throw s!"Child Workflow '{workflowName}' one-time VersioningOverride requires safe deployment and build identities"
  | none =>
      throw s!"Child Workflow '{workflowName}' VersioningOverride omitted its current override"

private def safeIdentity (value : String) : Bool :=
  _root_.Temporal.Identifiers.isSafeNonBlank value

private def normalizedInput (payloads : Activation.Payloads) :
    Option Activation.Payloads :=
  if payloads.payloads.isEmpty then none else some payloads

private def typedAttributes
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (encodedInput : Activation.Payloads) (options : Options) :
    Command.StartChildWorkflowAttributes := {
  workflow_id := options.workflowId
  workflow_type := some { name := definition.name }
  task_queue := options.taskQueue.map fun name => {
    name
    kind := Temporal.Proto.taskQueueKindNormal
  }
  input := normalizedInput encodedInput
  workflow_execution_timeout := options.workflowExecutionTimeout
  workflow_run_timeout := options.workflowRunTimeout
  workflow_task_timeout := options.workflowTaskTimeout
  parent_close_policy := options.parentClosePolicy
  workflow_id_reuse_policy := options.workflowIdReusePolicy
  retry_policy := options.retryPolicy
  cron_schedule := options.cronSchedule
  header := options.header
  memo := options.memo
  search_attributes := options.searchAttributes
  priority := options.priority
  versioning_override := options.versioningOverride
}

private def validateTypedStart
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (attributes : Command.StartChildWorkflowAttributes)
    (options : Options) : Except String Unit := do
  unless safeIdentity definition.name do
    throw s!"Child Workflow type '{definition.name}' is not a safe nonblank identity"
  unless safeIdentity options.workflowId do
    throw s!"Child Workflow ID '{options.workflowId}' is not a safe nonblank identity"
  if let some taskQueue := options.taskQueue then
    unless safeIdentity taskQueue do
      throw s!"Child Workflow task queue '{taskQueue}' is not a safe nonblank identity"
  unless validOptionalDuration options.workflowExecutionTimeout &&
      validOptionalDuration options.workflowRunTimeout &&
      validOptionalDuration options.workflowTaskTimeout &&
      validRetryPolicyDurations options.retryPolicy do
    throw s!"Child Workflow '{definition.name}' timeouts must be positive canonical protobuf durations"
  unless validWorkflowTaskTimeout options.workflowTaskTimeout do
    throw s!"Child Workflow '{definition.name}' Workflow Task timeout must not exceed 120 seconds"
  match options.workflowExecutionTimeout, options.workflowRunTimeout with
  | some execution, some run =>
      if durationLessThan execution run then
        throw s!"Child Workflow '{definition.name}' run timeout exceeds its execution timeout"
  | _, _ => pure ()
  let effectiveRunTimeout :=
    options.workflowRunTimeout.orElse fun _ =>
      options.workflowExecutionTimeout
  match effectiveRunTimeout, options.workflowTaskTimeout with
  | some run, some task =>
      if durationLessThan run task then
        throw s!"Child Workflow '{definition.name}' Workflow Task timeout exceeds its run timeout"
  | _, _ => pure ()
  unless validRetryPolicyScalars options.retryPolicy do
    throw s!"Child Workflow '{definition.name}' RetryPolicy requires a finite backoff coefficient of zero or at least one and nonnegative maximum attempts"
  unless validRetryPolicyOrder options.retryPolicy do
    throw s!"Child Workflow '{definition.name}' RetryPolicy maximum interval precedes its initial interval"
  unless validRetryPolicyFailureTypes options.retryPolicy do
    throw s!"Child Workflow '{definition.name}' RetryPolicy contains an unknown Temporal timeout failure type"
  validatePriority definition.name options.priority
  validateVersioningOverride definition.name options.versioningOverride
  unless options.parentClosePolicy.isKnown do
    throw s!"Child Workflow '{definition.name}' has an unknown parent-close policy"
  unless options.workflowIdReusePolicy.isKnown do
    throw s!"Child Workflow '{definition.name}' has an unknown Workflow-ID reuse policy"
  unless options.cancellationType.isKnown do
    throw s!"Child Workflow '{definition.name}' has an unknown cancellation policy"
  match Command.validate (.startChildWorkflow attributes) with
  | .ok () => pure ()
  | .error error => throw s!"Child Workflow start attributes are invalid: {repr error}"

/-- Start a Child through the shared Client/Worker Workflow definition. -/
def startTyped
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (TypedHandle Output) :=
  match definition.inputConverter.encode input with
  | .error error => ⟨fun _ => .abort (.handlerFailure
      s!"Child Workflow '{definition.name}' input encoding failed: {repr error}")⟩
  | .ok encodedInput =>
      let attributes := typedAttributes definition encodedInput options
      match validateTypedStart definition attributes options with
      | .error detail => ⟨fun _ => .abort (.handlerFailure detail)⟩
      | .ok () =>
          ⟨fun next =>
            .allocateOperation .child fun seq =>
              let continuation := next ⟨⟨seq⟩, definition.name,
                options.workflowId, definition.resultConverter⟩
              match operationUserMetadata options.staticSummary
                  options.staticDetails with
              | none => .emit (.createChild seq attributes
                  options.cancellationScope options.cancellationType)
                  continuation
              | some metadata =>
                  .emit (.createChildWithMetadata seq attributes metadata
                    options.cancellationScope options.cancellationType)
                    continuation⟩

/-- Request cancellation of a typed Child future. -/
def cancelTyped
    (handle : TypedHandle Output)
    (reason : String := "") :
    StatefulWorkflow Shared Unit :=
  cancel handle.raw reason

private def malformedTypedResult
    (handle : TypedHandle Output) (detail : String) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData
    s!"Child Workflow '{handle.workflowName}' ({handle.workflowId}) result is invalid: {detail}")⟩

private def decodeTypedResult
    (handle : TypedHandle Output) (resolution : Resolution) :
    StatefulWorkflow Shared (Result Output) :=
  match resolution.result with
  | none => malformedTypedResult handle "canonical result envelope is missing"
  | some result =>
      match result.status with
      | some (.completed completed) =>
          let payloads : Activation.Payloads := {
            payloads := completed.result.map (fun payload => #[payload])
              |>.getD #[]
          }
          match handle.resultConverter.decode payloads with
          | .ok value => pure (.completed value)
          | .error error => malformedTypedResult handle s!"{repr error}"
      | some (.failed failed) =>
          match failed.failure with
          | some failure => pure (.failed failure)
          | none => malformedTypedResult handle "failure is missing"
      | some (.cancelled cancelled) =>
          match cancelled.failure with
          | some failure => pure (.cancelled failure)
          | none => malformedTypedResult handle "cancellation failure is missing"
      | none => malformedTypedResult handle "canonical result status is missing"

/-- Await only a typed Child's canonical successful-start capability. -/
def awaitStartedTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (Except StartError (TypedStarted Output)) := do
  match ← awaitStarted handle.raw with
  | .ok started => pure (.ok ⟨started, handle⟩)
  | .error error => pure (.error error)

/-- Await the first typed Child phase without losing early cancellation. -/
def awaitStartOrResultTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared
      (Except StartError (TypedStartOrResult Output)) := do
  match ← awaitStartOrResult handle.raw with
  | .error error => pure (.error error)
  | .ok (.started started) =>
      pure (.ok (.started ⟨started, handle⟩))
  | .ok (.resolved resolution) =>
      pure (.ok (.resolved (← decodeTypedResult handle resolution)))

/-- Await a typed Child result after its successful start. -/
def awaitResultTyped (started : TypedStarted Output) :
    StatefulWorkflow Shared (Result Output) := do
  decodeTypedResult started.handle (← awaitResult started.raw)

/-- Await a typed Child through start and terminal result. -/
def awaitTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (Except StartError (Result Output)) := do
  match ← awaitStartOrResultTyped handle with
  | .error error => pure (.error error)
  | .ok (.resolved result) => pure (.ok result)
  | .ok (.started started) => pure (.ok (← awaitResultTyped started))

/-- Start and await one typed Child Workflow. -/
def executeTyped
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (Except StartError (Result Output)) := do
  awaitTyped (← startTyped definition input options)

private def startErrorFailure : StartError → Failure
  | .cancelled failure => failure
  | .failed failure => Payloads.failureOf
      s!"Child Workflow '{failure.workflow_type}' ({failure.workflow_id}) failed to start with cause {failure.cause.toInt32}"

/-- Await a successfully started typed Child and propagate non-success. -/
def awaitResultTypedOrFail (started : TypedStarted Output) :
    StatefulWorkflow Shared Output := do
  match ← awaitResultTyped started with
  | .completed value => pure value
  | .failed failure | .cancelled failure => Workflow.fail failure

/-- Await a typed Child and propagate start or execution failures. -/
def awaitTypedOrFail (handle : TypedHandle Output) :
    StatefulWorkflow Shared Output := do
  match ← awaitTyped handle with
  | .error error => Workflow.fail (startErrorFailure error)
  | .ok (.completed value) => pure value
  | .ok (.failed failure) | .ok (.cancelled failure) =>
      Workflow.fail failure

/-- Start and await a typed Child, propagating every non-success result. -/
def executeTypedOrFail
    (definition : _root_.Temporal.Workflow.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared Output := do
  awaitTypedOrFail (← startTyped definition input options)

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

/-- Workflow-side scheduling policy for one typed Nexus operation. -/
structure Options where
  endpoint : String
  /-- Single-line UI summary for the Nexus operation. -/
  summary : String := ""
  /-- Required total operation timeout; must be a positive canonical duration. -/
  scheduleToCloseTimeout : _root_.google.protobuf.Duration
  scheduleToStartTimeout : Option _root_.google.protobuf.Duration := none
  startToCloseTimeout : Option _root_.google.protobuf.Duration := none
  header : Std.HashMap String String := {}
  cancellationType : CancellationType := .WAIT_CANCELLATION_COMPLETED
  cancellationScope : CancellationScope := .inherit

/-- Typed future retaining the operation's output converter. -/
structure TypedHandle (Output : Type) where
  private mk ::
  raw : Handle
  service : String
  operation : String
  outputConverter : _root_.Temporal.PayloadCodec.DataConverter Output

/-- Every terminal typed Nexus result family. -/
inductive Result (Output : Type) where
  | completed (value : Output)
  | failed (failure : Failure)
  | canceled (failure : Failure)
  | timedOut (failure : Failure)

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

private def positiveCanonicalDuration
    (timeout : _root_.google.protobuf.Duration) : Bool :=
  timeout.seconds >= 0 && timeout.seconds <= 315_576_000_000 &&
    timeout.nanos >= 0 && timeout.nanos < 1_000_000_000 &&
    (timeout.seconds > 0 || timeout.nanos > 0)

private def validOptionalDuration :
    Option _root_.google.protobuf.Duration → Bool
  | none => true
  | some timeout => positiveCanonicalDuration timeout

private def validHeader (header : Std.HashMap String String) : Bool :=
  header.toList.all fun (key, _) =>
    Temporal.Identifiers.isSafeNonBlank key

/-- Schedule a typed Nexus operation in deterministic Workflow order. -/
def startTyped
    (definition : _root_.Temporal.Nexus.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (TypedHandle Output) :=
  if !Temporal.Identifiers.isSafeNonBlank options.endpoint ||
      !Temporal.Identifiers.isSafeNonBlank definition.service ||
      !Temporal.Identifiers.isSafeNonBlank definition.operation ||
      !positiveCanonicalDuration options.scheduleToCloseTimeout ||
      !validOptionalDuration options.scheduleToStartTimeout ||
      !validOptionalDuration options.startToCloseTimeout ||
      !validHeader options.header ||
      !options.cancellationType.isKnown then
    ⟨fun _ => .abort (.handlerFailure
      "typed Nexus identity, timeout, header, or cancellation settings are invalid")⟩
  else match definition.inputConverter.encode input with
  | .error error =>
      ⟨fun _ => .abort (.handlerFailure
        s!"Nexus operation '{definition.service}/{definition.operation}' input encoding failed: {repr error}")⟩
  | .ok payloads =>
      if payloads.payloads.size != 1 then
        ⟨fun _ => .abort (.handlerFailure
          s!"Nexus operation '{definition.service}/{definition.operation}' input converter produced {payloads.payloads.size} payloads; exactly one is required")⟩
      else
        let attributes : ScheduleAttributes := {
          endpoint := options.endpoint
          service := definition.service
          operation := definition.operation
          input := some payloads.payloads[0]!
          schedule_to_close_timeout := some options.scheduleToCloseTimeout
          schedule_to_start_timeout := options.scheduleToStartTimeout
          start_to_close_timeout := options.startToCloseTimeout
          nexus_header := options.header
        }
        ⟨fun next =>
          .allocateOperation .nexus fun seq =>
            let continuation :=
              next ⟨⟨seq⟩, definition.service, definition.operation,
                definition.outputConverter⟩
            match operationUserMetadata options.summary with
            | none => .emit (.createNexus seq attributes
                options.cancellationScope options.cancellationType)
                continuation
            | some metadata =>
                .emit (.createNexusWithMetadata seq attributes metadata
                  options.cancellationScope options.cancellationType)
                  continuation⟩

/-- Request cancellation through a typed Nexus handle's retained policy. -/
def cancelTyped (handle : TypedHandle Output) : StatefulWorkflow Shared Unit :=
  cancel handle.raw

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

private def malformedTypedResult
    (handle : TypedHandle Output) (detail : String) :
    StatefulWorkflow Shared α :=
  ⟨fun _ => .abort (.malformedData
    s!"Nexus operation '{handle.service}/{handle.operation}' result is invalid: {detail}")⟩

/-- Await a typed Nexus operation while preserving every terminal family. -/
def awaitTyped (handle : TypedHandle Output) :
    StatefulWorkflow Shared (Result Output) := do
  match ← awaitStarted handle.raw with
  | .error failure => pure (.failed failure)
  | .ok started =>
      let resolution ← awaitResult started
      let some result := resolution.result
        | malformedTypedResult handle "terminal resolution omitted its result"
      match result.status with
      | some (.completed payload) =>
          match handle.outputConverter.decode { payloads := #[payload] } with
          | .ok output => pure (.completed output)
          | .error error => malformedTypedResult handle (toString (repr error))
      | some (.failed failure) => pure (.failed failure)
      | some (.cancelled failure) => pure (.canceled failure)
      | some (.timed_out failure) => pure (.timedOut failure)
      | none => malformedTypedResult handle "terminal status was absent"

/-- Schedule and await one typed Nexus operation. -/
def executeTyped
    (definition : _root_.Temporal.Nexus.Definition Input Output)
    (input : Input) (options : Options) :
    StatefulWorkflow Shared (Result Output) := do
  awaitTyped (← startTyped definition input options)

/-- Await a typed Nexus operation and propagate every non-success result. -/
def awaitTypedOrFail (handle : TypedHandle Output) :
    StatefulWorkflow Shared Output := do
  match ← awaitTyped handle with
  | .completed output => pure output
  | .failed failure | .canceled failure | .timedOut failure =>
      Workflow.fail failure

/-- Schedule and await a typed Nexus operation, propagating non-success. -/
def executeTypedOrFail
    (definition : _root_.Temporal.Nexus.Definition Input Output)
    (input : Input) (options : Options) : StatefulWorkflow Shared Output := do
  awaitTypedOrFail (← startTyped definition input options)

end Nexus

namespace External

abbrev WorkflowExecution := _root_.temporal.api.common.v1.WorkflowExecution
abbrev Header := _root_.temporal.api.common.v1.Header

structure SignalHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

structure CancellationHandle where
  private mk ::
  seq : Activation.OperationSeq
deriving BEq, Repr

/-- Typed outbound Signal routing and generated Header options. -/
structure SignalOptions where
  execution : WorkflowExecution
  temporalNamespace : String := ""
  header : Option Header := none
  childWorkflowOnly : Bool := false
  cancellationScope : CancellationScope := .inherit

/-- Validated routing for one external Workflow cancellation request. -/
structure CancellationOptions where
  execution : WorkflowExecution
  temporalNamespace : String := ""
  childWorkflowOnly : Bool := false
  reason : String := ""

def signal
    (attributes : Command.SignalExternalWorkflowAttributes)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared SignalHandle :=
  ⟨fun next =>
    .allocateOperation .externalSignal fun seq =>
      .emit (.createExternalSignal seq attributes cancellationScope)
        (next ⟨seq⟩)⟩

/--
Signal another Workflow using the same typed contract as Client signaling and
inbound Workflow Signal waits. Conversion occurs before scheduler allocation,
so invalid identity or payload-codec output cannot consume an operation ID.
-/
def signalTyped
    (definition : SignalDefinition Input) (input : Input)
    (options : SignalOptions) : StatefulWorkflow Shared SignalHandle :=
  match definition.inputConverter.encode input with
  | .error error => ⟨fun _ => .abort (.handlerFailure
      s!"Signal '{definition.name}' input encoding failed: {repr error}")⟩
  | .ok encoded =>
      let attributes : Command.SignalExternalWorkflowAttributes := {
        «namespace» := options.temporalNamespace
        execution := some options.execution
        signal_name := definition.name
        input := some encoded
        header := options.header
        child_workflow_only := options.childWorkflowOnly
      }
      match Command.validate (.signalExternalWorkflow attributes) with
      | .error error => ⟨fun _ => .abort (.handlerFailure
          s!"Signal '{definition.name}' options are invalid: {repr error}")⟩
      | .ok () => signal attributes options.cancellationScope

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

/-- Request cancellation without constructing generated command attributes. -/
def requestCancellationFor
    (options : CancellationOptions) :
    StatefulWorkflow Shared CancellationHandle :=
  let attributes : Command.RequestCancelExternalWorkflowAttributes := {
    «namespace» := options.temporalNamespace
    workflow_id := options.execution.workflow_id
    run_id := options.execution.run_id
    child_workflow_only := options.childWorkflowOnly
    reason := options.reason
  }
  match Command.validate (.requestCancelExternalWorkflow attributes) with
  | .error error => ⟨fun _ => .abort (.handlerFailure
      s!"External cancellation options are invalid: {repr error}")⟩
  | .ok () => requestCancellation attributes

def awaitCancellation
    (handle : CancellationHandle) :
    StatefulWorkflow Shared Activation.ExternalResolution :=
  ⟨fun next => .waitExternalCancellation handle.seq next⟩

end External

namespace Child

/-- Signal a typed Child only after its successful-start capability exists. -/
def signalTyped
    (started : TypedStarted Output)
    (definition : SignalDefinition Input) (input : Input)
    (header : Option Activation.Header := none)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared External.SignalHandle :=
  match started.raw.resolution.status with
  | some (.succeeded success) =>
      External.signalTyped definition input {
        execution := {
          workflow_id := started.handle.workflowId
          run_id := success.run_id
        }
        header
        childWorkflowOnly := true
        cancellationScope
      }
  | _ => ⟨fun _ => .abort (.malformedData
      s!"Child Workflow '{started.handle.workflowName}' lost successful-start evidence")⟩

/--
Wait for a typed Child to start, then Signal its exact recorded Run. Start
failure or cancellation remains a typed value and cannot allocate an external
Signal operation.
-/
def signalHandleTyped
    (handle : TypedHandle Output)
    (definition : SignalDefinition Input) (input : Input)
    (header : Option Activation.Header := none)
    (cancellationScope : CancellationScope := .inherit) :
    StatefulWorkflow Shared
      (Except StartError External.SignalHandle) := do
  match ← awaitStartedTyped handle with
  | .error error => pure (.error error)
  | .ok started =>
      pure (.ok (← signalTyped started definition input header
        cancellationScope))

end Child

inductive RegistrationError where
  | inputDecode (error : Payloads.Error)
  | payloadCodec (error : _root_.Temporal.PayloadCodec.Error)
  | resultEncode (payloadCount : Nat)
  | query (detail : String)
  | signal (detail : String)
  | update (detail : String)
  | interceptor (detail : String)
deriving Repr

private def registrationDecodeError :
    _root_.Temporal.PayloadCodec.Error → RegistrationError
  | .payloadConversion error => .inputDecode error
  | error => .payloadCodec error

private def workflowResultPayloads
    (payloads : Activation.Payloads) :
    Except RegistrationError (Option Activation.Payloads) :=
  match payloads.payloads.size with
  | 0 => pure none
  | 1 => pure (some payloads)
  | count => throw (.resultEncode count)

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

namespace QueryHandler

/--
Adapt a shared typed Query contract to the deterministic raw activation
boundary. Name routing, argument decoding, and answer encoding are performed
before the result returns to the frontend.
-/
def typed
    (definition : QueryDefinition Input Output)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Input → Except String Output) : QueryHandler :=
  fun scheduler query => do
    unless query.name == definition.name do
      throw s!"unsupported Workflow query '{query.name}'"
    let arguments := query.arguments.getD { payloads := #[] }
    let input ← definition.inputConverter.decode arguments
      |>.mapError fun error =>
        s!"Workflow query '{definition.name}' input conversion failed: {repr error}"
    let output ← handler scheduler input
    let result ← definition.outputConverter.encode output
      |>.mapError fun error =>
        s!"Workflow query '{definition.name}' result conversion failed: {repr error}"
    pure (.answered result)

end QueryHandler

namespace StatefulQueryHandler

/-- Stateful counterpart of `QueryHandler.typed`. -/
def typed
    (definition : QueryDefinition Input Output)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Input → Except String Output) :
    StatefulQueryHandler Shared :=
  fun scheduler shared query => do
    unless query.name == definition.name do
      throw s!"unsupported Workflow query '{query.name}'"
    let arguments := query.arguments.getD { payloads := #[] }
    let input ← definition.inputConverter.decode arguments
      |>.mapError fun error =>
        s!"Workflow query '{definition.name}' input conversion failed: {repr error}"
    let output ← handler scheduler shared input
    let result ← definition.outputConverter.encode output
      |>.mapError fun error =>
        s!"Workflow query '{definition.name}' result conversion failed: {repr error}"
    pure (.answered result)

end StatefulQueryHandler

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

private def decodeTypedUpdateInput
    (definition : UpdateDefinition Input Output)
    (update : Activation.WorkflowUpdate) : Except String Input := do
  let some requestInput := update.request.input
    | throw s!"Workflow update '{definition.name}' input is missing"
  unless requestInput.name == definition.name do
    throw s!"unsupported Workflow update '{requestInput.name}'"
  let arguments := requestInput.args.getD { payloads := #[] }
  definition.inputConverter.decode arguments
    |>.mapError fun error =>
      s!"Workflow update '{definition.name}' input conversion failed: {repr error}"

private def updateInfoOf
    (update : Activation.WorkflowUpdate) : Workflow.UpdateInfo := {
  id := update.protocolInstanceId
  name := update.request.input.map
    (fun input : _root_.temporal.api.update.v1.Input => input.name)
    |>.getD ""
}

private def encodeTypedUpdateResult
    (definition : UpdateDefinition Input Output)
    (output : Output) : Except String Activation.Payloads :=
  definition.outputConverter.encode output
    |>.mapError fun error =>
      s!"Workflow update '{definition.name}' result conversion failed: {repr error}"

namespace UpdateHandler

/-- Typed synchronous adapter which also exposes canonical Update identity. -/
def typedWithInfo
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Workflow.UpdateInfo → Input → Except String Output) : UpdateHandler :=
  fun scheduler update => do
    let input ← decodeTypedUpdateInput definition update
    let output ← handler scheduler (updateInfoOf update) input
    pure (.completeSuccess (← encodeTypedUpdateResult definition output))

/-- Adapt a shared typed Update contract to an atomic stateless handler. -/
def typed
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Input → Except String Output) : UpdateHandler :=
  typedWithInfo definition fun scheduler _ input => handler scheduler input

end UpdateHandler

namespace StatefulUpdateHandler

/-- Stateful synchronous adapter which also exposes canonical Update identity. -/
def typedWithInfo
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Workflow.UpdateInfo → Input →
        Except String (Shared × Output)) :
    StatefulUpdateHandler Shared :=
  fun scheduler shared update => do
    let input ← decodeTypedUpdateInput definition update
    let (nextShared, output) ← handler scheduler shared
      (updateInfoOf update) input
    pure (nextShared,
      .completeSuccess (← encodeTypedUpdateResult definition output))

/-- Adapt a shared typed Update contract to an atomic state transition. -/
def typed
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Input → Except String (Shared × Output)) :
    StatefulUpdateHandler Shared :=
  typedWithInfo definition fun scheduler shared _ input =>
    handler scheduler shared input

end StatefulUpdateHandler

abbrev UpdateValidation := Deterministic.AsyncUpdateValidation

/--
Behavior when the Workflow exits while an accepted asynchronous handler is
still running. The default reports a worker warning before abandoning; use
`abandon` only when interruption is an expected part of the handler contract.
-/
abbrev HandlerUnfinishedPolicy := Deterministic.HandlerUnfinishedPolicy

/-- Concurrent retained Signal handler over a stateless Workflow snapshot. -/
structure AsyncSignalHandler where
  handle :
    Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Activation.WorkflowSignal → Except String (Workflow Unit)
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

/-- Concurrent retained Signal handler with typed application state. -/
structure StatefulAsyncSignalHandler (Shared : Type) where
  handle :
    Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Activation.WorkflowSignal →
        Except String (StatefulWorkflow Shared Unit)
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

private def decodeTypedSignal
    (definition : SignalDefinition Input)
    (signal : Activation.WorkflowSignal) : Except String (ReceivedSignal Input) := do
  unless signal.name == definition.name do
    throw s!"unsupported Workflow signal '{signal.name}'"
  let arguments := signal.arguments.getD { payloads := #[] }
  let value ← definition.inputConverter.decode arguments
    |>.mapError fun error =>
      s!"Workflow signal '{definition.name}' input conversion failed: {repr error}"
  pure {
    value
    headers := signal.headers
    identity := signal.identity
    externalExecution := signal.externalExecution
  }

namespace AsyncSignalHandler

/-- Typed handler retaining canonical Signal delivery metadata. -/
def typedWithDelivery
    (definition : SignalDefinition Input)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      ReceivedSignal Input → Except String (Workflow Unit)) : AsyncSignalHandler := {
  handle := fun scheduler signal => do
    handler scheduler (← decodeTypedSignal definition signal)
}

/-- Typed handler over only the decoded Signal value. -/
def typed
    (definition : SignalDefinition Input)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Input → Except String (Workflow Unit)) : AsyncSignalHandler :=
  typedWithDelivery definition fun scheduler delivery =>
    handler scheduler delivery.value

end AsyncSignalHandler

namespace StatefulAsyncSignalHandler

/-- Stateful typed handler retaining canonical Signal delivery metadata. -/
def typedWithDelivery
    (definition : SignalDefinition Input)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → ReceivedSignal Input →
        Except String (StatefulWorkflow Shared Unit)) :
    StatefulAsyncSignalHandler Shared := {
  handle := fun scheduler shared signal => do
    handler scheduler shared (← decodeTypedSignal definition signal)
}

/-- Stateful typed handler over only the decoded Signal value. -/
def typed
    (definition : SignalDefinition Input)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Input → Except String (StatefulWorkflow Shared Unit)) :
    StatefulAsyncSignalHandler Shared :=
  typedWithDelivery definition fun scheduler shared delivery =>
    handler scheduler shared delivery.value

end StatefulAsyncSignalHandler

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
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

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
  unfinishedPolicy : HandlerUnfinishedPolicy := .warnAndAbandon

namespace AsyncUpdateHandler

/--
Encode the successful result of a typed asynchronous Update Workflow through
the complete Data Converter. A fallible payload-codec stage aborts the
Workflow Task before an invalid protocol completion can be emitted.
-/
def resultWithConverter
    (converter : _root_.Temporal.PayloadCodec.DataConverter α)
    (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads := do
  let value ← workflow
  match converter.encode value with
  | .ok payloads => pure payloads
  | .error error =>
      ⟨fun _ => .abort (.handlerFailure
        s!"Workflow Update result payload-codec encoding failed: {repr error}")⟩

/-- Encode with a payload converter and an identity payload-codec chain. -/
def resultWith
    (codec : Payloads.Codec α) (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads :=
  resultWithConverter (.ofCodec codec) workflow

/-- Typed retained adapter whose validator and factory receive Update identity. -/
def typedWithInfo
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Workflow.UpdateInfo → Input → Except String (Workflow Output))
    (validate : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Workflow.UpdateInfo → Input → Except String UpdateValidation :=
        fun _ _ _ => pure .accept) :
    AsyncUpdateHandler := {
  validate := fun scheduler update => do
    validate scheduler (updateInfoOf update)
      (← decodeTypedUpdateInput definition update)
  handle := fun scheduler update => do
    let input ← decodeTypedUpdateInput definition update
    let workflow ← handler scheduler (updateInfoOf update) input
    pure (resultWithConverter definition.outputConverter workflow)
}

/--
Build a retained stateless Update handler from one shared typed contract.
Accepted replay reconstructs the same typed handler while the engine continues
to own the rule that validation runs only for live admission.
-/
def typed
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Input → Except String (Workflow Output))
    (validate : Scheduler.Scheduler Internal.Program Internal.ResultEnvelope →
      Input → Except String UpdateValidation := fun _ _ => pure .accept) :
    AsyncUpdateHandler :=
  typedWithInfo definition
    (fun scheduler _ input => handler scheduler input)
    (fun scheduler _ input => validate scheduler input)

end AsyncUpdateHandler

namespace StatefulAsyncUpdateHandler

def resultWithConverter
    (converter : _root_.Temporal.PayloadCodec.DataConverter α)
    (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads :=
  AsyncUpdateHandler.resultWithConverter converter workflow

/-- Encode with a payload converter and an identity payload-codec chain. -/
def resultWith
    (codec : Payloads.Codec α) (workflow : StatefulWorkflow Shared α) :
    StatefulWorkflow Shared Activation.Payloads :=
  AsyncUpdateHandler.resultWith codec workflow

/-- Stateful retained adapter with Update identity in validation and handling. -/
def typedWithInfo
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Workflow.UpdateInfo → Input →
        Except String (StatefulWorkflow Shared Output))
    (validate : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Workflow.UpdateInfo → Input → Except String UpdateValidation :=
        fun _ _ _ _ => pure .accept) : StatefulAsyncUpdateHandler Shared := {
  validate := fun scheduler shared update => do
    validate scheduler shared (updateInfoOf update)
      (← decodeTypedUpdateInput definition update)
  handle := fun scheduler shared update => do
    let input ← decodeTypedUpdateInput definition update
    let workflow ← handler scheduler shared
      (updateInfoOf update) input
    pure (resultWithConverter definition.outputConverter workflow)
}

/-- Build a retained stateful Update handler from a shared typed contract. -/
def typed
    (definition : UpdateDefinition Input Output)
    (handler : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Input →
        Except String (StatefulWorkflow Shared Output))
    (validate : Scheduler.Scheduler
        (Internal.StatefulProgram Shared) Internal.ResultEnvelope →
      Shared → Input → Except String UpdateValidation :=
        fun _ _ _ => pure .accept) : StatefulAsyncUpdateHandler Shared :=
  typedWithInfo definition
    (fun scheduler shared _ input => handler scheduler shared input)
    (fun scheduler shared _ input => validate scheduler shared input)

end StatefulAsyncUpdateHandler

/-- Initial state and root computation constructed together from decoded input. -/
structure StatefulWorkflowStart (Shared Result : Type) where
  state : Shared
  workflow : StatefulWorkflow Shared Result

/-- Routing behavior selected when this Workflow type runs on a versioned worker. -/
abbrev VersioningBehavior :=
  _root_.temporal.api.enums.v1.VersioningBehavior

/-!
A codec-backed stateful Workflow registration. The application state is a
typed replay value, never an `IO.Ref`; every mutation crosses the deterministic
scheduler boundary.
-/
structure StatefulRegistered (Input Shared Result : Type) where
  inputCodec : Payloads.Codec Input
  resultCodec : Payloads.Codec Result
  payloadCodecs : _root_.Temporal.PayloadCodec.Chain := .empty
  interceptors : Array Interceptor := #[]
  workflow : Input → StatefulWorkflowStart Shared Result
  /-- Named handler descriptions exposed by the reserved metadata Query. -/
  metadata : Deterministic.WorkflowMetadataDefinition := {}
  /-- Optional start-aware entry point for replay-safe Header extraction. -/
  workflowWithStart? : Option
    (Activation.WorkflowStart → Input → StatefulWorkflowStart Shared Result) := none
  query : Option (StatefulQueryHandler Shared) := none
  update : Option (StatefulUpdateHandler Shared) := none
  asyncUpdate : Option (StatefulAsyncUpdateHandler Shared) := none
  /-- Concurrent retained Signal handler. -/
  asyncSignal : Option (StatefulAsyncSignalHandler Shared) := none
  sideEffectProvider : SideEffect.Provider := SideEffect.Provider.pure
  mutableSideEffectProvider : MutableSideEffect.Provider :=
    MutableSideEffect.Provider.pure
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100
  /-- Emit replay-tagged Workflow records for explicit diagnostic sessions. -/
  enableReplayLogging : Bool := false
  /-- Override the worker's default Worker Deployment behavior for this type. -/
  versioningBehavior : VersioningBehavior :=
    .VERSIONING_BEHAVIOR_UNSPECIFIED

/-!
A codec-backed workflow registration. The input codec decodes the workflow-start
arguments and the result codec constructs the workflow-completion command.
-/
structure Registered (Input Result : Type) where
  inputCodec : Payloads.Codec Input
  resultCodec : Payloads.Codec Result
  payloadCodecs : _root_.Temporal.PayloadCodec.Chain := .empty
  interceptors : Array Interceptor := #[]
  workflow : Input → Workflow Result
  /-- Named handler descriptions exposed by the reserved metadata Query. -/
  metadata : Deterministic.WorkflowMetadataDefinition := {}
  /-- Optional start-aware entry point for replay-safe Header extraction. -/
  workflowWithStart? : Option
    (Activation.WorkflowStart → Input → Workflow Result) := none
  query : Option QueryHandler := none
  update : Option UpdateHandler := none
  /-- Retained accept-now/complete-later handler; takes precedence over `update`. -/
  asyncUpdate : Option AsyncUpdateHandler := none
  /-- Concurrent retained Signal handler. -/
  asyncSignal : Option AsyncSignalHandler := none
  sideEffectProvider : SideEffect.Provider := SideEffect.Provider.pure
  mutableSideEffectProvider : MutableSideEffect.Provider :=
    MutableSideEffect.Provider.pure
  schedulerConfig : Scheduler.Config := {}
  maxLocalTurns : Nat := 100
  /-- Emit replay-tagged Workflow records for explicit diagnostic sessions. -/
  enableReplayLogging : Bool := false
  /-- Override the worker's default Worker Deployment behavior for this type. -/
  versioningBehavior : VersioningBehavior :=
    .VERSIONING_BEHAVIOR_UNSPECIFIED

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
  metadata := registered.metadata
  start := fun start => do
    let start ← Interceptor.interceptStart registered.interceptors start
      |>.mapError RegistrationError.interceptor
    let arguments := start.arguments.getD { payloads := #[] }
    let inputConverter := _root_.Temporal.PayloadCodec.DataConverter.withPayloadCodecs
      registered.inputCodec registered.payloadCodecs
    let resultConverter := _root_.Temporal.PayloadCodec.DataConverter.withPayloadCodecs
      registered.resultCodec registered.payloadCodecs
    let input ← inputConverter.decode arguments
      |>.mapError registrationDecodeError
    let workflow := registered.workflowWithStart?
      |>.map (fun startAware => startAware start input)
      |>.getD (registered.workflow input)
    pure (workflow.run fun result =>
      match resultConverter.encode result with
      | .ok encoded => .done (.value encoded)
      | .error error => .abort (.handlerFailure
          s!"Workflow result payload-codec encoding failed: {repr error}"))
  driver := Internal.driver {
    provider := registered.sideEffectProvider
    mutableProvider := registered.mutableSideEffectProvider
    interceptors := registered.interceptors
    emitReplayLogs := registered.enableReplayLogging
  }
  driverForActivation := some fun activation => Internal.driver {
    replaying := activation.metadata.replaying
    markers := activation.sideEffects
    provider := registered.sideEffectProvider
    mutableMarkers := activation.mutableSideEffects
    mutableProvider := registered.mutableSideEffectProvider
    workflowTaskQueue := activation.metadata.workflowTaskQueue
    workflowContext := some activation.metadata.workflowContext
    interceptors := registered.interceptors
    emitReplayLogs := registered.enableReplayLogging
  }
  terminal := fun result => do
    let intent ← match result with
      | .value payloads => do
          let result ← workflowResultPayloads payloads
          pure (.completeWorkflow { result })
      | .terminal (.cancel attributes) => pure (.cancelWorkflow attributes)
      | .terminal (.continueAsNew attributes) =>
          pure (.continueAsNew attributes)
      | .terminal (.continueAsNewRequest request) =>
          pure (.continueAsNewRequest request)
    Interceptor.interceptTerminal registered.interceptors intent
      |>.mapError RegistrationError.interceptor
  query := registered.query.map fun handler scheduler query => do
    let query ← Interceptor.interceptQuery registered.interceptors query
      |>.mapError RegistrationError.interceptor
    handler scheduler query |>.mapError RegistrationError.query
  update := registered.update.map fun handler scheduler update => do
    let update ← Interceptor.interceptUpdateHandling
      registered.interceptors update |>.mapError RegistrationError.interceptor
    handler scheduler update
      |>.mapError RegistrationError.update
  asyncUpdate := registered.asyncUpdate.map fun handler => {
    unfinishedPolicy := handler.unfinishedPolicy
    validate := fun scheduler update => do
      let update ← Interceptor.interceptUpdateValidation
        registered.interceptors update |>.mapError RegistrationError.interceptor
      handler.validate scheduler update
        |>.mapError RegistrationError.update
    start := fun scheduler update => do
      let update ← Interceptor.interceptUpdateHandling
        registered.interceptors update |>.mapError RegistrationError.interceptor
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
  asyncSignal := registered.asyncSignal.map fun handler => {
    unfinishedPolicy := handler.unfinishedPolicy
    start := fun scheduler signal => do
      let signal ← Interceptor.interceptSignal registered.interceptors signal
        |>.mapError RegistrationError.interceptor
      let workflow ← handler.handle scheduler signal
        |>.mapError RegistrationError.signal
      pure {
        program := workflow.run fun _ => .done (.value {})
        complete := fun
          | .value _ => pure ()
          | .terminal _ => throw <| Payloads.failureOf
              "Workflow Signal handler returned a root-only terminal result"
      }
  }
  queryFailure := fun
    | .interceptor detail => Payloads.failureOf detail
    | .query detail => Payloads.failureOf detail
    | .signal detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow query failed: {repr error}"
    | .payloadCodec error =>
        Payloads.failureOf s!"Workflow payload-codec failure: {repr error}"
    | .resultEncode count =>
        Payloads.failureOf
          s!"Workflow result codec produced {count} payloads; expected at most one"
    | .update detail => Payloads.failureOf detail
  updateFailure := fun
    | .interceptor detail => Payloads.failureOf detail
    | .update detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow update failed: {repr error}"
    | .payloadCodec error =>
        Payloads.failureOf s!"Workflow payload-codec failure: {repr error}"
    | .resultEncode count =>
        Payloads.failureOf
          s!"Workflow result codec produced {count} payloads; expected at most one"
    | .query detail => Payloads.failureOf detail
    | .signal detail => Payloads.failureOf detail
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
  metadata := registered.metadata
  start := fun start => do
    let start ← Interceptor.interceptStart registered.interceptors start
      |>.mapError RegistrationError.interceptor
    let arguments := start.arguments.getD { payloads := #[] }
    let inputConverter := _root_.Temporal.PayloadCodec.DataConverter.withPayloadCodecs
      registered.inputCodec registered.payloadCodecs
    let resultConverter := _root_.Temporal.PayloadCodec.DataConverter.withPayloadCodecs
      registered.resultCodec registered.payloadCodecs
    let input ← inputConverter.decode arguments
      |>.mapError registrationDecodeError
    let initialized := registered.workflowWithStart?
      |>.map (fun startAware => startAware start input)
      |>.getD (registered.workflow input)
    pure {
      shared := initialized.state
      program := initialized.workflow.run fun result =>
        match resultConverter.encode result with
        | .ok encoded => .done (.value encoded)
        | .error error => .abort (.handlerFailure
            s!"Workflow result payload-codec encoding failed: {repr error}")
    }
  driver := Internal.statefulDriver {
    provider := registered.sideEffectProvider
    mutableProvider := registered.mutableSideEffectProvider
    interceptors := registered.interceptors
    emitReplayLogs := registered.enableReplayLogging
  }
  driverForActivation := some fun activation => Internal.statefulDriver {
    replaying := activation.metadata.replaying
    markers := activation.sideEffects
    provider := registered.sideEffectProvider
    mutableMarkers := activation.mutableSideEffects
    mutableProvider := registered.mutableSideEffectProvider
    workflowTaskQueue := activation.metadata.workflowTaskQueue
    workflowContext := some activation.metadata.workflowContext
    interceptors := registered.interceptors
    emitReplayLogs := registered.enableReplayLogging
  }
  terminal := fun result => do
    let intent ← match result with
      | .value payloads => do
          let result ← workflowResultPayloads payloads
          pure (.completeWorkflow { result })
      | .terminal (.cancel attributes) => pure (.cancelWorkflow attributes)
      | .terminal (.continueAsNew attributes) =>
          pure (.continueAsNew attributes)
      | .terminal (.continueAsNewRequest request) =>
          pure (.continueAsNewRequest request)
    Interceptor.interceptTerminal registered.interceptors intent
      |>.mapError RegistrationError.interceptor
  query := registered.query.map fun handler scheduler shared query => do
    let query ← Interceptor.interceptQuery registered.interceptors query
      |>.mapError RegistrationError.interceptor
    handler scheduler shared query |>.mapError RegistrationError.query
  update := registered.update.map fun handler scheduler shared update => do
    let update ← Interceptor.interceptUpdateHandling
      registered.interceptors update |>.mapError RegistrationError.interceptor
    handler scheduler shared update |>.mapError RegistrationError.update
  asyncUpdate := registered.asyncUpdate.map fun handler => {
    unfinishedPolicy := handler.unfinishedPolicy
    validate := fun scheduler shared update => do
      let update ← Interceptor.interceptUpdateValidation
        registered.interceptors update |>.mapError RegistrationError.interceptor
      handler.validate scheduler shared update
        |>.mapError RegistrationError.update
    start := fun scheduler shared update => do
      let update ← Interceptor.interceptUpdateHandling
        registered.interceptors update |>.mapError RegistrationError.interceptor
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
  asyncSignal := registered.asyncSignal.map fun handler => {
    unfinishedPolicy := handler.unfinishedPolicy
    start := fun scheduler shared signal => do
      let signal ← Interceptor.interceptSignal registered.interceptors signal
        |>.mapError RegistrationError.interceptor
      let workflow ← handler.handle scheduler shared signal
        |>.mapError RegistrationError.signal
      pure {
        program := workflow.run fun _ => .done (.value {})
        complete := fun
          | .value _ => pure ()
          | .terminal _ => throw <| Payloads.failureOf
              "Workflow Signal handler returned a root-only terminal result"
      }
  }
  queryFailure := fun
    | .interceptor detail => Payloads.failureOf detail
    | .query detail => Payloads.failureOf detail
    | .signal detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow query failed: {repr error}"
    | .payloadCodec error =>
        Payloads.failureOf s!"Workflow payload-codec failure: {repr error}"
    | .resultEncode count =>
        Payloads.failureOf
          s!"Workflow result codec produced {count} payloads; expected at most one"
    | .update detail => Payloads.failureOf detail
  updateFailure := fun
    | .interceptor detail => Payloads.failureOf detail
    | .update detail => Payloads.failureOf detail
    | .inputDecode error =>
        Payloads.failureOf s!"Workflow update failed: {repr error}"
    | .payloadCodec error =>
        Payloads.failureOf s!"Workflow payload-codec failure: {repr error}"
    | .resultEncode count =>
        Payloads.failureOf
          s!"Workflow result codec produced {count} payloads; expected at most one"
    | .query detail => Payloads.failureOf detail
    | .signal detail => Payloads.failureOf detail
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
