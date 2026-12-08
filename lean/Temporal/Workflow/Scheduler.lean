module

public import Temporal.Workflow.Activation
public import Temporal.Workflow.Random

public section

/-!
# Deterministic Workflow fiber scheduler

This module is the pure scheduling boundary between a language frontend and
Workflow activations.  A frontend supplies one instruction for one fiber at a
time; the scheduler owns fiber identifiers, FIFO ordering, typed wait routing,
and Workflow time validation.  It deliberately has no host clock, threads,
I/O, Worker state, or command-machine store; deterministic randomness is owned
as explicit scheduler state.
-/

namespace Temporal.Workflow.Scheduler

abbrev OperationSeq := Activation.OperationSeq
abbrev WorkflowTimestamp := Activation.WorkflowTimestamp

/-- A scheduler-owned, monotonically allocated fiber identifier. -/
structure FiberId where
  value : Nat
deriving BEq, DecidableEq, Repr

namespace FiberId

def root : FiberId :=
  { value := 0 }

end FiberId

/-- A scheduler-owned deterministic promise identifier. -/
structure PromiseId where
  value : Nat
deriving BEq, DecidableEq, Repr

/-- A scheduler-owned deterministic mutex identifier. -/
structure MutexId where
  value : Nat
deriving BEq, DecidableEq, Repr

/-- A scheduler-owned deterministic weighted-semaphore identifier. -/
structure SemaphoreId where
  value : Nat
deriving BEq, DecidableEq, Repr

/-- A scheduler-owned deterministic wait-group identifier. -/
structure WaitGroupId where
  value : Nat
deriving BEq, DecidableEq, Repr

/-- A scheduler-owned deterministic channel identifier. -/
structure ChannelId where
  value : Nat
deriving BEq, DecidableEq, Repr

inductive ChannelReceive (Result : Type) where
  | value (result : Result)
  | closed

inductive ChannelPoll (Result : Type) where
  | value (result : Result)
  | empty
  | closed

inductive ChannelTimerResult (Result : Type) where
  | channel (result : ChannelReceive Result)
  | timer (resolution : Activation.TimerResolution)

inductive ChannelSendStatus where
  | sent
  | full
  | closed
deriving BEq, DecidableEq, Repr

/-- The durable result of a root or child fiber. -/
inductive FiberExit (Result : Type) where
  | completed (result : Result)
  | failed (failure : Activation.Failure)

/-- Canonical identity of a running Workflow Update handler. -/
structure UpdateInfo where
  id : String
  name : String
deriving BEq, Repr

/-- One branch in an atomic mixed-resource Workflow selection. -/
inductive SelectCase (Program Result : Type) where
  | receive (channelId : ChannelId)
      (resume : ChannelReceive Result → Program)
  | promise (promiseId : PromiseId)
      (resume : FiberExit Result → Program)
  | send (channelId : ChannelId) (value : Result)
      (resume : ChannelSendStatus → Program)
  | default (resume : Program)

/-- Operation families have one global sequence-number namespace. -/
inductive OperationKind where
  | activity
  | localActivity
  | timer
  | childStart
  | childResult
  /-- Race a Child start resolution against an early terminal result. -/
  | childInitial
  | nexusStart
  | nexusResult
  | externalSignal
  | externalCancellation
deriving BEq, DecidableEq, Repr

/-- Public operation families allocated in one global deterministic sequence. -/
inductive OperationFamily where
  | activity
  | localActivity
  | timer
  | child
  | nexus
  | externalSignal
  | externalCancellation
deriving BEq, DecidableEq, Repr

/-- Terminal resolution shape, retained to diagnose repeated history input. -/
inductive ResolutionKind where
  | activityCompleted
  | activityFailed
  | activityTimedOut
  | activityCanceled
  | localActivityCompleted
  | localActivityFailed
  | localActivityCanceled
  | localActivityBackoff
  | timerFired
  | timerCanceled
  | childStartStarted
  | childStartFailed
  | childStartCanceled
  | childCompleted
  | childFailed
  | childCanceled
  | nexusStartToken
  | nexusStartSync
  | nexusStartFailed
  | nexusCompleted
  | nexusFailed
  | nexusCancelled
  | nexusTimedOut
  | externalSignalSucceeded
  | externalSignalFailed
  | externalSignalCanceled
  | externalCancellationSucceeded
  | externalCancellationFailed
  | externalCancellationCanceled
deriving BEq, DecidableEq, Repr

namespace ResolutionKind

def operation : ResolutionKind → OperationKind
  | .activityCompleted | .activityFailed | .activityTimedOut |
      .activityCanceled => .activity
  | .localActivityCompleted | .localActivityFailed |
      .localActivityCanceled | .localActivityBackoff => .localActivity
  | .timerFired | .timerCanceled => .timer
  | .childStartStarted | .childStartFailed | .childStartCanceled =>
      .childStart
  | .childCompleted | .childFailed | .childCanceled => .childResult
  | .nexusStartToken | .nexusStartSync | .nexusStartFailed =>
      .nexusStart
  | .nexusCompleted | .nexusFailed | .nexusCancelled | .nexusTimedOut =>
      .nexusResult
  | .externalSignalSucceeded | .externalSignalFailed |
      .externalSignalCanceled => .externalSignal
  | .externalCancellationSucceeded | .externalCancellationFailed |
      .externalCancellationCanceled => .externalCancellation

end ResolutionKind

/-- A stable key for errors involving an already-registered wait. -/
inductive WaitKey where
  | cancellation
  | join (fiberId : FiberId)
  | operation (kind : OperationKind) (seq : OperationSeq)
deriving BEq, DecidableEq, Repr

inductive UnsupportedJobKind where
  | startWorkflow
  | queryWorkflow
  | updateWorkflow
deriving BEq, DecidableEq, Repr

/-- A language driver rejection which must fail the Workflow Task, not the Workflow. -/
inductive DriverAbort where
  | nondeterminism (detail : String)
  | malformedData (detail : String)
  | handlerFailure (detail : String)
deriving BEq, DecidableEq, Repr

/-- All scheduler rejections are deterministic data. -/
inductive Error where
  | unorderedActivationJobs
  | workflowTimeRegression
      (previous : WorkflowTimestamp) (received : WorkflowTimestamp)
  | jobsAfterRootClosure (count : Nat)
  | unsupportedJob (kind : UnsupportedJobKind)
  | duplicateWaitRegistration (key : WaitKey)
  | conflictingWaitRegistration
      (seq : OperationSeq) (registered requested : OperationKind)
  | duplicateResolution (seq : OperationSeq) (kind : ResolutionKind)
  | conflictingResolution
      (seq : OperationSeq) (first received : ResolutionKind)
  | unknownOperationResolution
      (seq : OperationSeq) (kind : ResolutionKind)
  | missingLocalActivityResolutionStatus (seq : OperationSeq)
  | invalidChildOperationSequence (value : UInt32)
  | invalidChildStartSuccess (seq : OperationSeq)
  | invalidChildStartFailure (seq : OperationSeq)
  | missingChildStartCancellationFailure (seq : OperationSeq)
  | childResultWaitBeforeSuccessfulStart (seq : OperationSeq)
  | childStartWaitAfterEarlyResult (seq : OperationSeq)
  | missingChildStartResolutionStatus (seq : OperationSeq)
  | missingChildWorkflowResult (seq : OperationSeq)
  | missingChildWorkflowResultStatus (seq : OperationSeq)
  | missingChildWorkflowFailure (seq : OperationSeq)
  | childResultBeforeSuccessfulStart
      (seq : OperationSeq) (kind : ResolutionKind)
  | invalidNexusOperationSequence (value : UInt32)
  | invalidNexusSynchronousStart (seq : OperationSeq)
  | nexusResultWaitBeforeSuccessfulStart (seq : OperationSeq)
  | missingNexusStartResolutionStatus (seq : OperationSeq)
  | missingNexusOperationResult (seq : OperationSeq)
  | missingNexusOperationResultStatus (seq : OperationSeq)
  | resolutionWaitMismatch
      (seq : OperationSeq) (expected received : OperationKind)
  | duplicateWorkflowCancellation
  | selfJoin (fiberId : FiberId)
  | unknownFiber (fiberId : FiberId)
  | emptyJoinRace
  | duplicateJoinRaceTarget (fiberId : FiberId)
  | unknownPromise (promiseId : PromiseId)
  | duplicatePromiseResolution (promiseId : PromiseId)
  | duplicatePromiseSelectTarget (promiseId : PromiseId)
  | emptyPromiseSelect
  | promiseSelectionInvariant (promiseId : PromiseId)
  | unknownMutex (mutexId : MutexId)
  | reentrantMutexLock (mutexId : MutexId) (fiberId : FiberId)
  | mutexUnlockByNonOwner (mutexId : MutexId) (fiberId : FiberId)
  | invalidSemaphoreCapacity (capacity : Nat)
  | unknownSemaphore (semaphoreId : SemaphoreId)
  | invalidSemaphoreWeight
      (semaphoreId : SemaphoreId) (weight capacity : Nat)
  | semaphoreReleaseByNonOwner
      (semaphoreId : SemaphoreId) (fiberId : FiberId) (weight held : Nat)
  | unknownWaitGroup (waitGroupId : WaitGroupId)
  | invalidWaitGroupDelta (waitGroupId : WaitGroupId) (delta : Nat)
  | waitGroupUnderflow
      (waitGroupId : WaitGroupId) (delta remaining : Nat)
  | unknownChannel (channelId : ChannelId)
  | emptyChannelSelect
  | duplicateChannelSelectTarget (channelId : ChannelId)
  | channelSelectionInvariant (channelId : ChannelId)
  | emptySelector
  | duplicateSelectorPromise (promiseId : PromiseId)
  | duplicateSelectorChannel (channelId : ChannelId)
  | multipleSelectorDefaults
  | duplicateChannelClose (channelId : ChannelId)
  | stepLimitExceeded (limit : Nat)
  | driverAbort (abort : DriverAbort)
deriving BEq, DecidableEq, Repr

/-!
## Language-neutral one-step boundary
-/

/-- Result of deterministically memoizing one Workflow patch decision. -/
structure PatchResolution where
  enabled : Bool
  firstInvocation : Bool
  notified : Bool
deriving BEq, DecidableEq, Repr

/--
One pure instruction returned by a language frontend.  Each runnable
instruction consumes one scheduler step.  `emit` is the narrow seam on which a
later command/machine layer can place its language-neutral actions.
-/
inductive StatefulStep (Program Action Result Shared : Type) where
  | emit (action : Action) (next : Program)
  /-- Record a non-durable action without yielding this fiber to its siblings. -/
  | observe
      (action : Option UpdateInfo → Action) (next : Program)
  /-- Allocate and declare a future before emitting its machine action. -/
  | allocateOperation
      (family : OperationFamily) (resume : OperationSeq → Program)
  /-- Allocate one deterministic side-effect call-site sequence. -/
  | allocateSideEffect (resume : Nat → Program)
  /-- Resolve one keyed Mutable Side Effect against run-scoped state. -/
  | resolveMutableSideEffect
      (id : String) (replaying : Bool)
      (markers : Array Activation.MutableSideEffectMarker)
      (validateRecorded : Activation.MutableSideEffectMarker →
        Except DriverAbort Unit)
      (resolveLive : Option Activation.Payloads →
        Except DriverAbort (Activation.Payloads × Bool))
      (resume : Activation.Payloads → Except DriverAbort Program)
      (record : Nat → Activation.Payloads → Action)
      (onAbort : DriverAbort → Program)
  /-- Consume one value from the run-scoped deterministic random stream. -/
  | randomUInt64 (resume : UInt64 → Program)
  /-- Memoize one code-evolution decision for the lifetime of this run. -/
  | resolvePatch
      (id : String) (candidate : Bool)
      (resume : PatchResolution → Program)
  /-- Declare a future before emitting work which may resolve it. -/
  | trackOperation
      (kind : OperationKind) (seq : OperationSeq) (next : Program)
  | spawn (child : Program) (resume : FiberId → Program)
  | spawnWaitGroup
      (waitGroupId : WaitGroupId) (child : Program)
      (resume : FiberId → Program)
  | fiberFinished (fiberId : FiberId) (resume : Bool → Program)
  | allocatePromise (resume : PromiseId → Program)
  | resolvePromise
      (promiseId : PromiseId) (exit : FiberExit Result) (next : Program)
  | promiseReady (promiseId : PromiseId) (resume : Bool → Program)
  | waitPromise
      (promiseId : PromiseId) (resume : FiberExit Result → Program)
  | waitFirstPromise
      (promiseIds : List PromiseId)
      (resume : PromiseId → FiberExit Result → Program)
  | allocateCancellationScope (resume : Nat → Program)
  | currentUpdateInfo (resume : Option UpdateInfo → Program)
  | currentDetails (resume : String → Program)
  | setCurrentDetails (details : String) (next : Program)
  | lastCompletionResult
      (resume : Option Activation.Payloads → Program)
  | lastError (resume : Option Activation.Failure → Program)
  | unhandledSignalNames (resume : Array String → Program)
  | currentSearchAttributes
      (resume : Activation.SearchAttributes → Program)
  | mergeSearchAttributes
      (updates : Activation.SearchAttributes) (next : Program)
  | currentMemo (resume : Activation.Memo → Program)
  | mergeMemo (updates : Activation.Memo) (next : Program)
  | allocateMutex (resume : MutexId → Program)
  | lockMutex (mutexId : MutexId) (next : Program)
  | tryLockMutex (mutexId : MutexId) (resume : Bool → Program)
  | mutexLocked (mutexId : MutexId) (resume : Bool → Program)
  | unlockMutex (mutexId : MutexId) (next : Program)
  | handlersFinished (resume : Bool → Program)
  | waitHandlersFinished (next : Program)
  | allocateSemaphore
      (capacity : Nat) (resume : SemaphoreId → Program)
  | acquireSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (next : Program)
  | tryAcquireSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (resume : Bool → Program)
  | releaseSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (next : Program)
  | allocateWaitGroup
      (initial : Nat) (resume : WaitGroupId → Program)
  | addWaitGroup
      (waitGroupId : WaitGroupId) (delta : Nat) (next : Program)
  | doneWaitGroup
      (waitGroupId : WaitGroupId) (delta : Nat) (next : Program)
  | waitWaitGroup (waitGroupId : WaitGroupId) (next : Program)
  | allocateChannel (capacity : Nat) (resume : ChannelId → Program)
  | sendChannel
      (channelId : ChannelId) (value : Result)
      (next onClosed : Program)
  | trySendChannel
      (channelId : ChannelId) (value : Result)
      (resume : ChannelSendStatus → Program)
  | receiveChannel
      (channelId : ChannelId) (resume : ChannelReceive Result → Program)
  | tryReceiveChannel
      (channelId : ChannelId) (resume : ChannelPoll Result → Program)
  | channelLength (channelId : ChannelId) (resume : Nat → Program)
  | receiveChannelOrTimer
      (channelId : ChannelId) (seq : OperationSeq)
      (resume : ChannelTimerResult Result → Program)
  | receiveFirstChannel
      (channelIds : List ChannelId)
      (resume : ChannelId → ChannelReceive Result → Program)
  | select (cases : List (SelectCase Program Result))
  | closeChannel (channelId : ChannelId) (next : Program)
  | yieldNow (next : Program)
  /-- Atomically transform typed Workflow state and resume with its result. -/
  | modifyState (transition : Shared → Shared × Program)
  /-- Park until typed Workflow state satisfies a deterministic predicate. -/
  | waitCondition
      (predicate : Shared → Bool) (retry next : Program)
  /-- Race a typed-state predicate against one already-tracked Timer. -/
  | waitConditionOrTimer
      (predicate : Shared → Bool) (retry : Program)
      (seq : OperationSeq) (onSatisfied : Program)
      (onTimer : Activation.TimerResolution → Program)
  /-- Stateless adapter form of a parked deterministic predicate. -/
  | waitStaticCondition
      (predicate : Unit → Bool) (retry next : Program)
  | join (fiberId : FiberId) (resume : FiberExit Result → Program)
  | joinFirst
      (fiberIds : List FiberId)
      (resume : FiberId → FiberExit Result → Program)
  | waitSignal
      (name : String) (resume : Activation.WorkflowSignal → Program)
  | waitCancellation
      (resume : Activation.WorkflowCancellation → Program)
  | waitActivity
      (seq : OperationSeq)
      (resume : Activation.ActivityResolution → Program)
  | waitLocalActivity
      (seq : OperationSeq)
      (resume : Activation.LocalActivityResolution → Program)
  | waitTimer
      (seq : OperationSeq)
      (resume : Activation.TimerResolution → Program)
  | waitChildStart
      (seq : OperationSeq)
      (resume : Activation.ResolveChildStart → Program)
  | waitChildResult
      (seq : OperationSeq)
      (resume : Activation.ResolveChild → Program)
  | waitChildInitial
      (seq : OperationSeq)
      (resume : Activation.ChildInitialResolution → Program)
  | waitNexusStart
      (seq : OperationSeq)
      (resume : Activation.ResolveNexusStart → Program)
  | waitNexusResult
      (seq : OperationSeq)
      (resume : Activation.ResolveNexus → Program)
  | waitExternalSignal
      (seq : OperationSeq)
      (resume : Activation.ExternalResolution → Program)
  | waitExternalCancellation
      (seq : OperationSeq)
      (resume : Activation.ExternalResolution → Program)
  /-- Suspend until the next activation, without registering an event wait. -/
  | quiesce (next : Program)
  | complete (result : Result)
  | fail (failure : Activation.Failure)
  /-- Reject this Workflow Task without selecting an application terminal. -/
  | abort (abort : DriverAbort)

/-- The original stateless instruction boundary. -/
inductive Step (Program Action Result : Type) where
  | emit (action : Action) (next : Program)
  | observe
      (action : Option UpdateInfo → Action) (next : Program)
  | allocateOperation
      (family : OperationFamily) (resume : OperationSeq → Program)
  | allocateSideEffect (resume : Nat → Program)
  | resolveMutableSideEffect
      (id : String) (replaying : Bool)
      (markers : Array Activation.MutableSideEffectMarker)
      (validateRecorded : Activation.MutableSideEffectMarker →
        Except DriverAbort Unit)
      (resolveLive : Option Activation.Payloads →
        Except DriverAbort (Activation.Payloads × Bool))
      (resume : Activation.Payloads → Except DriverAbort Program)
      (record : Nat → Activation.Payloads → Action)
      (onAbort : DriverAbort → Program)
  | randomUInt64 (resume : UInt64 → Program)
  | resolvePatch
      (id : String) (candidate : Bool)
      (resume : PatchResolution → Program)
  | trackOperation
      (kind : OperationKind) (seq : OperationSeq) (next : Program)
  | spawn (child : Program) (resume : FiberId → Program)
  | spawnWaitGroup
      (waitGroupId : WaitGroupId) (child : Program)
      (resume : FiberId → Program)
  | fiberFinished (fiberId : FiberId) (resume : Bool → Program)
  | allocatePromise (resume : PromiseId → Program)
  | resolvePromise
      (promiseId : PromiseId) (exit : FiberExit Result) (next : Program)
  | promiseReady (promiseId : PromiseId) (resume : Bool → Program)
  | waitPromise
      (promiseId : PromiseId) (resume : FiberExit Result → Program)
  | waitFirstPromise
      (promiseIds : List PromiseId)
      (resume : PromiseId → FiberExit Result → Program)
  | allocateCancellationScope (resume : Nat → Program)
  | currentUpdateInfo (resume : Option UpdateInfo → Program)
  | currentDetails (resume : String → Program)
  | setCurrentDetails (details : String) (next : Program)
  | lastCompletionResult
      (resume : Option Activation.Payloads → Program)
  | lastError (resume : Option Activation.Failure → Program)
  | unhandledSignalNames (resume : Array String → Program)
  | currentSearchAttributes
      (resume : Activation.SearchAttributes → Program)
  | mergeSearchAttributes
      (updates : Activation.SearchAttributes) (next : Program)
  | currentMemo (resume : Activation.Memo → Program)
  | mergeMemo (updates : Activation.Memo) (next : Program)
  | allocateMutex (resume : MutexId → Program)
  | lockMutex (mutexId : MutexId) (next : Program)
  | tryLockMutex (mutexId : MutexId) (resume : Bool → Program)
  | mutexLocked (mutexId : MutexId) (resume : Bool → Program)
  | unlockMutex (mutexId : MutexId) (next : Program)
  | handlersFinished (resume : Bool → Program)
  | waitHandlersFinished (next : Program)
  | allocateSemaphore
      (capacity : Nat) (resume : SemaphoreId → Program)
  | acquireSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (next : Program)
  | tryAcquireSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (resume : Bool → Program)
  | releaseSemaphore
      (semaphoreId : SemaphoreId) (weight : Nat) (next : Program)
  | allocateWaitGroup
      (initial : Nat) (resume : WaitGroupId → Program)
  | addWaitGroup
      (waitGroupId : WaitGroupId) (delta : Nat) (next : Program)
  | doneWaitGroup
      (waitGroupId : WaitGroupId) (delta : Nat) (next : Program)
  | waitWaitGroup (waitGroupId : WaitGroupId) (next : Program)
  | allocateChannel (capacity : Nat) (resume : ChannelId → Program)
  | sendChannel
      (channelId : ChannelId) (value : Result)
      (next onClosed : Program)
  | trySendChannel
      (channelId : ChannelId) (value : Result)
      (resume : ChannelSendStatus → Program)
  | receiveChannel
      (channelId : ChannelId) (resume : ChannelReceive Result → Program)
  | tryReceiveChannel
      (channelId : ChannelId) (resume : ChannelPoll Result → Program)
  | channelLength (channelId : ChannelId) (resume : Nat → Program)
  | receiveChannelOrTimer
      (channelId : ChannelId) (seq : OperationSeq)
      (resume : ChannelTimerResult Result → Program)
  | receiveFirstChannel
      (channelIds : List ChannelId)
      (resume : ChannelId → ChannelReceive Result → Program)
  | select (cases : List (SelectCase Program Result))
  | closeChannel (channelId : ChannelId) (next : Program)
  | yieldNow (next : Program)
  | waitCondition
      (predicate : Unit → Bool) (retry next : Program)
  | join (fiberId : FiberId) (resume : FiberExit Result → Program)
  | joinFirst
      (fiberIds : List FiberId)
      (resume : FiberId → FiberExit Result → Program)
  | waitSignal
      (name : String) (resume : Activation.WorkflowSignal → Program)
  | waitCancellation
      (resume : Activation.WorkflowCancellation → Program)
  | waitActivity
      (seq : OperationSeq)
      (resume : Activation.ActivityResolution → Program)
  | waitLocalActivity
      (seq : OperationSeq)
      (resume : Activation.LocalActivityResolution → Program)
  | waitTimer
      (seq : OperationSeq)
      (resume : Activation.TimerResolution → Program)
  | waitChildStart
      (seq : OperationSeq)
      (resume : Activation.ResolveChildStart → Program)
  | waitChildResult
      (seq : OperationSeq)
      (resume : Activation.ResolveChild → Program)
  | waitChildInitial
      (seq : OperationSeq)
      (resume : Activation.ChildInitialResolution → Program)
  | waitNexusStart
      (seq : OperationSeq)
      (resume : Activation.ResolveNexusStart → Program)
  | waitNexusResult
      (seq : OperationSeq)
      (resume : Activation.ResolveNexus → Program)
  | waitExternalSignal
      (seq : OperationSeq)
      (resume : Activation.ExternalResolution → Program)
  | waitExternalCancellation
      (seq : OperationSeq)
      (resume : Activation.ExternalResolution → Program)
  | quiesce (next : Program)
  | complete (result : Result)
  | fail (failure : Activation.Failure)
  | abort (abort : DriverAbort)

namespace Step

/-- Lift a legacy instruction into a typed-state scheduler without mutation. -/
def toStateful
    (step : Step Program Action Result) :
    StatefulStep Program Action Result Shared :=
  match step with
  | .emit action next => .emit action next
  | .observe action next => .observe action next
  | .allocateOperation family resume => .allocateOperation family resume
  | .allocateSideEffect resume => .allocateSideEffect resume
  | .resolveMutableSideEffect id replaying markers validateRecorded resolveLive
      resume record onAbort =>
      .resolveMutableSideEffect id replaying markers validateRecorded resolveLive
        resume record onAbort
  | .randomUInt64 resume => .randomUInt64 resume
  | .resolvePatch id candidate resume => .resolvePatch id candidate resume
  | .trackOperation kind seq next => .trackOperation kind seq next
  | .spawn child resume => .spawn child resume
  | .spawnWaitGroup waitGroupId child resume =>
      .spawnWaitGroup waitGroupId child resume
  | .fiberFinished fiberId resume => .fiberFinished fiberId resume
  | .allocatePromise resume => .allocatePromise resume
  | .resolvePromise promiseId exit next =>
      .resolvePromise promiseId exit next
  | .promiseReady promiseId resume => .promiseReady promiseId resume
  | .waitPromise promiseId resume => .waitPromise promiseId resume
  | .waitFirstPromise promiseIds resume => .waitFirstPromise promiseIds resume
  | .allocateCancellationScope resume => .allocateCancellationScope resume
  | .currentUpdateInfo resume => .currentUpdateInfo resume
  | .currentDetails resume => .currentDetails resume
  | .setCurrentDetails details next => .setCurrentDetails details next
  | .lastCompletionResult resume => .lastCompletionResult resume
  | .lastError resume => .lastError resume
  | .unhandledSignalNames resume => .unhandledSignalNames resume
  | .currentSearchAttributes resume => .currentSearchAttributes resume
  | .mergeSearchAttributes updates next => .mergeSearchAttributes updates next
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
  | .tryReceiveChannel channelId resume => .tryReceiveChannel channelId resume
  | .channelLength channelId resume => .channelLength channelId resume
  | .receiveChannelOrTimer channelId seq resume =>
      .receiveChannelOrTimer channelId seq resume
  | .receiveFirstChannel channelIds resume =>
      .receiveFirstChannel channelIds resume
  | .select cases => .select cases
  | .closeChannel channelId next => .closeChannel channelId next
  | .yieldNow next => .yieldNow next
  | .waitCondition predicate retry next =>
      .waitStaticCondition predicate retry next
  | .join fiberId resume => .join fiberId resume
  | .joinFirst fiberIds resume => .joinFirst fiberIds resume
  | .waitSignal name resume => .waitSignal name resume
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
  | .waitExternalCancellation seq resume =>
      .waitExternalCancellation seq resume
  | .quiesce next => .quiesce next
  | .complete result => .complete result
  | .fail failure => .fail failure
  | .abort reason => .abort reason

end Step

namespace StatefulStep

/-- Erase a `Unit` state instruction while preserving its scheduler step. -/
def toStateless :
    StatefulStep Program Action Result Unit → Step Program Action Result
  | .emit action next => .emit action next
  | .observe action next => .observe action next
  | .allocateOperation family resume => .allocateOperation family resume
  | .allocateSideEffect resume => .allocateSideEffect resume
  | .resolveMutableSideEffect id replaying markers validateRecorded resolveLive
      resume record onAbort =>
      .resolveMutableSideEffect id replaying markers validateRecorded resolveLive
        resume record onAbort
  | .randomUInt64 resume => .randomUInt64 resume
  | .resolvePatch id candidate resume => .resolvePatch id candidate resume
  | .trackOperation kind seq next => .trackOperation kind seq next
  | .spawn child resume => .spawn child resume
  | .spawnWaitGroup waitGroupId child resume =>
      .spawnWaitGroup waitGroupId child resume
  | .fiberFinished fiberId resume => .fiberFinished fiberId resume
  | .allocatePromise resume => .allocatePromise resume
  | .resolvePromise promiseId exit next =>
      .resolvePromise promiseId exit next
  | .promiseReady promiseId resume => .promiseReady promiseId resume
  | .waitPromise promiseId resume => .waitPromise promiseId resume
  | .waitFirstPromise promiseIds resume => .waitFirstPromise promiseIds resume
  | .allocateCancellationScope resume => .allocateCancellationScope resume
  | .currentUpdateInfo resume => .currentUpdateInfo resume
  | .currentDetails resume => .currentDetails resume
  | .setCurrentDetails details next => .setCurrentDetails details next
  | .lastCompletionResult resume => .lastCompletionResult resume
  | .lastError resume => .lastError resume
  | .unhandledSignalNames resume => .unhandledSignalNames resume
  | .currentSearchAttributes resume => .currentSearchAttributes resume
  | .mergeSearchAttributes updates next => .mergeSearchAttributes updates next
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
  | .tryReceiveChannel channelId resume => .tryReceiveChannel channelId resume
  | .channelLength channelId resume => .channelLength channelId resume
  | .receiveChannelOrTimer channelId seq resume =>
      .receiveChannelOrTimer channelId seq resume
  | .receiveFirstChannel channelIds resume =>
      .receiveFirstChannel channelIds resume
  | .select cases => .select cases
  | .closeChannel channelId next => .closeChannel channelId next
  | .yieldNow next => .yieldNow next
  | .modifyState transition =>
      let (_, next) := transition ()
      .yieldNow next
  | .waitCondition predicate retry next =>
      .waitCondition predicate retry next
  | .waitConditionOrTimer predicate _retry seq onSatisfied onTimer =>
      if predicate () then .yieldNow onSatisfied
      else .waitTimer seq onTimer
  | .waitStaticCondition predicate retry next =>
      .waitCondition predicate retry next
  | .join fiberId resume => .join fiberId resume
  | .joinFirst fiberIds resume => .joinFirst fiberIds resume
  | .waitSignal name resume => .waitSignal name resume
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
  | .waitExternalCancellation seq resume =>
      .waitExternalCancellation seq resume
  | .quiesce next => .quiesce next
  | .complete result => .complete result
  | .fail failure => .fail failure
  | .abort reason => .abort reason

end StatefulStep

/-- A frontend is invoked with deterministic Workflow time, never host time. -/
abbrev StatefulDriver (Program Action Result Shared : Type) :=
  FiberId → Option WorkflowTimestamp → Program →
    StatefulStep Program Action Result Shared

/-- A stateless frontend is invoked with deterministic Workflow time. -/
abbrev Driver (Program Action Result : Type) :=
  FiberId → Option WorkflowTimestamp → Program →
    Step Program Action Result

namespace Driver

/-- Lift a legacy frontend into a typed-state scheduler without mutation. -/
def toStateful
    (driver : Driver Program Action Result) :
    StatefulDriver Program Action Result Shared :=
  fun fiberId workflowTime program =>
    (driver fiberId workflowTime program).toStateful

end Driver

inductive Outcome (Result : Type) where
  /-- At least one fiber explicitly suspended until the next activation. -/
  | quiescent
  /-- Every live fiber is waiting for a typed event or join. -/
  | blocked
  | completed (exit : FiberExit Result)

structure Config where
  maxSteps : Nat := 10_000
deriving BEq, DecidableEq, Repr

/-!
## Internal deterministic state

The records are public for transparent testing and embedding, while the
`Scheduler` constructor remains private so its indexes cannot be forged.
-/

structure Fiber (Program : Type) where
  id : FiberId
  program : Program

inductive OperationResolution where
  | activity (seq : OperationSeq) (value : Activation.ActivityResolution)
  | localActivityCompleted
      (seq : OperationSeq) (value : Activation.LocalActivityResolution)
  | localActivityFailed
      (seq : OperationSeq) (value : Activation.LocalActivityResolution)
  | localActivityCanceled
      (seq : OperationSeq) (value : Activation.LocalActivityResolution)
  | localActivityBackoff
      (seq : OperationSeq) (value : Activation.LocalActivityResolution)
  | timer (seq : OperationSeq) (value : Activation.TimerResolution)
  | childStartSucceeded
      (seq : OperationSeq) (value : Activation.ResolveChildStart)
  | childStartFailed
      (seq : OperationSeq) (value : Activation.ResolveChildStart)
  | childStartCancelled
      (seq : OperationSeq) (value : Activation.ResolveChildStart)
  | childCompleted (seq : OperationSeq) (value : Activation.ResolveChild)
  | childFailed (seq : OperationSeq) (value : Activation.ResolveChild)
  | childCancelled (seq : OperationSeq) (value : Activation.ResolveChild)
  | nexusStartToken
      (seq : OperationSeq) (value : Activation.ResolveNexusStart)
  | nexusStartSync
      (seq : OperationSeq) (value : Activation.ResolveNexusStart)
  | nexusStartFailed
      (seq : OperationSeq) (value : Activation.ResolveNexusStart)
  | nexusCompleted
      (seq : OperationSeq) (value : Activation.ResolveNexus)
  | nexusFailed
      (seq : OperationSeq) (value : Activation.ResolveNexus)
  | nexusCancelled
      (seq : OperationSeq) (value : Activation.ResolveNexus)
  | nexusTimedOut
      (seq : OperationSeq) (value : Activation.ResolveNexus)
  | externalSignal
      (seq : OperationSeq) (value : Activation.ExternalResolution)
  | externalCancellation
      (seq : OperationSeq) (value : Activation.ExternalResolution)

namespace OperationResolution

def seq : OperationResolution → OperationSeq
  | .activity seq _ | .localActivityCompleted seq _ |
      .localActivityFailed seq _ | .localActivityCanceled seq _ |
      .localActivityBackoff seq _ | .timer seq _ |
      .childStartSucceeded seq _ | .childStartFailed seq _ |
      .childStartCancelled seq _ | .childCompleted seq _ |
      .childFailed seq _ | .childCancelled seq _ | .nexusStartToken seq _ |
      .nexusStartSync seq _ | .nexusStartFailed seq _ |
      .nexusCompleted seq _ | .nexusFailed seq _ | .nexusCancelled seq _ |
      .nexusTimedOut seq _ | .externalSignal seq _ |
      .externalCancellation seq _ => seq

def kind : OperationResolution → ResolutionKind
  | .activity _ (.completed _) => .activityCompleted
  | .activity _ (.failed _) => .activityFailed
  | .activity _ (.timedOut _) => .activityTimedOut
  | .activity _ (.canceled _) => .activityCanceled
  | .localActivityCompleted _ _ => .localActivityCompleted
  | .localActivityFailed _ _ => .localActivityFailed
  | .localActivityCanceled _ _ => .localActivityCanceled
  | .localActivityBackoff _ _ => .localActivityBackoff
  | .timer _ .fired => .timerFired
  | .timer _ .canceled => .timerCanceled
  | .childStartSucceeded _ _ => .childStartStarted
  | .childStartFailed _ _ => .childStartFailed
  | .childStartCancelled _ _ => .childStartCanceled
  | .childCompleted _ _ => .childCompleted
  | .childFailed _ _ => .childFailed
  | .childCancelled _ _ => .childCanceled
  | .nexusStartToken _ _ => .nexusStartToken
  | .nexusStartSync _ _ => .nexusStartSync
  | .nexusStartFailed _ _ => .nexusStartFailed
  | .nexusCompleted _ _ => .nexusCompleted
  | .nexusFailed _ _ => .nexusFailed
  | .nexusCancelled _ _ => .nexusCancelled
  | .nexusTimedOut _ _ => .nexusTimedOut
  | .externalSignal _ .succeeded => .externalSignalSucceeded
  | .externalSignal _ (.failed _) => .externalSignalFailed
  | .externalSignal _ (.canceled _) => .externalSignalCanceled
  | .externalCancellation _ .succeeded =>
      .externalCancellationSucceeded
  | .externalCancellation _ (.failed _) => .externalCancellationFailed
  | .externalCancellation _ (.canceled _) =>
      .externalCancellationCanceled

def operation (resolution : OperationResolution) : OperationKind :=
  resolution.kind.operation

end OperationResolution

structure SignalWaiter (Program : Type) where
  fiberId : FiberId
  name : String
  resume : Activation.WorkflowSignal → Program

structure CancellationWaiter (Program : Type) where
  fiberId : FiberId
  resume : Activation.WorkflowCancellation → Program

structure OperationWaiter (Program : Type) where
  fiberId : FiberId
  seq : OperationSeq
  kind : OperationKind
  resume : OperationResolution → Option Program

structure JoinWaiter (Program Result : Type) where
  waitingFiberId : FiberId
  targetFiberId : FiberId
  resume : FiberExit Result → Program

structure FinishedFiber (Result : Type) where
  fiberId : FiberId
  exit : FiberExit Result

structure PromiseWaiter (Program Result : Type) where
  fiberId : FiberId
  resume : FiberExit Result → Program

/-- One reusable deterministic future with any number of readers. -/
structure PromiseState (Program Result : Type) where
  id : PromiseId
  outcome : Option (FiberExit Result) := none
  waiters : List (PromiseWaiter Program Result) := []

structure MutexWaiter (Program : Type) where
  fiberId : FiberId
  resume : Program

/-- One deterministic mutex and its FIFO acquisition queue. -/
structure MutexState (Program : Type) where
  id : MutexId
  owner : Option FiberId := none
  waiters : List (MutexWaiter Program) := []

structure SemaphoreGrant where
  fiberId : FiberId
  weight : Nat

structure SemaphoreWaiter (Program : Type) where
  fiberId : FiberId
  weight : Nat
  resume : Program

/-- One weighted semaphore with FIFO non-barging waiters. -/
structure SemaphoreState (Program : Type) where
  id : SemaphoreId
  capacity : Nat
  used : Nat := 0
  grants : List SemaphoreGrant := []
  waiters : List (SemaphoreWaiter Program) := []

/-- One deterministic counter and the fibers waiting for it to reach zero. -/
structure WaitGroupState (Program : Type) where
  id : WaitGroupId
  remaining : Nat := 0
  waiters : List (Fiber Program) := []

structure WaitGroupMember where
  fiberId : FiberId
  waitGroupId : WaitGroupId
deriving BEq, DecidableEq, Repr

structure ChannelSender (Program Result : Type) where
  fiberId : FiberId
  value : Result
  resume : Program
  onClosed : Program

structure ChannelReceiver (Program Result : Type) where
  fiberId : FiberId
  resume : ChannelReceive Result → Program

/-- One deterministic FIFO channel; capacity zero is a rendezvous channel. -/
structure ChannelState (Program Result : Type) where
  id : ChannelId
  capacity : Nat
  closed : Bool := false
  values : List Result := []
  senders : List (ChannelSender Program Result) := []
  receivers : List (ChannelReceiver Program Result) := []

/-- A retained fiber result owned by an activation-level protocol handler. -/
abbrev RetainedFiberExit := FinishedFiber

/-- One member of a retained, protocol-owned fiber lineage. -/
structure RetainedFiber where
  fiberId : FiberId
  rootId : FiberId
deriving BEq, DecidableEq, Repr

structure ResolutionRecord where
  seq : OperationSeq
  kind : ResolutionKind
deriving Repr

structure OperationRegistration where
  seq : OperationSeq
  kind : OperationKind
deriving BEq, DecidableEq, Repr

/-- One patch result retained across every later Workflow activation. -/
structure PatchDecision where
  id : String
  enabled : Bool
deriving BEq, DecidableEq, Repr

/-- Last durable value and unrecorded call count for one Mutable Side Effect ID. -/
structure MutableSideEffectDecision where
  id : String
  value : Activation.Payloads
  skipCount : Nat

structure Scheduler (Program Result : Type) where
  private mk ::
  ready : List (Fiber Program)
  quiescent : List (Fiber Program)
  conditionWaiters : List (Fiber Program)
  nextFiberValue : Nat
  nextPromiseValue : Nat
  promises : List (PromiseState Program Result)
  nextCancellationScopeValue : Nat
  nextMutexValue : Nat
  mutexes : List (MutexState Program)
  handlerWaiters : List (Fiber Program)
  nextSemaphoreValue : Nat
  semaphores : List (SemaphoreState Program)
  nextWaitGroupValue : Nat
  waitGroups : List (WaitGroupState Program)
  waitGroupMembers : List WaitGroupMember
  nextChannelValue : Nat
  channels : List (ChannelState Program Result)
  nextOperationValue : Nat
  nextSideEffectValue : Nat
  mutableSideEffectDecisions : List MutableSideEffectDecision
  nextMutableSideEffectMarkerSequence : Nat
  randomGenerator : Random.Generator
  notifiedPatches : List String
  patchDecisions : List PatchDecision
  workflowTime : Option WorkflowTimestamp
  signalWaiters : List (SignalWaiter Program)
  signalBuffer : List Activation.WorkflowSignal
  cancellationWaiters : List (CancellationWaiter Program)
  workflowCancellation : Option Activation.WorkflowCancellation
  operationWaiters : List (OperationWaiter Program)
  knownOperations : List OperationRegistration
  pendingResolutions : List OperationResolution
  joinWaiters : List (JoinWaiter Program Result)
  finishedFibers : List (FinishedFiber Result)
  joinedFibers : List FiberId
  retainedFibers : List RetainedFiber
  updateContexts : List (FiberId × UpdateInfo)
  currentDetailsValue : String
  lastCompletionResultValue : Option Activation.Payloads
  lastErrorValue : Option Activation.Failure
  currentSearchAttributesValue : Activation.SearchAttributes
  currentMemoValue : Activation.Memo
  retainedRoots : List FiberId
  retainedRootExits : List (RetainedFiberExit Result)
  retainedExits : List (RetainedFiberExit Result)
  /-- Retained routine order selected for the current logical activation. -/
  prioritizedRetainedRoots : List FiberId
  /-- Prioritized fibers which yielded until their next FIFO turn. -/
  yieldedFibers : List FiberId
  resolutions : List ResolutionRecord
  rootExit : Option (FiberExit Result)

structure RunResult (Program Action Result : Type) where
  scheduler : Scheduler Program Result
  actions : Array Action
  steps : Nat
  outcome : Outcome Result

/-- A scheduler turn together with the resulting typed Workflow state. -/
structure StatefulRunResult
    (Program Action Result Shared : Type) where
  scheduler : Scheduler Program Result
  shared : Shared
  actions : Array Action
  steps : Nat
  outcome : Outcome Result

namespace Scheduler

def create
    (root : Program) (randomnessSeed : UInt64 := 0)
    (lastCompletionResult : Option Activation.Payloads := none)
    (lastError : Option Activation.Failure := none)
    (searchAttributes : Activation.SearchAttributes := {})
    (memo : Activation.Memo := {}) :
    Scheduler Program Result :=
  {
    ready := [{ id := FiberId.root, program := root }]
    quiescent := []
    conditionWaiters := []
    nextFiberValue := 1
    nextPromiseValue := 1
    promises := []
    nextCancellationScopeValue := 1
    nextMutexValue := 1
    mutexes := []
    handlerWaiters := []
    nextSemaphoreValue := 1
    semaphores := []
    nextWaitGroupValue := 1
    waitGroups := []
    waitGroupMembers := []
    nextChannelValue := 1
    channels := []
    nextOperationValue := 1
    nextSideEffectValue := 1
    mutableSideEffectDecisions := []
    nextMutableSideEffectMarkerSequence := 1
    randomGenerator := Random.Generator.seed randomnessSeed
    notifiedPatches := []
    patchDecisions := []
    workflowTime := none
    signalWaiters := []
    signalBuffer := []
    cancellationWaiters := []
    workflowCancellation := none
    operationWaiters := []
    knownOperations := []
    pendingResolutions := []
    joinWaiters := []
    finishedFibers := []
    joinedFibers := []
    retainedFibers := []
    updateContexts := []
    currentDetailsValue := ""
    lastCompletionResultValue := lastCompletionResult
    lastErrorValue := lastError
    currentSearchAttributesValue := searchAttributes
    currentMemoValue := memo
    retainedRoots := []
    retainedRootExits := []
    retainedExits := []
    prioritizedRetainedRoots := []
    yieldedFibers := []
    resolutions := []
    rootExit := none
  }

/-- Replace the run-scoped random stream at a Workflow reset boundary. -/
def replaceRandomnessSeed
    (scheduler : Scheduler Program Result) (randomnessSeed : UInt64) :
    Scheduler Program Result := {
  scheduler with randomGenerator := Random.Generator.seed randomnessSeed
}

def readyCount (scheduler : Scheduler Program Result) : Nat :=
  scheduler.ready.length

def signalBufferCount (scheduler : Scheduler Program Result) : Nat :=
  scheduler.signalBuffer.length

def operationWaitCount (scheduler : Scheduler Program Result) : Nat :=
  scheduler.operationWaiters.length

/-- Current non-durable UI details retained in deterministic Workflow state. -/
def currentDetails (scheduler : Scheduler Program Result) : String :=
  scheduler.currentDetailsValue

/-- Number of fibers parked on deterministic typed-state predicates. -/
def conditionWaitCount (scheduler : Scheduler Program Result) : Nat :=
  scheduler.conditionWaiters.length

/-- The root cancellation request, retained for every present and future waiter. -/
def workflowCancellation?
    (scheduler : Scheduler Program Result) :
    Option Activation.WorkflowCancellation :=
  scheduler.workflowCancellation

/--
Advance deterministic Workflow time monotonically without opening an
activation or waking fibers suspended at an explicit quiescence point.
Earlier and equal timestamps are harmless no-ops.
-/
def advanceWorkflowTimeMax
    (scheduler : Scheduler Program Result)
    (timestamp : WorkflowTimestamp) : Scheduler Program Result :=
  match scheduler.workflowTime with
  | none => { scheduler with workflowTime := some timestamp }
  | some previous =>
      if Activation.WorkflowTimestamp.compare previous timestamp == .lt then
        { scheduler with workflowTime := some timestamp }
      else
        scheduler

private def enqueue
    (scheduler : Scheduler Program Result) (fiber : Fiber Program) :
    Scheduler Program Result :=
  { scheduler with ready := scheduler.ready ++ [fiber] }

private def enqueueFront
    (scheduler : Scheduler Program Result) (fiber : Fiber Program) :
    Scheduler Program Result :=
  { scheduler with ready := fiber :: scheduler.ready }

private def takeFirstWhere
    (predicate : α → Bool) : List α → Option (α × List α)
  | [] => none
  | item :: rest =>
      if predicate item then
        some (item, rest)
      else
        match takeFirstWhere predicate rest with
        | none => none
        | some (found, remaining) => some (found, item :: remaining)

private def findWhere (predicate : α → Bool) : List α → Option α
  | [] => none
  | item :: rest =>
      if predicate item then some item else findWhere predicate rest

private def mutableSideEffectDecision?
    (scheduler : Scheduler Program Result) (id : String) :
    Option MutableSideEffectDecision :=
  findWhere (fun decision : MutableSideEffectDecision => decision.id == id)
    scheduler.mutableSideEffectDecisions

private def setMutableSideEffectDecision
    (scheduler : Scheduler Program Result)
    (decision : MutableSideEffectDecision) : Scheduler Program Result := {
  scheduler with
  mutableSideEffectDecisions :=
    scheduler.mutableSideEffectDecisions.filter (fun current =>
      current.id != decision.id) ++ [decision]
}

private def mutableSideEffectMarker?
    (markers : Array Activation.MutableSideEffectMarker)
    (sequence : Nat) : Option Activation.MutableSideEffectMarker :=
  markers.find? fun marker => marker.sequence == sequence

/-- Retain every patch marker notification observed anywhere in this run. -/
def observePatches
    (scheduler : Scheduler Program Result)
    (patches : Array Activation.PatchMarker) : Scheduler Program Result :=
  patches.foldl (fun scheduler patch =>
    if scheduler.notifiedPatches.any (fun id => id == patch.id) then
      scheduler
    else
      { scheduler with
        notifiedPatches := scheduler.notifiedPatches ++ [patch.id]
      }) scheduler

private def containsFiberId (fiberId : FiberId) (ids : List FiberId) : Bool :=
  ids.any (fun current => current == fiberId)

private def removeFiberId (fiberId : FiberId) (ids : List FiberId) : List FiberId :=
  ids.filter fun current => current != fiberId

private def retainedOwner?
  (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Option FiberId :=
  (scheduler.retainedFibers.find? fun retained =>
    retained.fiberId == fiberId).map (fun retained => retained.rootId)

/--
Move runnable fibers belonging to selected retained handler lineages ahead of
all other runnable work. Supplied retained roots define lineage priority;
fibers within one lineage and all unmatched fibers retain their existing
ready-queue order.
-/
def prioritizeRetainedRoots
    (scheduler : Scheduler Program Result)
    (retainedRootIds : List FiberId) : Scheduler Program Result :=
  let initial : List (Fiber Program) × List (Fiber Program) :=
    ([], scheduler.ready)
  let (prioritized, remaining) := retainedRootIds.foldl
    (fun (prioritized, remaining) rootId =>
      let belongsToRoot := fun fiber : Fiber Program =>
        retainedOwner? scheduler fiber.id == some rootId
      (prioritized ++ remaining.filter belongsToRoot,
        remaining.filter fun fiber => !belongsToRoot fiber))
    initial
  { scheduler with
    ready := prioritized ++ remaining
    prioritizedRetainedRoots := retainedRootIds
    yieldedFibers := []
  }

/--
Choose the next runnable fiber while keeping protocol-owned handler routines
ahead of ordinary Workflow work. Retained roots are considered in admission
order, and fibers inside one retained lineage retain ready-queue order.
-/
private def takeNextReady
    (scheduler : Scheduler Program Result) :
    Option (Fiber Program × List (Fiber Program)) :=
  let rec takeRetained : List FiberId →
      Option (Fiber Program × List (Fiber Program))
    | [] => none
    | rootId :: rest =>
        match takeFirstWhere
            (fun fiber : Fiber Program =>
              retainedOwner? scheduler fiber.id == some rootId &&
                !containsFiberId fiber.id scheduler.yieldedFibers)
            scheduler.ready with
        | some selected => some selected
        | none => takeRetained rest
  match takeRetained scheduler.prioritizedRetainedRoots with
  | some selected => some selected
  | none => match scheduler.ready with
      | [] => none
      | fiber :: remaining => some (fiber, remaining)

private def removeRetainedFiber
    (fiberId : FiberId) (retained : List RetainedFiber) :
    List RetainedFiber :=
  retained.filter fun current => current.fiberId != fiberId

/--
Enqueue a protocol-owned fiber whose completion is drained independently of
ordinary child joins. Admission after root closure still allocates a stable ID,
but the program is abandoned because no handler work may defer a root terminal.
-/
def enqueueRetained
    (scheduler : Scheduler Program Result) (program : Program)
    (updateInfo? : Option UpdateInfo := none) :
    Scheduler Program Result × FiberId :=
  let fiberId : FiberId := { value := scheduler.nextFiberValue }
  if scheduler.rootExit.isSome then
    ({ scheduler with nextFiberValue := scheduler.nextFiberValue + 1 }, fiberId)
  else
    ({ scheduler with
        nextFiberValue := scheduler.nextFiberValue + 1
        ready := scheduler.ready ++ [{ id := fiberId, program }]
        retainedFibers :=
          scheduler.retainedFibers ++ [{ fiberId, rootId := fiberId }]
        updateContexts := match updateInfo? with
          | some updateInfo =>
              scheduler.updateContexts ++ [(fiberId, updateInfo)]
          | none => scheduler.updateContexts
        retainedRoots := scheduler.retainedRoots ++ [fiberId]
      }, fiberId)

/-- Remove and return retained fiber exits in deterministic completion order. -/
def drainRetainedExits
    (scheduler : Scheduler Program Result) :
    Scheduler Program Result × Array (RetainedFiberExit Result) :=
  ({ scheduler with retainedExits := [] }, scheduler.retainedExits.toArray)

private def findResolutionFor
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (kind : OperationKind) :
    Option ResolutionRecord :=
  findWhere
    (fun record => record.seq == seq && record.kind.operation == kind)
    scheduler.resolutions

private def compatibleOperationKinds
    (left right : OperationKind) : Bool :=
  left == right ||
    (left == .childStart && right == .childResult) ||
    (left == .childResult && right == .childStart) ||
    (left == .childInitial &&
      (right == .childStart || right == .childResult)) ||
    (right == .childInitial &&
      (left == .childStart || left == .childResult)) ||
    (left == .nexusStart && right == .nexusResult) ||
    (left == .nexusResult && right == .nexusStart)

/-- Whether a waiter can consume this physical operation resolution. -/
private def operationWaitAccepts
    (requested : OperationKind) (resolution : OperationResolution) : Bool :=
  requested == resolution.operation ||
    (requested == .childInitial &&
      (resolution.operation == .childStart ||
        resolution.operation == .childResult))

private def resolutionRecordAcceptedBy
    (requested : OperationKind) (record : ResolutionRecord) : Bool :=
  requested == record.kind.operation ||
    (requested == .childInitial &&
      (record.kind.operation == .childStart ||
        record.kind.operation == .childResult))

private def findIncompatibleResolution
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (requested : OperationKind) :
    Option ResolutionRecord :=
  findWhere
    (fun record =>
      record.seq == seq &&
        !compatibleOperationKinds record.kind.operation requested)
    scheduler.resolutions

private def findOperationWaiterFor
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (kind : OperationKind) :
    Option (OperationWaiter Program) :=
  findWhere (fun waiter => waiter.seq == seq && waiter.kind == kind)
    scheduler.operationWaiters

private def findOverlappingChildInitialWaiter
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (requested : OperationKind) :
    Option (OperationWaiter Program) :=
  findWhere (fun waiter =>
    waiter.seq == seq &&
      ((requested == .childInitial &&
          (waiter.kind == .childStart || waiter.kind == .childResult)) ||
        (waiter.kind == .childInitial &&
          (requested == .childStart || requested == .childResult))))
    scheduler.operationWaiters

private def findIncompatibleOperationWaiter
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (requested : OperationKind) :
    Option (OperationWaiter Program) :=
  findWhere
    (fun waiter => waiter.seq == seq &&
      !compatibleOperationKinds waiter.kind requested)
    scheduler.operationWaiters

private def findKnownOperation
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (kind : OperationKind) :
    Option OperationRegistration :=
  findWhere
    (fun registration => registration.seq == seq && registration.kind == kind)
    scheduler.knownOperations

private def findIncompatibleKnownOperation
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (requested : OperationKind) :
    Option OperationRegistration :=
  findWhere
    (fun registration =>
      registration.seq == seq && registration.kind != requested &&
        !compatibleOperationKinds registration.kind requested)
    scheduler.knownOperations

private def removeKnownOperation
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (kind : OperationKind) :
    List OperationRegistration :=
  match takeFirstWhere
      (fun registration : OperationRegistration =>
        registration.seq == seq && registration.kind == kind)
      scheduler.knownOperations with
  | some (_, remaining) => remaining
  | none => scheduler.knownOperations

private def trackOperation
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) (kind : OperationKind) :
    Except Error (Scheduler Program Result) := do
  if (findKnownOperation scheduler seq kind).isSome ||
      (findResolutionFor scheduler seq kind).isSome then
    throw (.duplicateWaitRegistration (.operation kind seq))
  match findIncompatibleResolution scheduler seq kind with
  | some record =>
      throw (.conflictingWaitRegistration seq record.kind.operation kind)
  | none => pure ()
  match findIncompatibleKnownOperation scheduler seq kind with
  | some registration =>
      throw (.conflictingWaitRegistration seq registration.kind kind)
  | none => pure ()
  match findOperationWaiterFor scheduler seq kind with
  | some _ => throw (.duplicateWaitRegistration (.operation kind seq))
  | none => pure ()
  match findIncompatibleOperationWaiter scheduler seq kind with
  | some waiter =>
      throw (.conflictingWaitRegistration seq waiter.kind kind)
  | none => pure {
      scheduler with
      knownOperations := scheduler.knownOperations ++ [{ seq, kind }]
    }

private def trackFamily
    (scheduler : Scheduler Program Result)
    (seq : OperationSeq) : OperationFamily →
    Except Error (Scheduler Program Result)
  | .activity => trackOperation scheduler seq .activity
  | .localActivity => trackOperation scheduler seq .localActivity
  | .timer => trackOperation scheduler seq .timer
  | .child => do
      let scheduler ← trackOperation scheduler seq .childStart
      trackOperation scheduler seq .childResult
  | .nexus => do
      let scheduler ← trackOperation scheduler seq .nexusStart
      trackOperation scheduler seq .nexusResult
  | .externalSignal => trackOperation scheduler seq .externalSignal
  | .externalCancellation =>
      trackOperation scheduler seq .externalCancellation

private def registerOperation
    (scheduler : Scheduler Program Result)
    (fiberId : FiberId)
    (seq : OperationSeq)
    (kind : OperationKind)
    (resume : OperationResolution → Option Program) :
    Except Error (Scheduler Program Result) := do
  if kind == .childStart &&
      (findResolutionFor scheduler seq .childStart).isNone &&
      (findResolutionFor scheduler seq .childResult).isSome then
    throw (.childStartWaitAfterEarlyResult seq)
  if kind == .childResult then
    match findResolutionFor scheduler seq .childStart with
    | some record =>
        if record.kind == .childStartFailed ||
            record.kind == .childStartCanceled then
          throw (.childResultWaitBeforeSuccessfulStart seq)
    | none => pure ()
  match findOperationWaiterFor scheduler seq kind with
  | some _ => throw (.duplicateWaitRegistration (.operation kind seq))
  | none => pure ()
  match findOverlappingChildInitialWaiter scheduler seq kind with
  | some waiter =>
      throw (.conflictingWaitRegistration seq waiter.kind kind)
  | none => pure ()
  match findIncompatibleOperationWaiter scheduler seq kind with
  | some waiter =>
      throw (.conflictingWaitRegistration seq waiter.kind kind)
  | none => pure ()
  match takeFirstWhere
      (fun resolution : OperationResolution =>
        resolution.seq == seq && operationWaitAccepts kind resolution)
      scheduler.pendingResolutions with
  | some (resolution, remaining) =>
      match resume resolution with
      | some program => do
          let scheduler := {
            scheduler with
            knownOperations := removeKnownOperation scheduler seq
              resolution.operation
          }
          let scheduler := {
            scheduler with
            knownOperations := removeKnownOperation scheduler seq kind
          }
          pure <| enqueue {
            scheduler with
            pendingResolutions := remaining
          } { id := fiberId, program }
      | none => throw (.resolutionWaitMismatch seq kind resolution.operation)
  | none =>
      match findWhere
          (fun record : ResolutionRecord =>
            record.seq == seq && resolutionRecordAcceptedBy kind record)
          scheduler.resolutions with
      | some _ =>
          throw (.duplicateWaitRegistration (.operation kind seq))
      | none => pure ()
      match findIncompatibleResolution scheduler seq kind with
      | some record =>
          throw (.conflictingWaitRegistration seq record.kind.operation kind)
      | none => pure ()
      match findIncompatibleKnownOperation scheduler seq kind with
      | some registration =>
          throw (.conflictingWaitRegistration seq registration.kind kind)
      | none => pure ()
      let knownOperations :=
        if (findKnownOperation scheduler seq kind).isSome then
          scheduler.knownOperations
        else
          scheduler.knownOperations ++ [{ seq := seq, kind }]
      pure {
        scheduler with
        knownOperations
        operationWaiters := scheduler.operationWaiters ++ [{
          fiberId
          seq
          kind
          resume
        }]
      }

private def resolveOperation
    (scheduler : Scheduler Program Result)
    (resolution : OperationResolution) :
    Except Error (Scheduler Program Result) := do
  let seq := resolution.seq
  let resolutionKind := resolution.kind
  match findResolutionFor scheduler seq resolutionKind.operation with
  | some previous =>
      if previous.kind == resolutionKind then
        throw (.duplicateResolution seq resolutionKind)
      else
        throw (.conflictingResolution seq previous.kind resolutionKind)
  | none => pure ()
  match findIncompatibleResolution scheduler seq resolutionKind.operation with
  | some previous =>
      throw (.conflictingResolution seq previous.kind resolutionKind)
  | none => pure ()
  match takeFirstWhere
      (fun waiter : OperationWaiter Program =>
        waiter.seq == seq && operationWaitAccepts waiter.kind resolution)
      scheduler.operationWaiters with
  | none =>
      match findKnownOperation scheduler seq resolutionKind.operation with
      | none => throw (.unknownOperationResolution seq resolutionKind)
      | some _ => pure {
          scheduler with
          knownOperations := removeKnownOperation scheduler seq
            resolutionKind.operation
          pendingResolutions := scheduler.pendingResolutions ++ [resolution]
          resolutions := scheduler.resolutions ++ [{
            seq
            kind := resolutionKind
          }]
        }
  | some (waiter, remaining) =>
      match waiter.resume resolution with
      | none =>
          throw (.resolutionWaitMismatch
            seq waiter.kind resolutionKind.operation)
      | some program => do
          let scheduler := {
            scheduler with
            knownOperations := removeKnownOperation scheduler seq
              resolutionKind.operation
          }
          let scheduler := {
            scheduler with
            knownOperations := removeKnownOperation scheduler seq waiter.kind
          }
          pure <| enqueue {
            scheduler with
            operationWaiters := remaining
            conditionWaiters := scheduler.conditionWaiters.filter fun fiber =>
              fiber.id != waiter.fiberId
            channels := scheduler.channels.map fun channel => { channel with
              receivers := channel.receivers.filter fun receiver =>
                receiver.fiberId != waiter.fiberId
            }
            resolutions := scheduler.resolutions ++ [{
              seq
              kind := resolutionKind
            }]
          } { id := waiter.fiberId, program }

private def registerSignal
    (scheduler : Scheduler Program Result)
    (fiberId : FiberId)
    (name : String)
    (resume : Activation.WorkflowSignal → Program) :
    Scheduler Program Result :=
  match takeFirstWhere
      (fun signal : Activation.WorkflowSignal => signal.name == name)
      scheduler.signalBuffer with
  | some (signal, remaining) =>
      enqueue { scheduler with signalBuffer := remaining }
        { id := fiberId, program := resume signal }
  | none => {
      scheduler with
      signalWaiters := scheduler.signalWaiters ++ [{ fiberId, name, resume }]
    }

private def ingestSignal
    (scheduler : Scheduler Program Result)
    (signal : Activation.WorkflowSignal) : Scheduler Program Result :=
  match takeFirstWhere
      (fun waiter : SignalWaiter Program => waiter.name == signal.name)
      scheduler.signalWaiters with
  | some (waiter, remaining) =>
      enqueue { scheduler with signalWaiters := remaining }
        { id := waiter.fiberId, program := waiter.resume signal }
  | none =>
      { scheduler with signalBuffer := scheduler.signalBuffer ++ [signal] }

private def registerCancellation
    (scheduler : Scheduler Program Result)
    (fiberId : FiberId)
    (resume : Activation.WorkflowCancellation → Program) :
    Except Error (Scheduler Program Result) :=
  match scheduler.workflowCancellation with
  | some cancellation =>
      pure <| enqueue scheduler { id := fiberId, program := resume cancellation }
  | none => pure {
      scheduler with
      cancellationWaiters :=
        scheduler.cancellationWaiters ++ [{ fiberId, resume }]
    }

private def ingestCancellation
    (scheduler : Scheduler Program Result)
    (cancellation : Activation.WorkflowCancellation) :
    Except Error (Scheduler Program Result) :=
  if scheduler.workflowCancellation.isSome then
    throw .duplicateWorkflowCancellation
  else
    pure <| scheduler.cancellationWaiters.foldl
      (fun scheduler waiter => enqueue scheduler {
        id := waiter.fiberId
        program := waiter.resume cancellation
      }) {
        scheduler with
        cancellationWaiters := []
        workflowCancellation := some cancellation
      }

private def registerJoin
    (scheduler : Scheduler Program Result)
    (waitingFiberId targetFiberId : FiberId)
    (resume : FiberExit Result → Program) :
    Except Error (Scheduler Program Result) := do
  if waitingFiberId == targetFiberId then
    throw (.selfJoin waitingFiberId)
  if targetFiberId.value >= scheduler.nextFiberValue then
    throw (.unknownFiber targetFiberId)
  if containsFiberId targetFiberId scheduler.joinedFibers then
    throw (.duplicateWaitRegistration (.join targetFiberId))
  match takeFirstWhere
      (fun finished : FinishedFiber Result =>
        finished.fiberId == targetFiberId)
      scheduler.finishedFibers with
  | some (finished, remaining) =>
      pure <| enqueue {
        scheduler with
        finishedFibers := remaining
        joinedFibers := scheduler.joinedFibers ++ [targetFiberId]
      } { id := waitingFiberId, program := resume finished.exit }
  | none =>
      match findWhere
          (fun waiter : JoinWaiter Program Result =>
            waiter.targetFiberId == targetFiberId)
          scheduler.joinWaiters with
      | some _ =>
          throw (.duplicateWaitRegistration (.join targetFiberId))
      | none => pure {
          scheduler with
          joinWaiters := scheduler.joinWaiters ++ [{
            waitingFiberId
            targetFiberId
            resume
          }]
        }

private def firstFinishedTarget?
    (targets : List FiberId) (finished : List (FinishedFiber Result)) :
    Option (FiberId × FinishedFiber Result) :=
  targets.findSome? fun target =>
    (findWhere (fun item : FinishedFiber Result =>
      item.fiberId == target) finished).map fun item => (target, item)

private def registerJoinFirst
    (scheduler : Scheduler Program Result)
    (waitingFiberId : FiberId) (targetFiberIds : List FiberId)
    (resume : FiberId → FiberExit Result → Program) :
    Except Error (Scheduler Program Result) := do
  if targetFiberIds.isEmpty then throw .emptyJoinRace
  for target in targetFiberIds do
    if target == waitingFiberId then throw (.selfJoin waitingFiberId)
    if target.value >= scheduler.nextFiberValue then
      throw (.unknownFiber target)
    if (targetFiberIds.filter (· == target)).length > 1 then
      throw (.duplicateJoinRaceTarget target)
    if containsFiberId target scheduler.joinedFibers then
      throw (.duplicateWaitRegistration (.join target))
    if scheduler.joinWaiters.any fun waiter =>
        waiter.targetFiberId == target then
      throw (.duplicateWaitRegistration (.join target))
  match firstFinishedTarget? targetFiberIds scheduler.finishedFibers with
  | some (target, finished) =>
      pure <| enqueue {
        scheduler with
        finishedFibers := scheduler.finishedFibers.filter fun item =>
          item.fiberId != target
        joinedFibers := scheduler.joinedFibers ++ [target]
      } { id := waitingFiberId, program := resume target finished.exit }
  | none => pure {
      scheduler with
      joinWaiters := scheduler.joinWaiters ++ targetFiberIds.map fun target => {
        waitingFiberId
        targetFiberId := target
        resume := resume target
      }
    }

private def finishChildFiber
    (scheduler : Scheduler Program Result)
    (fiberId : FiberId)
    (exit : FiberExit Result) : Scheduler Program Result :=
  match takeFirstWhere
      (fun waiter : JoinWaiter Program Result =>
        waiter.targetFiberId == fiberId)
      scheduler.joinWaiters with
  | some (waiter, remaining) =>
      let remaining := remaining.filter fun sibling =>
        sibling.waitingFiberId != waiter.waitingFiberId
      enqueue {
        scheduler with
        joinWaiters := remaining
        joinedFibers := scheduler.joinedFibers ++ [fiberId]
      } { id := waiter.waitingFiberId, program := waiter.resume exit }
  | none => {
      scheduler with
      finishedFibers := scheduler.finishedFibers ++ [{ fiberId, exit }]
    }

private def promiseState?
    (scheduler : Scheduler Program Result) (promiseId : PromiseId) :
    Option (PromiseState Program Result) :=
  findWhere (fun promise : PromiseState Program Result =>
    promise.id == promiseId) scheduler.promises

private def replacePromise
    (scheduler : Scheduler Program Result)
    (replacement : PromiseState Program Result) : Scheduler Program Result := {
  scheduler with
  promises := scheduler.promises.map fun promise =>
    if promise.id == replacement.id then replacement else promise
}

private def removeSelectWaiters
    (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Scheduler Program Result := {
  scheduler with
  promises := scheduler.promises.map fun promise => { promise with
    waiters := promise.waiters.filter fun waiter => waiter.fiberId != fiberId
  }
  channels := scheduler.channels.map fun channel => { channel with
    senders := channel.senders.filter fun sender => sender.fiberId != fiberId
    receivers := channel.receivers.filter fun receiver =>
      receiver.fiberId != fiberId
  }
  operationWaiters := scheduler.operationWaiters.filter fun waiter =>
    waiter.fiberId != fiberId
}

private def resolvePromise
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (promiseId : PromiseId) (exit : FiberExit Result) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some promise := promiseState? scheduler promiseId
    | throw (.unknownPromise promiseId)
  if promise.outcome.isSome then throw (.duplicatePromiseResolution promiseId)
  let scheduler := replacePromise scheduler {
    promise with outcome := some exit, waiters := []
  }
  let scheduler := promise.waiters.foldl (fun scheduler waiter =>
    enqueue (removeSelectWaiters scheduler waiter.fiberId) {
      id := waiter.fiberId
      program := waiter.resume exit
    }) scheduler
  pure <| enqueue scheduler { fiber with program := next }

private def waitPromise
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (promiseId : PromiseId) (resume : FiberExit Result → Program) :
    Except Error (Scheduler Program Result) := do
  let some promise := promiseState? scheduler promiseId
    | throw (.unknownPromise promiseId)
  match promise.outcome with
  | some exit => pure <| enqueue scheduler { fiber with program := resume exit }
  | none => pure <| replacePromise scheduler { promise with
      waiters := promise.waiters ++ [{ fiberId := fiber.id, resume }]
    }

private def waitFirstPromise
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (promiseIds : List PromiseId)
    (resume : PromiseId → FiberExit Result → Program) :
    Except Error (Scheduler Program Result) := do
  if promiseIds.isEmpty then throw .emptyPromiseSelect
  let mut promises : List (PromiseState Program Result) := []
  for promiseId in promiseIds do
    if (promiseIds.filter (· == promiseId)).length > 1 then
      throw (.duplicatePromiseSelectTarget promiseId)
    let some promise := promiseState? scheduler promiseId
      | throw (.unknownPromise promiseId)
    promises := promises ++ [promise]
  match promises.find? (fun promise => promise.outcome.isSome) with
  | some promise =>
      let some exit := promise.outcome
        | throw (.promiseSelectionInvariant promise.id)
      pure <| enqueue scheduler {
        fiber with program := resume promise.id exit
      }
  | none =>
      pure <| promises.foldl (fun scheduler promise =>
        replacePromise scheduler { promise with
          waiters := promise.waiters ++ [{
            fiberId := fiber.id
            resume := resume promise.id
          }]
        }) scheduler

private def mutexState?
    (scheduler : Scheduler Program Result) (mutexId : MutexId) :
    Option (MutexState Program) :=
  findWhere (fun mutex : MutexState Program => mutex.id == mutexId)
    scheduler.mutexes

private def replaceMutex
    (scheduler : Scheduler Program Result) (replacement : MutexState Program) :
    Scheduler Program Result := {
  scheduler with
  mutexes := scheduler.mutexes.map fun mutex =>
    if mutex.id == replacement.id then replacement else mutex
}

private def lockMutex
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (mutexId : MutexId) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some mutex := mutexState? scheduler mutexId
    | throw (.unknownMutex mutexId)
  match mutex.owner with
  | none =>
      pure <| enqueue (replaceMutex scheduler { mutex with
        owner := some fiber.id
      }) { fiber with program := next }
  | some owner =>
      if owner == fiber.id then throw (.reentrantMutexLock mutexId fiber.id)
      pure <| replaceMutex scheduler { mutex with
        waiters := mutex.waiters ++ [{ fiberId := fiber.id, resume := next }]
      }

private def tryLockMutex
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (mutexId : MutexId) (resume : Bool → Program) :
    Except Error (Scheduler Program Result) := do
  let some mutex := mutexState? scheduler mutexId
    | throw (.unknownMutex mutexId)
  match mutex.owner with
  | none =>
      pure <| enqueue (replaceMutex scheduler { mutex with
        owner := some fiber.id
      }) { fiber with program := resume true }
  | some _ =>
      pure <| enqueue scheduler { fiber with program := resume false }

private def unlockMutex
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (mutexId : MutexId) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some mutex := mutexState? scheduler mutexId
    | throw (.unknownMutex mutexId)
  unless mutex.owner == some fiber.id do
    throw (.mutexUnlockByNonOwner mutexId fiber.id)
  match mutex.waiters with
  | [] =>
      pure <| enqueue (replaceMutex scheduler { mutex with owner := none })
        { fiber with program := next }
  | waiter :: remaining =>
      let scheduler := replaceMutex scheduler { mutex with
        owner := some waiter.fiberId
        waiters := remaining
      }
      pure <| enqueue (enqueue scheduler { fiber with program := next }) {
        id := waiter.fiberId
        program := waiter.resume
      }

private def releaseOwnedMutexes
    (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Scheduler Program Result :=
  scheduler.mutexes.foldl (fun scheduler original =>
    if original.owner != some fiberId then scheduler else
      match original.waiters with
      | [] => replaceMutex scheduler { original with owner := none }
      | waiter :: remaining =>
          enqueue (replaceMutex scheduler { original with
            owner := some waiter.fiberId
            waiters := remaining
          }) { id := waiter.fiberId, program := waiter.resume }
  ) scheduler

private def semaphoreState?
    (scheduler : Scheduler Program Result) (semaphoreId : SemaphoreId) :
    Option (SemaphoreState Program) :=
  findWhere (fun semaphore : SemaphoreState Program =>
    semaphore.id == semaphoreId) scheduler.semaphores

private def replaceSemaphore
    (scheduler : Scheduler Program Result)
    (replacement : SemaphoreState Program) : Scheduler Program Result := {
  scheduler with
  semaphores := scheduler.semaphores.map fun semaphore =>
    if semaphore.id == replacement.id then replacement else semaphore
}

private def semaphoreHeldBy
    (semaphore : SemaphoreState Program) (fiberId : FiberId) : Nat :=
  (findWhere (fun grant : SemaphoreGrant => grant.fiberId == fiberId)
    semaphore.grants).map (·.weight) |>.getD 0

private def addSemaphoreGrant
    (semaphore : SemaphoreState Program) (fiberId : FiberId) (weight : Nat) :
    SemaphoreState Program :=
  if semaphore.grants.any fun grant => grant.fiberId == fiberId then {
    semaphore with
    used := semaphore.used + weight
    grants := semaphore.grants.map fun grant =>
      if grant.fiberId == fiberId then
        { grant with weight := grant.weight + weight }
      else grant
  } else {
    semaphore with
    used := semaphore.used + weight
    grants := semaphore.grants ++ [{ fiberId, weight }]
  }

private partial def admitSemaphoreWaiters
    (scheduler : Scheduler Program Result)
    (semaphore : SemaphoreState Program) : Scheduler Program Result :=
  match semaphore.waiters with
  | waiter :: remaining =>
      if semaphore.used + waiter.weight <= semaphore.capacity then
        let semaphore := addSemaphoreGrant {
          semaphore with waiters := remaining
        } waiter.fiberId waiter.weight
        admitSemaphoreWaiters
          (enqueue (replaceSemaphore scheduler semaphore) {
            id := waiter.fiberId
            program := waiter.resume
          }) semaphore
      else replaceSemaphore scheduler semaphore
  | [] => replaceSemaphore scheduler semaphore

private def validSemaphoreWeight
    (semaphore : SemaphoreState Program) (weight : Nat) : Bool :=
  weight > 0 && weight <= semaphore.capacity

private def acquireSemaphore
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (semaphoreId : SemaphoreId) (weight : Nat) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some semaphore := semaphoreState? scheduler semaphoreId
    | throw (.unknownSemaphore semaphoreId)
  unless validSemaphoreWeight semaphore weight do
    throw (.invalidSemaphoreWeight semaphoreId weight semaphore.capacity)
  if semaphore.waiters.isEmpty &&
      semaphore.used + weight <= semaphore.capacity then
    pure <| enqueue
      (replaceSemaphore scheduler (addSemaphoreGrant semaphore fiber.id weight))
      { fiber with program := next }
  else
    pure <| replaceSemaphore scheduler { semaphore with
      waiters := semaphore.waiters ++ [{
        fiberId := fiber.id
        weight := weight
        resume := next
      }]
    }

private def tryAcquireSemaphore
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (semaphoreId : SemaphoreId) (weight : Nat) (resume : Bool → Program) :
    Except Error (Scheduler Program Result) := do
  let some semaphore := semaphoreState? scheduler semaphoreId
    | throw (.unknownSemaphore semaphoreId)
  unless validSemaphoreWeight semaphore weight do
    throw (.invalidSemaphoreWeight semaphoreId weight semaphore.capacity)
  if semaphore.waiters.isEmpty &&
      semaphore.used + weight <= semaphore.capacity then
    pure <| enqueue
      (replaceSemaphore scheduler (addSemaphoreGrant semaphore fiber.id weight))
      { fiber with program := resume true }
  else
    pure <| enqueue scheduler { fiber with program := resume false }

private def releaseSemaphore
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (semaphoreId : SemaphoreId) (weight : Nat) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some semaphore := semaphoreState? scheduler semaphoreId
    | throw (.unknownSemaphore semaphoreId)
  unless validSemaphoreWeight semaphore weight do
    throw (.invalidSemaphoreWeight semaphoreId weight semaphore.capacity)
  let held := semaphoreHeldBy semaphore fiber.id
  if held < weight then
    throw (.semaphoreReleaseByNonOwner semaphoreId fiber.id weight held)
  let grants := if held == weight then
      semaphore.grants.filter fun grant => grant.fiberId != fiber.id
    else
      semaphore.grants.map fun grant =>
        if grant.fiberId == fiber.id then
          { grant with weight := grant.weight - weight }
        else grant
  let semaphore := { semaphore with
    used := semaphore.used - weight
    grants
  }
  pure <| enqueue (admitSemaphoreWaiters scheduler semaphore)
    { fiber with program := next }

private def releaseFiberSemaphores
    (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Scheduler Program Result :=
  scheduler.semaphores.foldl (fun scheduler original =>
    let held := semaphoreHeldBy original fiberId
    if held == 0 then scheduler else
      let semaphore := {
        original with
        used := original.used - held
        grants := original.grants.filter fun grant => grant.fiberId != fiberId
      }
      admitSemaphoreWaiters scheduler semaphore
  ) scheduler

private def waitGroupState?
    (scheduler : Scheduler Program Result) (waitGroupId : WaitGroupId) :
    Option (WaitGroupState Program) :=
  findWhere (fun waitGroup : WaitGroupState Program =>
    waitGroup.id == waitGroupId) scheduler.waitGroups

private def replaceWaitGroup
    (scheduler : Scheduler Program Result)
    (replacement : WaitGroupState Program) : Scheduler Program Result := {
  scheduler with
  waitGroups := scheduler.waitGroups.map fun waitGroup =>
    if waitGroup.id == replacement.id then replacement else waitGroup
}

private def addWaitGroup
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (waitGroupId : WaitGroupId) (delta : Nat) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some waitGroup := waitGroupState? scheduler waitGroupId
    | throw (.unknownWaitGroup waitGroupId)
  if delta == 0 then throw (.invalidWaitGroupDelta waitGroupId delta)
  pure <| enqueue (replaceWaitGroup scheduler { waitGroup with
    remaining := waitGroup.remaining + delta
  }) { fiber with program := next }

private def doneWaitGroup
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (waitGroupId : WaitGroupId) (delta : Nat) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some waitGroup := waitGroupState? scheduler waitGroupId
    | throw (.unknownWaitGroup waitGroupId)
  if delta == 0 then throw (.invalidWaitGroupDelta waitGroupId delta)
  if delta > waitGroup.remaining then
    throw (.waitGroupUnderflow waitGroupId delta waitGroup.remaining)
  let remaining := waitGroup.remaining - delta
  let scheduler := replaceWaitGroup scheduler { waitGroup with
    remaining
    waiters := if remaining == 0 then [] else waitGroup.waiters
  }
  if remaining == 0 then
    let scheduler := waitGroup.waiters.foldl enqueue scheduler
    pure <| enqueue scheduler { fiber with program := next }
  else pure <| enqueue scheduler { fiber with program := next }

private def waitWaitGroup
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (waitGroupId : WaitGroupId) (next : Program) :
    Except Error (Scheduler Program Result) := do
  let some waitGroup := waitGroupState? scheduler waitGroupId
    | throw (.unknownWaitGroup waitGroupId)
  if waitGroup.remaining == 0 then
    pure <| enqueue scheduler { fiber with program := next }
  else
    pure <| replaceWaitGroup scheduler { waitGroup with
      waiters := waitGroup.waiters ++ [{ fiber with program := next }]
    }

private def finishWaitGroupMember
    (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Except Error (Scheduler Program Result) := do
  let some member := findWhere (fun member : WaitGroupMember =>
      member.fiberId == fiberId) scheduler.waitGroupMembers
    | return scheduler
  let some waitGroup := waitGroupState? scheduler member.waitGroupId
    | throw (.unknownWaitGroup member.waitGroupId)
  if waitGroup.remaining == 0 then
    throw (.waitGroupUnderflow member.waitGroupId 1 0)
  let remaining := waitGroup.remaining - 1
  let scheduler := {
    replaceWaitGroup scheduler { waitGroup with
      remaining
      waiters := if remaining == 0 then [] else waitGroup.waiters
    } with
    waitGroupMembers := scheduler.waitGroupMembers.filter fun candidate =>
      candidate.fiberId != fiberId
  }
  if remaining == 0 then
    pure <| waitGroup.waiters.foldl enqueue scheduler
  else pure scheduler

private def channelState?
    (scheduler : Scheduler Program Result) (channelId : ChannelId) :
    Option (ChannelState Program Result) :=
  findWhere (fun channel : ChannelState Program Result =>
    channel.id == channelId) scheduler.channels

private def replaceChannel
    (scheduler : Scheduler Program Result)
    (replacement : ChannelState Program Result) : Scheduler Program Result := {
  scheduler with
  channels := scheduler.channels.map fun channel =>
    if channel.id == replacement.id then replacement else channel
}

private def removeChannelReceivers
    (scheduler : Scheduler Program Result) (fiberId : FiberId) :
    Scheduler Program Result :=
  removeSelectWaiters scheduler fiberId

private def sendChannel
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (channelId : ChannelId) (value : Result) (next onClosed : Program) :
    Except Error (Scheduler Program Result) := do
  let some channel := channelState? scheduler channelId
    | throw (.unknownChannel channelId)
  if channel.closed then
    return enqueue scheduler { fiber with program := onClosed }
  match channel.receivers with
  | receiver :: remaining =>
      let scheduler := removeChannelReceivers (replaceChannel scheduler {
        channel with receivers := remaining
      }) receiver.fiberId
      pure <| enqueue (enqueue scheduler {
        id := receiver.fiberId
        program := receiver.resume (.value value)
      }) { fiber with program := next }
  | [] =>
      if channel.values.length < channel.capacity then
        pure <| enqueue (replaceChannel scheduler { channel with
          values := channel.values ++ [value]
        }) { fiber with program := next }
      else
        pure <| replaceChannel scheduler { channel with
          senders := channel.senders ++ [{
            fiberId := fiber.id
            value
            resume := next
            onClosed
          }]
        }

private def trySendChannel
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (channelId : ChannelId) (value : Result)
    (resume : ChannelSendStatus → Program) :
    Except Error (Scheduler Program Result) := do
  let some channel := channelState? scheduler channelId
    | throw (.unknownChannel channelId)
  if channel.closed then
    return enqueue scheduler { fiber with program := resume .closed }
  match channel.receivers with
  | receiver :: remaining =>
      let scheduler := removeChannelReceivers (replaceChannel scheduler {
        channel with receivers := remaining
      }) receiver.fiberId
      pure <| enqueue (enqueue scheduler {
        id := receiver.fiberId
        program := receiver.resume (.value value)
      }) { fiber with program := resume .sent }
  | [] =>
      if channel.values.length < channel.capacity then
        pure <| enqueue (replaceChannel scheduler { channel with
          values := channel.values ++ [value]
        }) { fiber with program := resume .sent }
      else
        pure <| enqueue scheduler { fiber with program := resume .full }

private def receiveChannel
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (channelId : ChannelId) (resume : ChannelReceive Result → Program) :
    Except Error (Scheduler Program Result) := do
  let some channel := channelState? scheduler channelId
    | throw (.unknownChannel channelId)
  match channel.values with
  | value :: remainingValues =>
      match channel.senders with
      | sender :: remainingSenders =>
          let scheduler := replaceChannel scheduler { channel with
            values := remainingValues ++ [sender.value]
            senders := remainingSenders
          }
          let scheduler := removeSelectWaiters scheduler sender.fiberId
          pure <| enqueue (enqueue scheduler {
            id := sender.fiberId
            program := sender.resume
          }) { fiber with program := resume (.value value) }
      | [] =>
          pure <| enqueue (replaceChannel scheduler { channel with
            values := remainingValues
          }) { fiber with program := resume (.value value) }
  | [] =>
      match channel.senders with
      | sender :: remaining =>
          let scheduler := replaceChannel scheduler {
            channel with senders := remaining
          }
          let scheduler := removeSelectWaiters scheduler sender.fiberId
          pure <| enqueue (enqueue scheduler {
            id := sender.fiberId
            program := sender.resume
          }) { fiber with program := resume (.value sender.value) }
      | [] =>
          if channel.closed then
            pure <| enqueue scheduler { fiber with program := resume .closed }
          else
            pure <| replaceChannel scheduler { channel with
              receivers := channel.receivers ++ [{
                fiberId := fiber.id
                resume
              }]
            }

private def tryReceiveChannel
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (channelId : ChannelId) (resume : ChannelPoll Result → Program) :
    Except Error (Scheduler Program Result) := do
  let some channel := channelState? scheduler channelId
    | throw (.unknownChannel channelId)
  match channel.values with
  | value :: remainingValues =>
      match channel.senders with
      | sender :: remainingSenders =>
          let scheduler := replaceChannel scheduler { channel with
            values := remainingValues ++ [sender.value]
            senders := remainingSenders
          }
          let scheduler := removeSelectWaiters scheduler sender.fiberId
          pure <| enqueue (enqueue scheduler {
            id := sender.fiberId
            program := sender.resume
          }) { fiber with program := resume (.value value) }
      | [] =>
          pure <| enqueue (replaceChannel scheduler { channel with
            values := remainingValues
          }) { fiber with program := resume (.value value) }
  | [] =>
      match channel.senders with
      | sender :: remaining =>
          let scheduler := replaceChannel scheduler {
            channel with senders := remaining
          }
          let scheduler := removeSelectWaiters scheduler sender.fiberId
          pure <| enqueue (enqueue scheduler {
            id := sender.fiberId
            program := sender.resume
          }) { fiber with program := resume (.value sender.value) }
      | [] =>
          let status := if channel.closed then .closed else .empty
          pure <| enqueue scheduler { fiber with program := resume status }

private def channelReady (channel : ChannelState Program Result) : Bool :=
  !channel.values.isEmpty || !channel.senders.isEmpty || channel.closed

private def takeReadyChannel
    (scheduler : Scheduler Program Result)
    (channel : ChannelState Program Result) :
    Except Error (Scheduler Program Result × ChannelReceive Result) :=
  match channel.values with
  | value :: remainingValues =>
      match channel.senders with
      | sender :: remainingSenders =>
          let scheduler := replaceChannel scheduler { channel with
            values := remainingValues ++ [sender.value]
            senders := remainingSenders
          }
          pure (enqueue (removeSelectWaiters scheduler sender.fiberId) {
            id := sender.fiberId
            program := sender.resume
          }, .value value)
      | [] =>
          pure (replaceChannel scheduler {
            channel with values := remainingValues
          }, .value value)
  | [] =>
      match channel.senders with
      | sender :: remaining =>
          pure (enqueue (removeSelectWaiters (replaceChannel scheduler {
            channel with senders := remaining
          }) sender.fiberId) { id := sender.fiberId, program := sender.resume },
            .value sender.value)
      | [] =>
          if channel.closed then pure (scheduler, .closed)
          else throw (.channelSelectionInvariant channel.id)

private def receiveFirstChannel
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (channelIds : List ChannelId)
    (resume : ChannelId → ChannelReceive Result → Program) :
    Except Error (Scheduler Program Result) := do
  if channelIds.isEmpty then throw .emptyChannelSelect
  let mut channels : List (ChannelState Program Result) := []
  for channelId in channelIds do
    if (channelIds.filter (· == channelId)).length > 1 then
      throw (.duplicateChannelSelectTarget channelId)
    let some channel := channelState? scheduler channelId
      | throw (.unknownChannel channelId)
    channels := channels ++ [channel]
  match channels.find? channelReady with
  | some selected =>
      let (scheduler, value) ← takeReadyChannel scheduler selected
      pure <| enqueue scheduler {
        fiber with program := resume selected.id value
      }
  | none =>
      pure <| channels.foldl (fun scheduler channel =>
        replaceChannel scheduler { channel with
          receivers := channel.receivers ++ [{
            fiberId := fiber.id
            resume := resume channel.id
          }]
        }) scheduler

private def sendReady (channel : ChannelState Program Result) : Bool :=
  channel.closed || !channel.receivers.isEmpty ||
    channel.values.length < channel.capacity

private def selectCaseReady
    (scheduler : Scheduler Program Result) :
    SelectCase Program Result → Except Error Bool
  | .receive channelId _ => do
      let some channel := channelState? scheduler channelId
        | throw (.unknownChannel channelId)
      pure (channelReady channel)
  | .promise promiseId _ => do
      let some promise := promiseState? scheduler promiseId
        | throw (.unknownPromise promiseId)
      pure promise.outcome.isSome
  | .send channelId _ _ => do
      let some channel := channelState? scheduler channelId
        | throw (.unknownChannel channelId)
      pure (sendReady channel)
  | .default _ => pure false

private def validateSelectCases
    (scheduler : Scheduler Program Result)
    (cases : List (SelectCase Program Result)) : Except Error Unit := do
  if cases.isEmpty then throw .emptySelector
  let mut promiseIds : List PromiseId := []
  let mut channelIds : List ChannelId := []
  let mut hasDefault := false
  for selectCase in cases do
    match selectCase with
    | .promise promiseId _ =>
        if promiseIds.contains promiseId then
          throw (.duplicateSelectorPromise promiseId)
        if (promiseState? scheduler promiseId).isNone then
          throw (.unknownPromise promiseId)
        promiseIds := promiseIds ++ [promiseId]
    | .receive channelId _ | .send channelId _ _ =>
        if channelIds.contains channelId then
          throw (.duplicateSelectorChannel channelId)
        if (channelState? scheduler channelId).isNone then
          throw (.unknownChannel channelId)
        channelIds := channelIds ++ [channelId]
    | .default _ =>
        if hasDefault then throw .multipleSelectorDefaults
        hasDefault := true

private def runSelectedCase
    (scheduler : Scheduler Program Result) (fiber : Fiber Program) :
    SelectCase Program Result → Except Error (Scheduler Program Result)
  | .receive channelId resume =>
      receiveChannel scheduler fiber channelId resume
  | .promise promiseId resume =>
      waitPromise scheduler fiber promiseId resume
  | .send channelId value resume =>
      trySendChannel scheduler fiber channelId value resume
  | .default resume =>
      pure <| enqueue scheduler { fiber with program := resume }

private def registerSelectCase
    (scheduler : Scheduler Program Result) (fiber : Fiber Program) :
    SelectCase Program Result → Scheduler Program Result
  | .receive channelId resume =>
      match channelState? scheduler channelId with
      | none => scheduler
      | some channel => replaceChannel scheduler { channel with
          receivers := channel.receivers ++ [{ fiberId := fiber.id, resume }]
        }
  | .promise promiseId resume =>
      match promiseState? scheduler promiseId with
      | none => scheduler
      | some promise => replacePromise scheduler { promise with
          waiters := promise.waiters ++ [{ fiberId := fiber.id, resume }]
        }
  | .send channelId value resume =>
      match channelState? scheduler channelId with
      | none => scheduler
      | some channel => replaceChannel scheduler { channel with
          senders := channel.senders ++ [{
            fiberId := fiber.id
            value
            resume := resume .sent
            onClosed := resume .closed
          }]
        }
  | .default _ => scheduler

private def select
    (scheduler : Scheduler Program Result) (fiber : Fiber Program)
    (cases : List (SelectCase Program Result)) :
    Except Error (Scheduler Program Result) := do
  validateSelectCases scheduler cases
  let mut selected : Option (SelectCase Program Result) := none
  let mut fallback : Option Program := none
  for selectCase in cases do
    match selectCase with
    | .default resume => fallback := some resume
    | _ =>
        if selected.isNone && (← selectCaseReady scheduler selectCase) then
          selected := some selectCase
  match selected with
  | some selectCase => runSelectedCase scheduler fiber selectCase
  | none =>
      match fallback with
      | some resume => pure <| enqueue scheduler { fiber with program := resume }
      | none => pure <| cases.foldl (registerSelectCase · fiber) scheduler

private def closeChannel
    (scheduler : Scheduler Program Result) (channelId : ChannelId) :
    Except Error (Scheduler Program Result) := do
  let some channel := channelState? scheduler channelId
    | throw (.unknownChannel channelId)
  if channel.closed then throw (.duplicateChannelClose channelId)
  let scheduler := replaceChannel scheduler { channel with
    closed := true
    senders := []
    receivers := []
  }
  let scheduler := channel.receivers.foldl (fun scheduler receiver =>
    enqueue (removeChannelReceivers scheduler receiver.fiberId) {
      id := receiver.fiberId
      program := receiver.resume .closed
    }) scheduler
  pure <| channel.senders.foldl (fun scheduler sender =>
    enqueue (removeSelectWaiters scheduler sender.fiberId) {
      id := sender.fiberId, program := sender.onClosed
    })
    scheduler

/--
Publish a retained root only after every descendant it spawned has exited.
This gives Update handlers structured-concurrency semantics: an unjoined child
remains part of the accepted Update and cannot emit work after its completion.
-/
private def finalizeRetainedRoot
    (scheduler : Scheduler Program Result) (rootId : FiberId) :
    Scheduler Program Result :=
  if scheduler.retainedFibers.any (fun retained =>
      retained.rootId == rootId) then
    scheduler
  else
    match takeFirstWhere
        (fun finished : RetainedFiberExit Result =>
          finished.fiberId == rootId)
        scheduler.retainedRootExits with
    | none => scheduler
    | some (finished, remaining) =>
        let scheduler := {
          scheduler with
          retainedRoots := removeFiberId rootId scheduler.retainedRoots
          retainedRootExits := remaining
          retainedExits := scheduler.retainedExits ++ [finished]
        }
        if scheduler.retainedRoots.isEmpty then {
          scheduler with
          ready := scheduler.ready ++ scheduler.handlerWaiters
          handlerWaiters := []
        } else scheduler

private def finishRetainedFiber
    (scheduler : Scheduler Program Result)
    (fiberId rootId : FiberId)
    (exit : FiberExit Result) : Scheduler Program Result :=
  let scheduler := {
    scheduler with
    retainedFibers := removeRetainedFiber fiberId scheduler.retainedFibers
  }
  if fiberId == rootId then
    finalizeRetainedRoot {
      scheduler with
      retainedRootExits :=
        scheduler.retainedRootExits ++ [{ fiberId, exit }]
    } rootId
  else
    finalizeRetainedRoot (finishChildFiber scheduler fiberId exit) rootId

private def finishFiber
    (scheduler : Scheduler Program Result)
    (fiberId : FiberId)
    (exit : FiberExit Result) : Except Error (Scheduler Program Result) := do
  let scheduler := releaseOwnedMutexes scheduler fiberId
  let scheduler := releaseFiberSemaphores scheduler fiberId
  let scheduler ← finishWaitGroupMember scheduler fiberId
  let scheduler := {
    scheduler with
    updateContexts := scheduler.updateContexts.filter fun context =>
      context.1 != fiberId
  }
  if fiberId == FiberId.root then
    pure { scheduler with
      ready := []
      quiescent := []
      conditionWaiters := []
      promises := []
      mutexes := []
      handlerWaiters := []
      semaphores := []
      waitGroups := []
      waitGroupMembers := []
      channels := []
      signalWaiters := []
      signalBuffer := []
      cancellationWaiters := []
      workflowCancellation := none
      operationWaiters := []
      knownOperations := []
      pendingResolutions := []
      joinWaiters := []
      finishedFibers := []
      joinedFibers := []
      retainedFibers := []
      updateContexts := []
      retainedRoots := []
      retainedRootExits := []
      prioritizedRetainedRoots := []
      yieldedFibers := []
      resolutions := []
      rootExit := some exit
    }
  else
    match retainedOwner? scheduler fiberId with
    | some rootId => pure <| finishRetainedFiber scheduler fiberId rootId exit
    | none => pure <| finishChildFiber scheduler fiberId exit

private def applyStatefulStep
    (scheduler : Scheduler Program Result)
    (fiber : Fiber Program)
    (instruction : StatefulStep Program Action Result Shared)
    (shared : Shared)
    (actions : Array Action) :
    Except Error (Scheduler Program Result × Shared × Array Action) :=
  match instruction with
  | .emit action next =>
      pure (enqueue scheduler { fiber with program := next }, shared,
        actions.push action)
  | .observe action next =>
      let updateInfo? := (scheduler.updateContexts.find?
        (fun context => context.1 == fiber.id)).map (·.2)
      pure (enqueueFront scheduler { fiber with program := next }, shared,
        actions.push (action updateInfo?))
  | .allocateOperation family resume => do
      let seq := Activation.OperationSeq.ofNat scheduler.nextOperationValue
      let scheduler := {
        scheduler with nextOperationValue := scheduler.nextOperationValue + 1
      }
      let scheduler ← trackFamily scheduler seq family
      pure (enqueue scheduler { fiber with program := resume seq }, shared,
        actions)
  | .allocateSideEffect resume =>
      let sequence := scheduler.nextSideEffectValue
      let scheduler := {
        scheduler with nextSideEffectValue := sequence + 1
      }
      pure (enqueue scheduler { fiber with program := resume sequence }, shared,
        actions)
  | .resolveMutableSideEffect id replaying markers validateRecorded resolveLive
      resume record onAbort =>
      let prior := mutableSideEffectDecision? scheduler id
      let priorValue := prior.map (·.value)
      let priorSkipCount := prior.map (·.skipCount) |>.getD 0
      let nextMarker := mutableSideEffectMarker? markers
        scheduler.nextMutableSideEffectMarkerSequence
      let resolution : Except DriverAbort
          (Activation.Payloads × Bool × Nat) :=
        if replaying then
          match nextMarker with
          | some marker =>
              if marker.id == id && marker.skipCount == priorSkipCount then
                do
                  validateRecorded marker
                  pure (marker.value, true, marker.skipCount)
              else if marker.id == id && marker.skipCount < priorSkipCount then
                throw (.nondeterminism
                  s!"mutable side effect '{id}' passed its recorded call")
              else
                match prior with
                | some prior => pure (prior.value, false, priorSkipCount)
                | none => throw (.nondeterminism
                    s!"mutable side effect '{id}' has no recorded value")
          | none =>
              match prior with
              | some prior => pure (prior.value, false, priorSkipCount)
              | none => throw (.nondeterminism
                  s!"mutable side effect '{id}' has no recorded value")
        else do
          let (value, shouldRecord) ← resolveLive priorValue
          pure (value, shouldRecord, priorSkipCount)
      match resolution with
      | .error abort =>
          pure (enqueueFront scheduler {
            fiber with program := onAbort abort
          }, shared, actions)
      | .ok (value, shouldRecord, markerSkipCount) =>
          match resume value with
          | .error abort =>
              pure (enqueueFront scheduler {
                fiber with program := onAbort abort
              }, shared, actions)
          | .ok next =>
              let decision : MutableSideEffectDecision := {
                id
                value
                skipCount := if shouldRecord then 0 else priorSkipCount + 1
              }
              let scheduler := setMutableSideEffectDecision scheduler decision
              let scheduler := if replaying && shouldRecord then {
                scheduler with
                nextMutableSideEffectMarkerSequence :=
                  scheduler.nextMutableSideEffectMarkerSequence + 1
              } else scheduler
              let actions := if shouldRecord then
                actions.push (record markerSkipCount value)
              else actions
              pure (enqueue scheduler { fiber with program := next }, shared,
                actions)
  | .randomUInt64 resume =>
      let (value, randomGenerator) := scheduler.randomGenerator.nextUInt64
      let scheduler := { scheduler with randomGenerator }
      pure (enqueue scheduler { fiber with program := resume value }, shared,
        actions)
  | .resolvePatch id candidate resume =>
      let notified := scheduler.notifiedPatches.any fun current => current == id
      match findWhere (fun decision : PatchDecision => decision.id == id)
          scheduler.patchDecisions with
      | some decision =>
          pure (enqueueFront scheduler {
            fiber with program := resume {
              enabled := decision.enabled
              firstInvocation := false
              notified
            }
          }, shared, actions)
      | none =>
          let enabled := candidate || notified
          let scheduler := {
            scheduler with
            patchDecisions := scheduler.patchDecisions ++ [{ id, enabled }]
          }
          pure (enqueueFront scheduler {
            fiber with program := resume {
              enabled
              firstInvocation := true
              notified
            }
          }, shared, actions)
  | .trackOperation kind seq next => do
      let scheduler ← trackOperation scheduler seq kind
      pure (enqueue scheduler { fiber with program := next }, shared, actions)
  | .spawn child resume =>
      let childId : FiberId := { value := scheduler.nextFiberValue }
      let retainedFibers := match retainedOwner? scheduler fiber.id with
        | some rootId =>
            scheduler.retainedFibers ++ [{ fiberId := childId, rootId }]
        | none => scheduler.retainedFibers
      let scheduler := {
        scheduler with
        nextFiberValue := scheduler.nextFiberValue + 1
        retainedFibers
        updateContexts := match scheduler.updateContexts.find?
            (fun context => context.1 == fiber.id) with
          | some (_, updateInfo) =>
              scheduler.updateContexts ++ [(childId, updateInfo)]
          | none => scheduler.updateContexts
        ready := scheduler.ready ++ [
          { id := childId, program := child },
          { id := fiber.id, program := resume childId }
        ]
      }
      pure (scheduler, shared, actions)
  | .spawnWaitGroup waitGroupId child resume => do
      let some waitGroup := waitGroupState? scheduler waitGroupId
        | throw (.unknownWaitGroup waitGroupId)
      let childId : FiberId := { value := scheduler.nextFiberValue }
      let retainedFibers := match retainedOwner? scheduler fiber.id with
        | some rootId =>
            scheduler.retainedFibers ++ [{ fiberId := childId, rootId }]
        | none => scheduler.retainedFibers
      let scheduler := replaceWaitGroup scheduler { waitGroup with
        remaining := waitGroup.remaining + 1
      }
      let scheduler := {
        scheduler with
        nextFiberValue := scheduler.nextFiberValue + 1
        retainedFibers
        updateContexts := match scheduler.updateContexts.find?
            (fun context => context.1 == fiber.id) with
          | some (_, updateInfo) =>
              scheduler.updateContexts ++ [(childId, updateInfo)]
          | none => scheduler.updateContexts
        waitGroupMembers := scheduler.waitGroupMembers ++ [{
          fiberId := childId
          waitGroupId
        }]
        ready := scheduler.ready ++ [
          { id := childId, program := child },
          { id := fiber.id, program := resume childId }
        ]
      }
      pure (scheduler, shared, actions)
  | .fiberFinished fiberId resume =>
      let finished := scheduler.finishedFibers.any fun fiber =>
        fiber.fiberId == fiberId
      let joined := scheduler.joinedFibers.any fun joinedId =>
        joinedId == fiberId
      pure (enqueue scheduler {
        fiber with program := resume (finished || joined)
      }, shared, actions)
  | .allocatePromise resume =>
      let promiseId : PromiseId := { value := scheduler.nextPromiseValue }
      let scheduler := {
        scheduler with
        nextPromiseValue := scheduler.nextPromiseValue + 1
        promises := scheduler.promises ++ [{ id := promiseId }]
      }
      pure (enqueue scheduler { fiber with program := resume promiseId },
        shared, actions)
  | .resolvePromise promiseId exit next => do
      let scheduler ← resolvePromise scheduler fiber promiseId exit next
      pure (scheduler, shared, actions)
  | .promiseReady promiseId resume => do
      let some promise := promiseState? scheduler promiseId
        | throw (.unknownPromise promiseId)
      pure (enqueue scheduler {
        fiber with program := resume promise.outcome.isSome
      }, shared, actions)
  | .waitPromise promiseId resume => do
      let scheduler ← waitPromise scheduler fiber promiseId resume
      pure (scheduler, shared, actions)
  | .waitFirstPromise promiseIds resume => do
      let scheduler ← waitFirstPromise scheduler fiber promiseIds resume
      pure (scheduler, shared, actions)
  | .allocateCancellationScope resume =>
      let id := scheduler.nextCancellationScopeValue
      let scheduler := {
        scheduler with nextCancellationScopeValue := id + 1
      }
      pure (enqueue scheduler { fiber with program := resume id }, shared, actions)
  | .currentUpdateInfo resume =>
      let updateInfo? := (scheduler.updateContexts.find?
        (fun context => context.1 == fiber.id)).map (·.2)
      pure (enqueue scheduler { fiber with program := resume updateInfo? },
        shared, actions)
  | .currentDetails resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.currentDetailsValue
      }, shared, actions)
  | .setCurrentDetails details next =>
      pure (enqueue { scheduler with currentDetailsValue := details } {
        fiber with program := next
      }, shared, actions)
  | .lastCompletionResult resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.lastCompletionResultValue
      }, shared, actions)
  | .lastError resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.lastErrorValue
      }, shared, actions)
  | .unhandledSignalNames resume =>
      let names := scheduler.signalBuffer.map (·.name) |>.eraseDups |>.toArray
      pure (enqueue scheduler { fiber with program := resume names }, shared,
        actions)
  | .currentSearchAttributes resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.currentSearchAttributesValue
      }, shared, actions)
  | .mergeSearchAttributes updates next =>
      let fields := updates.indexed_fields.toList.foldl
        (fun fields (name, payload) => fields.insert name payload)
        scheduler.currentSearchAttributesValue.indexed_fields
      pure (enqueue { scheduler with
        currentSearchAttributesValue := { indexed_fields := fields }
      } { fiber with program := next }, shared, actions)
  | .currentMemo resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.currentMemoValue
      }, shared, actions)
  | .mergeMemo updates next =>
      let fields := updates.fields.toList.foldl
        (fun fields (name, payload) =>
          if payload.metadata.isEmpty && payload.data.isEmpty then fields.erase name
          else fields.insert name payload)
        scheduler.currentMemoValue.fields
      pure (enqueue { scheduler with
        currentMemoValue := { fields }
      } { fiber with program := next }, shared, actions)
  | .allocateMutex resume =>
      let mutexId : MutexId := { value := scheduler.nextMutexValue }
      let scheduler := {
        scheduler with
        nextMutexValue := scheduler.nextMutexValue + 1
        mutexes := scheduler.mutexes ++ [{ id := mutexId }]
      }
      pure (enqueue scheduler { fiber with program := resume mutexId }, shared,
        actions)
  | .lockMutex mutexId next => do
      let scheduler ← lockMutex scheduler fiber mutexId next
      pure (scheduler, shared, actions)
  | .tryLockMutex mutexId resume => do
      let scheduler ← tryLockMutex scheduler fiber mutexId resume
      pure (scheduler, shared, actions)
  | .mutexLocked mutexId resume => do
      let some mutex := mutexState? scheduler mutexId
        | throw (.unknownMutex mutexId)
      pure (enqueue scheduler {
        fiber with program := resume mutex.owner.isSome
      }, shared, actions)
  | .unlockMutex mutexId next => do
      let scheduler ← unlockMutex scheduler fiber mutexId next
      pure (scheduler, shared, actions)
  | .handlersFinished resume =>
      pure (enqueue scheduler {
        fiber with program := resume scheduler.retainedRoots.isEmpty
      }, shared, actions)
  | .waitHandlersFinished next =>
      if scheduler.retainedRoots.isEmpty then
        pure (enqueue scheduler { fiber with program := next }, shared, actions)
      else
        pure ({ scheduler with
          handlerWaiters := scheduler.handlerWaiters ++
            [{ fiber with program := next }]
        }, shared, actions)
  | .allocateSemaphore capacity resume => do
      unless capacity > 0 do throw (.invalidSemaphoreCapacity capacity)
      let semaphoreId : SemaphoreId := {
        value := scheduler.nextSemaphoreValue
      }
      let scheduler := {
        scheduler with
        nextSemaphoreValue := scheduler.nextSemaphoreValue + 1
        semaphores := scheduler.semaphores ++ [{
          id := semaphoreId
          capacity
        }]
      }
      pure (enqueue scheduler { fiber with program := resume semaphoreId },
        shared, actions)
  | .acquireSemaphore semaphoreId weight next => do
      let scheduler ← acquireSemaphore scheduler fiber semaphoreId weight next
      pure (scheduler, shared, actions)
  | .tryAcquireSemaphore semaphoreId weight resume => do
      let scheduler ← tryAcquireSemaphore scheduler fiber semaphoreId weight resume
      pure (scheduler, shared, actions)
  | .releaseSemaphore semaphoreId weight next => do
      let scheduler ← releaseSemaphore scheduler fiber semaphoreId weight next
      pure (scheduler, shared, actions)
  | .allocateWaitGroup initial resume =>
      let waitGroupId : WaitGroupId := {
        value := scheduler.nextWaitGroupValue
      }
      let scheduler := {
        scheduler with
        nextWaitGroupValue := scheduler.nextWaitGroupValue + 1
        waitGroups := scheduler.waitGroups ++ [{
          id := waitGroupId
          remaining := initial
        }]
      }
      pure (enqueue scheduler { fiber with program := resume waitGroupId },
        shared, actions)
  | .addWaitGroup waitGroupId delta next => do
      let scheduler ← addWaitGroup scheduler fiber waitGroupId delta next
      pure (scheduler, shared, actions)
  | .doneWaitGroup waitGroupId delta next => do
      let scheduler ← doneWaitGroup scheduler fiber waitGroupId delta next
      pure (scheduler, shared, actions)
  | .waitWaitGroup waitGroupId next => do
      let scheduler ← waitWaitGroup scheduler fiber waitGroupId next
      pure (scheduler, shared, actions)
  | .allocateChannel capacity resume =>
      let channelId : ChannelId := { value := scheduler.nextChannelValue }
      let scheduler := {
        scheduler with
        nextChannelValue := scheduler.nextChannelValue + 1
        channels := scheduler.channels ++ [{ id := channelId, capacity }]
      }
      pure (enqueue scheduler { fiber with program := resume channelId },
        shared, actions)
  | .sendChannel channelId value next onClosed => do
      let scheduler ← sendChannel scheduler fiber channelId value next onClosed
      pure (scheduler, shared, actions)
  | .trySendChannel channelId value resume => do
      let scheduler ← trySendChannel scheduler fiber channelId value resume
      pure (scheduler, shared, actions)
  | .receiveChannel channelId resume => do
      let scheduler ← receiveChannel scheduler fiber channelId resume
      pure (scheduler, shared, actions)
  | .tryReceiveChannel channelId resume => do
      let scheduler ← tryReceiveChannel scheduler fiber channelId resume
      pure (scheduler, shared, actions)
  | .channelLength channelId resume => do
      let some channel := channelState? scheduler channelId
        | throw (.unknownChannel channelId)
      pure (enqueue scheduler {
        fiber with program := resume (channel.values.length + channel.senders.length)
      }, shared, actions)
  | .receiveChannelOrTimer channelId seq resume => do
      let some channel := channelState? scheduler channelId
        | throw (.unknownChannel channelId)
      if channelReady channel then
        let scheduler ← receiveChannel scheduler fiber channelId fun result =>
          resume (.channel result)
        pure (scheduler, shared, actions)
      else
        let scheduler ← registerOperation scheduler fiber.id seq .timer
          (fun resolution => match resolution with
            | .timer _ value => some (resume (.timer value))
            | _ => none)
        if scheduler.ready.any fun ready => ready.id == fiber.id then
          pure (scheduler, shared, actions)
        else
          let scheduler ← receiveChannel scheduler fiber channelId fun result =>
            resume (.channel result)
          pure (scheduler, shared, actions)
  | .receiveFirstChannel channelIds resume => do
      let scheduler ← receiveFirstChannel scheduler fiber channelIds resume
      pure (scheduler, shared, actions)
  | .select cases => do
      let scheduler ← select scheduler fiber cases
      pure (scheduler, shared, actions)
  | .closeChannel channelId next => do
      let scheduler ← closeChannel scheduler channelId
      pure (enqueue scheduler { fiber with program := next }, shared, actions)
  | .yieldNow next =>
      let yieldedFibers := match retainedOwner? scheduler fiber.id with
        | some rootId =>
            if containsFiberId rootId scheduler.prioritizedRetainedRoots &&
                !containsFiberId fiber.id scheduler.yieldedFibers then
              scheduler.yieldedFibers ++ [fiber.id]
            else
              scheduler.yieldedFibers
        | none => scheduler.yieldedFibers
      pure (enqueue { scheduler with yieldedFibers }
        { fiber with program := next }, shared, actions)
  | .modifyState transition =>
      let (shared, next) := transition shared
      let scheduler := {
        scheduler with
        ready := scheduler.conditionWaiters ++ scheduler.ready ++
          [{ fiber with program := next }]
        conditionWaiters := []
      }
      pure (scheduler, shared, actions)
  | .waitCondition predicate retry next =>
      if predicate shared then
        pure (enqueue scheduler { fiber with program := next }, shared, actions)
      else
        pure ({ scheduler with
          conditionWaiters := scheduler.conditionWaiters ++
            [{ fiber with program := retry }]
        }, shared, actions)
  | .waitConditionOrTimer predicate retry seq onSatisfied onTimer =>
      if predicate shared then
        let scheduler := {
          scheduler with
          operationWaiters := scheduler.operationWaiters.filter fun waiter =>
            waiter.fiberId != fiber.id
        }
        pure (enqueue scheduler { fiber with program := onSatisfied }, shared,
          actions)
      else do
        let alreadyRegistered := scheduler.operationWaiters.any fun waiter =>
          waiter.fiberId == fiber.id && waiter.seq == seq &&
            waiter.kind == .timer
        let scheduler ← if alreadyRegistered then pure scheduler else
          registerOperation scheduler fiber.id seq .timer
            (fun resolution => match resolution with
              | .timer _ value => some (onTimer value)
              | _ => none)
        pure ({ scheduler with
          conditionWaiters := scheduler.conditionWaiters ++
            [{ fiber with program := retry }]
        }, shared, actions)
  | .waitStaticCondition predicate retry next =>
      if predicate () then
        pure (enqueue scheduler { fiber with program := next }, shared, actions)
      else
        pure ({ scheduler with
          conditionWaiters := scheduler.conditionWaiters ++
            [{ fiber with program := retry }]
        }, shared, actions)
  | .join target resume => do
      let scheduler ← registerJoin scheduler fiber.id target resume
      pure (scheduler, shared, actions)
  | .joinFirst targets resume => do
      let scheduler ← registerJoinFirst scheduler fiber.id targets resume
      pure (scheduler, shared, actions)
  | .waitSignal name resume =>
      pure (registerSignal scheduler fiber.id name resume, shared, actions)
  | .waitCancellation resume => do
      let scheduler ← registerCancellation scheduler fiber.id resume
      pure (scheduler, shared, actions)
  | .waitActivity seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .activity
        (fun resolution => match resolution with
          | .activity _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitLocalActivity seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .localActivity
        (fun resolution => match resolution with
          | .localActivityCompleted _ value |
              .localActivityFailed _ value |
              .localActivityCanceled _ value |
              .localActivityBackoff _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitTimer seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .timer
        (fun resolution => match resolution with
          | .timer _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitChildStart seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .childStart
        (fun resolution => match resolution with
          | .childStartSucceeded _ value | .childStartFailed _ value |
              .childStartCancelled _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitChildResult seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .childResult
        (fun resolution => match resolution with
          | .childCompleted _ value | .childFailed _ value |
              .childCancelled _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitChildInitial seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .childInitial
        (fun resolution => match resolution with
          | .childStartSucceeded _ value | .childStartFailed _ value |
              .childStartCancelled _ value =>
              some (resume (.start value))
          | .childCompleted _ value | .childFailed _ value |
              .childCancelled _ value =>
              some (resume (.result value))
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitNexusStart seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .nexusStart
        (fun resolution => match resolution with
          | .nexusStartToken _ value | .nexusStartSync _ value |
              .nexusStartFailed _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitNexusResult seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .nexusResult
        (fun resolution => match resolution with
          | .nexusCompleted _ value | .nexusFailed _ value |
              .nexusCancelled _ value | .nexusTimedOut _ value =>
              some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitExternalSignal seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq .externalSignal
        (fun resolution => match resolution with
          | .externalSignal _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .waitExternalCancellation seq resume => do
      let scheduler ← registerOperation scheduler fiber.id seq
        .externalCancellation
        (fun resolution => match resolution with
          | .externalCancellation _ value => some (resume value)
          | _ => none)
      pure (scheduler, shared, actions)
  | .quiesce next =>
      pure ({ scheduler with
        quiescent := scheduler.quiescent ++ [{ fiber with program := next }]
      }, shared, actions)
  | .complete result => do
      let scheduler ← finishFiber scheduler fiber.id (.completed result)
      pure (scheduler, shared, actions)
  | .fail failure => do
      let scheduler ← finishFiber scheduler fiber.id (.failed failure)
      pure (scheduler, shared, actions)
  | .abort abort => throw (.driverAbort abort)

private def settledStatefulResult
    (scheduler : Scheduler Program Result)
    (shared : Shared)
    (actions : Array Action)
    (steps : Nat) : StatefulRunResult Program Action Result Shared :=
  let outcome := match scheduler.rootExit with
    | some exit => Outcome.completed exit
    | none =>
        if scheduler.quiescent.isEmpty then Outcome.blocked
        else Outcome.quiescent
  { scheduler, shared, actions, steps, outcome }

private def runStatefulLoop
    (driver : StatefulDriver Program Action Result Shared)
    (limit : Nat) :
    (fuel : Nat) → Nat → Scheduler Program Result → Shared →
      Array Action → Except Error
        (StatefulRunResult Program Action Result Shared)
  | 0, steps, scheduler, shared, actions =>
      if scheduler.ready.isEmpty then
        pure (settledStatefulResult scheduler shared actions steps)
      else
        throw (.stepLimitExceeded limit)
  | fuel + 1, steps, scheduler, shared, actions =>
      match takeNextReady scheduler with
      | none => pure (settledStatefulResult scheduler shared actions steps)
      | some (fiber, remaining) => do
          let yieldedFibers :=
            removeFiberId fiber.id scheduler.yieldedFibers
          let current := {
            scheduler with ready := remaining, yieldedFibers
          }
          let instruction := driver fiber.id scheduler.workflowTime fiber.program
          let (next, shared, actions) ←
            applyStatefulStep current fiber instruction shared actions
          runStatefulLoop driver limit fuel (steps + 1) next shared actions

/--
Run one deterministic scheduler turn while threading typed Workflow state.
Every `modifyState` instruction is one indivisible FIFO scheduler step.
-/
def runStateful
    (scheduler : Scheduler Program Result)
    (shared : Shared)
    (driver : StatefulDriver Program Action Result Shared)
    (config : Config := {}) :
    Except Error (StatefulRunResult Program Action Result Shared) :=
  runStatefulLoop driver config.maxSteps config.maxSteps 0 scheduler shared #[]

/-- Run until root closure, quiescence, a typed wait, or the step bound. -/
def run
    (scheduler : Scheduler Program Result)
    (driver : Driver Program Action Result)
    (config : Config := {}) :
    Except Error (RunResult Program Action Result) := do
  let result ← scheduler.runStateful () driver.toStateful config
  pure {
    scheduler := result.scheduler
    actions := result.actions
    steps := result.steps
    outcome := result.outcome
  }

/-- Decode SDK Core's one-based wire sequence without admitting zero. -/
private def childOperationSeq
    (value : UInt32) : Except Error OperationSeq :=
  let natural := value.toNat
  if natural == 0 || UInt32.ofNat natural != value then
    throw (.invalidChildOperationSequence value)
  else
    pure (Activation.OperationSeq.ofNat natural)

/-- Decode SDK Core's one-based wire sequence without admitting zero. -/
private def nexusOperationSeq
    (value : UInt32) : Except Error OperationSeq :=
  let natural := value.toNat
  if natural == 0 || UInt32.ofNat natural != value then
    throw (.invalidNexusOperationSequence value)
  else
    pure (Activation.OperationSeq.ofNat natural)

/--
Core never emits a result job after a failed Nexus start. Retire the paired
result registration and any result that raced ahead of the physical start
failure so long-running Workflows do not retain an unreachable future.
-/
private def retireNexusResultAfterFailedStart
    (scheduler : Scheduler Program Result) (seq : OperationSeq) :
    Except Error (Scheduler Program Result) := do
  if (findOperationWaiterFor scheduler seq .nexusResult).isSome then
    throw (.nexusResultWaitBeforeSuccessfulStart seq)
  pure {
    scheduler with
    knownOperations := removeKnownOperation scheduler seq .nexusResult
    pendingResolutions := scheduler.pendingResolutions.filter fun resolution =>
      !(resolution.seq == seq && resolution.kind.operation == .nexusResult)
  }

/--
Core never emits a result job after a failed or cancelled Child start. Retire
the paired result registration and any result that raced ahead of that start
resolution so an unreachable future cannot remain live.
-/
private def retireChildResultAfterUnsuccessfulStart
    (scheduler : Scheduler Program Result) (seq : OperationSeq) :
    Except Error (Scheduler Program Result) := do
  if (findOperationWaiterFor scheduler seq .childResult).isSome then
    throw (.childResultWaitBeforeSuccessfulStart seq)
  pure {
    scheduler with
    knownOperations := removeKnownOperation scheduler seq .childResult
    pendingResolutions := scheduler.pendingResolutions.filter fun resolution =>
      !(resolution.seq == seq && resolution.kind.operation == .childResult)
  }

/--
An early Child terminal result (the immediate-cancellation path) is the first
and only language resolution for that branch. SDK Core consumes any later
server start event without publishing a start job, so retire the unreachable
start future. A direct start waiter is an invalid way to observe this race;
`waitChildInitial` is the lossless paired wait.
-/
private def retireChildStartAfterEarlyResult
    (scheduler : Scheduler Program Result) (seq : OperationSeq) :
    Except Error (Scheduler Program Result) := do
  if (findResolutionFor scheduler seq .childStart).isSome then
    return scheduler
  if (findOperationWaiterFor scheduler seq .childStart).isSome then
    throw (.childStartWaitAfterEarlyResult seq)
  pure {
    scheduler with
    knownOperations := removeKnownOperation scheduler seq .childStart
    pendingResolutions := scheduler.pendingResolutions.filter fun resolution =>
      !(resolution.seq == seq && resolution.kind.operation == .childStart)
  }

private def requireChildStarted
    (scheduler : Scheduler Program Result) (seq : OperationSeq)
    (kind : ResolutionKind) : Except Error Unit :=
  match findResolutionFor scheduler seq .childStart with
  | some record =>
      unless record.kind == .childStartStarted do
        throw (.childResultBeforeSuccessfulStart seq kind)
  | none => throw (.childResultBeforeSuccessfulStart seq kind)

private def ingestOne
    (scheduler : Scheduler Program Result) (job : Activation.Job) :
    Except Error (Scheduler Program Result) :=
  match job.variant with
  | .startWorkflow _ => throw (.unsupportedJob .startWorkflow)
  | .updateRandomSeed randomnessSeed =>
      pure (scheduler.replaceRandomnessSeed randomnessSeed)
  | .queryWorkflow _ => throw (.unsupportedJob .queryWorkflow)
  | .updateWorkflow _ => throw (.unsupportedJob .updateWorkflow)
  | .advanceWorkflowTime timestamp =>
      pure (scheduler.advanceWorkflowTimeMax timestamp)
  | .signalWorkflow signal => pure (ingestSignal scheduler signal)
  | .cancelWorkflow cancellation =>
      ingestCancellation scheduler cancellation
  | .resolveActivity resolution =>
      resolveOperation scheduler
        (.activity resolution.seq resolution.resolution)
  | .resolveLocalActivity resolution =>
      match resolution.resolution.status with
      | some (.completed _) => resolveOperation scheduler
          (.localActivityCompleted resolution.seq resolution.resolution)
      | some (.failed _) => resolveOperation scheduler
          (.localActivityFailed resolution.seq resolution.resolution)
      | some (.cancelled _) => resolveOperation scheduler
          (.localActivityCanceled resolution.seq resolution.resolution)
      | some (.backoff _) => resolveOperation scheduler
          (.localActivityBackoff resolution.seq resolution.resolution)
      | none => throw (.missingLocalActivityResolutionStatus resolution.seq)
  | .resolveTimer resolution =>
      resolveOperation scheduler (.timer resolution.seq resolution.resolution)
  | .resolveChildStart resolution => do
      let seq ← childOperationSeq resolution.seq
      match resolution.status with
      | some (.succeeded succeeded) =>
          if succeeded.run_id.isEmpty then
            throw (.invalidChildStartSuccess seq)
          else
            resolveOperation scheduler (.childStartSucceeded seq resolution)
      | some (.failed failed) => do
          if failed.workflow_id.isEmpty || failed.workflow_type.isEmpty then
            throw (.invalidChildStartFailure seq)
          let scheduler ←
            resolveOperation scheduler (.childStartFailed seq resolution)
          retireChildResultAfterUnsuccessfulStart scheduler seq
      | some (.cancelled cancelled) => do
          if cancelled.failure.isNone then
            throw (.missingChildStartCancellationFailure seq)
          let scheduler ←
            resolveOperation scheduler (.childStartCancelled seq resolution)
          retireChildResultAfterUnsuccessfulStart scheduler seq
      | none => throw (.missingChildStartResolutionStatus seq)
  | .resolveChild resolution => do
      let seq ← childOperationSeq resolution.seq
      let some result := resolution.result
        | throw (.missingChildWorkflowResult seq)
      match result.status with
      | some (.completed _) => do
          requireChildStarted scheduler seq .childCompleted
          let scheduler ←
            resolveOperation scheduler (.childCompleted seq resolution)
          retireChildStartAfterEarlyResult scheduler seq
      | some (.failed failed) =>
          if failed.failure.isNone then
            throw (.missingChildWorkflowFailure seq)
          else do
            requireChildStarted scheduler seq .childFailed
            let scheduler ←
              resolveOperation scheduler (.childFailed seq resolution)
            retireChildStartAfterEarlyResult scheduler seq
      | some (.cancelled cancelled) =>
          if cancelled.failure.isNone then
            throw (.missingChildWorkflowFailure seq)
          else do
            let scheduler ←
              resolveOperation scheduler (.childCancelled seq resolution)
            retireChildStartAfterEarlyResult scheduler seq
      | none => throw (.missingChildWorkflowResultStatus seq)
  | .resolveExternalSignal resolution =>
      resolveOperation scheduler
        (.externalSignal resolution.seq resolution.resolution)
  | .resolveExternalCancellation resolution =>
      resolveOperation scheduler
        (.externalCancellation resolution.seq resolution.resolution)
  | .resolveNexusStart resolution => do
      let seq ← nexusOperationSeq resolution.seq
      match resolution.status with
      | some (.operation_token _) =>
          resolveOperation scheduler (.nexusStartToken seq resolution)
      | some (.started_sync true) =>
          resolveOperation scheduler (.nexusStartSync seq resolution)
      | some (.started_sync false) =>
          throw (.invalidNexusSynchronousStart seq)
      | some (.failed _) => do
          let scheduler ←
            resolveOperation scheduler (.nexusStartFailed seq resolution)
          retireNexusResultAfterFailedStart scheduler seq
      | none => throw (.missingNexusStartResolutionStatus seq)
  | .resolveNexus resolution => do
      let seq ← nexusOperationSeq resolution.seq
      let some result := resolution.result
        | throw (.missingNexusOperationResult seq)
      match result.status with
      | some (.completed _) =>
          resolveOperation scheduler (.nexusCompleted seq resolution)
      | some (.failed _) =>
          resolveOperation scheduler (.nexusFailed seq resolution)
      | some (.cancelled _) =>
          resolveOperation scheduler (.nexusCancelled seq resolution)
      | some (.timed_out _) =>
          resolveOperation scheduler (.nexusTimedOut seq resolution)
      | none => throw (.missingNexusOperationResultStatus seq)

private def ingestList
    (scheduler : Scheduler Program Result) : List Activation.Job →
    Except Error (Scheduler Program Result)
  | [] => pure scheduler
  | job :: rest => do
      let scheduler ← ingestOne scheduler job
      ingestList scheduler rest

/--
One activation's time boundary and the runnable lanes parked from the prior
turn. Event jobs are ingested into the empty scheduler lanes, then `resume`
restores prior work behind every event-driven wakeup.
-/
structure ActivationBoundary (Program Result : Type) where
  scheduler : Scheduler Program Result
  priorReady : List (Fiber Program)
  priorQuiescent : List (Fiber Program)
  priorConditionWaiters : List (Fiber Program)

/--
Close an activation-ingestion boundary. Fibers woken by activation jobs stay
first, prior runnable work retains its FIFO order behind them, and fibers from
the prior turn's explicit quiescence resume last. Fibers which quiesced while
the boundary was open remain parked for the next activation.
-/
def ActivationBoundary.resume
    (boundary : ActivationBoundary Program Result)
    (scheduler : Scheduler Program Result) : Scheduler Program Result :=
  if scheduler.rootExit.isSome then
    scheduler
  else
    let priorConditionWaiters := boundary.priorConditionWaiters.filter
      fun waiter => !scheduler.ready.any fun ready => ready.id == waiter.id
    { scheduler with
      ready := scheduler.ready ++ boundary.priorReady ++
        priorConditionWaiters ++ boundary.priorQuiescent
    }

/--
Begin ordered activation ingestion without running work retained from the
prior turn. The caller may process event jobs in phases, then call
`ActivationBoundary.resume` once all jobs have been observed. Fibers which
quiesce during those phases remain quiescent until the next activation.
-/
def beginActivationAt
    (scheduler : Scheduler Program Result)
    (timestamp : WorkflowTimestamp) :
    Except Error (ActivationBoundary Program Result) := do
  match scheduler.workflowTime with
  | some previous =>
      if Activation.WorkflowTimestamp.compare timestamp previous == .lt then
        throw (.workflowTimeRegression previous timestamp)
  | none => pure ()
  pure {
    scheduler := {
      scheduler with
      workflowTime := some timestamp
      ready := []
      quiescent := []
      conditionWaiters := []
      prioritizedRetainedRoots := []
      yieldedFibers := []
      nextMutableSideEffectMarkerSequence := 1
    }
    priorReady := scheduler.ready
    priorQuiescent := scheduler.quiescent
    priorConditionWaiters := scheduler.conditionWaiters
  }

/-- Ingest an ordered subset of jobs within an already-open activation. -/
def ingestActivationJobs
    (scheduler : Scheduler Program Result)
    (jobs : Array Activation.Job) : Except Error (Scheduler Program Result) := do
  if scheduler.rootExit.isSome && !jobs.isEmpty then
    throw (.jobsAfterRootClosure jobs.size)
  if !Activation.jobsInEventOrder jobs then
    throw .unorderedActivationJobs
  ingestList scheduler jobs.toList

/-- Wake only the fibers which quiesced before the current activation began. -/
def resumePriorQuiescence
    (scheduler : Scheduler Program Result)
    (priorQuiescent : List (Fiber Program)) : Scheduler Program Result :=
  { scheduler with ready := scheduler.ready ++ priorQuiescent }

/--
Ingest one activation's ordered jobs.  Jobs wake fibers in input order; fibers
which explicitly quiesced on the previous turn are appended after those
event-driven wakeups.  Equal Workflow timestamps are accepted.
-/
def ingestAt
    (scheduler : Scheduler Program Result)
    (timestamp : WorkflowTimestamp)
    (jobs : Array Activation.Job) :
    Except Error (Scheduler Program Result) := do
  let boundary ← scheduler.beginActivationAt timestamp
  let scheduler ← boundary.scheduler.ingestActivationJobs jobs
  pure (boundary.resume scheduler)

/-- Ingest the public activation boundary directly. -/
def ingest
    (scheduler : Scheduler Program Result)
    (activation : Activation.WorkflowActivation) :
    Except Error (Scheduler Program Result) :=
  ingestAt scheduler activation.metadata.timestamp activation.jobs

end Scheduler

end Temporal.Workflow.Scheduler
