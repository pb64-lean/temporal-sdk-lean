import Temporal.Workflow.Scheduler

namespace Temporal.Test.WorkflowScheduler

open Temporal.Workflow
open Temporal.Workflow.Scheduler

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: operation unexpectedly succeeded"

private def seq (value : Nat) : Activation.OperationSeq :=
  Activation.OperationSeq.ofNat value

private def wireSeq (operationSeq : Activation.OperationSeq) : UInt32 :=
  UInt32.ofNat operationSeq.value

private def childStartedJob
    (operationSeq : Activation.OperationSeq) (runId : String) :
    Activation.Job := {
  sourceEventId := none
  variant := .resolveChildStart {
    seq := wireSeq operationSeq
    status := some (.succeeded { run_id := runId })
  }
}

private def childStartFailedJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveChildStart {
    seq := wireSeq operationSeq
    status := some (.failed {
      workflow_id := "child-id"
      workflow_type := "ChildWorkflow"
      cause :=
        _root_.coresdk.child_workflow.StartChildWorkflowExecutionFailedCause.fromInt32 1
    })
  }
}

private def childStartCancelledJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveChildStart {
    seq := wireSeq operationSeq
    status := some (.cancelled {
      failure := some { «message» := "start cancelled" }
    })
  }
}

private def childCompletedJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveChild {
    seq := wireSeq operationSeq
    result := some { status := some (.completed { result := none }) }
  }
}

private def childFailedJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveChild {
    seq := wireSeq operationSeq
    result := some {
      status := some (.failed {
        failure := some { «message» := "child failed" }
      })
    }
  }
}

private def childCancelledJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveChild {
    seq := wireSeq operationSeq
    result := some {
      status := some (.cancelled {
        failure := some { «message» := "child cancelled" }
      })
    }
  }
}

private def timestamp (seconds : Int64) : Activation.WorkflowTimestamp :=
  (Activation.WorkflowTimestamp.ofParts? seconds 0).getD
    (panic! "invalid test timestamp")

private def eventId (value : Int64) : Activation.EventId :=
  (Activation.EventId.ofInt64? value).getD
    (panic! "invalid test Event ID")

/-! A tiny declarative frontend used only to exercise the generic boundary. -/
private inductive Program where
  | emit (action : String) (next : Program)
  | observe (action : String) (next : Program)
  | allocate
      (family : OperationFamily)
      (resume : Activation.OperationSeq → Program)
  | randomUInt64 (resume : UInt64 → Program)
  | track
      (kind : OperationKind) (seq : Activation.OperationSeq) (next : Program)
  | spawn (child : Program) (resume : FiberId → Program)
  | yieldNow (next : Program)
  | join (fiberId : FiberId) (resume : FiberExit String → Program)
  | signal (name : String) (resume : Activation.WorkflowSignal → Program)
  | cancellation (resume : Activation.WorkflowCancellation → Program)
  | activity
      (seq : Activation.OperationSeq)
      (resume : Activation.ActivityResolution → Program)
  | timer
      (seq : Activation.OperationSeq)
      (resume : Activation.TimerResolution → Program)
  | childStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveChildStart → Program)
  | childResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveChild → Program)
  | childInitial
      (seq : Activation.OperationSeq)
      (resume : Activation.ChildInitialResolution → Program)
  | nexusStart
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveNexusStart → Program)
  | nexusResult
      (seq : Activation.OperationSeq)
      (resume : Activation.ResolveNexus → Program)
  | quiesce (next : Program)
  | complete (result : String)
  | spin

private def driver
    (_ : FiberId) (_ : Option Activation.WorkflowTimestamp) :
  Program → Step Program String String
  | .emit action next => .emit action next
  | .observe action next => .observe (fun _ => action) next
  | .allocate family resume => .allocateOperation family resume
  | .randomUInt64 resume => .randomUInt64 resume
  | .track kind operationSeq next =>
      .trackOperation kind operationSeq next
  | .spawn child resume => .spawn child resume
  | .yieldNow next => .yieldNow next
  | .join fiberId resume => .join fiberId resume
  | .signal name resume => .waitSignal name resume
  | .cancellation resume => .waitCancellation resume
  | .activity operationSeq resume => .waitActivity operationSeq resume
  | .timer operationSeq resume => .waitTimer operationSeq resume
  | .childStart operationSeq resume => .waitChildStart operationSeq resume
  | .childResult operationSeq resume => .waitChildResult operationSeq resume
  | .childInitial operationSeq resume => .waitChildInitial operationSeq resume
  | .nexusStart operationSeq resume => .waitNexusStart operationSeq resume
  | .nexusResult operationSeq resume => .waitNexusResult operationSeq resume
  | .quiesce next => .quiesce next
  | .complete result => .complete result
  | .spin => .yieldNow .spin

private def qualifiedStatelessConstructor : Step Program String String :=
  Step.complete "qualified"

private def isStatelessCompletion : Step Program String String → Bool
  | .emit _ _
  | .observe _ _
  | .allocateOperation _ _
  | .allocateSideEffect _
  | .resolveMutableSideEffect _ _ _ _ _ _ _ _
  | .randomUInt64 _
  | .resolvePatch _ _ _
  | .trackOperation _ _ _
  | .spawn _ _
  | .spawnWaitGroup _ _ _
  | .fiberFinished _ _
  | .allocatePromise _
  | .resolvePromise _ _ _
  | .promiseReady _ _
  | .waitPromise _ _
  | .waitFirstPromise _ _
  | .allocateCancellationScope _
  | .currentUpdateInfo _
  | .currentDetails _
  | .setCurrentDetails _ _
  | .lastCompletionResult _
  | .lastError _
  | .unhandledSignalNames _
  | .currentSearchAttributes _
  | .mergeSearchAttributes _ _
  | .currentMemo _
  | .mergeMemo _ _
  | .yieldNow _
  | .allocateMutex _
  | .lockMutex _ _
  | .tryLockMutex _ _
  | .mutexLocked _ _
  | .unlockMutex _ _
  | .handlersFinished _
  | .waitHandlersFinished _
  | .allocateSemaphore _ _
  | .acquireSemaphore _ _ _
  | .tryAcquireSemaphore _ _ _
  | .releaseSemaphore _ _ _
  | .allocateWaitGroup _ _
  | .addWaitGroup _ _ _
  | .doneWaitGroup _ _ _
  | .waitWaitGroup _ _
  | .allocateChannel _ _
  | .sendChannel _ _ _ _
  | .trySendChannel _ _ _
  | .receiveChannel _ _
  | .tryReceiveChannel _ _
  | .channelLength _ _
  | .receiveChannelOrTimer _ _ _
  | .receiveFirstChannel _ _
  | .select _
  | .closeChannel _ _
  | .waitCondition _ _ _
  | .join _ _
  | .joinFirst _ _
  | .waitSignal _ _
  | .waitCancellation _
  | .waitActivity _ _
  | .waitLocalActivity _ _
  | .waitTimer _ _
  | .waitChildStart _ _
  | .waitChildResult _ _
  | .waitChildInitial _ _
  | .waitNexusStart _ _
  | .waitNexusResult _ _
  | .waitExternalSignal _ _
  | .waitExternalCancellation _ _
  | .quiesce _
  | .fail _
  | .abort _ => false
  | .complete _ => true

private def runOk
    (detail : String) (scheduler : Scheduler Program String) :
    IO (RunResult Program String String) :=
  getOk detail (scheduler.run driver)

private structure SharedState where
  modifications : Nat := 0
  trace : List String := []
deriving BEq, Repr

private inductive StatefulProgram where
  | modify (label : String) (next : StatefulProgram)
  | spawn
      (child : StatefulProgram) (resume : FiberId → StatefulProgram)
  | join
      (fiberId : FiberId)
      (resume : FiberExit String → StatefulProgram)
  | signal
      (name : String)
      (resume : Activation.WorkflowSignal → StatefulProgram)
  | complete (result : String)

private def statefulDriver
    (_ : FiberId) (_ : Option Activation.WorkflowTimestamp) :
    StatefulProgram →
      StatefulStep StatefulProgram String String SharedState
  | .modify label next => .modifyState fun shared =>
      ({
        modifications := shared.modifications + 1
        trace := shared.trace ++ [label]
      }, next)
  | .spawn child resume => .spawn child resume
  | .join fiberId resume => .join fiberId resume
  | .signal name resume => .waitSignal name resume
  | .complete result => .complete result

private def runStatefulOk
    (detail : String) (scheduler : Scheduler StatefulProgram String)
    (shared : SharedState) :
    IO (StatefulRunResult StatefulProgram String String SharedState) :=
  getOk detail (scheduler.runStateful shared statefulDriver)

private def expectCompleted
    (result : RunResult Program String String) (expected : String)
    (detail : String) : IO Unit :=
  match result.outcome with
  | .completed (.completed actual) =>
      expect (actual == expected) s!"{detail}: wrong root result"
  | _ => fail s!"{detail}: root did not complete successfully"

private def signalJob (identity : String) : Activation.Job := {
  sourceEventId := none
  variant := .signalWorkflow { name := "go", identity }
}

private def timerFiredJob
    (operationSeq : Activation.OperationSeq) : Activation.Job := {
  sourceEventId := none
  variant := .resolveTimer { seq := operationSeq, resolution := .fired }
}

private def testFifoFibersAndJoin : IO Unit := do
  expect (isStatelessCompletion qualifiedStatelessConstructor)
    "legacy Step construction or exhaustive matching changed"
  let root : Program := .spawn
    (.emit "child-1" (.yieldNow (.emit "child-2" (.complete "child"))))
    (fun childId =>
      .emit s!"root-saw-{childId.value}" <|
        .join childId (fun exit =>
          match exit with
          | .completed value => .emit s!"joined-{value}" (.complete "root")
          | .failed _ => .complete "unexpected-failure"))
  let first ← runOk "first FIFO run failed" (Scheduler.create root)
  let second ← runOk "second FIFO run failed" (Scheduler.create root)
  let expected := #["child-1", "root-saw-1", "child-2", "joined-child"]
  expect (first.actions == expected) "FIFO run emitted the wrong action order"
  expect (second.actions == first.actions && second.steps == first.steps)
    "repeating the same interleaving changed the schedule"
  expectCompleted first "root" "FIFO run"

private def observationProgram (observed : Bool) : Program :=
  let firstChild := .emit "first-1" <|
    if observed then
      .observe "diagnostic" (.emit "first-2" (.complete "first"))
    else
      .emit "first-2" (.complete "first")
  let secondChild :=
    .emit "second-1" (.emit "second-2" (.complete "second"))
  .spawn firstChild fun firstId =>
    .spawn secondChild fun secondId =>
      .join firstId fun _ =>
        .join secondId fun _ =>
          .complete "root"

private def testObservationDoesNotYield : IO Unit := do
  let plain ← runOk "plain observation-control run failed" <|
    Scheduler.create (observationProgram false)
  let observed ← runOk "observed run failed" <|
    Scheduler.create (observationProgram true)
  expectCompleted plain "root" "plain observation-control run"
  expectCompleted observed "root" "observed run"
  expect (observed.actions.filter (· != "diagnostic") == plain.actions)
    "an observation yielded its fiber and changed durable action order"
  expect (observed.steps == plain.steps + 1)
    "an observation did not consume exactly one bounded scheduler step"

private def randomPairProgram : Program :=
  .randomUInt64 fun first =>
    .randomUInt64 fun second =>
      .complete s!"{first}:{second}"

private def testDeterministicRandomSteps : IO Unit := do
  let seed : UInt64 := 0x0123456789abcdef
  let generator := Random.Generator.seed seed
  let (firstValue, generator) := generator.nextUInt64
  let (secondValue, _) := generator.nextUInt64
  let expected := s!"{firstValue}:{secondValue}"
  let result ← runOk "deterministic random run failed"
    (Scheduler.create randomPairProgram seed)
  expectCompleted result expected "deterministic random run"
  expect (result.steps == 3)
    "random draws did not each consume one scheduler step"

  let defaultGenerator := Random.Generator.seed 0
  let (defaultFirst, defaultGenerator) := defaultGenerator.nextUInt64
  let (defaultSecond, _) := defaultGenerator.nextUInt64
  let defaultResult ← runOk "default random seed run failed"
    (Scheduler.create randomPairProgram)
  expectCompleted defaultResult s!"{defaultFirst}:{defaultSecond}"
    "default random seed run"

private def testActivationRandomSeedReplacement : IO Unit := do
  let initialSeed : UInt64 := 0x1111222233334444
  let replacementSeed : UInt64 := 0xaaaabbbbccccdddd
  let root : Program :=
    .randomUInt64 fun first =>
      .quiesce <| .randomUInt64 fun second =>
        .complete s!"{first}:{second}"
  let initialGenerator := Random.Generator.seed initialSeed
  let (expectedFirst, _) := initialGenerator.nextUInt64
  let firstTurn ← runOk "initial random turn failed"
    (Scheduler.create root initialSeed)
  match firstTurn.outcome with
  | .quiescent => pure ()
  | _ => fail "random replacement test did not quiesce"

  let replacementGenerator := Random.Generator.seed replacementSeed
  let (expectedSecond, _) := replacementGenerator.nextUInt64
  let resumedScheduler ← getOk "random seed replacement ingestion failed" <|
    firstTurn.scheduler.ingestAt (timestamp 3) #[{
      sourceEventId := none
      variant := .updateRandomSeed replacementSeed
    }]
  let resumed ← runOk "random seed replacement run failed" resumedScheduler
  expectCompleted resumed s!"{expectedFirst}:{expectedSecond}"
    "random seed replacement run"

private def testAtomicFifoState : IO Unit := do
  let child (label : String) : StatefulProgram :=
    .modify s!"{label}-1" <| .modify s!"{label}-2" <|
      .complete label
  let root : StatefulProgram :=
    .spawn (child "a") fun a =>
    .spawn (child "b") fun b =>
    .modify "root" <| .join a fun _ => .join b fun _ =>
      .complete "stateful"
  let result ← runStatefulOk "stateful FIFO run failed"
    (Scheduler.create root) {}
  expect (result.shared.modifications == 5)
    "concurrent state transitions lost an update"
  expect (result.shared.trace == ["a-1", "a-2", "b-1", "root", "b-2"])
    "state transitions did not follow FIFO fiber scheduling"
  match result.outcome with
  | .completed (.completed value) =>
      expect (value == "stateful") "stateful root returned the wrong result"
  | _ => fail "stateful FIFO root did not complete"

private def testStateAcrossBlockedRun : IO Unit := do
  let root : StatefulProgram :=
    .modify "before-block" <| .signal "go" fun signal =>
      .modify signal.identity (.complete "resumed")
  let blocked ← runStatefulOk "stateful block failed"
    (Scheduler.create root) {}
  expect (blocked.shared.modifications == 1 &&
      blocked.shared.trace == ["before-block"])
    "state before an event wait was not returned"
  match blocked.outcome with
  | .blocked => pure ()
  | _ => fail "stateful signal wait did not block"
  let scheduler ← getOk "stateful signal ingestion failed" <|
    blocked.scheduler.ingestAt (timestamp 9) #[signalJob "after-resume"]
  let completed ← runStatefulOk "stateful resume failed"
    scheduler blocked.shared
  expect (completed.shared.modifications == 2 &&
      completed.shared.trace == ["before-block", "after-resume"])
    "state was not preserved across blocked scheduler turns"
  match completed.outcome with
  | .completed (.completed value) =>
      expect (value == "resumed") "resumed stateful root returned the wrong result"
  | _ => fail "resumed stateful root did not complete"

private def testSignalBuffering : IO Unit := do
  let root : Program :=
    .signal "go" (fun first =>
      .emit first.identity <| .signal "go" (fun second =>
        .emit second.identity (.complete "signals")))
  let scheduler : Scheduler Program String := Scheduler.create root
  let scheduler ← getOk "prebuffering signals failed" <|
    scheduler.ingestAt (timestamp 10) #[signalJob "first", signalJob "second"]
  expect (scheduler.signalBufferCount == 2)
    "signals arriving before waits were not buffered"
  let result ← runOk "buffered signal run failed" scheduler
  expect (result.actions == #["first", "second"])
    "signal buffering was not FIFO"
  expectCompleted result "signals" "buffered signal run"

private def testActivationBoundaryParksInitialRoot : IO Unit := do
  let root : Program :=
    .emit "root" <| .signal "go" fun signal =>
      .emit signal.identity (.complete "resumed")
  let boundary ← getOk "initial activation boundary failed" <|
    (Scheduler.create root : Scheduler Program String).beginActivationAt
      (timestamp 11)
  expect (boundary.scheduler.readyCount == 0 &&
      boundary.scheduler.quiescent.isEmpty &&
      boundary.priorReady.length == 1 &&
      boundary.priorQuiescent.isEmpty)
    "initial activation boundary did not park and clear both runnable lanes"

  let beforeSignal ← runOk "parked initial root run failed"
    boundary.scheduler
  expect (beforeSignal.actions.isEmpty)
    "initial root ran before activation signal ingestion completed"
  match beforeSignal.outcome with
  | .blocked => pure ()
  | _ => fail "empty activation lanes did not remain blocked"

  let withSignal ← getOk "parked initial signal ingestion failed" <|
    beforeSignal.scheduler.ingestActivationJobs #[signalJob "signal"]
  expect (withSignal.signalBufferCount == 1 && withSignal.readyCount == 0)
    "signal was not observed while the initial root remained parked"
  let completed ← runOk "parked initial root did not resume" <|
    boundary.resume withSignal
  expect (completed.actions == #["root", "signal"])
    "initial root did not consume the signal observed at its boundary"
  expectCompleted completed "resumed" "parked initial root"

private def testActivationBoundaryLaneOrder : IO Unit := do
  let root : Program := .signal "go" fun signal =>
    .emit s!"signal:{signal.identity}" <|
      .signal "never" fun _ => .complete "unexpected"
  let waiting ← runOk "signal lane fixture did not block" <|
    Scheduler.create root

  let (withQuiescence, _) := waiting.scheduler.enqueueRetained <|
    .quiesce (.emit "prior-quiescent" (.complete "quiescent"))
  let quiescent ← runOk "prior quiescence fixture failed" withQuiescence
  match quiescent.outcome with
  | .quiescent => pure ()
  | _ => fail "prior quiescence fixture did not quiesce"

  let (withFirstReady, _) := quiescent.scheduler.enqueueRetained <|
    .emit "prior-ready-1" (.complete "ready-1")
  let (withPriorLanes, _) := withFirstReady.enqueueRetained <|
    .emit "prior-ready-2" (.complete "ready-2")
  let boundary ← getOk "multi-lane activation boundary failed" <|
    withPriorLanes.beginActivationAt (timestamp 12)
  expect (boundary.scheduler.readyCount == 0 &&
      boundary.scheduler.quiescent.isEmpty &&
      boundary.priorReady.length == 2 &&
      boundary.priorQuiescent.length == 1)
    "activation boundary did not retain both prior lanes"

  let eventWoken ← getOk "boundary signal wake failed" <|
    boundary.scheduler.ingestActivationJobs #[signalJob "wake"]
  let resumed := boundary.resume eventWoken
  let result ← runOk "boundary lane order run failed" resumed
  expect (result.actions == #[
      "signal:wake", "prior-ready-1", "prior-ready-2", "prior-quiescent"
    ])
    "boundary did not order event wake, prior-ready FIFO, then quiescence"

private def testPreReadyRootFollowsTimerWake : IO Unit := do
  let timerSeq := seq 32
  let root : Program := .signal "go" fun signal =>
    .emit s!"root:{signal.identity}" (.complete "root")
  let timer : Program := .track .timer timerSeq <|
    .timer timerSeq fun resolution =>
      match resolution with
      | .fired => .emit "timer" (.complete "timer")
      | .canceled => .complete "unexpected-cancellation"
  let (scheduler, _) :=
    (Scheduler.create root : Scheduler Program String).enqueueRetained timer
  let waiting ← runOk "timer ordering fixture did not block" scheduler
  let preReady ← getOk "root pre-wake failed" <|
    waiting.scheduler.ingestActivationJobs #[signalJob "pre-ready"]
  expect (preReady.readyCount == 1)
    "signal did not make the root ready before the next activation"

  let boundary ← getOk "timer ordering boundary failed" <|
    preReady.beginActivationAt (timestamp 13)
  let timerWoken ← getOk "timer boundary wake failed" <|
    boundary.scheduler.ingestActivationJobs #[timerFiredJob timerSeq]
  let result ← runOk "timer wake ordering run failed" <|
    boundary.resume timerWoken
  expect (result.actions == #["timer", "root:pre-ready"])
    "pre-ready root ran ahead of the activation's timer wake"
  expectCompleted result "root" "timer wake before pre-ready root"

private def testPriorRetainedHandlerLineageRunsFirst : IO Unit := do
  let timerSeq := seq 33
  let root : Program := .signal "never" fun _ => .complete "unexpected"
  let olderHandler : Program := .track .timer timerSeq <|
    .timer timerSeq fun resolution =>
      match resolution with
      | .fired => .emit "older" (.complete "older")
      | .canceled => .complete "unexpected-cancellation"
  let (scheduler, olderId) :=
    (Scheduler.create root : Scheduler Program String).enqueueRetained
      olderHandler
  let waiting ← runOk "older retained handler did not wait" scheduler
  expect (waiting.scheduler.retainedRoots == [olderId])
    "older retained handler was not retained before the activation"
  let priorRetainedRoots := waiting.scheduler.retainedRoots

  let (withNewHandler, newId) := waiting.scheduler.enqueueRetained <|
    .emit "newer" (.complete "newer")
  expect (withNewHandler.retainedRoots == [olderId, newId] &&
      withNewHandler.readyCount == 1)
    "new retained handler was not ready ahead of the timer resolution"
  let timerWoken ← getOk "older retained timer wake failed" <|
    withNewHandler.ingestActivationJobs #[timerFiredJob timerSeq]

  let unprioritized ← runOk "unprioritized retained fixture failed"
    timerWoken
  expect (unprioritized.actions == #["newer", "older"])
    "retained priority fixture did not place the new handler first initially"

  let prioritized ← runOk "prior retained lineage run failed" <|
    timerWoken.prioritizeRetainedRoots priorRetainedRoots
  expect (prioritized.actions == #["older", "newer"])
    "older retained handler did not run before the newly ready handler"

private def testPrioritizedHandlerCanYield : IO Unit := do
  let ordinary : Program := .spawn
    (.quiesce <| .emit "child" <|
      .signal "never-child" fun _ => .complete "unexpected-child")
    (fun _ => .quiesce <| .emit "root" <|
      .signal "never-root" fun _ => .complete "unexpected-root")
  let parked ← runOk "yield competitors did not park" <|
    (Scheduler.create ordinary : Scheduler Program String)
  match parked.outcome with
  | .quiescent => pure ()
  | _ => fail "yield competitors did not reach quiescence"
  let boundary ← getOk "yield competitor boundary failed" <|
    parked.scheduler.beginActivationAt (timestamp 14)
  let handler : Program :=
    .emit "handler-1" <|
      .yieldNow (.emit "handler-2" (.complete "handler"))
  let (scheduler, handlerId) :=
    boundary.scheduler.enqueueRetained handler
  let result ← runOk "prioritized handler yield failed" <|
    (boundary.resume scheduler).prioritizeRetainedRoots [handlerId]
  expect (result.actions == #["handler-1", "child", "root", "handler-2"])
    "explicit yield did not move the handler behind every ready competitor"
  match result.outcome with
  | .blocked => pure ()
  | _ => fail "yield fixture did not leave the ordinary root blocked"

private def testPrioritizedHandlerChildCanYield : IO Unit := do
  let ordinary : Program :=
    .emit "ordinary" <| .signal "never-root" fun _ => .complete "unexpected"
  let child : Program :=
    .yieldNow (.emit "child-after-yield" (.complete "child"))
  let handler : Program := .spawn child fun _ =>
    .emit "handler-parent" <|
      .signal "never-handler" fun _ => .complete "unexpected-handler"
  let (scheduler, handlerId) :=
    (Scheduler.create ordinary : Scheduler Program String).enqueueRetained
      handler
  let result ← runOk "prioritized child yield failed" <|
    scheduler.prioritizeRetainedRoots [handlerId]
  expect (result.actions == #[
      "handler-parent", "ordinary", "child-after-yield"
    ]) "a retained sibling restored priority before the yielding child"
  match result.outcome with
  | .blocked => pure ()
  | _ => fail "retained child yield fixture did not remain blocked"

private def testGlobalOperationAllocation : IO Unit := do
  let root : Program :=
    .allocate .activity fun activitySeq =>
    .allocate .timer fun timerSeq =>
    .allocate .child fun childSeq =>
    .allocate .nexus fun nexusSeq =>
    .allocate .externalSignal fun signalSeq =>
    .allocate .externalCancellation fun cancelSeq =>
      .emit s!"activity-{activitySeq.value}" <|
      .emit s!"timer-{timerSeq.value}" <|
      .emit s!"child-{childSeq.value}" <|
      .emit s!"nexus-{nexusSeq.value}" <|
      .emit s!"signal-{signalSeq.value}" <|
      .emit s!"cancel-{cancelSeq.value}" <|
      .quiesce (.complete "allocated")
  let allocated ← runOk "global operation allocation failed"
    (Scheduler.create root)
  expect (allocated.actions == #[
      "activity-1", "timer-2", "child-3", "nexus-4", "signal-5", "cancel-6"
    ]) "operation families did not share one monotone sequence"
  expect (allocated.scheduler.knownOperations.length == 8)
    "paired Child and Nexus allocation did not declare both future phases"
  match allocated.outcome with
  | .quiescent => pure ()
  | _ => fail "operation allocation did not reach its quiescent boundary"

private def testExactOperationRouting : IO Unit := do
  let activitySeq := seq 10
  let timerSeq := seq 11
  let root : Program := .spawn
    (.timer timerSeq (fun resolution =>
      match resolution with
      | .fired => .emit "timer" (.complete "child")
      | .canceled => .complete "wrong-timer-resolution"))
    (fun childId =>
      .activity activitySeq (fun resolution =>
        match resolution with
        | .completed _ =>
            .emit "activity" <| .join childId (fun _ =>
              .emit "joined" (.complete "routed"))
        | _ => .complete "wrong-activity-resolution"))
  let blocked ← runOk "operation waits failed" (Scheduler.create root)
  match blocked.outcome with
  | .blocked => pure ()
  | _ => fail "operation wait run did not block"
  let scheduler ← getOk "operation resolution ingestion failed" <|
    blocked.scheduler.ingestAt (timestamp 20) #[
      {
        sourceEventId := none
        variant := .resolveActivity {
          seq := activitySeq
          resolution := .completed none
        }
      },
      {
        sourceEventId := none
        variant := .resolveTimer { seq := timerSeq, resolution := .fired }
      }
    ]
  let result ← runOk "routed operation run failed" scheduler
  expect (result.actions == #["activity", "timer", "joined"])
    "typed operation resolutions woke the wrong fibers or changed job order"
  expectCompleted result "routed" "typed operation run"

private def testChildPhasesShareSequence : IO Unit := do
  let childSeq := seq 30
  let root : Program :=
    .track .childStart childSeq <| .track .childResult childSeq <|
      .quiesce <| .childStart childSeq (fun resolution =>
        match resolution.status with
        | some (.succeeded started) => .emit s!"started-{started.run_id}" <|
            .childResult childSeq (fun result =>
              match result.result with
              | some childResult => match childResult.status with
                | some (.completed _) =>
                    .emit "child-completed" (.complete "child-phases")
                | _ => .complete "wrong-child-result"
              | _ => .complete "wrong-child-result")
        | _ => .complete "wrong-child-start")
  let tracked ← runOk "child operation tracking failed" (Scheduler.create root)
  match tracked.outcome with
  | .quiescent => pure ()
  | _ => fail "tracked child operation did not quiesce"
  let buffered ← getOk "same-activation child resolutions failed" <|
    tracked.scheduler.ingestAt (timestamp 40) #[
      childStartedJob childSeq "run-2",
      childCompletedJob childSeq
    ]
  let completed ← runOk "buffered child phase consumption failed" buffered
  expect (completed.actions == #["started-run-2", "child-completed"])
    "sequential waits did not consume both buffered child phases"
  expectCompleted completed "child-phases" "child phase run"
  let sameTime ← getOk "equal Workflow timestamp was rejected" <|
    completed.scheduler.ingestAt (timestamp 40) #[]
  expectError
    (sameTime.ingestAt (timestamp 39) #[])
    (.workflowTimeRegression (timestamp 40) (timestamp 39))
    "Workflow time regression"
  expectError
    (completed.scheduler.ingestAt (timestamp 40) #[signalJob "late"])
    (.jobsAfterRootClosure 1)
    "job after root closure"

private def testAllocatedChildCanAwaitBothPhases : IO Unit := do
  let root : Program :=
    .allocate .child fun childSeq =>
      .childStart childSeq fun startResult =>
        match startResult.status with
        | some (.succeeded started) =>
            .emit s!"started-{started.run_id}" <| .childResult childSeq fun result =>
              match result.result with
              | some childResult => match childResult.status with
                | some (.completed _) => .complete "allocated-child"
                | _ => .complete "wrong-child-result"
              | _ => .complete "wrong-child-result"
        | _ => .complete "wrong-child-start"
  let waiting ← runOk "allocated Child start wait conflicted with its result phase"
    (Scheduler.create root)
  match waiting.outcome with
  | .blocked => pure ()
  | _ => fail "allocated Child did not wait for its start result"
  let some childRegistration := waiting.scheduler.knownOperations.head?
    | fail "allocated Child lost its operation registration"
  let childSeq := childRegistration.seq
  let resolved ← getOk "allocated Child resolutions were rejected" <|
    waiting.scheduler.ingestAt (timestamp 41) #[
      childStartedJob childSeq "allocated-run",
      childCompletedJob childSeq
    ]
  let completed ← runOk "allocated Child result wait failed" resolved
  expect (completed.actions == #["started-allocated-run"])
    "allocated Child phases resumed out of order"
  expectCompleted completed "allocated-child" "allocated Child phase run"

private def testChildResultCanPrecedeStart : IO Unit := do
  let root : Program :=
    .allocate .child fun childSeq =>
      .childInitial childSeq fun initial =>
        match initial with
        | .result result =>
            match result.result.bind (·.status) with
            | some (.cancelled _) => .complete "result-before-start"
            | _ => .complete "wrong-child-result"
        | .start _ => .complete "wrong-child-start"
  let waiting ← runOk "paired Child initial wait did not register"
    (Scheduler.create root)
  let some childRegistration := waiting.scheduler.knownOperations.head?
    | fail "result-before-start Child lost its operation registration"
  let childSeq := childRegistration.seq
  let resultFirst ← getOk "paired Child wait rejected an early result" <|
    waiting.scheduler.ingestAt (timestamp 42) #[childCancelledJob childSeq]
  let completed ← runOk "early Child result did not resume its paired wait"
    resultFirst
  expectCompleted completed "result-before-start" "result-before-start Child"
  expectError
    (waiting.scheduler.ingestAt (timestamp 42) #[childCompletedJob childSeq])
    (.childResultBeforeSuccessfulStart childSeq .childCompleted)
    "completed Child result before successful start"
  expectError
    (waiting.scheduler.ingestAt (timestamp 42) #[childFailedJob childSeq])
    (.childResultBeforeSuccessfulStart childSeq .childFailed)
    "failed Child result before successful start"

  let directStart : Program :=
    .allocate .child fun operationSeq =>
      .childStart operationSeq fun _ => .complete "unreachable-start"
  let directWaiting ← runOk "direct Child start wait setup failed"
    (Scheduler.create directStart)
  let some directRegistration := directWaiting.scheduler.knownOperations.head?
    | fail "direct Child start wait lost its operation registration"
  expectError
    (directWaiting.scheduler.ingestAt (timestamp 43) #[
      childCancelledJob directRegistration.seq
    ])
    (.childStartWaitAfterEarlyResult directRegistration.seq)
    "early Child result stranded a direct start waiter"

  let deferredStart : Program :=
    .allocate .child fun operationSeq =>
      .quiesce <| .childStart operationSeq fun _ =>
        .complete "unreachable-late-start"
  let deferredWaiting ← runOk "deferred Child start wait setup failed"
    (Scheduler.create deferredStart)
  let some deferredRegistration :=
      deferredWaiting.scheduler.knownOperations.head?
    | fail "deferred Child start wait lost its operation registration"
  let earlyResult ← getOk "early Child result buffering failed" <|
    deferredWaiting.scheduler.ingestAt (timestamp 44) #[
      childCancelledJob deferredRegistration.seq
    ]
  expectError
    (earlyResult.run driver)
    (.childStartWaitAfterEarlyResult deferredRegistration.seq)
    "late Child start wait survived an already observed early result"

private structure ChildResolutionCase where
  label : String
  operationKind : OperationKind
  operationSeq : Activation.OperationSeq
  job : Activation.Job
  expected : ResolutionKind
  startFirst : Bool := false

private def expectChildResolutionKind
    (test : ChildResolutionCase) : IO Unit := do
  let root : Program :=
    if test.startFirst then
      .track .childStart test.operationSeq <|
        .track .childResult test.operationSeq <|
          .quiesce (.complete test.label)
    else
      .track test.operationKind test.operationSeq <|
        .quiesce (.complete test.label)
  let tracked ← runOk s!"{test.label}: tracking failed" (Scheduler.create root)
  let jobs := if test.startFirst then
    #[childStartedJob test.operationSeq "canonical-run", test.job]
  else
    #[test.job]
  let resolved ← getOk s!"{test.label}: ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 45) jobs
  match resolved.resolutions.getLast? with
  | some record =>
      expect (record.seq == test.operationSeq && record.kind == test.expected)
        s!"{test.label}: resolution kind or decoded sequence changed"
  | none => fail s!"{test.label}: expected a resolution record"

private def testChildCanonicalResolutionKinds : IO Unit := do
  let ordinarySeq := seq 80
  let maximumSeq := seq 4_294_967_295
  let cases : Array ChildResolutionCase := #[
    {
      label := "Child successful start"
      operationKind := .childStart
      operationSeq := maximumSeq
      job := childStartedJob maximumSeq "run-id"
      expected := .childStartStarted
    },
    {
      label := "Child failed start"
      operationKind := .childStart
      operationSeq := ordinarySeq
      job := childStartFailedJob ordinarySeq
      expected := .childStartFailed
    },
    {
      label := "Child cancelled start"
      operationKind := .childStart
      operationSeq := ordinarySeq
      job := childStartCancelledJob ordinarySeq
      expected := .childStartCanceled
    },
    {
      label := "Child completed result"
      operationKind := .childResult
      operationSeq := ordinarySeq
      job := childCompletedJob ordinarySeq
      expected := .childCompleted
      startFirst := true
    },
    {
      label := "Child failed result"
      operationKind := .childResult
      operationSeq := ordinarySeq
      job := childFailedJob ordinarySeq
      expected := .childFailed
      startFirst := true
    },
    {
      label := "Child cancelled result"
      operationKind := .childResult
      operationSeq := ordinarySeq
      job := childCancelledJob ordinarySeq
      expected := .childCanceled
    }
  ]
  for test in cases do
    expectChildResolutionKind test

private def testChildUnsuccessfulStartRetiresResult : IO Unit := do
  let root : Program :=
    .allocate .child fun _ => .quiesce (.complete "failed-start")
  let tracked ← runOk "failed-start Child tracking failed"
    (Scheduler.create root)
  let some registration := tracked.scheduler.knownOperations.head?
    | fail "failed-start Child allocation lost its registration"
  let operationSeq := registration.seq
  let failedJob := childStartFailedJob operationSeq
  let failed ← getOk "failed Child start ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 46) #[failedJob]
  expect (failed.knownOperations.isEmpty &&
      failed.pendingResolutions.length == 1 &&
      failed.pendingResolutions.head?.map OperationResolution.kind ==
        some .childStartFailed)
    "failed Child start retained its unreachable result phase"

  let cancelled ← getOk "cancelled Child start ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 46) #[
      childStartCancelledJob operationSeq
    ]
  expect (cancelled.knownOperations.isEmpty &&
      cancelled.pendingResolutions.length == 1 &&
      cancelled.pendingResolutions.head?.map OperationResolution.kind ==
        some .childStartCanceled)
    "cancelled Child start retained its unreachable result phase"

  let waitingRoot : Program :=
    .allocate .child fun childSeq =>
      .childResult childSeq fun _ => .complete "impossible-result"
  let waiting ← runOk "premature Child result wait setup failed"
    (Scheduler.create waitingRoot)
  let some waitingRegistration := waiting.scheduler.knownOperations.head?
    | fail "premature Child result wait lost operation registration"
  expectError
    (waiting.scheduler.ingestAt (timestamp 46) #[
      childStartFailedJob waitingRegistration.seq
    ])
    (.childResultWaitBeforeSuccessfulStart waitingRegistration.seq)
    "premature Child result waiter survived a failed start"

  let deferredResultRoot : Program :=
    .allocate .child fun childSeq =>
      .quiesce <| .childResult childSeq fun _ =>
        .complete "impossible-late-result"
  let deferredResult ← runOk "deferred Child result wait setup failed"
    (Scheduler.create deferredResultRoot)
  let some deferredRegistration :=
      deferredResult.scheduler.knownOperations.head?
    | fail "deferred Child result wait lost its registration"
  let failedBeforeWait ← getOk "failed Child start buffering failed" <|
    deferredResult.scheduler.ingestAt (timestamp 46) #[
      childStartFailedJob deferredRegistration.seq
    ]
  expectError
    (failedBeforeWait.run driver)
    (.childResultWaitBeforeSuccessfulStart deferredRegistration.seq)
    "late Child result wait survived an already observed failed start"

private def testMalformedChildResolutions : IO Unit := do
  let operationSeq := seq 83
  let scheduler : Scheduler Program String := Scheduler.create (.complete "unused")
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChildStart {
        seq := 0
        status := some (.succeeded { run_id := "invalid" })
      }
    }])
    (.invalidChildOperationSequence 0)
    "zero Child start operation sequence"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChild {
        seq := 0
        result := some { status := some (.completed { result := none }) }
      }
    }])
    (.invalidChildOperationSequence 0)
    "zero Child result operation sequence"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChildStart {
        seq := wireSeq operationSeq
        status := none
      }
    }])
    (.missingChildStartResolutionStatus operationSeq)
    "missing Child start status"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChildStart {
        seq := wireSeq operationSeq
        status := some (.succeeded { run_id := "" })
      }
    }])
    (.invalidChildStartSuccess operationSeq)
    "empty Child start run ID"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChildStart {
        seq := wireSeq operationSeq
        status := some (.failed {
          workflow_id := ""
          workflow_type := "ChildWorkflow"
        })
      }
    }])
    (.invalidChildStartFailure operationSeq)
    "incomplete Child start failure"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChildStart {
        seq := wireSeq operationSeq
        status := some (.cancelled { failure := none })
      }
    }])
    (.missingChildStartCancellationFailure operationSeq)
    "missing Child start cancellation failure"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChild {
        seq := wireSeq operationSeq
        result := none
      }
    }])
    (.missingChildWorkflowResult operationSeq)
    "missing Child result envelope"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChild {
        seq := wireSeq operationSeq
        result := some { status := none }
      }
    }])
    (.missingChildWorkflowResultStatus operationSeq)
    "missing Child result status"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChild {
        seq := wireSeq operationSeq
        result := some {
          status := some (.failed { failure := none })
        }
      }
    }])
    (.missingChildWorkflowFailure operationSeq)
    "missing failed Child failure"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveChild {
        seq := wireSeq operationSeq
        result := some {
          status := some (.cancelled { failure := none })
        }
      }
    }])
    (.missingChildWorkflowFailure operationSeq)
    "missing cancelled Child failure"

private def testNexusPhasesShareSequence : IO Unit := do
  let root : Program :=
    .allocate .nexus fun nexusSeq =>
      .quiesce <| .nexusStart nexusSeq fun start =>
        match start.status with
        | some (.operation_token token) =>
            .emit s!"started-{token}" <| .nexusResult nexusSeq fun result =>
              match result.result with
              | some operationResult =>
                  match operationResult.status with
                  | some (.completed _) =>
                      .emit "nexus-completed" (.complete "nexus-phases")
                  | _ => .complete "wrong-nexus-result"
              | _ => .complete "wrong-nexus-result"
        | _ => .complete "wrong-nexus-start"
  let tracked ← runOk "Nexus operation tracking failed" (Scheduler.create root)
  match tracked.outcome with
  | .quiescent => pure ()
  | _ => fail "tracked Nexus operation did not quiesce"
  expect (tracked.scheduler.knownOperations.length == 2)
    "Nexus allocation did not track both start and result phases"
  let some registration := tracked.scheduler.knownOperations.head?
    | fail "Nexus allocation lost its start registration"
  let operationSeq := registration.seq
  let resolved ← getOk "same-activation Nexus resolutions failed" <|
    tracked.scheduler.ingestAt (timestamp 45) #[
      {
        sourceEventId := none
        variant := .resolveNexusStart {
          seq := wireSeq operationSeq
          status := some (.operation_token "operation-token")
        }
      },
      {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq operationSeq
          result := some { status := some (.completed {}) }
        }
      }
    ]
  let completed ← runOk "Nexus phase waits did not resume" resolved
  expect (completed.actions == #["started-operation-token", "nexus-completed"])
    "Nexus start and result were not routed to their paired waits"
  expectCompleted completed "nexus-phases" "paired Nexus phase run"

private structure NexusResolutionCase where
  label : String
  operationKind : OperationKind
  operationSeq : Activation.OperationSeq
  job : Activation.Job
  expected : ResolutionKind

private def expectNexusResolutionKind
    (test : NexusResolutionCase) : IO Unit := do
  let root : Program :=
    .track test.operationKind test.operationSeq <|
      .quiesce (.complete test.label)
  let tracked ← runOk s!"{test.label}: tracking failed" (Scheduler.create root)
  let resolved ← getOk s!"{test.label}: ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 46) #[test.job]
  match resolved.resolutions with
  | [record] =>
      expect (record.seq == test.operationSeq && record.kind == test.expected)
        s!"{test.label}: resolution kind or decoded sequence changed"
  | records =>
      fail s!"{test.label}: expected one resolution record, got {records.length}"

private def testNexusCanonicalResolutionKinds : IO Unit := do
  let ordinarySeq := seq 81
  let maximumSeq := seq 4_294_967_295
  let cases : Array NexusResolutionCase := #[
    {
      label := "Nexus operation-token start"
      operationKind := .nexusStart
      operationSeq := maximumSeq
      job := {
        sourceEventId := none
        variant := .resolveNexusStart {
          seq := wireSeq maximumSeq
          status := some (.operation_token "token")
        }
      }
      expected := .nexusStartToken
    },
    {
      label := "Nexus synchronous start"
      operationKind := .nexusStart
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexusStart {
          seq := wireSeq ordinarySeq
          status := some (.started_sync true)
        }
      }
      expected := .nexusStartSync
    },
    {
      label := "Nexus failed start"
      operationKind := .nexusStart
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexusStart {
          seq := wireSeq ordinarySeq
          status := some (.failed { «message» := "start failed" })
        }
      }
      expected := .nexusStartFailed
    },
    {
      label := "Nexus completed result"
      operationKind := .nexusResult
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq ordinarySeq
          result := some { status := some (.completed {}) }
        }
      }
      expected := .nexusCompleted
    },
    {
      label := "Nexus failed result"
      operationKind := .nexusResult
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq ordinarySeq
          result := some {
            status := some (.failed { «message» := "operation failed" })
          }
        }
      }
      expected := .nexusFailed
    },
    {
      label := "Nexus cancelled result"
      operationKind := .nexusResult
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq ordinarySeq
          result := some {
            status := some (.cancelled { «message» := "operation cancelled" })
          }
        }
      }
      expected := .nexusCancelled
    },
    {
      label := "Nexus timed-out result"
      operationKind := .nexusResult
      operationSeq := ordinarySeq
      job := {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq ordinarySeq
          result := some {
            status := some (.timed_out { «message» := "operation timed out" })
          }
        }
      }
      expected := .nexusTimedOut
    }
  ]
  for test in cases do
    expectNexusResolutionKind test

private def testNexusFailedStartRetiresResult : IO Unit := do
  let root : Program :=
    .allocate .nexus fun _ => .quiesce (.complete "failed-start")
  let tracked ← runOk "failed-start Nexus tracking failed"
    (Scheduler.create root)
  let some registration := tracked.scheduler.knownOperations.head?
    | fail "failed-start Nexus allocation lost its registration"
  let operationSeq := registration.seq
  let failedJob : Activation.Job := {
    sourceEventId := none
    variant := .resolveNexusStart {
      seq := wireSeq operationSeq
      status := some (.failed { «message» := "did not start" })
    }
  }
  let failed ← getOk "failed Nexus start ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 47) #[failedJob]
  expect (failed.knownOperations.isEmpty &&
      failed.pendingResolutions.length == 1 &&
      failed.pendingResolutions.head?.map OperationResolution.kind ==
        some .nexusStartFailed)
    "failed Nexus start retained its unreachable result phase"

  let raced ← getOk "result-before-failed-start ingestion failed" <|
    tracked.scheduler.ingestAt (timestamp 47) #[
      {
        sourceEventId := none
        variant := .resolveNexus {
          seq := wireSeq operationSeq
          result := some {
            status := some (.cancelled { «message» := "canceled" })
          }
        }
      },
      failedJob
    ]
  expect (raced.knownOperations.isEmpty &&
      raced.pendingResolutions.length == 1 &&
      raced.pendingResolutions.head?.map OperationResolution.kind ==
        some .nexusStartFailed)
    "failed Nexus start retained a raced, unreachable result"

  let waitingRoot : Program :=
    .allocate .nexus fun seq =>
      .nexusResult seq fun _ => .complete "impossible-result"
  let waiting ← runOk "premature Nexus result wait setup failed"
    (Scheduler.create waitingRoot)
  let some waitingRegistration := waiting.scheduler.knownOperations.head?
    | fail "premature Nexus result wait lost operation registration"
  expectError
    (waiting.scheduler.ingestAt (timestamp 47) #[{
      failedJob with
      variant := .resolveNexusStart {
        seq := wireSeq waitingRegistration.seq
        status := some (.failed { «message» := "did not start" })
      }
    }])
    (.nexusResultWaitBeforeSuccessfulStart waitingRegistration.seq)
    "premature Nexus result waiter survived a failed start"

private def testMalformedNexusResolutions : IO Unit := do
  let operationSeq := seq 82
  let scheduler : Scheduler Program String := Scheduler.create (.complete "unused")
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveNexusStart {
        seq := 0
        status := some (.operation_token "invalid")
      }
    }])
    (.invalidNexusOperationSequence 0)
    "zero Nexus operation sequence"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveNexusStart {
        seq := wireSeq operationSeq
        status := none
      }
    }])
    (.missingNexusStartResolutionStatus operationSeq)
    "missing Nexus start status"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveNexusStart {
        seq := wireSeq operationSeq
        status := some (.started_sync false)
      }
    }])
    (.invalidNexusSynchronousStart operationSeq)
    "false Nexus synchronous-start marker"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveNexus {
        seq := wireSeq operationSeq
        result := none
      }
    }])
    (.missingNexusOperationResult operationSeq)
    "missing Nexus result envelope"
  expectError
    (scheduler.ingestAt (timestamp 47) #[{
      sourceEventId := none
      variant := .resolveNexus {
        seq := wireSeq operationSeq
        result := some { status := none }
      }
    }])
    (.missingNexusOperationResultStatus operationSeq)
    "missing Nexus result status"

private def testResolutionBeforeAwait : IO Unit := do
  let activitySeq := seq 31
  let root : Program := .track .activity activitySeq <| .quiesce <|
    .activity activitySeq (fun resolution =>
      match resolution with
      | .completed _ => .emit "activity-ready" (.complete "pre-resolved")
      | _ => .complete "wrong-pre-resolution")
  let tracked ← runOk "Activity tracking failed" (Scheduler.create root)
  let buffered ← getOk "pre-await Activity resolution was rejected" <|
    tracked.scheduler.ingestAt (timestamp 41) #[{
      sourceEventId := none
      variant := .resolveActivity {
        seq := activitySeq
        resolution := .completed none
      }
    }]
  let completed ← runOk "pre-resolved Activity wait failed" buffered
  expect (completed.actions == #["activity-ready"])
    "Activity result buffered before await was not consumed"
  expectCompleted completed "pre-resolved" "pre-resolved Activity"

private def testQuiescenceAndCancellation : IO Unit := do
  let quiescent ← runOk "quiescent run failed" <|
    Scheduler.create (.quiesce (.complete "next-activation"))
  match quiescent.outcome with
  | .quiescent => pure ()
  | _ => fail "explicit quiescence reported the wrong outcome"
  let resumed ← getOk "quiescent activation failed" <|
    quiescent.scheduler.ingestAt (timestamp 50) #[]
  let completed ← runOk "quiescent fiber did not resume" resumed
  expectCompleted completed "next-activation" "quiescent run"

  let cancellationRoot : Program := .cancellation (fun cancellation =>
    .emit cancellation.reason (.complete "canceled"))
  let cancellationScheduler : Scheduler Program String :=
    Scheduler.create cancellationRoot
  let cancellationScheduler ← getOk "cancellation buffering failed" <|
    cancellationScheduler.ingestAt (timestamp 51) #[{
      sourceEventId := none
      variant := .cancelWorkflow { reason := "requested" }
    }]
  let cancellation ← runOk "cancellation delivery failed" cancellationScheduler
  expect (cancellation.actions == #["requested"])
    "buffered cancellation did not wake its exact waiter"

  let multiWaiterRoot : Program := .spawn
    (.cancellation fun cancellation =>
      .emit s!"child:{cancellation.reason}" (.complete "child"))
    fun childId =>
      .cancellation fun cancellation =>
        .emit s!"root:{cancellation.reason}" <|
          .cancellation fun retained =>
            .emit s!"late:{retained.reason}" <|
              .join childId fun _ => .complete "all-canceled"
  let waiting ← runOk "multiple cancellation waiters did not register" <|
    Scheduler.create multiWaiterRoot
  let cancellationJob : Activation.Job := {
    sourceEventId := none
    variant := .cancelWorkflow { reason := "first request" }
  }
  let awakened ← getOk "multiple cancellation waiters were rejected" <|
    waiting.scheduler.ingestAt (timestamp 52) #[cancellationJob]
  match awakened.workflowCancellation? with
  | some cancellation =>
      expect (cancellation.reason == "first request")
        "scheduler did not retain the root cancellation request"
  | none => fail "scheduler lost the root cancellation request"
  expectError
    (awakened.ingestAt (timestamp 53) #[{
      sourceEventId := none
      variant := .cancelWorkflow { reason := "second request" }
    }])
    .duplicateWorkflowCancellation
    "duplicate root cancellation"
  let completed ← runOk "multiple cancellation waiters did not resume" awakened
  expect (completed.actions == #[
      "child:first request", "root:first request", "late:first request"
    ])
    "root cancellation did not wake FIFO and late waiters with the first reason"
  expectCompleted completed "all-canceled" "multiple root cancellation waiters"

private def testRootClosureAbandonsRetainedFiber : IO Unit := do
  let retainedProgram : Program :=
    .allocate .timer fun timerSeq =>
      .timer timerSeq fun resolution =>
        match resolution with
        | .fired => .complete "update-completed"
        | .canceled => .complete "update-canceled"
  let scheduler : Scheduler Program String :=
    Scheduler.create (.complete "root-completed")
  let (scheduler, retainedId) := scheduler.enqueueRetained retainedProgram
  let completed ← runOk "root closure did not abandon retained work" scheduler
  expectCompleted completed "root-completed" "root with retained work"
  expect (retainedId.value == 1 && completed.steps == 1 &&
      completed.scheduler.retainedFibers.isEmpty &&
      completed.scheduler.retainedRoots.isEmpty &&
      completed.scheduler.retainedRootExits.isEmpty &&
      completed.scheduler.retainedExits.isEmpty &&
      completed.scheduler.operationWaitCount == 0)
    "root closure ran or retained its protocol-owned fiber"

private def testRootClosureClearsRetainedWaits : IO Unit := do
  let root : Program :=
    .signal "close-root" fun _ => .complete "root"
  let retained : Program :=
    .allocate .timer fun timerSeq =>
      .timer timerSeq fun _ => .complete "retained-root"
  let scheduler : Scheduler Program String := Scheduler.create root
  let (scheduler, retainedId) := scheduler.enqueueRetained retained
  let waiting ← runOk "retained Timer wait was not established" scheduler
  expect (waiting.scheduler.rootExit.isNone &&
      waiting.scheduler.retainedRoots == [retainedId] &&
      waiting.scheduler.operationWaitCount == 1)
    "open root did not retain its Update Timer wait"
  let closing ← getOk "root-closing signal was rejected" <|
    waiting.scheduler.ingestAt (timestamp 52) #[{
      sourceEventId := none
      variant := .signalWorkflow { name := "close-root" }
    }]
  let completed ← runOk "root did not close over retained Timer" closing
  expectCompleted completed "root" "root-closing signal"
  expect (completed.scheduler.retainedFibers.isEmpty &&
      completed.scheduler.retainedRoots.isEmpty &&
      completed.scheduler.retainedRootExits.isEmpty &&
      completed.scheduler.retainedExits.isEmpty &&
      completed.scheduler.operationWaitCount == 0 &&
      completed.scheduler.knownOperations.isEmpty)
    "root closure did not abandon retained ownership and operation waits"

private def testRetainedStructuredConcurrencyWhileRootOpen : IO Unit := do
  let root : Program :=
    .signal "finish-root" fun _ => .complete "root"
  let retained : Program :=
    .spawn
      (.signal "finish-update-child" fun _ => .complete "retained-child")
      (fun _ => .complete "retained-root")
  let scheduler : Scheduler Program String := Scheduler.create root
  let (scheduler, retainedId) := scheduler.enqueueRetained retained
  let waiting ← runOk "retained descendant scheduling failed" scheduler
  expect (waiting.scheduler.rootExit.isNone &&
      waiting.scheduler.retainedRoots == [retainedId] &&
      waiting.scheduler.retainedRootExits.length == 1 &&
      waiting.scheduler.retainedExits.isEmpty)
    "unjoined retained descendant did not hold its lineage open"
  let resumed ← getOk "retained descendant signal was rejected" <|
    waiting.scheduler.ingestAt (timestamp 53) #[{
      sourceEventId := none
      variant := .signalWorkflow { name := "finish-update-child" }
    }]
  let updateCompleted ← runOk
    "retained descendant did not finish its lineage" resumed
  match updateCompleted.outcome with
  | .blocked => pure ()
  | _ => fail "retained Update completion closed the still-open root"
  let (scheduler, exits) := updateCompleted.scheduler.drainRetainedExits
  expect (exits.size == 1 && scheduler.retainedFibers.isEmpty &&
      scheduler.retainedRoots.isEmpty && scheduler.rootExit.isNone)
    "finished retained lineage leaked ownership or changed root liveness"
  let closing ← getOk "final root signal was rejected" <|
    scheduler.ingestAt (timestamp 54) #[{
      sourceEventId := none
      variant := .signalWorkflow { name := "finish-root" }
    }]
  let completed ← runOk "open root did not complete after Update" closing
  expectCompleted completed "root" "root after retained Update"

private def testTypedRejections : IO Unit := do
  let operationSeq := seq 70
  let duplicateWait : Program := .spawn
    (.timer operationSeq (fun _ => .complete "child"))
    (fun _ => .timer operationSeq (fun _ => .complete "root"))
  expectError
    ((Scheduler.create duplicateWait : Scheduler Program String).run driver)
    (.duplicateWaitRegistration (.operation .timer operationSeq))
    "duplicate wait registration"

  let timerRoot : Program := .timer operationSeq (fun _ =>
    .quiesce (.complete "timer"))
  let timerBlocked ← runOk "timer wait failed" (Scheduler.create timerRoot)
  let firedJob : Activation.Job := {
    sourceEventId := none
    variant := .resolveTimer { seq := operationSeq, resolution := .fired }
  }
  let fired ← getOk "timer resolution failed" <|
    timerBlocked.scheduler.ingestAt (timestamp 60) #[firedJob]
  expectError
    (fired.ingestAt (timestamp 60) #[firedJob])
    (.duplicateResolution operationSeq .timerFired)
    "duplicate operation resolution"
  expectError
    (fired.ingestAt (timestamp 60) #[{
      sourceEventId := none
      variant := .resolveTimer { seq := operationSeq, resolution := .canceled }
    }])
    (.conflictingResolution operationSeq .timerFired .timerCanceled)
    "conflicting operation resolution"

  let unknownSeq := seq 99
  expectError
    ((Scheduler.create (.complete "unused") : Scheduler Program String).ingestAt
      (timestamp 61) #[{
        sourceEventId := none
        variant := .resolveTimer { seq := unknownSeq, resolution := .fired }
      }])
    (.unknownOperationResolution unknownSeq .timerFired)
    "unknown operation resolution"

  expectError
    ((Scheduler.create (.complete "unused") : Scheduler Program String).ingestAt
      (timestamp 62) #[
        {
          sourceEventId := some (eventId 2)
          variant := .signalWorkflow { name := "go" }
        },
        {
          sourceEventId := some (eventId 1)
          variant := .signalWorkflow { name := "go" }
        }
      ])
    .unorderedActivationJobs
    "unordered activation jobs"

  expectError
    ((Scheduler.create .spin : Scheduler Program String).run driver
      { maxSteps := 4 })
    (.stepLimitExceeded 4)
    "non-yielding activation stall"

def run : IO Unit := do
  testFifoFibersAndJoin
  testObservationDoesNotYield
  testDeterministicRandomSteps
  testActivationRandomSeedReplacement
  testAtomicFifoState
  testStateAcrossBlockedRun
  testSignalBuffering
  testActivationBoundaryParksInitialRoot
  testActivationBoundaryLaneOrder
  testPreReadyRootFollowsTimerWake
  testPriorRetainedHandlerLineageRunsFirst
  testPrioritizedHandlerCanYield
  testPrioritizedHandlerChildCanYield
  testGlobalOperationAllocation
  testExactOperationRouting
  testChildPhasesShareSequence
  testAllocatedChildCanAwaitBothPhases
  testChildResultCanPrecedeStart
  testChildCanonicalResolutionKinds
  testChildUnsuccessfulStartRetiresResult
  testMalformedChildResolutions
  testNexusPhasesShareSequence
  testNexusCanonicalResolutionKinds
  testNexusFailedStartRetiresResult
  testMalformedNexusResolutions
  testResolutionBeforeAwait
  testQuiescenceAndCancellation
  testRootClosureAbandonsRetainedFiber
  testRootClosureClearsRetainedWaits
  testRetainedStructuredConcurrencyWhileRootOpen
  testTypedRejections
  IO.println "Temporal Workflow scheduler tests passed"

end Temporal.Test.WorkflowScheduler

def main : IO Unit :=
  Temporal.Test.WorkflowScheduler.run
