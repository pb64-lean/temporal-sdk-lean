import Temporal.Workflow.TaskChunk

namespace Temporal.Test.TaskChunk

open Temporal.Workflow.History
open Temporal.Workflow.TaskChunk

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (id : Int64) (eventType : EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) : WorkflowTask := {
  task_token := ByteArray.mk #[1]
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def ids (chunk : Chunk) : Array Int64 :=
  chunk.events.map (·.event_id)

private partial def idRangeList (current last : Int64) : List Int64 :=
  if current > last then [] else current :: idRangeList (current + 1) last

private def idRange (first last : Int64) : Array Int64 :=
  (idRangeList first last).toArray

private def chunksForTask
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) : IO (Array Chunk) := do
  let timeline ← match normalize
      (task events previousStartedEventId currentStartedEventId) with
    | .ok timeline => pure timeline
    | .error error => fail s!"physical history rejected: {repr error}"
  match fromTimeline timeline with
  | .ok chunks => pure chunks
  | .error error => fail s!"logical history rejected: {repr error}"

private def testFailedAttemptIsFolded : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskCompleted,
    event 5 Temporal.Proto.eventTimerStarted,
    event 6 Temporal.Proto.eventTimerFired,
    event 7 Temporal.Proto.eventWorkflowTaskScheduled,
    event 8 Temporal.Proto.eventWorkflowTaskStarted,
    event 9 Temporal.Proto.eventWorkflowTaskFailed,
    event 10 Temporal.Proto.eventWorkflowTaskScheduled,
    event 11 Temporal.Proto.eventWorkflowTaskStarted
  ] 8 11
  expect (chunks.size == 2) "failed attempt created an activation"
  expect (ids chunks[0]! == idRange 1 3) "initial failed-attempt chunk changed"
  expect (ids chunks[1]! == idRange 4 11) "failed attempt was not folded"
  expect chunks[0]!.replayActivation "initial activation was not replay"
  expect (!chunks[1]!.replayActivation) "current activation became replay"

private def testFirstFailureThenCurrentRetry : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskFailed,
    event 5 Temporal.Proto.eventWorkflowTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowTaskStarted
  ] 3 6
  expect (chunks.size == 1)
    "the first failed attempt created a replay activation"
  expect (ids chunks[0]! == idRange 1 6)
    "the first failed attempt was not folded into its current retry"
  expect (chunks[0]!.ending == .workflowTask 6)
    "the retry did not become the logical activation boundary"
  expect (!chunks[0]!.replayActivation)
    "the current retry was marked as replay"

private def testCommittedCommandsThenFailedRetry : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskCompleted,
    event 5 Temporal.Proto.eventTimerStarted,
    event 6 Temporal.Proto.eventTimerFired,
    event 7 Temporal.Proto.eventWorkflowTaskScheduled,
    event 8 Temporal.Proto.eventWorkflowTaskStarted,
    event 9 Temporal.Proto.eventWorkflowTaskFailed,
    event 10 Temporal.Proto.eventWorkflowTaskScheduled,
    event 11 Temporal.Proto.eventWorkflowTaskStarted
  ] 8 11
  expect (chunks.size == 2)
    "a failed retry split the committed logical task"
  expect (ids chunks[0]! == idRange 1 3)
    "the committed task's activation boundary moved"
  expect (ids chunks[1]! == idRange 4 11)
    "command events or the failed retry escaped the current logical chunk"

private def testTimedOutAttemptKeepsBufferedEvents : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskCompleted,
    event 5 Temporal.Proto.eventActivityTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowExecutionSignaled,
    event 7 Temporal.Proto.eventWorkflowTaskScheduled,
    event 8 Temporal.Proto.eventWorkflowExecutionSignaled,
    event 9 Temporal.Proto.eventActivityTaskStarted,
    event 10 Temporal.Proto.eventActivityTaskCompleted,
    event 11 Temporal.Proto.eventWorkflowTaskStarted,
    event 12 Temporal.Proto.eventWorkflowTaskTimedOut,
    event 13 Temporal.Proto.eventWorkflowTaskScheduled,
    event 14 Temporal.Proto.eventWorkflowTaskStarted
  ] 11 14
  expect (chunks.size == 2) "timed-out attempt created an activation"
  expect (ids chunks[0]! == idRange 1 3) "timeout initial chunk changed"
  expect (ids chunks[1]! == idRange 4 14)
    "buffered events around timeout were lost"

private def testInitialFailedAttemptsInitializeOnce : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskFailed,
    event 5 Temporal.Proto.eventWorkflowTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowTaskStarted,
    event 7 Temporal.Proto.eventWorkflowTaskTimedOut,
    event 8 Temporal.Proto.eventWorkflowTaskScheduled,
    event 9 Temporal.Proto.eventWorkflowTaskStarted
  ] 6 9
  expect (chunks.size == 1) "initial failed attempts created replay activations"
  expect (ids chunks[0]! == idRange 1 9)
    "initial failed attempts did not carry into the current activation"
  expect (!chunks[0]!.replayActivation)
    "initialization after failed attempts was marked replay"

private def testManyFailedAttemptsInitializeOnce : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskFailed,
    event 5 Temporal.Proto.eventWorkflowTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowTaskStarted,
    event 7 Temporal.Proto.eventWorkflowTaskTimedOut,
    event 8 Temporal.Proto.eventWorkflowTaskScheduled,
    event 9 Temporal.Proto.eventWorkflowTaskStarted,
    event 10 Temporal.Proto.eventWorkflowTaskFailed,
    event 11 Temporal.Proto.eventWorkflowTaskScheduled,
    event 12 Temporal.Proto.eventWorkflowTaskStarted
  ] 9 12
  expect (chunks.size == 1)
    "multiple failed and timed-out attempts created logical activations"
  expect (ids chunks[0]! == idRange 1 12)
    "multiple failed attempts were not folded into the current activation"
  expect (!chunks[0]!.replayActivation)
    "the current activation after multiple failures became replay"

private def testEverySuccessfulTaskFormsBoundary : IO Unit := do
  let chunks ← match chunkHistory #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      event 5 Temporal.Proto.eventWorkflowTaskScheduled,
      event 6 Temporal.Proto.eventWorkflowTaskStarted,
      event 7 Temporal.Proto.eventWorkflowTaskCompleted,
      event 8 Temporal.Proto.eventTimerStarted,
      event 9 Temporal.Proto.eventWorkflowTaskScheduled,
      event 10 Temporal.Proto.eventWorkflowTaskStarted,
      event 11 Temporal.Proto.eventWorkflowTaskCompleted,
      event 12 Temporal.Proto.eventWorkflowTaskScheduled,
      event 13 Temporal.Proto.eventWorkflowTaskStarted,
      event 14 Temporal.Proto.eventWorkflowTaskCompleted,
      event 15 Temporal.Proto.eventWorkflowTaskScheduled,
      event 16 Temporal.Proto.eventWorkflowTaskStarted,
      event 17 Temporal.Proto.eventWorkflowTaskCompleted,
      event 18 Temporal.Proto.eventWorkflowTaskScheduled,
      event 19 Temporal.Proto.eventWorkflowTaskStarted,
      event 20 Temporal.Proto.eventWorkflowTaskCompleted,
      event 21 Temporal.Proto.eventTimerStarted,
      event 22 Temporal.Proto.eventWorkflowTaskScheduled,
      event 23 Temporal.Proto.eventWorkflowTaskStarted,
      event 24 Temporal.Proto.eventWorkflowTaskCompleted,
      event 25 Temporal.Proto.eventWorkflowExecutionSignaled,
      event 26 Temporal.Proto.eventWorkflowTaskScheduled,
      event 27 Temporal.Proto.eventWorkflowTaskStarted,
      event 28 Temporal.Proto.eventWorkflowTaskCompleted,
      event 29 Temporal.Proto.eventWorkflowExecutionCompleted
    ] 27 with
    | .ok chunks => pure chunks
    | .error error => fail s!"successful-task history rejected: {repr error}"
  expect (chunks.size == 9) "successful task boundary count changed"
  let expected : Array (Int64 × Int64) := #[(1, 3), (4, 6), (7, 10),
    (11, 13), (14, 16), (17, 19), (20, 23), (24, 27), (28, 29)]
  for index in [0:expected.size] do
    let (first, last) := expected[index]!
    expect (ids chunks[index]! == idRange first last)
      s!"successful task chunk {index} changed"

private def testOneEmptySuccessfulTaskFormsReplayActivation : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskCompleted,
    event 5 Temporal.Proto.eventWorkflowTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowTaskStarted
  ] 3 6
  expect (chunks.size == 2) "empty successful task was folded"
  expect (ids chunks[0]! == idRange 1 3)
    "empty successful task lost its activation boundary"
  expect (ids chunks[1]! == idRange 4 6)
    "open current task did not begin after the successful task"
  expect chunks[0]!.replayActivation
    "empty successful task was not replayed"
  expect (!chunks[1]!.replayActivation) "open current task became replay"

private def testRepeatedEmptySuccessfulTasksFormReplayActivations : IO Unit := do
  let chunks ← chunksForTask #[
    event 1 Temporal.Proto.eventWorkflowExecutionStarted,
    event 2 Temporal.Proto.eventWorkflowTaskScheduled,
    event 3 Temporal.Proto.eventWorkflowTaskStarted,
    event 4 Temporal.Proto.eventWorkflowTaskCompleted,
    event 5 Temporal.Proto.eventWorkflowTaskScheduled,
    event 6 Temporal.Proto.eventWorkflowTaskStarted,
    event 7 Temporal.Proto.eventWorkflowTaskCompleted,
    event 8 Temporal.Proto.eventWorkflowTaskScheduled,
    event 9 Temporal.Proto.eventWorkflowTaskStarted,
    event 10 Temporal.Proto.eventWorkflowTaskCompleted,
    event 11 Temporal.Proto.eventWorkflowTaskScheduled,
    event 12 Temporal.Proto.eventWorkflowTaskStarted
  ] 9 12
  expect (chunks.size == 4) "repeated empty successful tasks were folded"
  let expected : Array (Int64 × Int64) :=
    #[(1, 3), (4, 6), (7, 9), (10, 12)]
  for index in [0:expected.size] do
    let (first, last) := expected[index]!
    expect (ids chunks[index]! == idRange first last)
      s!"repeated empty task chunk {index} changed"
    expect (chunks[index]!.replayActivation == (index < 3))
      s!"repeated empty task replay ownership changed at chunk {index}"

private def testAbruptTerminalAfterFailedAttempt : IO Unit := do
  let chunks ← match chunkHistory #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowTaskFailed,
      event 5 Temporal.Proto.eventWorkflowExecutionTerminated
    ] 3 with
    | .ok chunks => pure chunks
    | .error error => fail s!"failed-attempt terminal history rejected: {repr error}"
  expect (chunks.size == 1)
    "an abruptly terminal failed attempt created an activation"
  expect (ids chunks[0]! == idRange 1 5)
    "the failed attempt was separated from its abrupt terminal event"
  expect (chunks[0]!.ending == .workflowExecution 5)
    "the abrupt terminal event was not the logical boundary"

def run : IO Unit := do
  testFailedAttemptIsFolded
  testFirstFailureThenCurrentRetry
  testCommittedCommandsThenFailedRetry
  testTimedOutAttemptKeepsBufferedEvents
  testInitialFailedAttemptsInitializeOnce
  testManyFailedAttemptsInitializeOnce
  testEverySuccessfulTaskFormsBoundary
  testOneEmptySuccessfulTaskFormsReplayActivation
  testRepeatedEmptySuccessfulTasksFormReplayActivations
  testAbruptTerminalAfterFailedAttempt
  IO.println "Temporal logical Workflow Task chunking tests passed"

end Temporal.Test.TaskChunk

def main : IO Unit :=
  Temporal.Test.TaskChunk.run
