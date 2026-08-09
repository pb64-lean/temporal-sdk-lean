import Temporal.Workflow.History

namespace Temporal.Test.History

open Temporal.Workflow.History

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

private def expectError
    (result : Except Error Timeline)
    (predicate : Error → Bool)
    (detail : String) : IO Unit :=
  match result with
  | .error error => expect (predicate error) detail
  | .ok _ => fail detail

private def testSingleCurrentFrame : IO Unit := do
  let timeline ← match normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted
    ] 0 3) with
    | .ok timeline => pure timeline
    | .error error => fail s!"single frame was rejected: {repr error}"
  expect (timeline.frames.size == 1) "single frame count changed"
  let frame := timeline.frames[0]!
  expect (!frame.replay) "current frame was classified as replay"
  expect (frame.scheduledEventId == 2 && frame.startedEventId == 3)
    "single frame boundary changed"
  expect (frame.events.map (·.event_id) == #[1, 2, 3])
    "single frame lost its start preamble"

private def testReplayFrontierAndSegments : IO Unit := do
  let timeline ← match normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      event 5 Temporal.Proto.eventActivityTaskScheduled,
      event 6 Temporal.Proto.eventActivityTaskCompleted,
      event 7 Temporal.Proto.eventWorkflowTaskScheduled,
      event 8 Temporal.Proto.eventWorkflowTaskStarted
    ] 3 8) with
    | .ok timeline => pure timeline
    | .error error => fail s!"replay frontier was rejected: {repr error}"
  expect (timeline.frames.size == 2) "replay frame count changed"
  let replay := timeline.frames[0]!
  let current := timeline.frames[1]!
  expect replay.replay "historical frame was not replay"
  expect (!current.replay) "current frame was replay"
  expect (current.events.map (·.event_id) == #[4, 5, 6, 7, 8])
    "current frame did not retain prior outcome and intervening events"

private def testEmptyPhysicalFrameIsRetained : IO Unit := do
  let timeline ← match normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      event 5 Temporal.Proto.eventWorkflowTaskScheduled,
      event 6 Temporal.Proto.eventWorkflowTaskStarted,
      event 7 Temporal.Proto.eventWorkflowTaskCompleted,
      event 8 Temporal.Proto.eventWorkflowExecutionSignaled,
      event 9 Temporal.Proto.eventWorkflowTaskScheduled,
      event 10 Temporal.Proto.eventWorkflowTaskStarted
    ] 6 10) with
    | .ok timeline => pure timeline
    | .error error => fail s!"empty physical frame was rejected: {repr error}"
  expect (timeline.frames.size == 3) "empty physical frame was collapsed early"
  expect (timeline.frames[1]!.events.map (·.event_id) == #[4, 5, 6])
    "empty physical frame boundaries changed"
  expect (timeline.frames[2]!.events.map (·.event_id) == #[7, 8, 9, 10])
    "logical work after an empty frame was misplaced"

private def testMalformedHistoriesFailClosed : IO Unit := do
  expectError (normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 3 Temporal.Proto.eventWorkflowTaskScheduled,
      event 4 Temporal.Proto.eventWorkflowTaskStarted
    ] 0 4))
    (fun | .noncontiguousEventId 2 3 => true | _ => false)
    "noncontiguous history was accepted"
  expectError (normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskStarted
    ] 0 2))
    (fun | .workflowTaskStartedWithoutSchedule 2 => true | _ => false)
    "unscheduled Workflow Task start was accepted"
  expectError (normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowExecutionSignaled
    ] 0 3))
    (fun | .eventInsideOpenWorkflowTask 4 => true | _ => false)
    "event after the current Workflow Task start was accepted"
  expectError (normalize (task #[
      event 1 Temporal.Proto.eventWorkflowExecutionStarted,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      event 5 Temporal.Proto.eventWorkflowTaskScheduled,
      event 6 Temporal.Proto.eventWorkflowTaskStarted
    ] 2 6))
    (fun | .unexpectedStartedEvent 3 2 6 => true | _ => false)
    "unrepresented replay frontier was accepted"

def run : IO Unit := do
  testSingleCurrentFrame
  testReplayFrontierAndSegments
  testEmptyPhysicalFrameIsRetained
  testMalformedHistoriesFailClosed
  IO.println "Temporal Workflow history normalization tests passed"

end Temporal.Test.History

def main : IO Unit :=
  Temporal.Test.History.run
