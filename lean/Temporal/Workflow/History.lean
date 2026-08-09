import Temporal.Proto.WorkerWire

/-!
# Workflow Task history normalization

A non-sticky Worker receives the complete Event History ending at the exact
`WORKFLOW_TASK_STARTED` event represented by the poll response.  This module
validates that boundary and partitions the history into physical Workflow Task
frames.  Frame zero contains the Workflow start preamble through the first
Workflow Task start.  Every later frame contains the preceding Workflow Task
outcome, the command and external events that followed it, and the next
scheduled/started preamble.

These frames are a structural representation, not replay activations. Frames
ending at or before `previous_started_event_id` carry a physical-frontier hint,
but a later logical pass must still fold failed, timed-out, and replay-empty
attempts before Workflow code is run. The frame ending at `started_event_id` is
the current physical task.
-/

namespace Temporal.Workflow.History

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev WorkflowTask :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse

/-- One physical Workflow Task boundary in a complete Event History. -/
structure Frame where
  /-- Events after the preceding frame's Started event through this Started. -/
  events : Array Event
  scheduledEventId : Int64
  startedEventId : Int64
  /-- This physical start is at or before the poll's previous-start frontier. -/
  replay : Bool
deriving Inhabited

/-- A validated non-sticky history ending at one open, current Workflow Task. -/
structure Timeline where
  frames : Array Frame
  previousStartedEventId : Int64
  currentStartedEventId : Int64

inductive Error where
  | missingHistory
  | emptyHistory
  | invalidReplayFrontier
      (previousStartedEventId currentStartedEventId : Int64)
  | noncontiguousEventId (expected actual : Int64)
  | duplicateWorkflowTaskSchedule (eventId : Int64)
  | workflowTaskStartedWithoutSchedule (eventId : Int64)
  | workflowTaskOutcomeWithoutStart (eventId : Int64)
  | eventInsideOpenWorkflowTask (eventId : Int64)
  | unexpectedStartedEvent
      (eventId previousStartedEventId currentStartedEventId : Int64)
  | duplicateCurrentWorkflowTask (eventId : Int64)
  | historyDoesNotEndAtCurrentWorkflowTask
  | previousStartedEventMismatch (expected actual : Int64)
deriving BEq, DecidableEq, Repr

private inductive Boundary where
  /-- No Workflow Task is open; ordinary history events may appear. -/
  | idle
  | scheduled (eventId : Int64)
  | started (eventId : Int64)
deriving Repr

private structure Cursor where
  boundary : Boundary := .idle
  segment : Array Event := #[]
  frames : Array Frame := #[]
  lastStartedEventId : Option Int64 := none
  sawCurrent : Bool := false

private def isWorkflowTaskOutcome (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowTaskCompleted ||
    eventType == Temporal.Proto.eventWorkflowTaskFailed ||
    eventType == Temporal.Proto.eventWorkflowTaskTimedOut

private def consume
    (previousStartedEventId currentStartedEventId : Int64)
    (cursor : Cursor) (event : Event) : Except Error Cursor := do
  let segment := cursor.segment.push event
  if event.event_type == Temporal.Proto.eventWorkflowTaskScheduled then
    match cursor.boundary with
    | .idle =>
        pure { cursor with
          boundary := .scheduled event.event_id
          segment
        }
    | .scheduled _ =>
        throw (.duplicateWorkflowTaskSchedule event.event_id)
    | .started _ =>
        throw (.eventInsideOpenWorkflowTask event.event_id)
  else if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
    match cursor.boundary with
    | .scheduled scheduledEventId =>
        let replay := event.event_id <= previousStartedEventId
        unless replay || event.event_id == currentStartedEventId do
          throw (.unexpectedStartedEvent event.event_id
            previousStartedEventId currentStartedEventId)
        if !replay && cursor.sawCurrent then
          throw (.duplicateCurrentWorkflowTask event.event_id)
        pure {
          boundary := .started event.event_id
          segment := #[]
          frames := cursor.frames.push {
            events := segment
            scheduledEventId
            startedEventId := event.event_id
            replay
          }
          lastStartedEventId := some event.event_id
          sawCurrent := cursor.sawCurrent || !replay
        }
    | .idle | .started _ =>
        throw (.workflowTaskStartedWithoutSchedule event.event_id)
  else if isWorkflowTaskOutcome event.event_type then
    match cursor.boundary with
    | .started _ =>
        pure { cursor with boundary := .idle, segment }
    | .idle | .scheduled _ =>
        throw (.workflowTaskOutcomeWithoutStart event.event_id)
  else
    match cursor.boundary with
    | .started _ => throw (.eventInsideOpenWorkflowTask event.event_id)
    | .idle | .scheduled _ => pure { cursor with segment }

private partial def consumeAll
    (previousStartedEventId currentStartedEventId expectedEventId : Int64)
    (cursor : Cursor) : List Event → Except Error Cursor
  | [] => pure cursor
  | event :: rest => do
      unless event.event_id == expectedEventId do
        throw (.noncontiguousEventId expectedEventId event.event_id)
      let next ← consume previousStartedEventId currentStartedEventId
        cursor event
      consumeAll previousStartedEventId currentStartedEventId
        (expectedEventId + 1) next rest

/--
Validate and partition the complete non-sticky history carried by one poll.
The result always has a final non-replay frame whose Started event equals the
poll response's `started_event_id`.
-/
def normalize (task : WorkflowTask) : Except Error Timeline := do
  let some history := task.history
    | throw .missingHistory
  if history.events.isEmpty then
    throw .emptyHistory
  if task.started_event_id <= 0 ||
      task.previous_started_event_id < 0 ||
      task.started_event_id <= task.previous_started_event_id then
    throw (.invalidReplayFrontier task.previous_started_event_id
      task.started_event_id)
  let cursor ← consumeAll task.previous_started_event_id task.started_event_id
    1 {} history.events.toList
  match cursor.boundary, cursor.lastStartedEventId with
  | .started openEventId, some lastStartedEventId =>
      unless openEventId == task.started_event_id &&
          lastStartedEventId == task.started_event_id &&
          cursor.sawCurrent do
        throw .historyDoesNotEndAtCurrentWorkflowTask
  | _, _ => throw .historyDoesNotEndAtCurrentWorkflowTask
  if task.previous_started_event_id == 0 then
    unless cursor.frames.size == 1 do
      let actual :=
        if cursor.frames.size < 2 then 0
        else cursor.frames[cursor.frames.size - 2]!.startedEventId
      throw (.previousStartedEventMismatch 0 actual)
  else
    let actual :=
      if cursor.frames.size < 2 then 0
      else cursor.frames[cursor.frames.size - 2]!.startedEventId
    unless actual == task.previous_started_event_id do
      throw (.previousStartedEventMismatch
        task.previous_started_event_id actual)
  pure {
    frames := cursor.frames
    previousStartedEventId := task.previous_started_event_id
    currentStartedEventId := task.started_event_id
  }

end Temporal.Workflow.History
