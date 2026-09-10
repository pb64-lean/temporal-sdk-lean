module

public import Temporal.Proto.WorkerWire

public section

/-!
# Workflow Task history normalization

A non-sticky Worker receives the complete Event History ending at the exact
`WORKFLOW_TASK_STARTED` event represented by the poll response. A sticky
Worker receives only the events after its retained open Workflow Task. This
module validates both forms and partitions them into physical Workflow Task
frames. In a complete History, frame zero contains the Workflow start preamble
through the first Workflow Task start. Every later frame, including the first
frame of a sticky delta, contains the preceding Workflow Task outcome, the
command and external events that followed it, and the next scheduled/started
preamble.

These frames are a structural representation, not replay activations. Frames
ending at or before `previous_started_event_id` carry a physical-frontier hint,
but a later logical pass must still fold failed, timed-out, and replay-empty
attempts before Workflow code is run. The frame ending at `started_event_id` is
the current physical task.
-/

namespace Temporal.Workflow.History

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev WireHistory := _root_.temporal.api.history.v1.History
abbrev EventType := _root_.temporal.api.enums.v1.EventType
abbrev WorkflowTask :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse

/-- One physical Workflow Task boundary in a normalized History slice. -/
structure Frame where
  /-- Events after the preceding frame's Started event through this Started. -/
  events : Array Event
  scheduledEventId : Int64
  startedEventId : Int64
  /-- This physical start is at or before the poll's previous-start frontier. -/
  replay : Bool
deriving Inhabited

/-- A validated History slice ending at one open, current Workflow Task. -/
structure Timeline where
  private mk ::
  frames : Array Frame
  /-- The physical start frontier through which activations must be replayed. -/
  previousStartedEventId : Int64
  currentStartedEventId : Int64

/--
The exact open Workflow Task boundary retained with a cached Workflow
execution. The private constructor ensures sticky deltas can only be based on
a boundary derived from a validated timeline.
-/
structure Continuation where
  private mk ::
  scheduledEventId : Int64
  startedEventId : Int64
  lastEventId : Int64
deriving BEq, Repr

/-- Derive the cache boundary represented by a validated open timeline. -/
def Timeline.continuation? (timeline : Timeline) : Option Continuation := do
  let frame ← timeline.frames.back?
  let last ← frame.events.back?
  if frame.startedEventId == timeline.currentStartedEventId &&
      last.event_id == frame.startedEventId &&
      last.event_type == Temporal.Proto.eventWorkflowTaskStarted then
    some (.mk frame.scheduledEventId frame.startedEventId last.event_id)
  else
    none

/--
A validated direct-query snapshot. Unlike a normal poll, the snapshot has no
open current Workflow Task: every successfully completed activation is replay
history and `previousStartedEventId` names the latest such activation.
-/
structure QuerySnapshot where
  events : Array Event
  previousStartedEventId : Int64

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
  | incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      (eventId : Int64) (eventType : Int32)
  | querySnapshotNotStable
  | historyNotClosed
  | eventsAfterWorkflowExecutionEnd (eventId : Int64)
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

private def isWorkflowTaskOutcome (eventType : EventType) : Bool :=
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

/--
Validate and partition the partial History carried by a sticky poll. The
retained continuation supplies the open Workflow Task immediately before the
delta. Its successful completion must be the first new event. Later failed or
timed-out physical attempts and any intervening committed activations are
checked against the poll response's exact previous-start frontier.
-/
def normalizeIncremental
    (task : WorkflowTask) (continuation : Continuation) :
    Except Error Timeline := do
  let some history := task.history
    | throw .missingHistory
  if history.events.isEmpty then
    throw .emptyHistory
  if task.started_event_id <= 0 ||
      task.previous_started_event_id < continuation.startedEventId ||
      task.started_event_id <= task.previous_started_event_id then
    throw (.invalidReplayFrontier task.previous_started_event_id
      task.started_event_id)
  let some first := history.events[0]?
    | throw .emptyHistory
  unless first.event_type == Temporal.Proto.eventWorkflowTaskCompleted do
    throw (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      first.event_id first.event_type.toInt32)
  let cursor ← consumeAll task.previous_started_event_id task.started_event_id
    (continuation.lastEventId + 1) {
      boundary := .started continuation.startedEventId
      lastStartedEventId := some continuation.startedEventId
    } history.events.toList
  match cursor.boundary, cursor.lastStartedEventId with
  | .started openEventId, some lastStartedEventId =>
      unless openEventId == task.started_event_id &&
          lastStartedEventId == task.started_event_id &&
          cursor.sawCurrent do
        throw .historyDoesNotEndAtCurrentWorkflowTask
  | _, _ => throw .historyDoesNotEndAtCurrentWorkflowTask
  let actualPreviousStartedEventId :=
    if cursor.frames.size < 2 then
      continuation.startedEventId
    else
      cursor.frames[cursor.frames.size - 2]!.startedEventId
  unless actualPreviousStartedEventId == task.previous_started_event_id do
    throw (.previousStartedEventMismatch task.previous_started_event_id
      actualPreviousStartedEventId)
  pure {
    frames := cursor.frames
    previousStartedEventId := task.previous_started_event_id
    currentStartedEventId := task.started_event_id
  }

private def isFinalWorkflowEvent (eventType : EventType) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
    eventType == Temporal.Proto.eventWorkflowExecutionFailed ||
    eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
    eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
    eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
    eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew

private structure QueryCursor where
  boundary : Boundary := .idle
  lastCompletedStartedEventId : Option Int64 := none
  terminalEventId : Option Int64 := none

private def consumeQueryEvent
    (cursor : QueryCursor) (event : Event) : Except Error QueryCursor := do
  if let some terminalEventId := cursor.terminalEventId then
    throw (.eventsAfterWorkflowExecutionEnd terminalEventId)
  if isFinalWorkflowEvent event.event_type then
    pure { cursor with boundary := .idle, terminalEventId := some event.event_id }
  else if event.event_type == Temporal.Proto.eventWorkflowTaskScheduled then
    match cursor.boundary with
    | .idle => pure { cursor with boundary := .scheduled event.event_id }
    | .scheduled _ => throw (.duplicateWorkflowTaskSchedule event.event_id)
    | .started _ => throw (.eventInsideOpenWorkflowTask event.event_id)
  else if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
    match cursor.boundary with
    | .scheduled _ => pure { cursor with boundary := .started event.event_id }
    | .idle | .started _ =>
        throw (.workflowTaskStartedWithoutSchedule event.event_id)
  else if isWorkflowTaskOutcome event.event_type then
    match cursor.boundary with
    | .started startedEventId =>
        pure {
          cursor with
          boundary := .idle
          lastCompletedStartedEventId :=
            if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
              some startedEventId
            else
              cursor.lastCompletedStartedEventId
        }
    | .idle | .scheduled _ =>
        throw (.workflowTaskOutcomeWithoutStart event.event_id)
  else
    match cursor.boundary with
    | .started _ => throw (.eventInsideOpenWorkflowTask event.event_id)
    | .idle | .scheduled _ => pure cursor

private partial def consumeQueryEvents
    (expectedEventId : Int64) (cursor : QueryCursor) :
    List Event → Except Error QueryCursor
  | [] => pure cursor
  | event :: rest => do
      unless event.event_id == expectedEventId do
        throw (.noncontiguousEventId expectedEventId event.event_id)
      let cursor ← consumeQueryEvent cursor event
      consumeQueryEvents (expectedEventId + 1) cursor rest

private def normalizeSnapshotEvents
    (events : Array Event) : Except Error QueryCursor := do
  if events.isEmpty then
    throw .emptyHistory
  consumeQueryEvents 1 {} events.toList

/--
Validate the full-history shape carried by a direct legacy Query poll. Temporal
sets `started_event_id` to zero because no Workflow Task lease is open. Running
executions are quiescent; closed executions may end from an idle, scheduled, or
started physical-task state. In every case the previous-start frontier names
the latest successfully completed Workflow Task, not a failed physical attempt.
-/
def normalizeQuerySnapshot (task : WorkflowTask) : Except Error QuerySnapshot := do
  let some history := task.history
    | throw .missingHistory
  unless task.started_event_id == 0 && task.previous_started_event_id >= 0 do
    throw (.invalidReplayFrontier task.previous_started_event_id
      task.started_event_id)
  let cursor ← normalizeSnapshotEvents history.events
  if cursor.terminalEventId.isNone then
    match cursor.boundary with
    | .idle => pure ()
    | .scheduled _ | .started _ => throw .querySnapshotNotStable
  let actual := cursor.lastCompletedStartedEventId.getD 0
  unless actual == task.previous_started_event_id do
    throw (.previousStartedEventMismatch task.previous_started_event_id actual)
  pure {
    events := history.events
    previousStartedEventId := task.previous_started_event_id
  }

/--
Validate the optional History suffix carried by a direct legacy Query routed
to a cached execution. Temporal may omit History entirely when the cache is at
the exact requested frontier. When a suffix is present, it begins immediately
after the retained open Workflow Task, settles that task successfully, and
ends at a stable query snapshot rather than a newly opened Workflow Task.
-/
def normalizeIncrementalQuerySnapshot
    (task : WorkflowTask) (continuation : Continuation) :
    Except Error QuerySnapshot := do
  unless task.started_event_id == 0 &&
      task.previous_started_event_id >= continuation.startedEventId do
    throw (.invalidReplayFrontier task.previous_started_event_id
      task.started_event_id)
  let events := task.history.map (·.events) |>.getD #[]
  if events.isEmpty then
    unless task.previous_started_event_id == continuation.startedEventId do
      throw (.previousStartedEventMismatch task.previous_started_event_id
        continuation.startedEventId)
    return {
      events
      previousStartedEventId := task.previous_started_event_id
    }
  let some first := events[0]?
    | throw .emptyHistory
  unless first.event_type == Temporal.Proto.eventWorkflowTaskCompleted do
    throw (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion
      first.event_id first.event_type.toInt32)
  let cursor ← consumeQueryEvents (continuation.lastEventId + 1) {
    boundary := .started continuation.startedEventId
  } events.toList
  if cursor.terminalEventId.isNone then
    match cursor.boundary with
    | .idle => pure ()
    | .scheduled _ | .started _ => throw .querySnapshotNotStable
  let actual := cursor.lastCompletedStartedEventId.getD 0
  unless actual == task.previous_started_event_id do
    throw (.previousStartedEventMismatch task.previous_started_event_id actual)
  pure {
    events
    previousStartedEventId := task.previous_started_event_id
  }

/--
Validate the structural boundaries of one complete closed History and derive
the final successfully completed Workflow Task frontier. Exact current
execution identity lives outside the History message; an offline replayer also
supplies the Workflow type and checks it against the start event.
-/
def normalizeClosed (history : WireHistory) : Except Error QuerySnapshot := do
  let cursor ← normalizeSnapshotEvents history.events
  unless cursor.terminalEventId.isSome do
    throw .historyNotClosed
  pure {
    events := history.events
    previousStartedEventId := cursor.lastCompletedStartedEventId.getD 0
  }

end Temporal.Workflow.History
