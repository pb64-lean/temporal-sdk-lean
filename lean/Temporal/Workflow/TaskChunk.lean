import Temporal.Workflow.History

/-!
# Logical Workflow Task chunks

The service records physical Workflow Task attempts, but replay operates on
logical tasks. A failed or timed-out attempt did not commit any Commands and
therefore cannot end a replay activation. Likewise, a run of completed tasks
which recorded no command event can be folded together while replaying. The
open task at the end of a poll is never dropped: it is the point at which new
Commands may be emitted.

Each chunk contains events strictly after the preceding logical boundary and
through its own boundary. Consequently, command events at the beginning of a
chunk validate the completion produced at the preceding boundary, while
external events in that chunk become jobs for the activation at its end.
-/

namespace Temporal.Workflow.TaskChunk

open Temporal.Workflow.History

inductive Ending where
  | workflowTask (startedEventId : Int64)
  | workflowExecution (eventId : Int64)
deriving BEq, DecidableEq, Inhabited, Repr

structure Chunk where
  events : Array Event
  ending : Ending
  /-- Whether the activation at this boundary has already run successfully. -/
  replayActivation : Bool
deriving Inhabited

inductive Error where
  | incompleteSequence (firstEventId lastEventId : Int64)
  | eventsAfterWorkflowExecutionEnd (eventId : Int64)
deriving BEq, DecidableEq, Repr

private def isCommandEvent (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventActivityTaskScheduled ||
    eventType == Temporal.Proto.eventActivityTaskCancelRequested ||
    eventType == Temporal.Proto.eventMarkerRecorded ||
    eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventStartChildWorkflowExecutionInitiated ||
    eventType == Temporal.Proto.eventTimerCanceled ||
    eventType == Temporal.Proto.eventTimerStarted ||
    eventType == Temporal.Proto.eventUpsertWorkflowSearchAttributes ||
    eventType == Temporal.Proto.eventWorkflowPropertiesModified ||
    eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
    eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
    eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew ||
    eventType == Temporal.Proto.eventWorkflowExecutionFailed

private def isFinalWorkflowEvent (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionCompleted ||
    eventType == Temporal.Proto.eventWorkflowExecutionFailed ||
    eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
    eventType == Temporal.Proto.eventWorkflowExecutionCanceled ||
    eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
    eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew

private def isAbruptWorkflowEnd (eventType : Int32) : Bool :=
  eventType == Temporal.Proto.eventWorkflowExecutionTimedOut ||
    eventType == Temporal.Proto.eventWorkflowExecutionTerminated ||
    eventType == Temporal.Proto.eventWorkflowExecutionCanceled

private inductive Boundary where
  | complete (index : Nat) (ending : Ending)
  | incomplete

/--
Find the next logical boundary. Looking beyond a Started event is essential:
its immediately following outcome determines whether that attempt committed,
failed, timed out, or was only an empty replay heartbeat.
-/
private def findBoundary (events : List Event) : Boundary :=
  let rec loop
      (index : Nat)
      (sawCommand sawCommandOrStart : Bool) : List Event → Boundary
    | [] => .incomplete
    | event :: rest =>
        let sawCommand := sawCommand || isCommandEvent event.event_type
        let sawCommandOrStart := sawCommandOrStart || sawCommand ||
          event.event_type == Temporal.Proto.eventWorkflowExecutionStarted
        if isFinalWorkflowEvent event.event_type then
          .complete index (.workflowExecution event.event_id)
        else if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
          match rest with
          | outcome :: afterOutcome =>
              if outcome.event_type == Temporal.Proto.eventWorkflowTaskFailed ||
                  outcome.event_type == Temporal.Proto.eventWorkflowTaskTimedOut ||
                  isAbruptWorkflowEnd outcome.event_type then
                loop (index + 1) sawCommand sawCommandOrStart rest
              else if outcome.event_type ==
                  Temporal.Proto.eventWorkflowTaskCompleted then
                match afterOutcome with
                | next :: _ =>
                    if !sawCommand && next.event_type ==
                        Temporal.Proto.eventWorkflowTaskScheduled then
                      loop (index + 1) sawCommand sawCommandOrStart rest
                    else
                      .complete index (.workflowTask event.event_id)
                | [] =>
                    if sawCommandOrStart then
                      .complete index (.workflowTask event.event_id)
                    else
                      .incomplete
              else if sawCommandOrStart then
                .complete index (.workflowTask event.event_id)
              else
                loop (index + 1) sawCommand sawCommandOrStart rest
          | [] =>
              if sawCommandOrStart then
                .complete index (.workflowTask event.event_id)
              else
                .incomplete
        else
          loop (index + 1) sawCommand sawCommandOrStart rest
  loop 0 false false events

private def endingForOpenTail (events : List Event) : Except Error Ending := do
  let some first := events.head?
    | throw (.incompleteSequence 0 0)
  let some last := events.getLast?
    | throw (.incompleteSequence 0 0)
  unless last.event_type == Temporal.Proto.eventWorkflowTaskStarted do
    throw (.incompleteSequence first.event_id last.event_id)
  pure (.workflowTask last.event_id)

private def makeChunk
    (replayThroughStartedEventId : Int64)
    (events : List Event) (ending : Ending) : Chunk :=
  let replayActivation := match ending with
    | .workflowTask startedEventId =>
        startedEventId <= replayThroughStartedEventId
    | .workflowExecution _ => true
  { events := events.toArray, ending, replayActivation }

private partial def chunkList
    (replayThroughStartedEventId : Int64)
    (events : List Event) : Except Error (List Chunk) := do
  if events.isEmpty then
    pure []
  else
    match findBoundary events with
    | .complete index ending =>
        let (chunkEvents, suffix) := events.splitAt (index + 1)
        let chunk := makeChunk replayThroughStartedEventId chunkEvents ending
        match ending with
        | .workflowExecution eventId =>
            unless suffix.isEmpty do
              throw (.eventsAfterWorkflowExecutionEnd eventId)
            pure [chunk]
        | .workflowTask _ =>
            pure (chunk :: (← chunkList replayThroughStartedEventId suffix))
    | .incomplete =>
        let ending ← endingForOpenTail events
        pure [makeChunk replayThroughStartedEventId events ending]

/--
Chunk a complete history. `replayThroughStartedEventId` is the poll response's
physical previous-start frontier. Failed and timed-out physical attempts have
already been folded before this value classifies logical activation endings.
A zero value therefore marks every open Workflow Task activation as new.
-/
def chunkHistory
    (events : Array Event)
    (replayThroughStartedEventId : Int64) : Except Error (Array Chunk) := do
  pure (← chunkList replayThroughStartedEventId events.toList).toArray

/-- Build logical chunks from a previously validated physical timeline. -/
def fromTimeline (timeline : Timeline) : Except Error (Array Chunk) := do
  let events := timeline.frames.foldl
    (fun accumulated frame => accumulated ++ frame.events) #[]
  chunkHistory events timeline.previousStartedEventId

end Temporal.Workflow.TaskChunk
