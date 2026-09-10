module

public import Temporal.Workflow.Replay
public import Temporal.Workflow.SdkMetadata
public import Temporal.Workflow.SemanticHistory
public import Temporal.Workflow.TaskChunk

public section

/-!
# Scripted command-replay harness

This compatibility harness runs structural validation, logical Workflow Task
chunking, and ordered command matching against a callback that returns raw
command intents. It is useful for focused matcher tests and intentionally does
not model operation machines or deterministic Workflow execution. Production
saved-history replay uses `Engine.replayClosed` or
`Engine.replayClosedProto`, which run the complete live execution path.
-/

namespace Temporal.Workflow.Replayer

open Temporal.Workflow.Command
open Temporal.Workflow.History
open Temporal.Workflow.TaskChunk

inductive Mode where
  /-- A saved history must end in a terminal Workflow event. -/
  | closed
  /-- A poll history ends at one open current Workflow Task. -/
  | currentTask (previousStartedEventId : Int64)
deriving BEq, DecidableEq, Repr

structure Frontend (State : Type) where
  initial : State
  activate : State → Chunk → Except String (State × Array Intent)

inductive Error where
  | semanticHistory (error : SemanticHistory.Error)
  | taskChunk (error : TaskChunk.Error)
  | commandReplay (error : Replay.Error)
  | sdkMetadata (error : SdkMetadata.Error)
  | noncontiguousEventId (expected actual : Int64)
  | missingWorkflowTaskCompletion (chunkFirstEventId : Int64)
  | frontendFailure (startedEventId : Int64) (detail : String)
  | historyStillOpen (startedEventId : Int64)
  | historyAlreadyClosed (eventId : Int64)
  | invalidOpenFrontier (previousStartedEventId currentStartedEventId : Int64)
deriving BEq, DecidableEq, Repr

structure Result (State : Type) where
  finalState : State
  activationCount : Nat
  matchedCommands : Array Replay.Match
  outgoingCommands : Array Intent

private partial def validateContiguousFrom
    (expected : Int64) : List Event → Except Error Unit
  | [] => pure ()
  | event :: rest => do
      unless event.event_id == expected do
        throw (.noncontiguousEventId expected event.event_id)
      validateContiguousFrom (expected + 1) rest

private def firstEventId (chunk : Chunk) : Int64 :=
  chunk.events[0]?.map (·.event_id) |>.getD 0

private def firstWorkflowTaskCompletedId? (chunk : Chunk) : Option Int64 :=
  chunk.events.findSome? fun event =>
    if event.event_type == Temporal.Proto.eventWorkflowTaskCompleted then
      some event.event_id
    else
      none

private structure Cursor (State : Type) where
  state : State
  pendingCommands : Option (Array Intent) := none
  activationCount : Nat := 0
  matchedCommands : Array Replay.Match := #[]
  terminalEventId : Option Int64 := none
  sdkMetadata : SdkMetadata.Ledger := SdkMetadata.Ledger.empty
  patchUpsertsEnabled : Bool := false
  updateLedger : Replay.UpdateLedger := {}

private def matchPending
    (cursor : Cursor State) (chunk : Chunk) : Except Error (Cursor State) := do
  let patchUpsertsAlreadyEnabled := cursor.patchUpsertsEnabled
  let idAndTypeChecksAlreadyEnabled :=
    cursor.sdkMetadata.hasCoreFlag SdkMetadata.coreIdAndTypeChecks
  let sdkMetadata ← match cursor.sdkMetadata.observeEvents chunk.events with
    | .ok ledger => pure ledger
    | .error error => throw (.sdkMetadata error)
  let patchUpsertsEnabled := cursor.patchUpsertsEnabled ||
    sdkMetadata.hasCoreFlag SdkMetadata.corePatchUpsert
  let cursor := { cursor with sdkMetadata, patchUpsertsEnabled }
  let some commands := cursor.pendingCommands
    | pure cursor
  let some completedEventId := firstWorkflowTaskCompletedId? chunk
    | if commands.isEmpty &&
          chunk.events.all (fun event =>
            (Replay.kindOfEvent? event.event_type.toInt32).isNone) then
        pure { cursor with pendingCommands := none }
      else
        throw (.missingWorkflowTaskCompletion (firstEventId chunk))
  let replayMatch ← match Replay.matchRecordedCommandsWithLedger
      cursor.updateLedger commands completedEventId chunk.events
      patchUpsertsAlreadyEnabled #[] idAndTypeChecksAlreadyEnabled with
    | .ok result => pure result
    | .error (.sdkMetadata error) => throw (.sdkMetadata error)
    | .error error => throw (.commandReplay error)
  pure {
    cursor with
    pendingCommands := none
    matchedCommands := cursor.matchedCommands ++ replayMatch.matched
    updateLedger := replayMatch.updateLedger
  }

private def applyChunk
    (frontend : Frontend State)
    (cursor : Cursor State) (chunk : Chunk) : Except Error (Cursor State) := do
  let cursor ← matchPending cursor chunk
  match chunk.ending with
  | .workflowExecution eventId =>
      pure { cursor with terminalEventId := some eventId }
  | .workflowTask startedEventId =>
      let (state, commands) ← match frontend.activate cursor.state chunk with
        | .ok result => pure result
        | .error detail => throw (.frontendFailure startedEventId detail)
      pure {
        cursor with
        state
        pendingCommands := some commands
        activationCount := cursor.activationCount + 1
      }

private def replayThrough : Mode → Int64
  | .closed => 9_223_372_036_854_775_807
  | .currentTask previousStartedEventId => previousStartedEventId

private structure PhysicalStartedFrontier where
  previous : Int64 := 0
  current : Int64 := 0

private def physicalStartedFrontier
    (events : Array Event) : PhysicalStartedFrontier :=
  events.foldl (fun frontier event =>
    if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
      { previous := frontier.current, current := event.event_id }
    else
      frontier) {}

/--
Logical chunking deliberately hides failed and timed-out physical attempts.
The poll frontier is nevertheless a physical Started Event ID, so validate it
against the two latest physical starts before relying on the logical
boundaries.
-/
private def validatePhysicalOpenFrontier
    (events : Array Event) (previousStartedEventId currentStartedEventId : Int64) :
    Except Error Unit := do
  let frontier := physicalStartedFrontier events
  unless frontier.previous == previousStartedEventId &&
      frontier.current == currentStartedEventId do
    throw (.invalidOpenFrontier previousStartedEventId currentStartedEventId)

private def validateCurrentBoundaries
    (previousStartedEventId : Int64) : List Chunk → Except Error Int64
  | [] => throw (.historyStillOpen 0)
  | [current] =>
      match current.ending with
      | .workflowExecution eventId => throw (.historyAlreadyClosed eventId)
      | .workflowTask startedEventId => do
          unless startedEventId > previousStartedEventId &&
              !current.replayActivation do
            throw (Error.invalidOpenFrontier
              previousStartedEventId startedEventId)
          pure startedEventId
  | replay :: rest => do
      match replay.ending with
      | .workflowExecution eventId => throw (.historyAlreadyClosed eventId)
      | .workflowTask startedEventId =>
          unless startedEventId <= previousStartedEventId &&
              replay.replayActivation do
            throw (.invalidOpenFrontier previousStartedEventId startedEventId)
      validateCurrentBoundaries previousStartedEventId rest

/-- Run the scripted matcher against one decoded History without an RPC. -/
def run
    (frontend : Frontend State)
    (events : Array Event)
    (mode : Mode := .closed) : Except Error (Result State) := do
  match SdkMetadata.validateEvents events with
  | .ok () => pure ()
  | .error error => throw (.sdkMetadata error)
  match SemanticHistory.validateEvents events with
  | .ok () => pure ()
  | .error error => throw (.semanticHistory error)
  validateContiguousFrom 1 events.toList
  let chunks ← match TaskChunk.chunkHistory events (replayThrough mode) with
    | .ok chunks => pure chunks
    | .error error => throw (.taskChunk error)
  if let .currentTask previousStartedEventId := mode then
    let currentStartedEventId ←
      validateCurrentBoundaries previousStartedEventId chunks.toList
    validatePhysicalOpenFrontier events previousStartedEventId
      currentStartedEventId
  let cursor ← chunks.foldlM (applyChunk frontend) {
    state := frontend.initial
  }
  match mode, cursor.terminalEventId, cursor.pendingCommands with
  | .closed, some _, none => pure {
      finalState := cursor.state
      activationCount := cursor.activationCount
      matchedCommands := cursor.matchedCommands
      outgoingCommands := #[]
    }
  | .closed, some _, some commands =>
      let some missing := commands[0]?
        | pure {
            finalState := cursor.state
            activationCount := cursor.activationCount
            matchedCommands := cursor.matchedCommands
            outgoingCommands := #[]
          }
      throw (.commandReplay (.missingRecordedCommand 0
        (Replay.kindOfIntent missing)))
  | .closed, none, some _ =>
      let startedEventId := match chunks.back?.map (·.ending) with
        | some (.workflowTask eventId) => eventId
        | _ => 0
      throw (.historyStillOpen startedEventId)
  | .closed, none, none => throw (.historyStillOpen 0)
  | .currentTask previous, none, some commands =>
      let currentStartedEventId := match chunks.back?.map (·.ending) with
        | some (.workflowTask eventId) => eventId
        | _ => 0
      unless currentStartedEventId > previous do
        throw (.invalidOpenFrontier previous currentStartedEventId)
      pure {
        finalState := cursor.state
        activationCount := cursor.activationCount
        matchedCommands := cursor.matchedCommands
        outgoingCommands := commands
      }
  | .currentTask _, none, none => throw (.historyStillOpen 0)
  | .currentTask _, some eventId, _ => throw (.historyAlreadyClosed eventId)

end Temporal.Workflow.Replayer
