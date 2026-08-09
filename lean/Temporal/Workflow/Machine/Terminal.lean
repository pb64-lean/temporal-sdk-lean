import Temporal.Proto.Wire
import Temporal.Workflow.Command

/-!
# Terminal Workflow state machine

A Workflow may close itself with exactly one terminal command: completion,
failure, cancellation, or Continue-As-New.  The command is part of the
activation's effective command sequence and therefore must be its final
element.  During replay, its family and originating Workflow Task completion
must agree with the recorded close event.

Timeout and termination are different: the service may close a Workflow
without a language command.  Those events still close this machine, but carry
no `workflow_task_completed_event_id` to match.
-/

namespace Temporal.Workflow.Machine.Terminal

open Temporal.Workflow.Command

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent

/-- Terminal families which may be requested by Workflow code. -/
inductive LanguageFamily where
  | complete
  | fail
  | cancel
  | continueAsNew
deriving BEq, DecidableEq, Repr

/-- Every way in which a Workflow execution can become closed. -/
inductive CloseFamily where
  | completed
  | failed
  | canceled
  | continuedAsNew
  | timedOut
  | terminated
deriving BEq, DecidableEq, Repr

def LanguageFamily.closeFamily : LanguageFamily → CloseFamily
  | .complete => .completed
  | .fail => .failed
  | .cancel => .canceled
  | .continueAsNew => .continuedAsNew

/--
A terminal intent retains its exact command attributes while restricting the
vocabulary to the four language-originated close operations.
-/
inductive TerminalIntent where
  | complete (attributes : CompleteWorkflowAttributes)
  | fail (attributes : FailWorkflowAttributes)
  | cancel (attributes : CancelWorkflowAttributes)
  | continueAsNew (attributes : ContinueAsNewAttributes)

def TerminalIntent.family : TerminalIntent → LanguageFamily
  | .complete _ => .complete
  | .fail _ => .fail
  | .cancel _ => .cancel
  | .continueAsNew _ => .continueAsNew

/-- Project a general Workflow command into the terminal command vocabulary. -/
def TerminalIntent.ofCommand? : Intent → Option TerminalIntent
  | .completeWorkflow attributes => some (.complete attributes)
  | .failWorkflow attributes => some (.fail attributes)
  | .cancelWorkflow attributes => some (.cancel attributes)
  | .continueAsNew attributes => some (.continueAsNew attributes)
  | _ => none

/-- The single terminal intent selected by one effective command sequence. -/
structure Pending where
  commandIndex : Nat
  intent : TerminalIntent

/-- Durable evidence that this Workflow execution has closed. -/
structure Close where
  family : CloseFamily
  eventId : Int64
deriving BEq, DecidableEq, Repr

/-- State before, after selecting, and after recording a terminal operation. -/
inductive State where
  | open
  | pending (value : Pending)
  | closed (value : Close)

inductive Outcome where
  | open
  | closed (value : Close)
deriving BEq, DecidableEq, Repr

inductive Error where
  | duplicateTerminalIntent
      (firstCommandIndex duplicateCommandIndex : Nat)
  | commandAfterTerminal
      (terminalCommandIndex commandIndex : Nat)
  | malformedRecordedTerminal
      (eventId : Int64) (family : CloseFamily)
  | unexpectedRecordedTerminal
      (eventId : Int64) (actual : CloseFamily)
  | terminalFamilyMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : CloseFamily)
  | workflowTaskCompletionMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : Int64)
  | duplicateRecordedTerminal
      (firstEventId duplicateEventId : Int64)
  | missingRecordedTerminal
      (commandIndex : Nat) (expected : CloseFamily)
deriving BEq, DecidableEq, Repr

private def prepareList
    (commandIndex : Nat) (pending : Option Pending) :
    List Intent → Except Error State
  | [] =>
      pure <| match pending with
        | none => .open
        | some value => .pending value
  | command :: rest =>
      match TerminalIntent.ofCommand? command, pending with
      | some _, some first =>
          throw (.duplicateTerminalIntent first.commandIndex commandIndex)
      | some intent, none =>
          prepareList (commandIndex + 1)
            (some {
              commandIndex := commandIndex
              intent := intent
            }) rest
      | none, some terminal =>
          throw (.commandAfterTerminal terminal.commandIndex commandIndex)
      | none, none =>
          prepareList (commandIndex + 1) none rest

/--
Validate the terminal portion of an effective command sequence.  The result is
open when there is no terminal intent, or pending on its sole final intent.
-/
def prepare (commands : Array Intent) : Except Error State :=
  prepareList 0 none commands.toList

private def eventFamily? (eventType : Int32) : Option CloseFamily :=
  if eventType == Temporal.Proto.eventWorkflowExecutionCompleted then
    some .completed
  else if eventType == Temporal.Proto.eventWorkflowExecutionFailed then
    some .failed
  else if eventType == Temporal.Proto.eventWorkflowExecutionCanceled then
    some .canceled
  else if eventType == Temporal.Proto.eventWorkflowExecutionContinuedAsNew then
    some .continuedAsNew
  else if eventType == Temporal.Proto.eventWorkflowExecutionTimedOut then
    some .timedOut
  else if eventType == Temporal.Proto.eventWorkflowExecutionTerminated then
    some .terminated
  else
    none

private def present (value : Option α) : Nat :=
  if value.isSome then 1 else 0

private def terminalAttributeCount (event : Event) : Nat :=
  present event.workflow_execution_completed_event_attributes +
  present event.workflow_execution_failed_event_attributes +
  present event.workflow_execution_canceled_event_attributes +
  present event.workflow_execution_continued_as_new_event_attributes +
  present event.workflow_execution_timed_out_event_attributes +
  present event.workflow_execution_terminated_event_attributes

private structure RecordedTerminal where
  family : CloseFamily
  eventId : Int64
  workflowTaskCompletedEventId : Option Int64

private def recordedTerminal?
    (event : Event) : Except Error (Option RecordedTerminal) := do
  let some family := eventFamily? event.event_type
    | pure none
  unless terminalAttributeCount event == 1 do
    throw (.malformedRecordedTerminal event.event_id family)
  let workflowTaskCompletedEventId ← match family with
    | .completed =>
        let some attributes :=
            event.workflow_execution_completed_event_attributes
          | throw (.malformedRecordedTerminal event.event_id family)
        pure (some attributes.workflow_task_completed_event_id)
    | .failed =>
        let some attributes := event.workflow_execution_failed_event_attributes
          | throw (.malformedRecordedTerminal event.event_id family)
        pure (some attributes.workflow_task_completed_event_id)
    | .canceled =>
        let some attributes :=
            event.workflow_execution_canceled_event_attributes
          | throw (.malformedRecordedTerminal event.event_id family)
        pure (some attributes.workflow_task_completed_event_id)
    | .continuedAsNew =>
        let some attributes :=
            event.workflow_execution_continued_as_new_event_attributes
          | throw (.malformedRecordedTerminal event.event_id family)
        pure (some attributes.workflow_task_completed_event_id)
    | .timedOut =>
        if event.workflow_execution_timed_out_event_attributes.isSome then
          pure none
        else
          throw (.malformedRecordedTerminal event.event_id family)
    | .terminated =>
        if event.workflow_execution_terminated_event_attributes.isSome then
          pure none
        else
          throw (.malformedRecordedTerminal event.event_id family)
  pure (some {
    family := family
    eventId := event.event_id
    workflowTaskCompletedEventId := workflowTaskCompletedEventId
  })

/-- Apply one History Event, ignoring events unrelated to Workflow closure. -/
def applyEvent
    (workflowTaskCompletedEventId : Int64)
    (state : State) (event : Event) : Except Error State := do
  let some recorded ← recordedTerminal? event
    | pure state
  match state with
  | .closed first =>
      throw (.duplicateRecordedTerminal first.eventId recorded.eventId)
  | .open =>
      match recorded.family with
      | .timedOut | .terminated =>
          pure (.closed {
            family := recorded.family
            eventId := recorded.eventId
          })
      | _ =>
          throw (.unexpectedRecordedTerminal recorded.eventId recorded.family)
  | .pending pending =>
      let expected := pending.intent.family.closeFamily
      unless expected == recorded.family do
        throw (.terminalFamilyMismatch recorded.eventId pending.commandIndex
          expected recorded.family)
      let some actualWorkflowTaskCompletedEventId :=
          recorded.workflowTaskCompletedEventId
        | throw (.malformedRecordedTerminal recorded.eventId recorded.family)
      unless actualWorkflowTaskCompletedEventId ==
          workflowTaskCompletedEventId do
        throw (.workflowTaskCompletionMismatch recorded.eventId
          pending.commandIndex workflowTaskCompletedEventId
          actualWorkflowTaskCompletedEventId)
      pure (.closed {
        family := recorded.family
        eventId := recorded.eventId
      })

/-- Require every language terminal intent to have reached its recorded event. -/
def finish : State → Except Error Outcome
  | .open => pure .open
  | .closed value => pure (.closed value)
  | .pending pending =>
      throw (.missingRecordedTerminal pending.commandIndex
        pending.intent.family.closeFamily)

/--
Validate terminal command order and replay all closure events following the
specified Workflow Task completion.
-/
def replay
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error Outcome := do
  let initial ← prepare commands
  let final ← events.foldlM
    (applyEvent workflowTaskCompletedEventId) initial
  finish final

end Temporal.Workflow.Machine.Terminal
