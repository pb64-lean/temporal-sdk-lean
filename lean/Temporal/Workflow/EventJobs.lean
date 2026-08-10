import Temporal.Workflow.Activation
import Temporal.Workflow.History

/-!
# Direct History jobs

Some History Events address the Workflow itself rather than an operation
state machine. This module translates those events into the ordered jobs
consumed by the deterministic frontend. Activity, timer, child, and external
operation events are deliberately left to their owning machines.
-/

namespace Temporal.Workflow.EventJobs

open Temporal.Workflow.Activation

abbrev Event := Temporal.Workflow.History.Event

inductive EventKind where
  | workflowStarted
  | workflowSignaled
  | workflowCancelRequested
deriving BEq, DecidableEq, Repr

inductive Error where
  | invalidEventId (kind : EventKind) (value : Int64)
  | missingAttributes (kind : EventKind) (eventId : Int64)
  | invalidAttempt (eventId : Int64) (attempt : Int32)
deriving BEq, DecidableEq, Repr

private def sourceEventId
    (kind : EventKind) (event : Event) : Except Error EventId :=
  match EventId.ofInt64? event.event_id with
  | some eventId => pure eventId
  | none => throw (.invalidEventId kind event.event_id)

private def workflowStarted (event : Event) : Except Error Job := do
  let sourceEventId ← sourceEventId .workflowStarted event
  let some (.workflow_execution_started_event_attributes attributes) :=
      event.attributes
    | throw (.missingAttributes .workflowStarted event.event_id)
  unless attributes.attempt > 0 do
    throw (.invalidAttempt event.event_id attributes.attempt)
  pure {
    sourceEventId := some sourceEventId
    variant := .startWorkflow {
      arguments := attributes.input
      headers := attributes.header
      originalExecutionRunId := attributes.original_execution_run_id
      firstExecutionRunId := attributes.first_execution_run_id
      continuedExecutionRunId := attributes.continued_execution_run_id
      attempt := attributes.attempt.toNatClampNeg
      properties := {
        memo := attributes.memo
        retryPolicy := attributes.retry_policy
        searchAttributes := attributes.search_attributes
      }
    }
  }

private def workflowSignaled (event : Event) : Except Error Job := do
  let sourceEventId ← sourceEventId .workflowSignaled event
  let some (.workflow_execution_signaled_event_attributes attributes) :=
      event.attributes
    | throw (.missingAttributes .workflowSignaled event.event_id)
  pure {
    sourceEventId := some sourceEventId
    variant := .signalWorkflow {
      name := attributes.signal_name
      arguments := attributes.input
      headers := attributes.header
      identity := attributes.identity
      externalExecution := attributes.external_workflow_execution
    }
  }

private def workflowCancelRequested (event : Event) : Except Error Job := do
  let sourceEventId ← sourceEventId .workflowCancelRequested event
  let some (.workflow_execution_cancel_requested_event_attributes attributes) :=
      event.attributes
    | throw (.missingAttributes .workflowCancelRequested event.event_id)
  pure {
    sourceEventId := some sourceEventId
    variant := .cancelWorkflow {
      reason := attributes.cause
      identity := attributes.identity
      externalExecution := attributes.external_workflow_execution
    }
  }

/-- Translate one direct Workflow event, ignoring all machine-owned events. -/
def fromEvent (event : Event) : Except Error (Option Job) :=
  if event.event_type == Temporal.Proto.eventWorkflowExecutionStarted then
    some <$> workflowStarted event
  else if event.event_type == Temporal.Proto.eventWorkflowExecutionSignaled then
    some <$> workflowSignaled event
  else if event.event_type ==
      Temporal.Proto.eventWorkflowExecutionCancelRequested then
    some <$> workflowCancelRequested event
  else
    pure none

/-- Translate direct Workflow events without changing their History order. -/
def collect (events : Array Event) : Except Error (Array Job) := do
  events.foldlM (fun jobs event => do
    match ← fromEvent event with
    | some job => pure (jobs.push job)
    | none => pure jobs) #[]

end Temporal.Workflow.EventJobs
