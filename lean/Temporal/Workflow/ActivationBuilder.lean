module

public import Temporal.Workflow.Activation
public import Temporal.Workflow.History
public import Temporal.Workflow.TaskChunk

public section

/-!
# Workflow activation construction

This module is the validated boundary from one logical Workflow Task chunk to
the language-neutral activation envelope. Operation machines provide their
jobs separately; construction preserves that event order and never consults
the host clock.
-/

namespace Temporal.Workflow.ActivationBuilder

open Temporal.Workflow.Activation
open Temporal.Workflow.TaskChunk

abbrev WorkflowTask := Temporal.Workflow.History.WorkflowTask
abbrev Event := Temporal.Workflow.History.Event

inductive IdentityField where
  | temporalNamespace
  | workflowId
  | runId
  | workflowType
deriving BEq, DecidableEq, Repr

inductive Error where
  | terminalChunk (eventId : Int64)
  | missingIdentity (field : IdentityField)
  | missingHistory
  | missingStartedEvent (eventId : Int64)
  | malformedStartedEvent (eventId : Int64)
  | missingScheduledEvent (eventId : Int64)
  | malformedScheduledEvent (eventId : Int64)
  | invalidStartedTimestamp (eventId : Int64)
  | jobOutsideChunk (eventId : Int64)
  | unorderedJobs
deriving BEq, DecidableEq, Repr

private def requireIdentity
    (field : IdentityField) (value : String) : Except Error String := do
  if value.isEmpty then throw (.missingIdentity field)
  pure value

private def findEvent? (eventId : Int64) (events : Array Event) : Option Event :=
  events.find? (fun event => event.event_id == eventId)

private def latestStartedEventId? (events : Array Event) : Option Int64 :=
  events.foldl (fun latest event =>
    if event.event_type == Temporal.Proto.eventWorkflowTaskStarted then
      some event.event_id
    else
      latest) none

private def outsideJobEventId?
    (events : Array Event) (jobs : Array Job) : Option Int64 :=
  jobs.findSome? fun job =>
    match job.sourceEventId with
    | none => none
    | some eventId =>
        let value := eventId.toInt64
        if (findEvent? value events).isSome then none else some value

private structure Boundary where
  startedEventId : EventId
  timestamp : WorkflowTimestamp
  attempt : Nat
  historySizeBytes : UInt64
  continueAsNewSuggested : Bool
  suggestContinueAsNewReasons : Array SuggestContinueAsNewReason
  targetWorkerDeploymentVersionChanged : Bool

private def boundary (chunk : Chunk) : Except Error Boundary := do
  let startedEventIdValue ← match chunk.ending with
    | .workflowTask eventId => pure eventId
    | .workflowExecution eventId => throw (.terminalChunk eventId)
  let some startedEvent := findEvent? startedEventIdValue chunk.events
    | throw (.missingStartedEvent startedEventIdValue)
  unless startedEvent.event_type == Temporal.Proto.eventWorkflowTaskStarted do
    throw (.malformedStartedEvent startedEventIdValue)
  let some (.workflow_task_started_event_attributes startedAttributes) :=
      startedEvent.attributes
    | throw (.malformedStartedEvent startedEventIdValue)
  let some startedEventId := EventId.ofInt64? startedEventIdValue
    | throw (.malformedStartedEvent startedEventIdValue)
  let some timestampProto := startedEvent.event_time
    | throw (.invalidStartedTimestamp startedEventIdValue)
  let some timestamp := WorkflowTimestamp.ofProto? timestampProto
    | throw (.invalidStartedTimestamp startedEventIdValue)
  let scheduledEventId := startedAttributes.scheduled_event_id
  let some scheduledEvent := findEvent? scheduledEventId chunk.events
    | throw (.missingScheduledEvent scheduledEventId)
  unless scheduledEvent.event_type ==
      Temporal.Proto.eventWorkflowTaskScheduled do
    throw (.malformedScheduledEvent scheduledEventId)
  let some (.workflow_task_scheduled_event_attributes scheduledAttributes) :=
      scheduledEvent.attributes
    | throw (.malformedScheduledEvent scheduledEventId)
  let attempt := scheduledAttributes.attempt.toNatClampNeg
  pure {
    startedEventId
    timestamp
    attempt := if attempt == 0 then 1 else attempt
    -- Match SDK Core's defensive projection of this advisory signed wire
    -- field: malformed negative values become zero instead of failing replay.
    historySizeBytes := UInt64.ofNat
      startedAttributes.history_size_bytes.toNatClampNeg
    continueAsNewSuggested := startedAttributes.suggest_continue_as_new
    suggestContinueAsNewReasons :=
      startedAttributes.suggest_continue_as_new_reasons
    targetWorkerDeploymentVersionChanged :=
      startedAttributes.target_worker_deployment_version_changed
  }

/--
Build one activation from validated poll identity and logical boundary. History
length is the current chunk's positive Workflow Task Started Event ID, matching
SDK Core's most-recently-processed-event definition during both live execution
and full replay. `absoluteHistoryLength` is a source-compatibility parameter;
the canonical boundary remains authoritative and the value cannot override it.
-/
def build
    (temporalNamespace : String)
    (task : WorkflowTask)
    (chunk : Chunk)
    (jobs : Array Job)
    (sideEffects : Array SideEffectMarker := #[])
    (patches : Array PatchMarker := #[])
    (mutableSideEffects : Array MutableSideEffectMarker := #[])
    (absoluteHistoryLength : Option Nat := none) :
    Except Error WorkflowActivation := do
  let _compatibilityHistoryLength := absoluteHistoryLength
  let temporalNamespace ← requireIdentity .temporalNamespace temporalNamespace
  let some execution := task.workflow_execution
    | throw (.missingIdentity .workflowId)
  let workflowId ← requireIdentity .workflowId execution.workflow_id
  let runId ← requireIdentity .runId execution.run_id
  let some workflowTypeProto := task.workflow_type
    | throw (.missingIdentity .workflowType)
  let workflowType ← requireIdentity .workflowType workflowTypeProto.name
  unless task.history.isSome do
    throw .missingHistory
  let boundary ← boundary chunk
  if let some eventId := outsideJobEventId? chunk.events jobs then
    throw (.jobOutsideChunk eventId)
  let metadata : Metadata := {
    temporalNamespace
    workflowId
    runId
    workflowType
    workflowTaskQueue :=
      task.workflow_execution_task_queue.map (fun queue => queue.name) |>.getD ""
    workflowTaskStartedEventId := some boundary.startedEventId
    timestamp := boundary.timestamp
    replaying := chunk.replayActivation
    workflowTaskAttempt := boundary.attempt
    historyLength := boundary.startedEventId.toInt64.toNatClampNeg
    historySizeBytes := boundary.historySizeBytes
    continueAsNewSuggested := boundary.continueAsNewSuggested
    suggestContinueAsNewReasons := boundary.suggestContinueAsNewReasons
    targetWorkerDeploymentVersionChanged :=
      boundary.targetWorkerDeploymentVersionChanged
  }
  match WorkflowActivation.create? metadata jobs sideEffects patches
      mutableSideEffects with
  | some activation => pure activation
  | none => throw .unorderedJobs

/--
Build the isolated ancillary activation used after a direct-query snapshot has
been completely replayed. Its deterministic time and advisory metadata come
from the latest physical Workflow Task Started event available in the snapshot,
including a failed or timed-out attempt, but it deliberately owns no Workflow
Task Started Event ID.
-/
def buildQuerySnapshot
    (temporalNamespace : String)
    (task : WorkflowTask)
    (lastReplayChunk : Chunk)
    (jobs : Array Job)
    (absoluteHistoryLength : Option Nat := none) :
    Except Error WorkflowActivation := do
  let temporalNamespace ← requireIdentity .temporalNamespace temporalNamespace
  let some execution := task.workflow_execution
    | throw (.missingIdentity .workflowId)
  let workflowId ← requireIdentity .workflowId execution.workflow_id
  let runId ← requireIdentity .runId execution.run_id
  let some workflowTypeProto := task.workflow_type
    | throw (.missingIdentity .workflowType)
  let workflowType ← requireIdentity .workflowType workflowTypeProto.name
  let historyLength ← match absoluteHistoryLength, task.history with
    | some length, _ => pure length
    | none, some history => pure history.events.size
    | none, none => throw .missingHistory
  let replayBoundary ← boundary lastReplayChunk
  -- Failed and timed-out physical attempts do not create language activations,
  -- but SDK Core still refreshes Workflow Task Started metadata while applying
  -- their History events. Prefer that latest physical boundary when present.
  let metadataBoundary ← match task.history with
    | none => pure replayBoundary
    | some history =>
        match latestStartedEventId? history.events with
        | none => pure replayBoundary
        | some startedEventId => boundary {
            events := history.events
            ending := .workflowTask startedEventId
            replayActivation := true
          }
  if let some eventId := jobs.findSome? (fun job =>
      job.sourceEventId.map (·.toInt64)) then
    throw (.jobOutsideChunk eventId)
  let metadata : Metadata := {
    temporalNamespace
    workflowId
    runId
    workflowType
    workflowTaskQueue :=
      task.workflow_execution_task_queue.map (fun queue => queue.name) |>.getD ""
    workflowTaskStartedEventId := none
    timestamp := metadataBoundary.timestamp
    -- An all-Query activation evaluates its Query job against the immutable
    -- replay snapshot, so its metadata remains in replay mode.
    replaying := true
    workflowTaskAttempt := metadataBoundary.attempt
    historyLength
    historySizeBytes := metadataBoundary.historySizeBytes
    continueAsNewSuggested := metadataBoundary.continueAsNewSuggested
    suggestContinueAsNewReasons := metadataBoundary.suggestContinueAsNewReasons
    targetWorkerDeploymentVersionChanged :=
      metadataBoundary.targetWorkerDeploymentVersionChanged
  }
  match WorkflowActivation.create? metadata jobs with
  | some activation => pure activation
  | none => throw .unorderedJobs

end Temporal.Workflow.ActivationBuilder
