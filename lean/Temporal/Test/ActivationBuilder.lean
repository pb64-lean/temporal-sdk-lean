import Temporal.Workflow.ActivationBuilder

namespace Temporal.Test.ActivationBuilder

open Temporal.Workflow.Activation
open Temporal.Workflow.ActivationBuilder
open Temporal.Workflow.TaskChunk

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def scheduled (eventId : Int64) (attempt : Int32 := 1) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt })
}

private def started
    (eventId scheduledEventId : Int64)
    (seconds : Int64 := 1_700_000_000)
    (historySizeBytes : Int64 := 0)
    (continueAsNewSuggested : Bool := false)
    (suggestContinueAsNewReasons : Array SuggestContinueAsNewReason := #[])
    (targetWorkerDeploymentVersionChanged : Bool := false) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 123 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
    history_size_bytes := historySizeBytes
    suggest_continue_as_new := continueAsNewSuggested
    suggest_continue_as_new_reasons := suggestContinueAsNewReasons
    target_worker_deployment_version_changed :=
      targetWorkerDeploymentVersionChanged
  })
}

private def task (events : Array Event) : WorkflowTask := {
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "BuilderWorkflow" }
  workflow_execution_task_queue := some {
    name := "workflow-queue"
    kind := Temporal.Proto.taskQueueKindNormal
  }
  history := some { events }
}

private def signalJob (source : Int64) : Job := {
  sourceEventId := EventId.ofInt64? source
  variant := .signalWorkflow { name := "ready" }
}

private def testMetadataComesFromHistory : IO Unit := do
  let reasons : Array SuggestContinueAsNewReason := #[
    .SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE,
    .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_HISTORY_EVENTS,
    .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES,
    .«Unknown.Value» 9001
  ]
  let events := #[
    scheduled 6 3,
    started 7 6
      (historySizeBytes := 123_456)
      (continueAsNewSuggested := true)
      (suggestContinueAsNewReasons := reasons)
      (targetWorkerDeploymentVersionChanged := true)
  ]
  let chunk : Chunk := {
    events
    ending := .workflowTask 7
    replayActivation := true
  }
  let activation ← match build "default" (task events) chunk
      #[signalJob 6, signalJob 7]
      (absoluteHistoryLength := some 999) with
    | .ok activation => pure activation
    | .error error => fail s!"valid activation failed: {repr error}"
  expectEq activation.metadata.temporalNamespace "default"
    "namespace was not copied"
  expectEq activation.metadata.workflowId "workflow-1"
    "Workflow ID was not copied"
  expectEq activation.metadata.runId "run-1" "run ID was not copied"
  expectEq activation.metadata.workflowType "BuilderWorkflow"
    "Workflow type was not copied"
  expectEq activation.metadata.workflowTaskQueue "workflow-queue"
    "Workflow Task Queue was not copied"
  expectEq activation.metadata.workflowTaskAttempt 3
    "historical Workflow Task attempt was not used"
  expectEq activation.metadata.historyLength 7
    "History length did not use the boundary Started Event ID"
  expectEq activation.metadata.historySizeBytes 123_456
    "History size advisory was not copied"
  expectEq activation.metadata.continueAsNewSuggested true
    "Continue-As-New suggestion was not copied"
  expectEq activation.metadata.suggestContinueAsNewReasons reasons
    "Continue-As-New reasons were not copied"
  expectEq activation.metadata.targetWorkerDeploymentVersionChanged true
    "target deployment change advisory was not copied"
  expectEq activation.metadata.replaying true
    "logical replay flag was not copied"
  expectEq activation.metadata.timestamp.seconds 1_700_000_000
    "host-independent Workflow time changed"

  let context := activation.metadata.workflowContext
  expectEq context.temporalNamespace "default"
    "Workflow context lost its namespace"
  expectEq context.workflowId "workflow-1"
    "Workflow context lost its Workflow ID"
  expectEq context.runId "run-1" "Workflow context lost its Run ID"
  expectEq context.workflowType "BuilderWorkflow"
    "Workflow context lost its Workflow type"
  expectEq context.taskQueue "workflow-queue"
    "Workflow context lost its Task Queue"
  expectEq context.isReplaying true
    "Workflow context lost its replay diagnostic"
  expectEq context.historyLength 7
    "Workflow context changed the boundary History length"
  expectEq context.historySizeBytes 123_456
    "Workflow context changed the History size advisory"
  expectEq context.continueAsNewSuggested true
    "Workflow context changed the Continue-As-New suggestion"
  expectEq context.suggestContinueAsNewReasons reasons
    "Workflow context changed the Continue-As-New reasons"
  expectEq context.targetWorkerDeploymentVersionChanged true
    "Workflow context changed the target deployment advisory"
  expectEq context.suggestContinueAsNewReasons[3]!.toInt32 9001
    "Workflow context changed the unknown suggestion reason"

  let queryReasons : Array SuggestContinueAsNewReason := #[
    .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES,
    .«Unknown.Value» 9002
  ]
  let queryEvents := events ++ #[
    scheduled 8 4,
    started 9 8 1_700_000_100
      (historySizeBytes := 654_321)
      (continueAsNewSuggested := false)
      (suggestContinueAsNewReasons := queryReasons)
  ]
  let queryActivation ← match buildQuerySnapshot "default" (task queryEvents)
      chunk #[] (some 31) with
    | .ok activation => pure activation
    | .error error => fail s!"valid Query activation failed: {repr error}"
  let queryContext := queryActivation.metadata.workflowContext
  expectEq queryActivation.metadata.workflowTaskStartedEventId none
    "Query activation acquired an open Workflow Task boundary"
  expectEq queryContext.taskQueue "workflow-queue"
    "Query context lost the Workflow Task Queue"
  expectEq queryContext.isReplaying true
    "Query context lost its replay classification"
  expectEq queryContext.historyLength 31
    "Query context ignored its final snapshot History length"
  expectEq queryActivation.metadata.workflowTaskAttempt 4
    "Query context lost the latest physical Workflow Task attempt"
  expectEq queryActivation.metadata.timestamp.seconds 1_700_000_100
    "Query context lost the latest physical Workflow Task time"
  expectEq queryContext.historySizeBytes 654_321
    "Query context lost the latest physical Started-event History size"
  expectEq queryContext.continueAsNewSuggested false
    "Query context lost the latest physical Continue-As-New suggestion"
  expectEq queryContext.suggestContinueAsNewReasons queryReasons
    "Query context lost the latest physical Continue-As-New reasons"
  expectEq queryContext.targetWorkerDeploymentVersionChanged false
    "Query context lost the latest physical target deployment advisory"

private def testNegativeHistorySizeClampsToZero : IO Unit := do
  let events := #[
    scheduled 2,
    started 3 2 (historySizeBytes := -1)
  ]
  let activation ← match build "default" (task events) {
      events
      ending := .workflowTask 3
      replayActivation := false
    } #[] with
    | .ok activation => pure activation
    | .error error =>
        fail s!"negative advisory History size failed activation: {repr error}"
  expectEq activation.metadata.historySizeBytes 0
    "negative advisory History size did not clamp to zero"
  expectEq activation.metadata.workflowContext.historySizeBytes 0
    "Workflow context changed the clamped History size"

private def expectError
    (actual : Except Temporal.Workflow.ActivationBuilder.Error
      WorkflowActivation)
    (expected : Temporal.Workflow.ActivationBuilder.Error)
    (detail : String) : IO Unit :=
  match actual with
  | .error error => expectEq error expected detail
  | .ok _ => fail s!"{detail}: invalid activation was accepted"

private def testBoundaryValidation : IO Unit := do
  let events := #[scheduled 2, started 3 2]
  expectError (build "default" (task events) {
      events
      ending := .workflowExecution 4
      replayActivation := true
    } #[]) (.terminalChunk 4) "terminal chunk"
  expectError (build "default" (task events) {
      events := #[scheduled 2]
      ending := .workflowTask 3
      replayActivation := false
    } #[]) (.missingStartedEvent 3) "missing Started event"
  let badTimestamp := { started 3 2 with event_time := none }
  expectError (build "default" (task #[scheduled 2, badTimestamp]) {
      events := #[scheduled 2, badTimestamp]
      ending := .workflowTask 3
      replayActivation := false
    } #[]) (.invalidStartedTimestamp 3) "missing Workflow timestamp"
  expectError (build "default" (task events) {
      events
      ending := .workflowTask 3
      replayActivation := false
    } #[signalJob 3, signalJob 2]) .unorderedJobs
      "out-of-order machine jobs"
  expectError (build "default" (task events) {
      events
      ending := .workflowTask 3
      replayActivation := false
    } #[signalJob 4]) (.jobOutsideChunk 4)
      "job from another logical chunk"

def run : IO Unit := do
  testMetadataComesFromHistory
  testNegativeHistorySizeClampsToZero
  testBoundaryValidation
  IO.println "Temporal Workflow activation construction tests passed"

end Temporal.Test.ActivationBuilder

def main : IO Unit :=
  Temporal.Test.ActivationBuilder.run
