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
    (seconds : Int64 := 1_700_000_000) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 123 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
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
  let events := #[scheduled 6 3, started 7 6]
  let chunk : Chunk := {
    events
    ending := .workflowTask 7
    replayActivation := true
  }
  let activation ← match build "default" (task events) chunk
      #[signalJob 6, signalJob 7] with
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
  expectEq activation.metadata.historyLength 2
    "full History length was not recorded"
  expectEq activation.metadata.replaying true
    "logical replay flag was not copied"
  expectEq activation.metadata.timestamp.seconds 1_700_000_000
    "host-independent Workflow time changed"
  let queryActivation ← match buildQuerySnapshot "default" (task events)
      chunk #[] with
    | .ok activation => pure activation
    | .error error => fail s!"valid Query activation failed: {repr error}"
  expectEq queryActivation.metadata.workflowTaskQueue "workflow-queue"
    "Query activation lost the Workflow Task Queue"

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
  testBoundaryValidation
  IO.println "Temporal Workflow activation construction tests passed"

end Temporal.Test.ActivationBuilder

def main : IO Unit :=
  Temporal.Test.ActivationBuilder.run
