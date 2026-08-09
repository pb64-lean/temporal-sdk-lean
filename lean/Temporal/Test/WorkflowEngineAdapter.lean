import Temporal.Worker.WorkflowEngine

namespace Temporal.Test.WorkflowEngineAdapter

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) :
    History.Event := {
  event_id := eventId
  event_type := eventType
}

private def currentTask : History.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "AdapterWorkflow" }
  started_event_id := 3
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        attempt := 1
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def legacyTask : History.WorkflowTask := {
  currentTask with
  task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
  started_event_id := 0
  previous_started_event_id := 3
  query := some { query_type := "status" }
  poller_group_id := "poller-group-1"
  history := some { events :=
    (currentTask.history.map (·.events) |>.getD #[]).push {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
      })
    }
  }
}

private def payloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := ByteArray.mk #[value] }]
}

private def updateRequest (updateId : String) :
    _root_.temporal.api.update.v1.Request := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name := "set-status"
    args := some (payloads 0x31)
  }
  request_id := s!"{updateId}-request"
}

private def updateFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let mut update? : Option Activation.WorkflowUpdate := none
    for job in activation.jobs do
      match job.variant with
      | .updateWorkflow update => update? := some update
      | _ => pure ()
    let some update := update?
      | throw "Update activation omitted its protocol request"
    pure {
      state := ()
      store
      updateResults := #[
        { update, response := .accept },
        { update, response := .completeSuccess (payloads 0x42) }
      ]
    }
}

private def legacyFrontend
    (outcome : Activation.QueryOutcome) : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation =>
    if activation.metadata.replaying then
      pure { state := (), store }
    else
      pure {
        state := ()
        store
        queryResults := #[{ id := .legacy, outcome }]
      }
}

private def legacyErrorFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation =>
    if activation.metadata.replaying then
      pure { state := (), store }
    else
      throw "legacy query handler failed"
}

private def frontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => pure { state := (), store }
}

private def patchFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ =>
    match Machine.Store.emitImmediate store (.setPatchMarker {
        id := "adapter-patch"
        deprecated := false
      }) with
    | .error error => throw s!"patch command failed: {repr error}"
    | .ok store =>
      match Machine.Store.emitImmediate store (.setPatchMarker {
          id := "adapter-patch"
          deprecated := true
        }) with
      | .ok store => pure { state := (), store }
      | .error error => throw s!"duplicate patch command failed: {repr error}"
}

private def testSuccessfulAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  match ← installed.handle currentTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty do
        fail "empty Engine completion changed at the Worker seam"
  | .error _ => fail "valid Engine task failed"

private def testProtocolMessageAdaptation : IO Unit := do
  let request := updateRequest "update-1"
  let body ← match _root_.temporal.api.update.v1.Request.encode request with
    | .ok body => pure body
    | .error _ => fail "Update request did not encode"
  let task := {
    currentTask with
    messages := #[{
      id := "request-1"
      protocol_instance_id := "update-1"
      sequencing_id := some (.event_id 1)
      body := some {
        type_url := "type.googleapis.com/temporal.api.update.v1.Request"
        value := body
      }
    }]
  }
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := updateFrontend
  }
  match ← installed.handle task with
  | .error _ =>
      fail "valid Update task failed at the Worker adapter"
  | .ok reply =>
      let expectedIds := #["request-1/accept", "request-1/complete"]
      unless reply.messages.map (·.id) == expectedIds do
        fail "Engine protocol messages changed at the Worker seam"
      let commandMessageIds := reply.commands.map fun command =>
        match command.attributes with
        | some (.protocol_message_command_attributes attributes) =>
            attributes.message_id
        | _ => ""
      unless commandMessageIds == expectedIds do
        fail "Engine protocol commands changed at the Worker seam"
      unless reply.queryResults.isEmpty && reply.legacyQueryResult.isNone do
        fail "Update output leaked into query reply fields"

private def testPatchCapabilityAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := patchFrontend
  }
  match ← installed.handle currentTask with
  | .error _ => fail "valid patch task failed at the Worker adapter"
  | .ok reply =>
      unless reply.coreUsedFlags == #[2] && reply.commands.size == 2 do
        fail "patch deduplication, visibility, or Core flag changed at the Worker seam"

private def testTypedFailureAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let malformed := { currentTask with history := some { events := #[] } }
  match ← installed.handle malformed with
  | .error (.taskFailure failure) =>
      unless failure.kind == .malformedHistory &&
          failure.cause ==
            Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure do
        fail "Engine validation lost its typed Workflow Task classification"
  | .error _ => fail "Engine failure changed its Worker seam"
  | .ok _ => fail "malformed Engine task produced a completion"

private def testLegacyQueryAdaptation : IO Unit := do
  let answered := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.answered (payloads 0x41))
  }
  match ← answered.handle legacyTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty &&
          !reply.forceCreateNewWorkflowTask do
        fail "legacy query leaked into Workflow Task completion output"
      let some result := reply.legacyQueryResult
        | fail "answered legacy query omitted its direct-query result"
      unless result.result_type == Temporal.Proto.queryResultTypeAnswered &&
          (result.answer.bind (·.payloads[0]?) |>.map (·.data)) ==
            some (ByteArray.mk #[0x41]) do
        fail "answered legacy query changed at the Worker seam"
  | .error _ => fail "answered legacy query became a task failure"

  let failed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.failed {
      «message» := "query failed"
      failure_info := some (.application_failure_info {
        «type» := "QueryError"
        non_retryable := true
      })
    })
  }
  match ← failed.handle legacyTask with
  | .ok reply =>
      let some result := reply.legacyQueryResult
        | fail "failed legacy query omitted its direct-query result"
      let some failure := result.failure
        | fail "failed legacy query omitted its structured Failure"
      unless result.result_type == Temporal.Proto.queryResultTypeFailed &&
          result.error_message == "query failed" &&
          failure.«message» == "query failed" do
        fail "failed legacy query changed at the Worker seam"
  | .error _ => fail "failed query outcome became a Workflow Task failure"

  let errored := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyErrorFrontend
  }
  match ← errored.handle legacyTask with
  | .error (.taskFailure failure) =>
      unless failure.kind == .handler &&
          (failure.detail.splitOn "legacy query handler failed").length > 1 do
        fail "legacy Engine error lost its typed failure classification"
  | .error _ => fail "legacy Engine error changed its Worker failure seam"
  | .ok _ => fail "legacy Engine error produced a direct-query success"

def run : IO Unit := do
  testSuccessfulAdaptation
  testProtocolMessageAdaptation
  testPatchCapabilityAdaptation
  testTypedFailureAdaptation
  testLegacyQueryAdaptation
  IO.println "Temporal live Workflow Engine adapter tests passed"

end Temporal.Test.WorkflowEngineAdapter

def main : IO Unit :=
  Temporal.Test.WorkflowEngineAdapter.run
