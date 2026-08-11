import Temporal.Workflow.Command

namespace Temporal.Test.WorkflowCommand

open Temporal.Workflow.Command

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: invalid intent was accepted"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def attributeCount (command : WireCommand) : Nat :=
  if command.attributes.isSome then 1 else 0

private abbrev CommandType :=
  _root_.temporal.api.enums.v1.CommandType

private structure Case where
  label : String
  intent : Intent
  commandType : CommandType
  expected : ByteArray

private def cases : Array Case := #[
  {
    label := "schedule activity"
    intent := .scheduleActivity {
      activity_id := "a"
      activity_type := some { name := "A" }
    }
    commandType := Temporal.Proto.commandScheduleActivityTask
    expected := bytes #[
      0x08, 0x01,
      0x12, 0x08, 0x0a, 0x01, 0x61, 0x12, 0x03, 0x0a, 0x01, 0x41
    ]
  },
  {
    label := "request activity cancellation"
    intent := .requestCancelActivity { scheduled_event_id := 7 }
    commandType := Temporal.Proto.commandRequestCancelActivityTask
    expected := bytes #[0x08, 0x02, 0x32, 0x02, 0x08, 0x07]
  },
  {
    label := "start timer"
    intent := .startTimer { timer_id := "t" }
    commandType := Temporal.Proto.commandStartTimer
    expected := bytes #[0x08, 0x03, 0x1a, 0x03, 0x0a, 0x01, 0x74]
  },
  {
    label := "cancel timer"
    intent := .cancelTimer { timer_id := "t" }
    commandType := Temporal.Proto.commandCancelTimer
    expected := bytes #[0x08, 0x06, 0x3a, 0x03, 0x0a, 0x01, 0x74]
  },
  {
    label := "complete workflow"
    intent := .completeWorkflow { result := some { payloads := #[] } }
    commandType := Temporal.Proto.commandCompleteWorkflowExecution
    expected := bytes #[0x08, 0x04, 0x22, 0x02, 0x0a, 0x00]
  },
  {
    label := "fail workflow"
    intent := .failWorkflow {
      failure := some { «message» := "x" }
    }
    commandType := Temporal.Proto.commandFailWorkflowExecution
    expected := bytes #[
      0x08, 0x05, 0x2a, 0x05, 0x0a, 0x03, 0x0a, 0x01, 0x78
    ]
  },
  {
    label := "cancel workflow"
    intent := .cancelWorkflow { details := some { payloads := #[] } }
    commandType := Temporal.Proto.commandCancelWorkflowExecution
    expected := bytes #[0x08, 0x07, 0x42, 0x02, 0x0a, 0x00]
  },
  {
    label := "continue as new"
    intent := .continueAsNew {
      workflow_type := some { name := "W" }
    }
    commandType := Temporal.Proto.commandContinueAsNewWorkflowExecution
    expected := bytes #[
      0x08, 0x0a, 0x5a, 0x05, 0x0a, 0x03, 0x0a, 0x01, 0x57
    ]
  },
  {
    label := "start child workflow"
    intent := .startChildWorkflow {
      workflow_id := "c"
      workflow_type := some { name := "C" }
    }
    commandType := Temporal.Proto.commandStartChildWorkflowExecution
    expected := bytes #[
      0x08, 0x0b,
      0x62, 0x08, 0x12, 0x01, 0x63, 0x1a, 0x03, 0x0a, 0x01, 0x43
    ]
  },
  {
    label := "signal external workflow"
    intent := .signalExternalWorkflow {
      execution := some { workflow_id := "w" }
      signal_name := "s"
    }
    commandType := Temporal.Proto.commandSignalExternalWorkflowExecution
    expected := bytes #[
      0x08, 0x0c,
      0x6a, 0x08, 0x12, 0x03, 0x0a, 0x01, 0x77, 0x1a, 0x01, 0x73
    ]
  },
  {
    label := "request external cancellation"
    intent := .requestCancelExternalWorkflow {
      workflow_id := "w"
      reason := "r"
    }
    commandType :=
      Temporal.Proto.commandRequestCancelExternalWorkflowExecution
    expected := bytes #[
      0x08, 0x08,
      0x4a, 0x06, 0x12, 0x01, 0x77, 0x32, 0x01, 0x72
    ]
  },
  {
    label := "record marker"
    intent := .recordMarker { marker_name := "m" }
    commandType := Temporal.Proto.commandRecordMarker
    expected := bytes #[0x08, 0x09, 0x52, 0x03, 0x0a, 0x01, 0x6d]
  },
  {
    label := "upsert search attributes"
    intent := .upsertSearchAttributes {}
    commandType := Temporal.Proto.commandUpsertWorkflowSearchAttributes
    expected := bytes #[0x08, 0x0d, 0x72, 0x02, 0x0a, 0x00]
  },
  {
    label := "modify workflow properties"
    intent := .modifyWorkflowProperties {}
    commandType := Temporal.Proto.commandModifyWorkflowProperties
    expected := bytes #[0x08, 0x10, 0x8a, 0x01, 0x00]
  },
  {
    label := "schedule Nexus Operation"
    intent := .scheduleNexusOperation {
      endpoint := "e"
      service := "s"
      operation := "o"
    }
    commandType := .COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION
    expected := bytes #[
      0x08, 0x11,
      0x92, 0x01, 0x09,
      0x0a, 0x01, 0x65,
      0x12, 0x01, 0x73,
      0x1a, 0x01, 0x6f
    ]
  },
  {
    label := "request Nexus Operation cancellation"
    intent := .requestCancelNexusOperation { scheduled_event_id := 7 }
    commandType := .COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION
    expected := bytes #[0x08, 0x12, 0x9a, 0x01, 0x02, 0x08, 0x07]
  }
]

private def testExactCommands : IO Unit := do
  for test in cases do
    let command ← match toProto test.intent with
      | .ok command => pure command
      | .error error =>
          fail s!"{test.label} validation failed: {repr error}"
    expect (command.command_type == test.commandType)
      s!"{test.label} used the wrong command type"
    expect (attributeCount command == 1)
      s!"{test.label} did not populate exactly one attribute"
    let encoded ← match encode test.intent with
      | .ok encoded => pure encoded
      | .error error => fail s!"{test.label} did not encode: {repr error}"
    expect (encoded == test.expected)
      s!"{test.label} did not preserve its exact attribute on the wire"

private def testOrderedBatch : IO Unit := do
  let intents := cases.map (·.intent)
  let commands ← match toProtoArray intents with
    | .ok commands => pure commands
    | .error error => fail s!"valid command batch failed: {repr error}"
  expect (commands.size == cases.size) "command batch changed size"
  for (command, test) in commands.zip cases do
    expect (command.command_type == test.commandType)
      "command batch changed deterministic order"

private def testUserMetadataEnvelope : IO Unit := do
  let metadata : UserMetadata := {
    summary := some { data := "billing timeout".toUTF8 }
    details := some { data := "Wait for settlement".toUTF8 }
  }
  let command ← match toProto (.withUserMetadata metadata (.startTimer {
      timer_id := "settlement"
    })) with
    | .ok command => pure command
    | .error error => fail s!"metadata command failed: {repr error}"
  expect (command.command_type == Temporal.Proto.commandStartTimer)
    "metadata changed the command kind"
  expect command.user_metadata.isSome
    "metadata was not retained on the wire command envelope"
  match command.attributes with
  | some (.start_timer_command_attributes attributes) =>
      expect (attributes.timer_id == "settlement")
        "metadata changed the command attributes"
  | _ => fail "metadata changed the command attribute family"

private def testStableIdentityValidation : IO Unit := do
  expectError
    (toProto (.scheduleActivity {
      activity_type := some { name := "A" }
    }))
    (.missingIdentity .activityId)
    "activity ID"
  expectError
    (toProto (.scheduleActivity {
      activity_id := "a"
    }))
    (.missingIdentity .activityType)
    "activity type"
  expectError
    (toProto (.scheduleActivity {
      activity_id := "a"
      activity_type := some { name := "\n" }
    }))
    (.invalidIdentity .activityType "\n")
    "unsafe activity type"
  expectError
    (toProto (.scheduleActivity {
      activity_id := "a"
      activity_type := some { name := "A" }
      task_queue := some {}
    }))
    (.missingIdentity .taskQueue)
    "explicit empty task queue"
  expectError
    (toProto (.requestCancelActivity {}))
    (.invalidScheduledEventId 0)
    "zero activity scheduled event ID"
  expectError
    (toProto (.requestCancelActivity { scheduled_event_id := -1 }))
    (.invalidScheduledEventId (-1))
    "negative activity scheduled event ID"
  expectError
    (toProto (.startTimer {}))
    (.missingIdentity .timerId)
    "start timer ID"
  expectError
    (toProto (.cancelTimer { timer_id := " " }))
    (.invalidIdentity .timerId " ")
    "cancel timer ID"
  expectError
    (toProto (.failWorkflow {}))
    .missingFailure
    "workflow failure"
  expectError
    (toProto (.continueAsNew {
      workflow_type := some {}
    }))
    (.missingIdentity .workflowType)
    "continue-as-new workflow type"
  expectError
    (toProto (.continueAsNew {
      workflow_type := some { name := "W" }
      task_queue := some {}
    }))
    (.missingIdentity .taskQueue)
    "non-normal empty Continue-As-New task queue"
  let inheritedQueue ← match toProto (.continueAsNew {
      workflow_type := some { name := "W" }
      task_queue := some {
        name := ""
        kind := Temporal.Proto.taskQueueKindNormal
      }
    }) with
    | .ok command => pure command
    | .error error =>
        fail s!"Continue-As-New inherited queue sentinel failed: {repr error}"
  match inheritedQueue.attributes with
  | some (.continue_as_new_workflow_execution_command_attributes attributes) =>
      expect (attributes.task_queue.map (·.name) == some "" &&
          attributes.task_queue.map (·.kind) ==
            some Temporal.Proto.taskQueueKindNormal)
        "Continue-As-New changed its inherited queue sentinel"
  | _ => fail "Continue-As-New inherited queue changed command family"
  expectError
    (toProto (.continueAsNewRequest { workflow_type := "W" }))
    .unmaterializedContinueAsNew
    "unmaterialized typed Continue-As-New request"
  expectError
    (toProto (.startChildWorkflow {
      workflow_type := some { name := "C" }
    }))
    (.missingIdentity .workflowId)
    "child workflow ID"
  expectError
    (toProto (.startChildWorkflow {
      workflow_id := "c"
    }))
    (.missingIdentity .workflowType)
    "child workflow type"
  expectError
    (toProto (.signalExternalWorkflow {
      signal_name := "s"
    }))
    (.missingIdentity .workflowId)
    "external signal execution"
  expectError
    (toProto (.signalExternalWorkflow {
      execution := some { workflow_id := "w" }
    }))
    (.missingIdentity .signalName)
    "external signal name"
  expectError
    (toProto (.signalExternalWorkflow {
      «namespace» := " "
      execution := some { workflow_id := "w" }
      signal_name := "s"
    }))
    (.invalidIdentity .temporalNamespace " ")
    "external signal namespace"
  expectError
    (toProto (.requestCancelExternalWorkflow {}))
    (.missingIdentity .workflowId)
    "external cancellation workflow ID"
  expectError
    (toProto (.requestCancelExternalWorkflow {
      workflow_id := "w"
      run_id := "\u007f"
    }))
    (.invalidIdentity .runId "\u007f")
    "external cancellation run ID"
  expectError
    (toProto (.recordMarker {}))
    (.missingIdentity .markerName)
    "marker name"
  expectError
    (toProto (.scheduleNexusOperation {
      service := "payments"
      operation := "charge"
    }))
    (.missingIdentity .nexusEndpoint)
    "Nexus endpoint"
  expectError
    (toProto (.scheduleNexusOperation {
      endpoint := "billing"
      operation := "charge"
    }))
    (.missingIdentity .nexusService)
    "Nexus service"
  expectError
    (toProto (.scheduleNexusOperation {
      endpoint := "billing"
      service := "payments"
      operation := "\n"
    }))
    (.invalidIdentity .nexusOperation "\n")
    "unsafe Nexus operation"
  expectError
    (toProto (.requestCancelNexusOperation {}))
    (.invalidScheduledEventId 0)
    "zero Nexus scheduled event ID"

def main : IO Unit := do
  testExactCommands
  testOrderedBatch
  testUserMetadataEnvelope
  testStableIdentityValidation
  IO.println "Temporal Workflow command tests passed"

end Temporal.Test.WorkflowCommand

def main : IO Unit :=
  Temporal.Test.WorkflowCommand.main
