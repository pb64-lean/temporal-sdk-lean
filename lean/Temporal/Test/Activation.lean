import Temporal.Workflow.Activation

namespace Temporal.Test.Activation

open Temporal.Workflow.Activation

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def eventId (value : Int64) : EventId :=
  (EventId.ofInt64? value).getD
    (panic! s!"invalid test Event ID {value}")

private def timestamp (seconds : Int64) (nanos : Int32 := 0) :
    WorkflowTimestamp :=
  (WorkflowTimestamp.ofParts? seconds nanos).getD
    (panic! "invalid test Workflow timestamp")

private def metadata : Metadata := {
  temporalNamespace := "default"
  workflowId := "workflow-1"
  runId := "run-1"
  workflowType := "ExampleWorkflow"
  workflowTaskStartedEventId := some (eventId 8)
  timestamp := timestamp 1_700_000_000 123
  replaying := true
  historyLength := 8
}

private def queryJob (id : String) : Job := {
  sourceEventId := none
  variant := .queryWorkflow {
    id := .request id
    name := "state"
  }
}

private def signalJob (source : Int64) (name : String) : Job := {
  sourceEventId := some (eventId source)
  variant := .signalWorkflow { name }
}

private def updateJob (source : Int64) (id : String) : Job := {
  sourceEventId := some (eventId source)
  variant := .updateWorkflow {
    requestMessageId := s!"{id}/request"
    protocolInstanceId := id
    sequencingEventId := eventId source
    request := {}
  }
}

private def testDistinctIdentifiers : IO Unit := do
  let operation := OperationSeq.ofNat 7
  let history := eventId 7
  expectEq operation.value 7
    "operation sequence constructor changed its value"
  expectEq (EventId.toInt64 history) 7
    "Event ID constructor changed its value"
  expect (EventId.ofInt64? 0).isNone
    "zero Event ID was accepted"
  expect (EventId.ofInt64? (-1)).isNone
    "negative Event ID was accepted"

private def testWorkflowTimestampDomainAndOrder : IO Unit := do
  expect (WorkflowTimestamp.ofParts?
      WorkflowTimestamp.minimumSeconds 0).isSome
    "minimum protobuf Workflow timestamp was rejected"
  expect (WorkflowTimestamp.ofParts?
      WorkflowTimestamp.maximumSeconds 999_999_999).isSome
    "maximum protobuf Workflow timestamp was rejected"
  expect (WorkflowTimestamp.ofParts?
      (WorkflowTimestamp.minimumSeconds - 1) 0).isNone
    "timestamp before the protobuf domain was accepted"
  expect (WorkflowTimestamp.ofParts?
      (WorkflowTimestamp.maximumSeconds + 1) 0).isNone
    "timestamp after the protobuf domain was accepted"
  expect (WorkflowTimestamp.ofParts? 0 (-1)).isNone
    "negative timestamp nanoseconds were accepted"
  expect (WorkflowTimestamp.ofParts? 0 1_000_000_000).isNone
    "one-billion timestamp nanoseconds were accepted"
  expectEq (compare (timestamp 10 1) (timestamp 10 2)) Ordering.lt
    "timestamp nanoseconds no longer determine order"
  expectEq (compare (timestamp 11) (timestamp 10 999_999_999)) Ordering.gt
    "timestamp seconds no longer determine order"
  expectEq (compare (timestamp 10 2) (timestamp 10 2)) Ordering.eq
    "equal timestamps changed comparison"
  let wire : _root_.google.protobuf.Timestamp := {
    seconds := 12
    nanos := 34
  }
  expect (WorkflowTimestamp.ofProto? wire ==
      WorkflowTimestamp.ofParts? 12 34)
    "wire timestamp validation diverged from parts validation"

private def testActivationPreservesEventOrder : IO Unit := do
  let jobs := #[
    signalJob 4 "first",
    signalJob 6 "second",
    queryJob "query-1"
  ]
  let activation ← match WorkflowActivation.create? metadata jobs with
    | some activation => pure activation
    | none => fail "ordered activation was rejected"
  expectEq activation.jobs.size 3
    "activation changed its job count"
  expectEq (activation.jobs.map (·.sourceEventId))
    #[some (eventId 4), some (eventId 6), none]
    "activation reordered jobs"
  expect (WorkflowActivation.create? metadata
      #[signalJob 6 "later", signalJob 4 "earlier"]).isNone
    "out-of-order History jobs were accepted"
  let appended ← match activation.appendJobs? #[queryJob "query-2"] with
    | some appended => pure appended
    | none => fail "ancillary query append was rejected"
  expectEq appended.jobs.size 4
    "activation append changed or dropped prior jobs"
  expect (appended.appendJobs? #[signalJob 5 "past"] |>.isNone)
    "append crossed the activation's History frontier"

private def testStableCorePhaseClassification : IO Unit := do
  let seq := OperationSeq.ofNat 7
  let jobs : Array Job := #[
    {
      sourceEventId := some (eventId 1)
      variant := .startWorkflow {
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    },
    {
      sourceEventId := some (eventId 2)
      variant := .cancelWorkflow { reason := "ordinary-first" }
    },
    signalJob 3 "message-first",
    {
      sourceEventId := some (eventId 4)
      variant := .advanceWorkflowTime (timestamp 1_700_000_003)
    },
    updateJob 5 "message-second",
    {
      sourceEventId := some (eventId 6)
      variant := .updateRandomSeed 0x0123456789abcdef
    },
    {
      sourceEventId := some (eventId 7)
      variant := .resolveTimer { seq, resolution := .fired }
    },
    {
      sourceEventId := some (eventId 8)
      variant := .resolveLocalActivity { seq, resolution := {} }
    },
    queryJob "query-1"
  ]
  let activation ← match WorkflowActivation.create? metadata jobs with
    | some activation => pure activation
    | none => fail "History-ordered phase fixture was rejected"
  let groups := classifyJobsByPhase activation.jobs
  expectEq (groups.map fun group => group.1) JobPhase.coreOrder
    "phase classification changed canonical phase order"
  expectEq (groups.map fun group => group.2.size)
    #[1, 0, 1, 2, 2, 2, 1, 0]
    "phase classification assigned a job to the wrong phase"
  let ordered := jobsInCorePhaseOrder activation.jobs
  expectEq (ordered.map (fun job => job.sourceEventId)) #[
      some (eventId 1),
      some (eventId 6),
      some (eventId 3),
      some (eventId 5),
      some (eventId 2),
      some (eventId 7),
      some (eventId 4),
      some (eventId 8),
      none
    ]
    "stable phase ordering changed a phase or its source order"
  expectEq (activation.jobs.map fun job => job.sourceEventId) #[
      some (eventId 1),
      some (eventId 2),
      some (eventId 3),
      some (eventId 4),
      some (eventId 5),
      some (eventId 6),
      some (eventId 7),
      some (eventId 8),
      none
    ]
    "phase classification mutated the activation's History order"
  expect (!jobsInEventOrder ordered)
    "phase-ordered view unexpectedly passed History-order validation"
  expect (WorkflowActivation.create? metadata ordered).isNone
    "phase ordering bypassed activation History-order validation"

private def testJobFamiliesRemainTyped : IO Unit := do
  let seq := OperationSeq.ofNat 3
  let jobs : Array Job := #[
    {
      sourceEventId := some (eventId 1)
      variant := .startWorkflow {
        originalExecutionRunId := "run-1"
        firstExecutionRunId := "run-1"
        attempt := 1
      }
    },
    {
      sourceEventId := some (eventId 10)
      variant := .resolveActivity {
        seq
        resolution := .completed none
      }
    },
    {
      sourceEventId := some (eventId 11)
      variant := .resolveTimer { seq, resolution := .fired }
    },
    {
      sourceEventId := some (eventId 12)
      variant := .resolveChildStart {
        seq := 3
        status := some (.succeeded { run_id := "child-run" })
      }
    },
    {
      sourceEventId := some (eventId 13)
      variant := .resolveChild {
        seq := 3
        result := some { status := some (.completed {}) }
      }
    },
    {
      sourceEventId := some (eventId 14)
      variant := .resolveExternalSignal {
        seq
        resolution := .succeeded
      }
    },
    {
      sourceEventId := some (eventId 15)
      variant := .resolveExternalCancellation {
        seq
        resolution := .succeeded
      }
    },
    {
      sourceEventId := some (eventId 16)
      variant := .resolveNexusStart {
        seq := 3
        status := some (.operation_token "operation-token")
      }
    },
    {
      sourceEventId := some (eventId 17)
      variant := .resolveNexus {
        seq := 3
        result := some { status := some (.completed {}) }
      }
    },
    signalJob 18 "ready",
    {
      sourceEventId := some (eventId 19)
      variant := .cancelWorkflow { reason := "requested" }
    },
    queryJob "query-1"
  ]
  expect (WorkflowActivation.create? metadata jobs).isSome
    "a complete ordered activation job family was rejected"

private def testCompletionCommandMapping : IO Unit := do
  let successful : Completion Nat := .successful {
    commands := #[3, 1, 2]
    queryResults := #[{
      id := .request "query-1"
      outcome := .answered {}
    }]
  }
  match successful.mapCommands (fun command => s!"command-{command}") with
  | .successful mapped =>
      expectEq mapped.commands
        #["command-3", "command-1", "command-2"]
        "completion command mapping reordered commands"
      expectEq mapped.queryResults.size 1
        "completion command mapping dropped query results"
  | .failed _ => fail "successful completion became a failure"
  let failed : Completion Nat := .failed { «message» := "frontend failed" }
  match failed.mapCommands (fun command => s!"command-{command}") with
  | .failed failure =>
      expectEq failure.«message» "frontend failed"
        "completion mapping changed a frontend failure"
  | .successful _ => fail "failed completion became successful"

def run : IO Unit := do
  testDistinctIdentifiers
  testWorkflowTimestampDomainAndOrder
  testActivationPreservesEventOrder
  testStableCorePhaseClassification
  testJobFamiliesRemainTyped
  testCompletionCommandMapping
  IO.println "Temporal Workflow activation boundary tests passed"

end Temporal.Test.Activation

def main : IO Unit :=
  Temporal.Test.Activation.run
