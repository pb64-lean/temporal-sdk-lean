import Temporal.Workflow.Engine
import Temporal.Workflow.Replayer
import Temporal.Workflow.SdkMetadata

namespace Temporal.Test.SdkMetadataCompatibility

open Temporal.Workflow

private abbrev Event :=
  _root_.temporal.api.history.v1.HistoryEvent

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def event
    (eventId : Int64)
    (eventType : _root_.temporal.api.enums.v1.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "MetadataWorkflow" }
    task_queue := some {
      name := "metadata-queue"
      kind := Temporal.Proto.taskQueueKindNormal
    }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {
    attempt := 1
  })
}

private def workflowTaskStarted
    (eventId scheduledEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds := 1_700_000_000 + eventId, nanos := 7 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64)
    (coreUsedFlags : Array UInt32 := #[])
    (langUsedFlags : Array UInt32 := #[]) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
    sdk_metadata := some {
      core_used_flags := coreUsedFlags
      lang_used_flags := langUsedFlags
    }
  })
}

private def workflowTaskCompletedWithoutMetadata
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTerminated (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionTerminated with
  attributes := some (.workflow_execution_terminated_event_attributes {})
}

private def expectedActivityAttributes :
    Command.ScheduleActivityAttributes := {
  activity_id := "expected-activity"
  activity_type := some { name := "ExpectedActivity" }
}

private def activityScheduled
    (activityId activityType : String) : Event := {
  event 5 Temporal.Proto.eventActivityTaskScheduled with
  attributes := some (.activity_task_scheduled_event_attributes {
    activity_id := activityId
    activity_type := some { name := activityType }
    workflow_task_completed_event_id := 4
  })
}

private def expectedChildAttributes :
    Command.StartChildWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "expected-child"
  workflow_type := some { name := "ExpectedChild" }
}

private def childInitiated
    (workflowId workflowType : String) : Event := {
  event 5 Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := "payments"
    workflow_id := workflowId
    workflow_type := some { name := workflowType }
    control := "temporal-lean-child-1"
    workflow_task_completed_event_id := 4
  })
}

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) :
    Engine.WorkflowTask := {
  task_token := bytes #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "MetadataWorkflow" }
  workflow_execution_task_queue := some {
    name := "metadata-queue"
    kind := Temporal.Proto.taskQueueKindNormal
  }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def closedHistory (events : Array Event) : Engine.ClosedHistory := {
  execution := {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflowType := { name := "MetadataWorkflow" }
  history := { events }
}

private def engineFrontend : Engine.Frontend Nat String := {
  initial := 0
  activate := fun state store _ => pure {
    state := state + 1
    store
  }
}

private def scriptedFrontend : Replayer.Frontend Nat := {
  initial := 0
  activate := fun state _ => pure (state + 1, #[])
}

private def getMetadataOk
    (detail : String) : Except SdkMetadata.Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getEngineOk
    (detail : String) : Except (Engine.Error String) α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getReplayerOk
    (detail : String) : Except Replayer.Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def fromStore
    (detail : String) : Except Machine.Store.Error α → Except String α
  | .ok value => pure value
  | .error error => throw s!"{detail}: {repr error}"

private inductive InitiatingOperation where
  | activity
  | child
deriving BEq, DecidableEq, Repr

private def createInitiatingOperation
    (operation : InitiatingOperation)
    (store : Engine.MachineStore)
    (userMetadata : Option Command.UserMetadata := none) :
    Except String Engine.MachineStore := do
  match operation with
  | .activity =>
      let allocation ← fromStore "Activity allocation failed" <|
        Machine.Store.createActivity store .TRY_CANCEL
          expectedActivityAttributes (userMetadata := userMetadata)
      pure allocation.store
  | .child =>
      let allocation ← fromStore "Child allocation failed" <|
        Machine.Store.createChild store expectedChildAttributes
          (userMetadata := userMetadata)
      pure allocation.store

private def operationFrontend
    (replayOperation : InitiatingOperation)
    (currentOperation : Option InitiatingOperation := none)
    (userMetadata : Option Command.UserMetadata := none) :
    Engine.Frontend Nat String := {
  initial := 0
  activate := fun phase store _ => do
    let store ←
      if phase == 0 then
        createInitiatingOperation replayOperation store userMetadata
      else
        match currentOperation with
        | some operation => createInitiatingOperation operation store
        | none => pure store
    pure { state := phase + 1, store }
}

private def expectMetadataCoreError
    (eventId : Int64) (flag : UInt32)
    (result : Except SdkMetadata.Error α) (detail : String) : IO Unit :=
  match result with
  | .error (.unsupportedCoreFlag actualEventId actualFlag) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported Core flag was accepted"

private def expectMetadataLangError
    (eventId : Int64) (flag : UInt32)
    (result : Except SdkMetadata.Error α) (detail : String) : IO Unit :=
  match result with
  | .error (.unsupportedLangFlag actualEventId actualFlag) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported language flag was accepted"

private def expectEngineCoreError
    (eventId : Int64) (flag : UInt32)
    (result : Except (Engine.Error String) α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedCoreFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported Core flag was accepted"

private def expectEngineLangError
    (eventId : Int64) (flag : UInt32)
    (result : Except (Engine.Error String) α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedLangFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported language flag was accepted"

private def expectReplayerCoreError
    (eventId : Int64) (flag : UInt32)
    (result : Except Replayer.Error α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedCoreFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported Core flag was accepted"

private def expectReplayerLangError
    (eventId : Int64) (flag : UInt32)
    (result : Except Replayer.Error α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedLangFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported language flag was accepted"

private def expectMatcherCoreError
    (eventId : Int64) (flag : UInt32)
    (result : Except Replay.Error α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedCoreFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported Core flag was accepted"

private def expectMatcherLangError
    (eventId : Int64) (flag : UInt32)
    (result : Except Replay.Error α)
    (detail : String) : IO Unit :=
  match result with
  | .error (.sdkMetadata
      (.unsupportedLangFlag actualEventId actualFlag)) =>
      expect (actualEventId == eventId && actualFlag == flag) detail
  | .error error => fail s!"{detail}: wrong error {repr error}"
  | .ok _ => fail s!"{detail}: unsupported language flag was accepted"

private def testLedgerKnownFlagsAreCumulative : IO Unit := do
  let first := workflowTaskCompleted 4 2 3 #[
    SdkMetadata.corePatchUpsert,
    SdkMetadata.coreIdAndTypeChecks,
    SdkMetadata.corePatchUpsert
  ]
  let firstLedger ← getMetadataOk "known Core metadata failed" <|
    SdkMetadata.Ledger.empty.observeEvent first
  expect (firstLedger.coreUsedFlags == #[
      SdkMetadata.corePatchUpsert,
      SdkMetadata.coreIdAndTypeChecks
    ] && firstLedger.langUsedFlags.isEmpty)
    "known Core flags did not use ordered-set semantics"
  expect (firstLedger.hasCoreFlag SdkMetadata.coreIdAndTypeChecks &&
      firstLedger.hasCoreFlag SdkMetadata.corePatchUpsert)
    "known Core flags were not retained behaviorally"

  let cumulative ← getMetadataOk "cumulative Core metadata failed" <|
    firstLedger.observeEvents #[
      workflowTaskCompleted 7 5 6 #[SdkMetadata.coreIdAndTypeChecks],
      workflowTaskCompletedWithoutMetadata 10 8 9
    ]
  expect (cumulative.coreUsedFlags == firstLedger.coreUsedFlags &&
      cumulative.hasCoreFlag SdkMetadata.coreIdAndTypeChecks &&
      cumulative.hasCoreFlag SdkMetadata.corePatchUpsert)
    "later completion metadata forgot cumulative Core flags"

  let exact ← getMetadataOk "exact completion flag lookup failed" <|
    SdkMetadata.coreFlagAt SdkMetadata.corePatchUpsert 4 #[
      first,
      workflowTaskCompleted 7 5 6 #[SdkMetadata.coreIdAndTypeChecks]
    ]
  expect exact "exact completion lookup lost known Core flag 2"

private def testGoProtocolMessageFlagIsProducerScoped : IO Unit := do
  let goCompletion := {
    workflowTaskCompleted 4 2 3 with
    attributes := some (.workflow_task_completed_event_attributes {
      scheduled_event_id := 2
      started_event_id := 3
      sdk_metadata := some {
        lang_used_flags := #[SdkMetadata.temporalGoProtocolMessageCommand]
        sdk_name := SdkMetadata.temporalGoSdkName
        sdk_version := "1.47.0"
      }
    })
  }
  let ledger ← getMetadataOk "Go protocol-message metadata failed" <|
    SdkMetadata.Ledger.empty.observeEvent goCompletion
  expect (ledger.recordedSdkName == some SdkMetadata.temporalGoSdkName &&
      ledger.hasLangFlag SdkMetadata.temporalGoProtocolMessageCommand)
    "Go protocol-message behavior was not retained"
  let cumulative ← getMetadataOk "Go language flag was not cumulative" <|
    ledger.observeEvent {
      workflowTaskCompleted 7 5 6 with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 5
        started_event_id := 6
        sdk_metadata := some {
          lang_used_flags := #[SdkMetadata.temporalGoProtocolMessageCommand]
        }
      })
    }
  expect (cumulative.langUsedFlags ==
      #[SdkMetadata.temporalGoProtocolMessageCommand])
    "Go language flag did not use cumulative ordered-set semantics"
  expectMetadataLangError 4 SdkMetadata.temporalGoProtocolMessageCommand
    (SdkMetadata.Ledger.empty.observeEvent {
      workflowTaskCompleted 4 2 3 with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
        sdk_metadata := some {
          lang_used_flags := #[SdkMetadata.temporalGoProtocolMessageCommand]
          sdk_name := "temporal-java"
        }
      })
    })
    "Go language flag number escaped its producer namespace"

private def testGoMemoEncodingFlagIsProducerScoped : IO Unit := do
  let completion := {
    workflowTaskCompleted 4 2 3 with
    attributes := some (.workflow_task_completed_event_attributes {
      scheduled_event_id := 2
      started_event_id := 3
      sdk_metadata := some {
        lang_used_flags := #[SdkMetadata.temporalGoMemoUserDataConverter]
        sdk_name := SdkMetadata.temporalGoSdkName
        sdk_version := "1.47.0"
      }
    })
  }
  let ledger ← getMetadataOk "Go Memo encoding metadata failed" <|
    SdkMetadata.Ledger.empty.observeEvent completion
  expect (ledger.hasLangFlag SdkMetadata.temporalGoMemoUserDataConverter)
    "Go Memo encoding behavior was not retained"
  expectMetadataLangError 4 SdkMetadata.temporalGoMemoUserDataConverter
    (SdkMetadata.Ledger.empty.observeEvent {
      completion with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
        sdk_metadata := some {
          lang_used_flags := #[SdkMetadata.temporalGoMemoUserDataConverter]
          sdk_name := "temporal-java"
        }
      })
    })
    "Go Memo encoding flag escaped its producer namespace"

private def testSdkIdentityIsEmittedOnlyWhenChanged : IO Unit := do
  let initial := SdkMetadata.Ledger.empty.nextCompletionMetadata #[]
  expect (initial.sdk_name == SdkMetadata.sdkName &&
      initial.sdk_version == SdkMetadata.sdkVersion)
    "first completion did not record the SDK identity"
  let recordedEvent := {
    workflowTaskCompleted 4 2 3 with
    attributes := some (.workflow_task_completed_event_attributes {
      scheduled_event_id := 2
      started_event_id := 3
      sdk_metadata := some initial
    })
  }
  let recorded ← getMetadataOk "SDK identity metadata failed" <|
    SdkMetadata.Ledger.empty.observeEvent recordedEvent
  let unchanged := recorded.nextCompletionMetadata #[SdkMetadata.corePatchUpsert]
  expect (unchanged.sdk_name.isEmpty && unchanged.sdk_version.isEmpty &&
      unchanged.core_used_flags == #[SdkMetadata.corePatchUpsert])
    "unchanged SDK identity was emitted again"
  let versionOnlyEvent := {
    workflowTaskCompleted 7 5 6 with
    attributes := some (.workflow_task_completed_event_attributes {
      scheduled_event_id := 5
      started_event_id := 6
      sdk_metadata := some {
        sdk_name := SdkMetadata.sdkName
        sdk_version := "older"
      }
    })
  }
  let older ← getMetadataOk "older SDK identity metadata failed" <|
    SdkMetadata.Ledger.empty.observeEvent versionOnlyEvent
  let changed := older.nextCompletionMetadata #[]
  expect (changed.sdk_name.isEmpty && changed.sdk_version == SdkMetadata.sdkVersion)
    "SDK identity fields were not compared independently"

private def testLedgerRejectsUnsupportedFlags : IO Unit := do
  expectMetadataCoreError 4 0
    (SdkMetadata.Ledger.empty.observeEvent
      (workflowTaskCompleted 4 2 3 #[0]))
    "unspecified Core flag 0 changed classification"
  expectMetadataCoreError 4 3
    (SdkMetadata.Ledger.empty.observeEvent
      (workflowTaskCompleted 4 2 3 #[3]))
    "unsupported Core flag 3 changed classification"
  expectMetadataCoreError 4 99
    (SdkMetadata.Ledger.empty.observeEvent
      (workflowTaskCompleted 4 2 3 #[99]))
    "unknown Core flag 99 changed classification"
  expectMetadataLangError 4 1
    (SdkMetadata.Ledger.empty.observeEvent
      (workflowTaskCompleted 4 2 3 #[] #[1]))
    "language flag changed classification"

private def testMatcherRejectsUnsupportedFlags : IO Unit := do
  expectMatcherCoreError 4 0
    (Replay.matchRecordedCommands #[] 4 #[
      workflowTaskCompleted 4 2 3 #[0]
    ])
    "command matcher accepted unspecified Core flag 0"
  expectMatcherCoreError 4 3
    (Replay.matchRecordedCommands #[] 4 #[
      workflowTaskCompleted 4 2 3 #[3]
    ])
    "command matcher accepted unsupported Core flag 3"
  expectMatcherCoreError 4 99
    (Replay.matchRecordedCommands #[] 4 #[
      workflowTaskCompleted 4 2 3 #[99]
    ])
    "command matcher accepted unknown Core flag 99"
  expectMatcherLangError 4 17
    (Replay.matchRecordedCommands #[] 4 #[
      workflowTaskCompleted 4 2 3 #[] #[17]
    ])
    "command matcher accepted a language flag"

private def testMatcherInfersExactIdAndTypeFlag : IO Unit := do
  let command : Command.Intent :=
    .scheduleActivity expectedActivityAttributes
  let legacy ← match Replay.matchRecordedCommands #[command] 4 #[
      workflowTaskCompletedWithoutMetadata 4 2 3,
      activityScheduled "recorded-activity" "ExpectedActivity"
    ] with
    | .ok matched => pure matched
    | .error error =>
        fail s!"unflagged direct Activity drift failed: {repr error}"
  expect (legacy.map (·.eventId) == #[5] &&
      legacy.map (·.kind) == #[.scheduleActivity])
    "direct matcher did not use legacy pre-flag Activity identity semantics"

  match Replay.matchRecordedCommands #[command] 4 #[
      workflowTaskCompleted 4 2 3 #[SdkMetadata.coreIdAndTypeChecks],
      activityScheduled "recorded-activity" "ExpectedActivity"
    ] with
  | .error (.operationIdentityMismatch
      5 0 .scheduleActivity "activity_id") => pure ()
  | .error error =>
      fail s!"exact flag-1 matcher error changed: {repr error}"
  | .ok _ =>
      fail "direct matcher ignored flag 1 on the producing completion"

private def zeroCommandHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2,
  workflowTaskCompleted 4 2 3 #[
    SdkMetadata.corePatchUpsert,
    SdkMetadata.coreIdAndTypeChecks,
    SdkMetadata.corePatchUpsert
  ],
  workflowTaskScheduled 5,
  workflowTaskStarted 6 5,
  workflowTaskCompleted 7 5 6 #[SdkMetadata.coreIdAndTypeChecks],
  workflowTaskScheduled 8,
  workflowTaskStarted 9 8
]

private def testEngineObservesZeroCommandCompletions : IO Unit := do
  let result ← getEngineOk "zero-command metadata replay failed" <|
    Engine.run "payments" engineFrontend (task zeroCommandHistory 6 9)
  expect (result.finalState == 3 && result.activationCount == 3 &&
      result.matchedCommands.isEmpty &&
      result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty &&
      result.completion.coreUsedFlags.isEmpty)
    "metadata on zero-command completions changed engine output"

private def commandKind
    (operation : InitiatingOperation) : Replay.CommandKind :=
  match operation with
  | .activity => .scheduleActivity
  | .child => .startChildWorkflow

private def initiatingEvent
    (operation : InitiatingOperation)
    (recordedId recordedType : String) : Event :=
  match operation with
  | .activity => activityScheduled recordedId recordedType
  | .child => childInitiated recordedId recordedType

private def initiatingHistory
    (operation : InitiatingOperation)
    (recordedId recordedType : String)
    (idAndTypeChecks : Bool) : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2,
  if idAndTypeChecks then
    workflowTaskCompleted 4 2 3 #[SdkMetadata.coreIdAndTypeChecks]
  else
    workflowTaskCompletedWithoutMetadata 4 2 3,
  initiatingEvent operation recordedId recordedType,
  workflowTaskScheduled 6,
  workflowTaskStarted 7 6
]

private def expectedRecordedIdentity
    (operation : InitiatingOperation) : String × String :=
  match operation with
  | .activity =>
      (expectedActivityAttributes.activity_id,
        expectedActivityAttributes.activity_type.map (·.name) |>.getD "")
  | .child =>
      (expectedChildAttributes.workflow_id,
        expectedChildAttributes.workflow_type.map (·.name) |>.getD "")

private def expectStrictIdentityMismatch
    (operation : InitiatingOperation) (field : String)
    (result : Except (Engine.Error String) α)
    (detail : String) : IO Unit :=
  match operation, result with
  | .activity, .error (.commandReplay (.operationIdentityMismatch
      5 0 .scheduleActivity actualField)) =>
      expect (actualField == field) detail
  | .child, .error (.commandReplay (.operationIdentityMismatch
      5 0 .startChildWorkflow actualField)) =>
      expect (actualField == field) detail
  | _, .error error => fail s!"{detail}: wrong error {repr error}"
  | _, .ok _ => fail s!"{detail}: identity drift replayed successfully"

private def testCoreIdAndTypeReplayBranches : IO Unit := do
  let cases : Array (InitiatingOperation × String × String × String) := #[
    (.activity, "recorded-activity", "ExpectedActivity", "activity_id"),
    (.activity, "expected-activity", "RecordedActivity", "activity_type"),
    (.child, "recorded-child", "ExpectedChild", "workflow_id"),
    (.child, "expected-child", "RecordedChild", "workflow_type")
  ]
  for (operation, recordedId, recordedType, field) in cases do
    let legacy ← getEngineOk s!"legacy {repr operation} {field} replay failed" <|
      Engine.run "payments" (operationFrontend operation)
        (task (initiatingHistory operation recordedId recordedType false) 3 7)
    expect (legacy.finalState == 2 && legacy.activationCount == 2 &&
        legacy.matchedCommands.map (·.eventId) == #[5] &&
        legacy.matchedCommands.map (·.kind) == #[commandKind operation] &&
        legacy.completion.intents.isEmpty)
      s!"legacy {repr operation} {field} drift changed replay ownership"

    expectStrictIdentityMismatch operation field
      (Engine.run "payments" (operationFrontend operation)
        (task (initiatingHistory operation recordedId recordedType true) 3 7))
      s!"flagged {repr operation} {field} drift changed classification"

private def currentOnlyHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2
]

private def testSummarizedIdentityReplay : IO Unit := do
  let metadata : Command.UserMetadata := {
    summary := some { data := "operation".toUTF8 }
  }
  for (operation, idField, typeField) in #[
      (InitiatingOperation.activity, "activity_id", "activity_type"),
      (InitiatingOperation.child, "workflow_id", "workflow_type")
    ] do
    let frontend := operationFrontend operation (userMetadata := some metadata)
    let live ← getEngineOk s!"summarized {repr operation} start failed" <|
      Engine.run "payments" frontend (task currentOnlyHistory 0 3)
    let flags := live.completion.coreUsedFlags
    expect (flags == #[SdkMetadata.coreIdAndTypeChecks])
      s!"summarized {repr operation} omitted Core flag 1"
    let some command := live.completion.commands[0]?
      | fail "summarized operation omitted its wire command"
    expect command.user_metadata.isSome "summarized command lost its metadata"
    let replay := fun id name =>
      Engine.run "payments" frontend <| task (currentOnlyHistory ++ #[
        workflowTaskCompleted 4 2 3 flags,
        { initiatingEvent operation id name with user_metadata := command.user_metadata },
        workflowTaskScheduled 6,
        workflowTaskStarted 7 6
      ]) 3 7
    let (id, name) := expectedRecordedIdentity operation
    let matched ← getEngineOk "unchanged summarized replay failed" (replay id name)
    expect (matched.matchedCommands.map (·.eventId) == #[5])
      "summarized replay did not match the recorded command"
    expectStrictIdentityMismatch operation idField (replay "changed-id" name)
      "summarized operation lost ID checking"
    expectStrictIdentityMismatch operation typeField (replay id "ChangedType")
      "summarized operation lost type checking"

private def testCoreIdAndTypeFlagEmission : IO Unit := do
  for operation in #[InitiatingOperation.activity, .child] do
    let emitted ← getEngineOk s!"live {repr operation} execution failed" <|
      Engine.run "payments" (operationFrontend operation)
        (task currentOnlyHistory 0 3)
    expect (emitted.activationCount == 1 &&
        emitted.completion.coreUsedFlags ==
          #[SdkMetadata.coreIdAndTypeChecks] &&
        emitted.completion.intents.map Replay.kindOfIntent ==
          #[commandKind operation])
      s!"live {repr operation} did not emit Core flag 1 exactly once"

  for (replayOperation, currentOperation) in #[
      (InitiatingOperation.activity, InitiatingOperation.child),
      (InitiatingOperation.child, InitiatingOperation.activity)
    ] do
    let (recordedId, recordedType) :=
      expectedRecordedIdentity replayOperation
    let cumulative ← getEngineOk
        s!"cumulative {repr replayOperation} to {repr currentOperation} failed" <|
      Engine.run "payments"
        (operationFrontend replayOperation (some currentOperation))
        (task (initiatingHistory replayOperation recordedId recordedType true) 3 7)
    expect (cumulative.matchedCommands.map (·.eventId) == #[5] &&
        cumulative.completion.coreUsedFlags.isEmpty &&
        cumulative.completion.intents.map Replay.kindOfIntent ==
          #[commandKind currentOperation])
      s!"prior Core flag 1 was re-emitted for {repr currentOperation}"

private def firstReplayCompletion
    (coreUsedFlags : Array UInt32 := #[])
    (langUsedFlags : Array UInt32 := #[]) : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2,
  workflowTaskCompleted 4 2 3 coreUsedFlags langUsedFlags,
  workflowTaskScheduled 5,
  workflowTaskStarted 6 5
]

private def neverEngineFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ _ _ => throw "frontend ran before metadata rejection"
}

private def neverScriptedFrontend : Replayer.Frontend Unit := {
  initial := ()
  activate := fun _ _ => throw "frontend ran before metadata rejection"
}

private def testMetadataPreflightsProducerActivation : IO Unit := do
  expectEngineCoreError 4 99
    (Engine.run "payments" neverEngineFrontend
      (task (firstReplayCompletion #[99]) 3 6))
    "production engine delayed first-completion metadata rejection"
  expectReplayerCoreError 4 99
    (Replayer.run neverScriptedFrontend
      (firstReplayCompletion #[99]) (.currentTask 3))
    "scripted replayer delayed first-completion metadata rejection"

  let later := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2,
    workflowTaskCompleted 4 2 3 #[SdkMetadata.coreIdAndTypeChecks],
    workflowTaskScheduled 5,
    workflowTaskStarted 6 5,
    workflowTaskCompleted 7 5 6 #[3],
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8
  ]
  expectEngineCoreError 7 3
    (Engine.run "payments" neverEngineFrontend (task later 6 9))
    "production engine delayed later-completion metadata rejection"
  expectReplayerCoreError 7 3
    (Replayer.run neverScriptedFrontend later (.currentTask 6))
    "scripted replayer delayed later-completion metadata rejection"

private def closedMetadataHistory
    (coreUsedFlags : Array UInt32 := #[])
    (langUsedFlags : Array UInt32 := #[]) : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2,
  workflowTaskCompleted 4 2 3 coreUsedFlags langUsedFlags,
  workflowTerminated 5
]

private def testProductionClosedReplayCompatibility : IO Unit := do
  let known ← getEngineOk "known metadata failed production replay" <|
    Engine.replayClosed "payments" engineFrontend <|
      closedHistory (closedMetadataHistory #[
        SdkMetadata.corePatchUpsert,
        SdkMetadata.coreIdAndTypeChecks,
        SdkMetadata.corePatchUpsert
      ])
  expect (known.finalState == 1 && known.activationCount == 1 &&
      known.matchedCommands.isEmpty && known.terminalEventId == 5)
    "known metadata changed production closed replay"

  expectEngineCoreError 4 0
    (Engine.replayClosed "payments" engineFrontend <|
      closedHistory (closedMetadataHistory #[0]))
    "production replay accepted unspecified Core flag 0"
  expectEngineCoreError 4 3
    (Engine.replayClosed "payments" engineFrontend <|
      closedHistory (closedMetadataHistory #[3]))
    "production replay accepted unsupported Core flag 3"
  expectEngineCoreError 4 99
    (Engine.replayClosed "payments" engineFrontend <|
      closedHistory (closedMetadataHistory #[99]))
    "production replay accepted unknown Core flag 99"
  expectEngineLangError 4 7
    (Engine.replayClosed "payments" engineFrontend <|
      closedHistory (closedMetadataHistory #[] #[7]))
    "production replay accepted a language flag"

private def testScriptedReplayerCompatibility : IO Unit := do
  let known ← getReplayerOk "known metadata failed scripted replay" <|
    Replayer.run scriptedFrontend (closedMetadataHistory #[
      SdkMetadata.coreIdAndTypeChecks,
      SdkMetadata.corePatchUpsert,
      SdkMetadata.coreIdAndTypeChecks
    ])
  expect (known.finalState == 1 && known.activationCount == 1 &&
      known.matchedCommands.isEmpty && known.outgoingCommands.isEmpty)
    "known metadata changed scripted closed replay"

  expectReplayerCoreError 4 3
    (Replayer.run scriptedFrontend (closedMetadataHistory #[3]))
    "scripted replay accepted unsupported Core flag 3"
  expectReplayerCoreError 4 99
    (Replayer.run scriptedFrontend (closedMetadataHistory #[99]))
    "scripted replay accepted unknown Core flag 99"
  expectReplayerLangError 4 11
    (Replayer.run scriptedFrontend (closedMetadataHistory #[] #[11]))
    "scripted replay accepted a language flag"

private def testRetainedSessionRejectsCompletionMetadata : IO Unit := do
  let initial := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2
  ]
  let started ← getEngineOk "metadata retained-session setup failed" <|
    Engine.startSession "payments" engineFrontend (task initial 0 3)
  expect (started.finalState == 1 &&
      started.completion.intents.isEmpty &&
      started.completion.commands.isEmpty)
    "metadata retained-session setup emitted commands"

  let unsupportedDelta := #[
    workflowTaskCompleted 4 2 3 #[] #[13],
    workflowTaskScheduled 5,
    workflowTaskStarted 6 5
  ]
  expectEngineLangError 4 13
    (Engine.advanceSession "payments" started.session
      (task unsupportedDelta 3 6))
    "retained execution skipped metadata on its zero-command completion"

  let unsupportedQueryTail := #[
    workflowTaskCompleted 4 2 3 #[99]
  ]
  let queryTask : Engine.WorkflowTask := {
    task unsupportedQueryTail 3 0 with
    query := some { query_type := "status" }
  }
  expectEngineCoreError 4 99
    (Engine.querySession "payments" started.session queryTask)
    "retained Query skipped SDK metadata in its settlement tail"

def runTests : IO Unit := do
  testLedgerKnownFlagsAreCumulative
  testGoProtocolMessageFlagIsProducerScoped
  testGoMemoEncodingFlagIsProducerScoped
  testSdkIdentityIsEmittedOnlyWhenChanged
  testLedgerRejectsUnsupportedFlags
  testMatcherRejectsUnsupportedFlags
  testMatcherInfersExactIdAndTypeFlag
  testEngineObservesZeroCommandCompletions
  testCoreIdAndTypeReplayBranches
  testCoreIdAndTypeFlagEmission
  testSummarizedIdentityReplay
  testProductionClosedReplayCompatibility
  testScriptedReplayerCompatibility
  testRetainedSessionRejectsCompletionMetadata
  testMetadataPreflightsProducerActivation
  IO.println "Temporal replay SDK metadata compatibility tests passed"

end Temporal.Test.SdkMetadataCompatibility

def main : IO Unit :=
  Temporal.Test.SdkMetadataCompatibility.runTests
