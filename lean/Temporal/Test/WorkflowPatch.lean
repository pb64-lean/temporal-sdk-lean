import Temporal.Workflow.API

namespace Temporal.Test.WorkflowPatch

open Temporal.Workflow

abbrev Event := History.Event
abbrev RunError := Engine.Error (Deterministic.Error RegistrationError)

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except RunError α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def getEngineOk (detail : String) : Except (Engine.Error String) α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def fromStore
    (detail : String) : Except Machine.Store.Error α → Except String α
  | .ok value => pure value
  | .error error => throw s!"{detail}: {repr error}"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then
      pure ()
    else
      throw (.payloadCount "workflow input" 0 payloads.payloads.size)
}

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "workflow result" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "workflow result"
}

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "PatchWorkflow" }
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
    (eventId scheduledEventId seconds : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 7 }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskCompletedWithPatchUpserts : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    sdk_metadata := some { core_used_flags := #[2] }
  })
}

private def workflowTaskCompletedWithDuplicateKnownCoreFlags : Event := {
  event 4 Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := 2
    started_event_id := 3
    sdk_metadata := some { core_used_flags := #[2, 1, 2] }
  })
}

private def markerRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (details : Std.HashMap String Activation.Payloads) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := Patch.markerName
    details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def patchMarker
    (eventId : Int64) (id : String) (deprecated : Bool := false) : Event :=
  markerRecorded eventId 4 (Patch.markerAttributes id deprecated).details

private def patchVisibilityUpsert
    (eventId workflowTaskCompletedEventId : Int64)
    (ids : Array String := #["change-1"]) : Event := {
  event eventId Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    search_attributes := (Patch.visibilityAttributes? ids).bind
      (fun attributes => attributes.search_attributes)
  })
}

private def timerStarted
    (eventId workflowTaskCompletedEventId : Int64) (timerId : String) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def rawPayload (data : ByteArray) : Activation.Payloads := {
  payloads := #[{ data }]
}

private def legacyPatchMarker
    (eventId : Int64) (id : String) (deprecated : Bool) : Event :=
  markerRecorded eventId 4 <|
    (Std.HashMap.emptyWithCapacity 2)
      |>.insert Patch.legacyIdKey (rawPayload id.toUTF8)
      |>.insert Patch.legacyDeprecatedKey
        (rawPayload (bytes #[if deprecated then 1 else 0]))

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64) :
    Engine.WorkflowTask := {
  task_token := bytes #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "PatchWorkflow" }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
}

private def firstTask : Engine.WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000
  ] 0 3

private def replayTaskWithCompletion
    (completion : Event)
    (recorded : Array Event)
    (scheduledEventId startedEventId : Int64) : Engine.WorkflowTask :=
  task (#[
      workflowStarted,
      workflowTaskScheduled 2,
      workflowTaskStarted 3 2 1_700_000_000,
      completion
    ] ++ recorded ++ #[
      workflowTaskScheduled scheduledEventId,
      workflowTaskStarted startedEventId scheduledEventId 1_700_000_100
    ]) 3 startedEventId

private def replayTask
    (recorded : Array Event)
    (scheduledEventId startedEventId : Int64) : Engine.WorkflowTask :=
  replayTaskWithCompletion (workflowTaskCompleted 4 2 3) recorded
    scheduledEventId startedEventId

private def immediateWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.patched "change-1"
  let second ← Workflow.patched "change-1"
  pure s!"{first}|{second}"

private def deprecatingWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.deprecatePatch "change-1"
  let second ← Workflow.deprecatePatch "change-1"
  pure s!"deprecated={first}|{second}"

private def deprecatingMemoizedWorkflow (_ : Unit) : Workflow String := do
  let _ ← Workflow.deprecatePatch "change-1"
  Workflow.quiesce
  pure "deprecated"

private def memoizedWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.patched "change-1"
  Workflow.quiesce
  let second ← Workflow.patched "change-1"
  pure s!"{first}|{second}"

private def removedWorkflow (_ : Unit) : Workflow String := do
  Workflow.quiesce
  pure "removed"

private def adjacentWorkflow (_ : Unit) : Workflow String := do
  let staying ← Workflow.patched "staying"
  Workflow.quiesce
  pure s!"staying={staying}"

private def deprecateThenPatchWorkflow (_ : Unit) : Workflow String := do
  let _ ← Workflow.deprecatePatch "change-1"
  let enabled ← Workflow.patched "change-1"
  Workflow.quiesce
  pure s!"enabled={enabled}"

private def twoPatchWorkflow (_ : Unit) : Workflow String := do
  let first ← Workflow.patched "first-change"
  Workflow.quiesce
  let later ← Workflow.patched "change-1"
  Workflow.quiesce
  pure s!"first={first}|later={later}"

private def movedPatchWorkflow (_ : Unit) : Workflow String := do
  Workflow.quiesce
  let enabled ← Workflow.patched "change-1"
  Workflow.quiesce
  pure s!"moved={enabled}"

private def orderedPatchChild : Workflow Unit := do
  let _ ← Workflow.patched "new-ordering"
  let _ ← Timer.start { timer_id := "A" }
  pure ()

private def concurrentOldReplayWorkflow (_ : Unit) : Workflow String := do
  let _ ← Fiber.spawn unitCodec orderedPatchChild
  let _ ← Timer.start { timer_id := "B" }
  Workflow.quiesce
  pure "ordered"

private def reservedUpsertAttributes : Command.UpsertSearchAttributes := {
  search_attributes := some {
    indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
      Patch.versionSearchAttributeKey (Payloads.stringPayload "legacy-direct")
  }
}

private def reservedUpsertWorkflow (_ : Unit) : Workflow String := do
  Workflow.upsertSearchAttributes reservedUpsertAttributes
  Workflow.quiesce
  pure "upserted"

private def ordinaryUpsertAttributes : Command.UpsertSearchAttributes := {
  search_attributes := some {
    indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
      "CustomerTier" (Payloads.stringPayload "gold")
  }
}

private def ordinaryUpsertWorkflow (_ : Unit) : Workflow String := do
  Workflow.upsertSearchAttributes ordinaryUpsertAttributes
  Workflow.quiesce
  pure "upserted"

private def registration
    (workflow : Unit → Workflow String) : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow
}

private def resultString
    (result : Engine.Result
      (Deterministic.State Internal.Program Internal.ResultEnvelope)) :
    IO String := do
  let some intent := result.completion.intents.back?
    | fail "Workflow completion omitted its terminal intent"
  match intent with
  | .completeWorkflow attributes =>
      let some payloads := attributes.result
        | fail "Workflow completion omitted its result"
      match stringCodec.decode payloads with
      | .ok value => pure value
      | .error error => fail s!"Workflow result was malformed: {repr error}"
  | _ => fail "Workflow completion selected the wrong terminal intent"

private def patchIntent?
    (intent : Command.Intent) : Option Patch.Marker :=
  match intent with
  | .setPatchMarker attributes => some {
      id := attributes.id
      deprecated := attributes.deprecated
    }
  | _ => none

private def retainedPatchFrontend : Engine.Frontend Nat String := {
  initial := 0
  activate := fun phase store _activation => do
    let ids := match phase with
      | 0 => #["first-change"]
      | 1 => #["first-change", "second-change"]
      | _ => #["first-change", "second-change", "third-change"]
    let store ← ids.foldlM (fun store id =>
      fromStore "retained patch emission failed" <|
        Machine.Store.emitImmediate store (.setPatchMarker {
          id
          deprecated := false
        })) store
    pure { state := phase + 1, store }
}

private def encodeWireCommands
    (commands : Array Engine.WireCommand) : IO (Array ByteArray) :=
  commands.mapM fun command =>
    match _root_.temporal.api.command.v1.Command.encode command with
    | .ok encoded => pure encoded
    | .error _ => fail "retained patch wire command did not encode"

private def testCurrentEmissionAndMemoization : IO Unit := do
  let current ← getOk "current patch execution failed" <|
    Engine.run "payments" (registration immediateWorkflow).frontend firstTask
  expect (current.completion.intents.size == 2)
    "duplicate patch calls emitted more than one marker"
  let some marker := current.completion.intents.findSome? patchIntent?
    | fail "current patch execution omitted its marker"
  expect (marker == { id := "change-1", deprecated := false })
    "current patch marker changed its canonical data"
  expect ((← resultString current) == "true|true")
    "duplicate patch calls did not share the active decision"
  expect (current.completion.coreUsedFlags == #[2])
    "the first patch did not advertise Core patch visibility flag 2"
  expect (current.completion.commands.size == 3)
    "the live patch did not lower to marker, visibility, and terminal commands"
  let some visibilityCommand := current.completion.commands[1]?
    | fail "patch visibility lowering omitted its wire command"
  match visibilityCommand.attributes with
  | some (.upsert_workflow_search_attributes_command_attributes attributes) =>
      let some searchAttributes := attributes.search_attributes
        | fail "patch visibility command omitted Search Attributes"
      let some payload := searchAttributes.indexed_fields.get?
          Patch.versionSearchAttributeKey
        | fail "patch visibility command omitted TemporalChangeVersion"
      expect (payload.data == "[\"change-1\"]".toUTF8 &&
          payload.metadata.get? "type" == some "KeywordList".toUTF8)
        "patch visibility command changed its KeywordList payload"
  | _ => fail "patch visibility lowering used the wrong wire command"
  let some scheduler := current.finalState.scheduler
    | fail "current patch execution lost its scheduler"
  expect (scheduler.patchDecisions == [{ id := "change-1", enabled := true }])
    "patch decision was not memoized exactly once"

  let deprecated ← getOk "current patch deprecation failed" <|
    Engine.run "payments" (registration deprecatingWorkflow).frontend firstTask
  let some deprecatedMarker := deprecated.completion.intents.findSome? patchIntent?
    | fail "patch deprecation omitted its marker"
  expect (deprecatedMarker == { id := "change-1", deprecated := true })
    "patch deprecation omitted the durable flag"
  expect ((← resultString deprecated) == "deprecated=true|true")
    "patch deprecation did not return its memoized active decision"

private def testMarkerFormats : IO Unit := do
  let unicodeId := "release-\"雪\\next"
  let canonical := Patch.markerAttributes unicodeId true
  expect (Patch.decodeDetails? canonical.details == some {
      id := unicodeId
      deprecated := true
    }) "canonical patch JSON did not round-trip escaped Unicode data"

  let extraPayload := Payloads.jsonPayload
    "{\"id\":\"change-1\",\"deprecated\":false,\"future\":1}"
  let extraPayload := {
    extraPayload with
    metadata := extraPayload.metadata.insert "codec" "identity".toUTF8
  }
  let extraDetails := (Std.HashMap.emptyWithCapacity 2)
    |>.insert Patch.dataKey {
      payloads := #[extraPayload, Payloads.stringPayload "ignored"]
    }
    |>.insert "future-detail" (rawPayload "ignored".toUTF8)
  expect (Patch.decodeDetails? extraDetails == some {
      id := "change-1"
      deprecated := false
    }) "patch decoder rejected compatible extra metadata or fields"

  let legacyNonzero := (Std.HashMap.emptyWithCapacity 3)
    |>.insert Patch.legacyIdKey {
      payloads := #[{ data := "legacy".toUTF8 }, { data := "ignored".toUTF8 }]
    }
    |>.insert Patch.legacyDeprecatedKey (rawPayload (bytes #[7]))
    |>.insert "future-detail" (rawPayload "ignored".toUTF8)
  expect (Patch.decodeDetails? legacyNonzero == some {
      id := "legacy"
      deprecated := true
    }) "legacy patch decoder did not use first-payload/nonzero-byte semantics"

  let malformedModernWithLegacy := legacyNonzero.insert Patch.dataKey {
    payloads := #[Payloads.stringPayload "not patch metadata"]
  }
  expect (Patch.decodeDetails? malformedModernWithLegacy).isNone
    "malformed modern patch data incorrectly fell back to legacy details"

  let duplicateKnown := (Std.HashMap.emptyWithCapacity 1).insert Patch.dataKey {
    payloads := #[Payloads.jsonPayload
      "{\"id\":\"first\",\"id\":\"second\",\"deprecated\":false}"]
  }
  expect (Patch.decodeDetails? duplicateKnown).isNone
    "patch metadata accepted a duplicate known JSON field"

  let emptyDeprecated := (Std.HashMap.emptyWithCapacity 2)
    |>.insert Patch.legacyIdKey (rawPayload "legacy".toUTF8)
    |>.insert Patch.legacyDeprecatedKey (rawPayload ByteArray.empty)
  expect (Patch.decodeDetails? emptyDeprecated).isNone
    "legacy patch marker accepted an empty deprecated byte"
  let invalidUtf8 := emptyDeprecated
    |>.insert Patch.legacyIdKey (rawPayload (bytes #[0xff]))
    |>.insert Patch.legacyDeprecatedKey (rawPayload (bytes #[0]))
  expect (Patch.decodeDetails? invalidUtf8).isNone
    "legacy patch marker accepted an invalid UTF-8 ID"

  match Command.validate (.recordMarker canonical) with
  | .error (.invalidIdentity .markerName name) =>
      expect (name == Patch.markerName)
        "reserved raw patch marker rejection lost its name"
  | .error error => fail s!"reserved patch marker error changed: {repr error}"
  | .ok _ => fail "generic RecordMarker was allowed to impersonate patching"

  for id in #["", "\n\t"] do
    match Command.validate (.setPatchMarker { id, deprecated := false }) with
    | .ok () => pure ()
    | .error error =>
        fail s!"compatible patch ID {repr id} was rejected: {repr error}"
    expect (Patch.decodeDetails?
        (Patch.markerAttributes id false).details == some {
          id
          deprecated := false
        }) s!"compatible patch ID {repr id} did not round-trip"

  let encoded ← match Command.toProto (.setPatchMarker {
      id := unicodeId
      deprecated := true
    }) with
    | .ok command => pure command
    | .error error => fail s!"typed patch marker did not encode: {repr error}"
  expect (encoded.command_type == Temporal.Proto.commandRecordMarker)
    "typed patch marker lowered to the wrong command family"
  match encoded.attributes with
  | some (.record_marker_command_attributes attributes) =>
      expect (Patch.decodeDetails? attributes.details == some {
          id := unicodeId
          deprecated := true
        }) "typed patch marker changed data during wire lowering"
  | _ => fail "typed patch marker omitted its wire attributes"

private def testOldAndPatchedHistory : IO Unit := do
  let oldHistory := replayTask #[] 5 6
  let old ← getOk "old history patch replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend oldHistory
  expect ((← resultString old) == "false|false")
    "history without a marker entered the new branch"
  expect old.matchedCommands.isEmpty
    "history without a marker fabricated a replay command"

  let patchedHistory := replayTask #[patchMarker 5 "change-1"] 6 7
  let patched ← getOk "patched history replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend patchedHistory
  expect ((← resultString patched) == "true|true")
    "recorded patch decision was not retained across Workflow Tasks"
  expect (patched.matchedCommands.size == 1)
    "recorded patch marker was not matched exactly once"
  let some scheduler := patched.finalState.scheduler
    | fail "patched replay lost its scheduler"
  expect (scheduler.patchDecisions == [{ id := "change-1", enabled := true }])
    "patched replay changed its memoized decision"

  let deprecatedHistory := replayTask #[patchMarker 5 "change-1" true] 6 7
  let patchedDeprecated ← getOk "deprecated marker patch replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend
      deprecatedHistory
  expect ((← resultString patchedDeprecated) == "true|true")
    "deprecated marker did not satisfy a retained patched call"

  let deprecateOld ← getOk "deprecatePatch on old history failed" <|
    Engine.run "payments" (registration deprecatingMemoizedWorkflow).frontend
      oldHistory
  expect ((← resultString deprecateOld) == "deprecated" &&
      deprecateOld.matchedCommands.isEmpty)
    "deprecatePatch required a marker in old history"
  let deprecatePatched ← getOk "deprecatePatch on patched history failed" <|
    Engine.run "payments" (registration deprecatingMemoizedWorkflow).frontend
      patchedHistory
  expect ((← resultString deprecatePatched) == "deprecated" &&
      deprecatePatched.matchedCommands.size == 1)
    "deprecatePatch did not match the established marker"

  let deprecateThenPatch ← getOk
      "deprecatePatch memoization on old history failed" <|
    Engine.run "payments" (registration deprecateThenPatchWorkflow).frontend
      oldHistory
  expect ((← resultString deprecateThenPatch) == "enabled=false" &&
      deprecateThenPatch.matchedCommands.isEmpty)
    "deprecatePatch enabled a later patched call on old history"

private def testLegacyMarkerCompatibility : IO Unit := do
  let history := replayTask #[legacyPatchMarker 5 "change-1" false] 6 7
  let replayed ← getOk "legacy patch marker replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend history
  expect ((← resultString replayed) == "true|true")
    "legacy patch marker did not activate the patch"
  expect (replayed.matchedCommands.size == 1)
    "legacy patch marker was not matched by the canonical command"

private def testDeprecatedRemovalAndAdjacentPatch : IO Unit := do
  let removedHistory := replayTask #[patchMarker 5 "retired" true] 6 7
  let removed ← getOk "deprecated patch removal failed" <|
    Engine.run "payments" (registration removedWorkflow).frontend removedHistory
  expect ((← resultString removed) == "removed")
    "deprecated marker removal changed Workflow execution"
  expect removed.matchedCommands.isEmpty
    "removed deprecated marker was treated as an application command"

  let adjacentHistory := replayTask #[
    patchMarker 5 "retired" true,
    patchMarker 6 "staying"
  ] 7 8
  let adjacent ← getOk "deprecated marker beside active patch failed" <|
    Engine.run "payments" (registration adjacentWorkflow).frontend adjacentHistory
  expect ((← resultString adjacent) == "staying=true")
    "ignoring a deprecated marker hid the adjacent active patch"
  expect (adjacent.matchedCommands.size == 1 &&
      adjacent.matchedCommands[0]?.map (·.eventId) == some 6)
    "adjacent active patch matched the wrong History event"

private def testPersistentNotificationsAndOptionalCommands : IO Unit := do
  let movedHistory := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompleted 4 2 3,
    markerRecorded 5 4 (Patch.markerAttributes "change-1" true).details,
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_050,
    workflowTaskCompleted 8 6 7,
    workflowTaskScheduled 9,
    workflowTaskStarted 10 9 1_700_000_100
  ] 7 10
  let moved ← getOk "moved deprecated patch replay failed" <|
    Engine.run "payments" (registration movedPatchWorkflow).frontend movedHistory
  expect ((← resultString moved) == "moved=true")
    "a patch notification was forgotten before its later call"
  expect moved.matchedCommands.isEmpty
    "a reordered deprecated patch manufactured a command match"
  let some scheduler := moved.finalState.scheduler
    | fail "moved patch replay lost its scheduler"
  expect (scheduler.notifiedPatches.contains "change-1")
    "the scheduler did not retain a skipped patch notification"

  let timer := timerStarted 5 4 "timer"
  let matched ← match Replay.matchRecordedCommands #[
      .setPatchMarker { id := "moved", deprecated := true },
      .startTimer { timer_id := "timer" }
    ] 4 #[timer] with
    | .ok matched => pure matched
    | .error error => fail s!"optional patch before Timer failed: {repr error}"
  expect (matched.size == 1 &&
      matched[0]?.map (fun item => (item.commandIndex, item.eventId)) ==
        some (1, 5))
    "an optional patch command consumed the following Timer event"

  let trailing ← match Replay.matchRecordedCommands #[
      .startTimer { timer_id := "timer" },
      .setPatchMarker { id := "moved", deprecated := true }
    ] 4 #[timer] with
    | .ok matched => pure matched
    | .error error => fail s!"trailing optional patch failed: {repr error}"
  expect (trailing.size == 1 && trailing[0]?.map (·.eventId) == some 5)
    "a trailing optional patch changed the preceding command match"

  match Replay.matchRecordedCommands #[
      .setPatchMarker { id := "expected", deprecated := false }
    ] 4 #[markerRecorded 5 4
      (Patch.markerAttributes "actual" false).details] with
  | .error (.operationIdentityMismatch 5 0 .recordMarker "patch_id") => pure ()
  | .error error => fail s!"active patch mismatch error changed: {repr error}"
  | .ok _ => fail "an active marker for a different patch was skipped"

private def testFalsePatchIsSchedulerTransparent : IO Unit := do
  let history := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompleted 4 2 3,
    timerStarted 5 4 "A",
    timerStarted 6 4 "B",
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100
  ] 3 8
  let replayed ← getOk "concurrent false-patch replay failed" <|
    Engine.run "payments" (registration concurrentOldReplayWorkflow).frontend
      history
  expect (replayed.matchedCommands.map (·.eventId) == #[5, 6])
    "a false patch check reordered sibling-fiber commands"
  expect ((← resultString replayed) == "ordered")
    "concurrent false-patch replay changed the Workflow result"

private def testReservedVisibilityUpsertCompatibility : IO Unit := do
  let current ← getOk "current reserved patch upsert failed" <|
    Engine.run "payments" (registration reservedUpsertWorkflow).frontend firstTask
  expect (current.completion.coreUsedFlags == #[2])
    "a current reserved upsert did not activate Core flag 2"
  let some intent := current.completion.intents[0]?
    | fail "current reserved upsert omitted its compatibility command"
  match intent with
  | .upsertSearchAttributes attributes =>
      expect (attributes.search_attributes.any
          (fun value => value.indexed_fields.isEmpty))
        "a current direct TemporalChangeVersion write was not sanitized"
  | _ => fail "reserved upsert changed command family"

  let legacyHistory := replayTask #[patchVisibilityUpsert 5 4 #["legacy"]] 6 7
  let legacy ← getOk "pre-flag reserved upsert replay failed" <|
    Engine.run "payments" (registration reservedUpsertWorkflow).frontend
      legacyHistory
  expect (legacy.matchedCommands.map (·.eventId) == #[5])
    "a pre-flag direct TemporalChangeVersion upsert was not replayed"
  expect ((← resultString legacy) == "upserted")
    "pre-flag reserved upsert changed the Workflow result"

private def testOrdinaryUpsertActivatesPatchCompatibility : IO Unit := do
  let current ← getOk "current ordinary Search Attribute upsert failed" <|
    Engine.run "payments" (registration ordinaryUpsertWorkflow).frontend
      firstTask
  expect (current.completion.coreUsedFlags == #[2])
    "an ordinary current Search Attribute upsert did not activate Core flag 2"
  expect (current.completion.commands.size == 1)
    "an ordinary Search Attribute upsert manufactured patch visibility output"
  let some intent := current.completion.intents[0]?
    | fail "ordinary Search Attribute upsert omitted its intent"
  match intent with
  | .upsertSearchAttributes attributes =>
      let some searchAttributes := attributes.search_attributes
        | fail "ordinary Search Attribute upsert lost its attributes"
      expect (searchAttributes.indexed_fields.contains "CustomerTier" &&
          !searchAttributes.indexed_fields.contains
            Patch.versionSearchAttributeKey)
        "ordinary Search Attribute data was changed by patch compatibility"
  | _ => fail "ordinary Search Attribute upsert changed command family"

private def testCorePatchVisibilityCompatibility : IO Unit := do
  let coreHistory := replayTaskWithCompletion
    workflowTaskCompletedWithPatchUpserts #[
      patchMarker 5 "change-1",
      patchVisibilityUpsert 6 4
    ] 7 8
  let replayed ← getOk "Core patch visibility adjunct replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend coreHistory
  expect ((← resultString replayed) == "true|true")
    "Core patch visibility adjunct changed the patch decision"
  expect (replayed.matchedCommands.size == 1)
    "Core patch visibility adjunct was treated as a language command"

  let replayThenCurrentHistory := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompletedWithPatchUpserts,
    markerRecorded 5 4
      (Patch.markerAttributes "first-change" false).details,
    patchVisibilityUpsert 6 4 #["first-change"],
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_050
  ] 3 8
  let bridged ← getOk "replay-to-current cumulative patch lowering failed" <|
    Engine.run "payments" (registration twoPatchWorkflow).frontend
      replayThenCurrentHistory
  expect bridged.completion.coreUsedFlags.isEmpty
    "an already-observed Core flag was advertised again"
  expect (bridged.completion.commands.size == 2)
    "the current patch after replay did not emit marker and visibility commands"
  let some visibilityCommand := bridged.completion.commands[1]?
    | fail "replay-to-current visibility command was absent"
  match visibilityCommand.attributes with
  | some (.upsert_workflow_search_attributes_command_attributes attributes) =>
      let some searchAttributes := attributes.search_attributes
        | fail "cumulative replay-to-current visibility omitted Search Attributes"
      let some payload := searchAttributes.indexed_fields.get?
          Patch.versionSearchAttributeKey
        | fail "cumulative replay-to-current visibility omitted its reserved key"
      expect (payload.data ==
          "[\"change-1\",\"first-change\"]".toUTF8)
        "replay-to-current visibility did not retain sorted cumulative patch IDs"
  | _ => fail "replay-to-current visibility used the wrong command family"

  let cumulativeHistory := task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompletedWithPatchUpserts,
    markerRecorded 5 4 (Patch.markerAttributes "first-change" false).details,
    patchVisibilityUpsert 6 4 #["first-change"],
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_050,
    workflowTaskCompleted 9 7 8,
    markerRecorded 10 9 (Patch.markerAttributes "change-1" false).details,
    patchVisibilityUpsert 11 9 #["change-1", "first-change"],
    workflowTaskScheduled 12,
    workflowTaskStarted 13 12 1_700_000_100
  ] 8 13
  let cumulative ← getOk "cumulative Core patch flag replay failed" <|
    Engine.run "payments" (registration twoPatchWorkflow).frontend
      cumulativeHistory
  expect ((← resultString cumulative) == "first=true|later=true")
    "Core patch flag was not retained across Workflow Tasks"
  expect (cumulative.matchedCommands.map (·.eventId) == #[5, 10])
    "cumulative Core patch flag consumed the wrong command event"

  let removedCoreHistory := replayTaskWithCompletion
    workflowTaskCompletedWithPatchUpserts #[
      patchMarker 5 "retired" true,
      patchVisibilityUpsert 6 4
    ] 7 8
  let removed ← getOk "deprecated Core patch visibility removal failed" <|
    Engine.run "payments" (registration removedWorkflow).frontend
      removedCoreHistory
  expect ((← resultString removed) == "removed")
    "deprecated Core patch visibility removal changed execution"

  let unflagged := replayTask #[
    patchMarker 5 "change-1",
    patchVisibilityUpsert 6 4
  ] 7 8
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      unflagged with
  | .error (.commandReplay
      (.unexpectedRecordedCommand 6 .upsertSearchAttributes 1)) => pure ()
  | .error error => fail s!"unflagged patch upsert error changed: {repr error}"
  | .ok _ => fail "an unflagged patch visibility upsert was ignored"

  let wrongOwner := replayTaskWithCompletion
    workflowTaskCompletedWithPatchUpserts #[
      patchMarker 5 "change-1",
      patchVisibilityUpsert 6 99
    ] 7 8
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      wrongOwner with
  | .error (.commandReplay
      (.workflowTaskCompletionMismatch 6 1 4 99)) => pure ()
  | .error error => fail s!"patch upsert ownership error changed: {repr error}"
  | .ok _ => fail "a foreign patch visibility upsert was ignored"

  let duplicateKnownFlagHistory := replayTaskWithCompletion
    workflowTaskCompletedWithDuplicateKnownCoreFlags #[
      patchMarker 5 "change-1",
      patchVisibilityUpsert 6 4
    ] 7 8
  let duplicateKnownFlags ← getOk "duplicate known Core flags replay failed" <|
    Engine.run "payments" (registration memoizedWorkflow).frontend
      duplicateKnownFlagHistory
  expect ((← resultString duplicateKnownFlags) == "true|true" &&
      duplicateKnownFlags.matchedCommands.size == 1)
    "duplicate or out-of-order known Core flags interfered with patch flag 2"

private def testRetainedPatchSession : IO Unit := do
  let initialEvents := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompletedWithPatchUpserts,
    patchMarker 5 "first-change",
    patchVisibilityUpsert 6 4 #["first-change"],
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_050
  ]
  let started ← getEngineOk "retained patch session start failed" <|
    Engine.startSession "payments" retainedPatchFrontend
      (task initialEvents 3 8)
  expect (started.finalState == 2 &&
      started.matchedCommands.map (·.eventId) == #[5] &&
      started.completion.coreUsedFlags.isEmpty &&
      started.completion.intents.filterMap patchIntent? == #[{
        id := "second-change"
        deprecated := false
      }])
    "retained patch session did not inherit the replayed patch flag and ID"

  let delta := #[
    workflowTaskCompleted 9 7 8,
    markerRecorded 10 9
      (Patch.markerAttributes "second-change" false).details,
    patchVisibilityUpsert 11 9 #["first-change", "second-change"],
    workflowTaskScheduled 12,
    workflowTaskStarted 13 12 1_700_000_100
  ]
  let advanced ← getEngineOk "retained patch session advance failed" <|
    Engine.advanceSession "payments" started.session (task delta 8 13)
  expect (advanced.finalState == 3 && advanced.activationCount == 1 &&
      advanced.matchedCommands.map (·.eventId) == #[10] &&
      advanced.completion.coreUsedFlags.isEmpty &&
      advanced.completion.intents.filterMap patchIntent? == #[{
        id := "third-change"
        deprecated := false
      }] && advanced.completion.commands.size == 2)
    "retained patch state did not deduplicate old IDs on the next task"
  let some visibilityCommand := advanced.completion.commands[1]?
    | fail "retained patch session omitted cumulative visibility"
  match visibilityCommand.attributes with
  | some (.upsert_workflow_search_attributes_command_attributes attributes) =>
      let some searchAttributes := attributes.search_attributes
        | fail "retained patch visibility omitted Search Attributes"
      let some payload := searchAttributes.indexed_fields.get?
          Patch.versionSearchAttributeKey
        | fail "retained patch visibility omitted TemporalChangeVersion"
      expect (payload.data ==
          "[\"first-change\",\"second-change\",\"third-change\"]".toUTF8)
        "retained patch visibility lost an earlier patch ID"
  | _ => fail "retained patch visibility used the wrong command family"

  let replayed ← getEngineOk "full replay of retained patches failed" <|
    Engine.run "payments" retainedPatchFrontend
      (task (initialEvents ++ delta) 8 13)
  expect (replayed.finalState == advanced.finalState &&
      replayed.completion.intents.filterMap patchIntent? ==
        advanced.completion.intents.filterMap patchIntent? &&
      replayed.completion.coreUsedFlags ==
        advanced.completion.coreUsedFlags &&
      (← encodeWireCommands replayed.completion.commands) ==
        (← encodeWireCommands advanced.completion.commands))
    "retained patch execution diverged from full replay current output"

private def testDeletedAndWrongPatchRejectReplay : IO Unit := do
  let deletedHistory := replayTask #[patchMarker 5 "retired"] 6 7
  match Engine.run "payments" (registration removedWorkflow).frontend
      deletedHistory with
  | .error (.commandReplay
      (.unexpectedRecordedCommand 5 .recordMarker 0)) => pure ()
  | .error error => fail s!"deleted active patch error changed: {repr error}"
  | .ok _ => fail "deleting a non-deprecated patch was accepted"

  let wrongHistory := replayTask #[patchMarker 5 "other-change"] 6 7
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      wrongHistory with
  | .error (.commandReplay
      (.unexpectedRecordedCommand 5 .recordMarker 0)) => pure ()
  | .error error => fail s!"wrong patch ID error changed: {repr error}"
  | .ok _ => fail "an unrelated marker activated the requested patch"

  let duplicateHistory := replayTask #[
    patchMarker 5 "change-1",
    patchMarker 6 "change-1"
  ] 7 8
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      duplicateHistory with
  | .error (.commandReplay
      (.unexpectedRecordedCommand 6 .recordMarker 1)) => pure ()
  | .error error => fail s!"duplicate patch marker error changed: {repr error}"
  | .ok _ => fail "duplicate non-deprecated patch markers were accepted"

private def testMalformedAndWrongOwnerRejectReplay : IO Unit := do
  let malformed := replayTask #[markerRecorded 5 4 <|
    (Std.HashMap.emptyWithCapacity 1).insert Patch.dataKey
      { payloads := #[Payloads.stringPayload "not patch metadata"] }
  ] 6 7
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      malformed with
  | .error (.patchLedger (.malformedDetails 5)) => pure ()
  | .error error => fail s!"malformed patch marker error changed: {repr error}"
  | .ok _ => fail "malformed patch marker was accepted"

  let wrongOwner := replayTask #[markerRecorded 5 99
    (Patch.markerAttributes "change-1" false).details] 6 7
  match Engine.run "payments" (registration memoizedWorkflow).frontend
      wrongOwner with
  | .error (.patchLedger (.wrongWorkflowTaskCompletion 5 4 99)) => pure ()
  | .error error => fail s!"patch marker ownership error changed: {repr error}"
  | .ok _ => fail "patch marker from another Workflow Task was accepted"

def runTests : IO Unit := do
  testCurrentEmissionAndMemoization
  testMarkerFormats
  testOldAndPatchedHistory
  testLegacyMarkerCompatibility
  testDeprecatedRemovalAndAdjacentPatch
  testPersistentNotificationsAndOptionalCommands
  testFalsePatchIsSchedulerTransparent
  testReservedVisibilityUpsertCompatibility
  testOrdinaryUpsertActivatesPatchCompatibility
  testCorePatchVisibilityCompatibility
  testRetainedPatchSession
  testDeletedAndWrongPatchRejectReplay
  testMalformedAndWrongOwnerRejectReplay
  IO.println "Temporal Workflow patch/versioning tests passed"

end Temporal.Test.WorkflowPatch

def main : IO Unit :=
  Temporal.Test.WorkflowPatch.runTests
