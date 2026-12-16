import Temporal.Workflow.Engine

namespace Temporal.Test.Engine

open Temporal.Workflow
open Temporal.Workflow.Engine

abbrev Event := History.Event

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk
    (detail : String) : Except (Engine.Error String) α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def fromStore
    (detail : String) : Except Machine.Store.Error α → Except String α
  | .ok value => pure value
  | .error error => throw s!"{detail}: {repr error}"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "EngineWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled
    (eventId : Int64) (attempt : Int32 := 1) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt })
}

private def workflowTaskStarted
    (eventId scheduledEventId : Int64)
    (seconds : Int64 := 1_700_000_000)
    (historySizeBytes : Int64 := 0)
    (continueAsNewSuggested : Bool := false)
    (suggestContinueAsNewReasons :
      Array Activation.SuggestContinueAsNewReason := #[])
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

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskFailed
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowTaskTimedOut
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskTimedOut with
  attributes := some (.workflow_task_timed_out_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def timerStarted
    (eventId workflowTaskCompletedEventId : Int64)
    (timerId : String := "wake") : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (eventId startedEventId : Int64)
    (timerId : String := "wake") : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def markerRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (markerName : String) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := markerName
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def workflowSignaled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "notice"
    identity := "sender"
  })
}

private abbrev WireQuery := _root_.temporal.api.query.v1.WorkflowQuery

private def task
    (events : Array Event)
    (previousStartedEventId currentStartedEventId : Int64)
    (queries : Std.HashMap String WireQuery := {})
    (nextPageToken : ByteArray := ByteArray.empty) : WorkflowTask := {
  task_token := bytes #[0x01, 0x02]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "EngineWorkflow" }
  workflow_execution_task_queue := some {
    name := "workflow-queue"
    kind := Temporal.Proto.taskQueueKindNormal
  }
  previous_started_event_id := previousStartedEventId
  started_event_id := currentStartedEventId
  history := some { events }
  next_page_token := nextPageToken
  queries
}

private def timerAttributes : Command.StartTimerAttributes := {
  timer_id := "wake"
  start_to_fire_timeout := some { seconds := 5 }
}

private def activityAttributes
    (activityId : String := "after-timer") :
    Command.ScheduleActivityAttributes := {
  activity_id := activityId
  activity_type := some { name := "Process" }
}

private def activityScheduled
    (eventId workflowTaskCompletedEventId : Int64)
    (activityId : String := "after-timer") : Event := {
  event eventId Temporal.Proto.eventActivityTaskScheduled with
  attributes := some (.activity_task_scheduled_event_attributes {
    activity_id := activityId
    activity_type := some { name := "Process" }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def openHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2,
  workflowTaskCompleted 4 2 3,
  timerStarted 5 4,
  timerFired 6 5,
  workflowSignaled 7,
  workflowTaskScheduled 8,
  workflowTaskStarted 9 8 1_700_000_100
]

private def keyedQueries : Std.HashMap String WireQuery :=
  (Std.HashMap.emptyWithCapacity 1).insert "status-request" {
    query_type := "status"
  }

private structure HappyState where
  replaySeq : Option Activation.OperationSeq := none
  currentSeq : Option Activation.OperationSeq := none
  replaying : Array Bool := #[]
  sawTimer : Bool := false
  sawSignal : Bool := false
  sawQuery : Bool := false

private def happyFrontend : Frontend HappyState String := {
  initial := {}
  activate := fun state store activation => do
    let state := {
      state with replaying := state.replaying.push activation.metadata.replaying
    }
    if activation.metadata.replaying then
      unless activation.metadata.workflowTaskStartedEventId.map
          (·.toInt64) == some 3 do
        throw "replay activation used the wrong Workflow Task boundary"
      unless activation.jobs.size == 1 do
        throw "replay activation did not contain only Workflow start"
      let some replayJob := activation.jobs[0]?
        | throw "replay activation omitted Workflow start"
      match replayJob.variant with
      | .startWorkflow _ => pure ()
      | _ => throw "replay activation omitted Workflow start"
      let allocation ← fromStore "Timer allocation failed" <|
        Machine.Store.createTimer store timerAttributes
      pure {
        state := { state with replaySeq := some allocation.seq }
        store := allocation.store
      }
    else
      unless activation.metadata.workflowTaskStartedEventId.map
          (·.toInt64) == some 9 do
        throw "current activation used the wrong Workflow Task boundary"
      unless activation.jobs.size == 3 do
        throw "current activation job count changed"
      let expectedSeq ← match state.replaySeq with
        | some seq => pure seq
        | none => throw "Timer sequence was not retained across replay"
      let some timerJob := activation.jobs[0]?
        | throw "Timer resolution was not first"
      let sawTimer ← match timerJob.variant with
        | .resolveTimer resolution =>
            if resolution.seq == expectedSeq &&
                resolution.resolution == .fired then
              pure true
            else
              throw "Timer resolution identity changed"
        | _ => throw "Timer resolution was not first"
      let some signalJob := activation.jobs[1]?
        | throw "Signal job was not second"
      let sawSignal ← match signalJob.variant with
        | .signalWorkflow signal =>
            if signal.name == "notice" then pure true
            else throw "Signal name changed"
        | _ => throw "Signal job was not second"
      let some queryJob := activation.jobs[2]?
        | throw "Query job was not appended last"
      let sawQuery ← match queryJob.variant with
        | .queryWorkflow query =>
            if query.id == .request "status-request" &&
                query.name == "status" then
              pure true
            else
              throw "Query identity changed"
        | _ => throw "Query job was not appended last"
      let allocation ← fromStore "Activity allocation failed" <|
        Machine.Store.createActivity store .TRY_CANCEL activityAttributes
      pure {
        state := {
          state with
          currentSeq := some allocation.seq
          sawTimer
          sawSignal
          sawQuery
        }
        store := allocation.store
        queryResults := #[{
          id := .request "status-request"
          outcome := .answered {}
        }]
        forceCreateNewWorkflowTask := true
      }
}

private def testReplayToValidatedCurrentCompletion : IO Unit := do
  let polled := task openHistory 3 9 keyedQueries
  let result ← getOk "valid non-sticky execution failed" <|
    Engine.run "payments" happyFrontend polled
  expect (result.activationCount == 2)
    "logical activation count changed"
  expect (result.finalState.replaying == #[true, false])
    "replay/current activation classification changed"
  expect (result.finalState.sawTimer && result.finalState.sawSignal &&
      result.finalState.sawQuery)
    "current activation lost an ordered job"
  expect (result.finalState.replaySeq.map (·.value) == some 1 &&
      result.finalState.currentSeq.map (·.value) == some 2)
    "global operation sequence did not continue through replay"
  expect (result.matchedCommands.map (·.eventId) == #[5] &&
      result.matchedCommands.map (·.kind) == #[.startTimer])
    "the replay Timer command was not matched exactly once"
  expect (result.completion.intents.size == 1 &&
      result.completion.commands.size == 1)
    "the current Activity command was not the sole outgoing command"
  let some outgoing := result.completion.intents[0]?
    | fail "the current completion command was missing"
  match outgoing with
  | .scheduleActivity attributes =>
      expect (attributes.activity_id == "after-timer")
        "the current Activity identity changed"
  | _ => fail "the replay Timer leaked into the outgoing completion"
  let some queryResult :=
      result.completion.queryResults.get? "status-request"
    | fail "the keyed query result was not encoded"
  expect (queryResult.result_type == Temporal.Proto.queryResultTypeAnswered &&
      queryResult.answer.isSome)
    "the keyed query result was not a valid answered result"
  expect result.completion.legacyQueryResult.isNone
    "a keyed query produced a legacy result"
  expect result.completion.forceCreateNewWorkflowTask
    "the current follow-up request was lost"
  let second ← getOk "identical non-sticky rerun failed" <|
    Engine.run "payments" happyFrontend polled
  let firstBytes ← match
      _root_.temporal.api.command.v1.Command.encode
        result.completion.commands[0]! with
    | .ok value => pure value
    | .error _ => fail "first completion command did not encode"
  let secondBytes ← match
      _root_.temporal.api.command.v1.Command.encode
        second.completion.commands[0]! with
    | .ok value => pure value
    | .error _ => fail "second completion command did not encode"
  expect (firstBytes == secondBytes)
    "fresh non-sticky replay did not produce byte-identical output"

private def changedFrontend : Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    if activation.metadata.replaying then
      let allocation ← fromStore "changed Activity allocation failed" <|
        Machine.Store.createActivity store .TRY_CANCEL
          (activityAttributes "changed")
      pure { state := (), store := allocation.store }
    else
      throw "current activation ran after replay nondeterminism"
}

private def testReplayMismatchPrecedesMachineRouting : IO Unit := do
  match Engine.run "payments" changedFrontend (task openHistory 3 9) with
  | .error (.commandReplay (.commandKindMismatch 5 0
      .scheduleActivity .startTimer)) => pure ()
  | .error error => fail s!"replay mismatch changed: {repr error}"
  | .ok _ => fail "changed replay decisions reached the current activation"

private def immediateFrontend
    (replayMarkerName : String) : Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    if activation.metadata.replaying then
      let store ← fromStore "replay marker emission failed" <|
        Machine.Store.emitImmediate store (.recordMarker {
          marker_name := replayMarkerName
        })
      pure { state := (), store }
    else
      let store ← fromStore "current Search Attribute emission failed" <|
        Machine.Store.emitImmediate store (.upsertSearchAttributes {})
      pure { state := (), store }
}

private def testImmediateCommandReplay : IO Unit := do
  let history := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2,
    workflowTaskCompleted 4 2 3,
    markerRecorded 5 4 "checkpoint",
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6
  ]
  let polled := task history 3 7
  let result ← getOk "marker replay and current upsert failed" <|
    Engine.run "payments" (immediateFrontend "checkpoint") polled
  expect (result.matchedCommands.map (·.kind) == #[.recordMarker])
    "persisted marker was not replay-matched"
  expect (result.completion.intents.map Replay.kindOfIntent ==
      #[.upsertSearchAttributes])
    "the replay marker leaked or the current upsert was lost"
  match Engine.run "payments" (immediateFrontend "changed") polled with
  | .error (.commandReplay (.operationIdentityMismatch
      5 0 .recordMarker "marker_name")) => pure ()
  | .error error => fail s!"marker nondeterminism changed: {repr error}"
  | .ok _ => fail "a changed replay marker name was accepted"

private def testTypedMachineHistoryFailure : IO Unit := do
  let malformed := openHistory.set! 5 (timerFired 6 5 "wrong-timer")
  match Engine.run "payments" happyFrontend
      (task malformed 3 9 keyedQueries) with
  | .error (.machineHistory (.timer (.nondeterminism
      (.timerIdMismatch 6 "wake" "wrong-timer")))) => pure ()
  | .error error => fail s!"typed Timer history failure changed: {repr error}"
  | .ok _ => fail "mismatched Timer History reached Workflow code"

private def cancelTimerTurn
    (drainLocal : Bool) : Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => do
    let allocation ← fromStore "local Timer allocation failed" <|
      Machine.Store.createTimer store timerAttributes
    let store ← fromStore "local Timer cancellation failed" <|
      Machine.Store.cancelTimer allocation.store allocation.seq
    if drainLocal then
      let drained := Machine.Store.drainJobs store
      unless drained.jobs.size == 1 do
        throw "local Timer cancellation did not resolve exactly once"
      let some localJob := drained.jobs[0]?
        | throw "local Timer cancellation emitted no job"
      match localJob.variant with
      | .resolveTimer resolution =>
          unless resolution.seq == allocation.seq &&
              resolution.resolution == .canceled do
            throw "local Timer cancellation resolution changed"
      | _ => throw "local Timer cancellation emitted the wrong job"
      pure { state := (), store := drained.store }
    else
      pure { state := (), store }
}

private def currentOnlyTask : WorkflowTask :=
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2
  ] 0 3

private def directQueryTask : WorkflowTask := {
  task #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2,
    workflowTaskCompleted 4 2 3
  ] 3 0 with
  query := some { query_type := "status" }
}

private def testLocalJobQuiescenceAndElision : IO Unit := do
  let result ← getOk "quiescent same-turn cancellation failed" <|
    Engine.run "payments" (cancelTimerTurn true) currentOnlyTask
  expect (result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty)
    "same-turn Timer cancellation was not elided"
  match Engine.run "payments" (cancelTimerTurn false) currentOnlyTask with
  | .error (.undrainedFrontendJobs 3 1) => pure ()
  | .error error => fail s!"local-job quiescence error changed: {repr error}"
  | .ok _ => fail "frontend returned with an undelivered local job"

private def queryOnReplayFrontend : Frontend Unit String := {
  initial := ()
  activate := fun _ store activation =>
    if activation.metadata.replaying then
      pure {
        state := ()
        store
        queryResults := #[{
          id := .request "status-request"
          outcome := .answered {}
        }]
      }
    else
      pure { state := (), store }
}

private def testReplayQueryMisuse : IO Unit := do
  match Engine.run "payments" queryOnReplayFrontend
      (task openHistory 3 9 keyedQueries) with
  | .error (.replayQueryResults 3 1) => pure ()
  | .error error => fail s!"replay query-result error changed: {repr error}"
  | .ok _ => fail "a replay activation returned a query result"

private abbrev WireUpdateRequest :=
  _root_.temporal.api.update.v1.Request

private def updatePayloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := bytes #[value] }]
}

private def updateRequest (updateId : String) : WireUpdateRequest := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name := "set-status"
    args := some (updatePayloads 0x41)
  }
  request_id := s!"{updateId}-request"
}

private def updateAdmitted (eventId : Int64) (updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED with
  attributes := some (.workflow_execution_update_admitted_event_attributes {
    request := some (updateRequest updateId)
  })
}

private def updateAccepted
    (eventId sequencingEventId : Int64)
    (messageId updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED with
  attributes := some (.workflow_execution_update_accepted_event_attributes {
    protocol_instance_id := updateId
    accepted_request_message_id := messageId
    accepted_request_sequencing_event_id := sequencingEventId
    accepted_request := some (updateRequest updateId)
  })
}

private def updateCompleted
    (eventId acceptedEventId : Int64) (updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED with
  attributes := some (.workflow_execution_update_completed_event_attributes {
    «meta» := some {
      update_id := updateId
      identity := "client-1"
    }
    accepted_event_id := acceptedEventId
    outcome := some {
      value := some (.success (updatePayloads 0x52))
    }
  })
}

private structure UpdateReplayState where
  reconstructed : Bool := false
  interleaved : Bool := false
  currentActivations : Nat := 0

private def updateReplayFrontend : Frontend UpdateReplayState String := {
  initial := {}
  activate := fun state store activation => do
    if activation.metadata.replaying then
      unless activation.jobs.size == 3 do
        throw "Update replay activation job count changed"
      let some startJob := activation.jobs[0]?
        | throw "Update replay activation omitted Workflow start"
      match startJob.variant with
      | .startWorkflow _ => pure ()
      | _ => throw "Workflow start was not first during Update replay"
      let some updateJob := activation.jobs[1]?
        | throw "Update replay activation omitted the reconstructed request"
      let update ← match updateJob.variant with
        | .updateWorkflow update => pure update
        | _ => throw "reconstructed Update was not sequenced before the Signal"
      unless updateJob.sourceEventId.map (·.toInt64) == some 1 &&
          update.replayAccepted &&
          update.requestMessageId == "request-1" &&
          update.protocolInstanceId == "update-1" &&
          update.sequencingEventId.toInt64 == 1 &&
          update.request.input.map (·.name) == some "set-status" do
        throw "reconstructed Update lost its canonical request correlation"
      let some signalJob := activation.jobs[2]?
        | throw "Update replay activation omitted the later Signal"
      match signalJob.variant with
      | .signalWorkflow signal =>
          unless signalJob.sourceEventId.map (·.toInt64) == some 2 &&
              signal.name == "notice" do
            throw "later Signal changed during Update replay"
      | _ => throw "later Signal was not ordered after the reconstructed Update"
      pure {
        state := { state with reconstructed := true, interleaved := true }
        store
        updateResults := #[
          { update, response := .accept },
          { update, response := .completeSuccess (updatePayloads 0x52) }
        ]
      }
    else
      unless activation.jobs.isEmpty do
        throw "current activation redelivered replay-only work"
      pure {
        state := {
          state with currentActivations := state.currentActivations + 1
        }
        store
      }
}

private def testReplayUpdateProtocolSettlement : IO Unit := do
  let history := #[
    workflowStarted,
    workflowSignaled 2,
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3,
    workflowTaskCompleted 5 3 4,
    updateAccepted 6 1 "request-1" "update-1",
    updateCompleted 7 6 "update-1",
    workflowTaskScheduled 8,
    workflowTaskStarted 9 8
  ]
  let result ← getOk "non-sticky Update replay failed" <|
    Engine.run "payments" updateReplayFrontend (task history 4 9)
  expect (result.activationCount == 2 &&
      result.finalState.reconstructed &&
      result.finalState.interleaved &&
      result.finalState.currentActivations == 1)
    "Update replay did not reconstruct exactly one ordered replay activation"
  expect (result.matchedCommands.map (·.commandIndex) == #[0, 1] &&
      result.matchedCommands.map (·.eventId) == #[6, 7] &&
      result.matchedCommands.map (·.kind) ==
        #[.protocolMessage, .protocolMessage])
    "Update acceptance and completion did not replay-match their History events"
  expect (result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty &&
      result.completion.messages.isEmpty)
    "the current completion resent replay-only Update protocol output"

private def admittedUpdateFrontend : Frontend Bool String := {
  initial := false
  activate := fun _ store activation => do
    if activation.metadata.replaying then
      throw "durable Update admission was incorrectly classified as replay"
    unless activation.jobs.size == 2 do
      throw "durable Update admission activation job count changed"
    let some startJob := activation.jobs[0]?
      | throw "durable Update admission omitted Workflow start"
    match startJob.variant with
    | .startWorkflow _ => pure ()
    | _ => throw "Workflow start was not first for durable Update admission"
    let some updateJob := activation.jobs[1]?
      | throw "durable Update admission omitted its synthesized Update job"
    let update ← match updateJob.variant with
      | .updateWorkflow update => pure update
      | _ => throw "durable Update admission produced the wrong job family"
    unless updateJob.sourceEventId.map (·.toInt64) == some 2 &&
        update.requestMessageId == "update-live/request" &&
        update.protocolInstanceId == "update-live" &&
        update.sequencingEventId.toInt64 == 2 &&
        !update.replayAccepted &&
        update.request.request_id == "update-live-request" &&
        update.request.input.map (·.name) == some "set-status" do
      throw "durable Update admission lost canonical request correlation"
    let store ← fromStore "current Update terminal selection failed" <|
      Machine.Store.selectTerminal store (.completeWorkflow {})
    pure {
      state := true
      store
      updateResults := #[
        { update, response := .accept },
        { update, response := .completeSuccess (updatePayloads 0x52) }
      ]
    }
}

private def testCurrentAdmittedUpdateSettlement : IO Unit := do
  let history := #[
    workflowStarted,
    updateAdmitted 2 "update-live",
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3
  ]
  let result ← getOk "current durable Update admission failed" <|
    Engine.run "payments" admittedUpdateFrontend (task history 0 4)
  expect (result.activationCount == 1 && result.finalState)
    "current durable Update admission did not reach exactly one activation"
  expect (result.completion.intents.map Replay.kindOfIntent ==
      #[.protocolMessage, .protocolMessage, .completeWorkflow] &&
      result.completion.commands.map (·.command_type) == #[
        Temporal.Proto.commandProtocolMessage,
        Temporal.Proto.commandProtocolMessage,
        Temporal.Proto.commandCompleteWorkflowExecution
      ] &&
      result.completion.messages.size == 2)
    "current Update protocol commands did not precede the terminal command"

  let some acceptanceMessage := result.completion.messages[0]?
    | fail "current Update omitted its acceptance message"
  let some completionMessage := result.completion.messages[1]?
    | fail "current Update omitted its completion message"
  expect (acceptanceMessage.id == "update-live/request/accept" &&
      completionMessage.id == "update-live/request/complete" &&
      acceptanceMessage.protocol_instance_id == "update-live" &&
      completionMessage.protocol_instance_id == "update-live")
    "current Update protocol envelopes lost their lifecycle correlation"

  let some acceptanceBody := acceptanceMessage.body
    | fail "current Update acceptance omitted its Any body"
  expect (acceptanceBody.type_url == UpdateBoundary.acceptanceTypeUrl)
    "current Update acceptance used the wrong canonical Any type"
  let acceptance ← match
      _root_.temporal.api.update.v1.Acceptance.decode acceptanceBody.value with
    | .ok acceptance => pure acceptance
    | .error _ => fail "current Update acceptance body did not decode"
  expect (acceptance.accepted_request_message_id ==
      "update-live/request" &&
      acceptance.accepted_request_sequencing_event_id == 2 &&
      (acceptance.accepted_request.bind (·.«meta»)).map
        (·.update_id) == some "update-live")
    "current Update acceptance did not echo its admitted request"

  let some completionBody := completionMessage.body
    | fail "current Update completion omitted its Any body"
  expect (completionBody.type_url == UpdateBoundary.responseTypeUrl)
    "current Update completion used the wrong canonical Any type"
  let response ← match
      _root_.temporal.api.update.v1.Response.decode completionBody.value with
    | .ok response => pure response
    | .error _ => fail "current Update completion body did not decode"
  expect (response.«meta».map (·.update_id) == some "update-live")
    "current Update completion lost its Update ID"
  let some outcome := response.outcome
    | fail "current Update completion omitted its Outcome"
  match outcome.value with
  | some (.success payloads) =>
      expect (payloads.payloads[0]?.map (·.data) == some (bytes #[0x52]))
        "current Update completion changed its result payload"
  | _ => fail "current Update completion used the wrong Outcome variant"

  for index in [0:result.completion.messages.size] do
    let command := result.completion.commands[index]!
    let envelope := result.completion.messages[index]!
    match command.attributes with
    | some (.protocol_message_command_attributes attributes) =>
        expect (attributes.message_id == envelope.id)
          "current Update protocol command did not reference its message"
    | _ => fail "current Update command used the wrong attributes"

private structure RetainedUpdateState where
  update : Option Activation.WorkflowUpdate := none
  phase : Nat := 0

private def retainedUpdateFrontend : Frontend RetainedUpdateState String := {
  initial := {}
  activate := fun state store activation =>
    match state.phase with
    | 0 => do
        let some updateJob := activation.jobs.find? fun job =>
            match job.variant with
            | .updateWorkflow _ => true
            | _ => false
          | throw "retained Update admission was not delivered"
        let update ← match updateJob.variant with
          | .updateWorkflow update => pure update
          | _ => throw "retained Update job changed family"
        pure {
          state := { update := some update, phase := 1 }
          store
          updateResults := #[{ update, response := .accept }]
        }
    | 1 => do
        let some update := state.update
          | throw "retained Update lost its canonical request"
        pure {
          state := { state with phase := 2 }
          store
          updateResults := #[{
            update
            response := .completeSuccess (updatePayloads 0x52)
          }]
        }
    | _ => pure { state := { state with phase := state.phase + 1 }, store }
}

private def testRetainedUpdateAcrossWorkflowTasks : IO Unit := do
  let acceptanceOnlyHistory := #[
    workflowStarted,
    updateAdmitted 2 "update-live",
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3
  ]
  let accepted ← getOk "accept-only Update activation failed" <|
    Engine.run "payments" retainedUpdateFrontend
      (task acceptanceOnlyHistory 0 4)
  expect (accepted.finalState.phase == 1 &&
      accepted.completion.intents.map Replay.kindOfIntent ==
        #[.protocolMessage] &&
      accepted.completion.messages.map (·.id) ==
        #["update-live/request/accept"])
    "accept-only Update did not remain open after its first Workflow Task"

  let completionHistory := acceptanceOnlyHistory ++ #[
    workflowTaskCompleted 5 3 4,
    updateAccepted 6 2 "update-live/request" "update-live",
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7
  ]
  let completed ← getOk "later Update completion failed" <|
    Engine.run "payments" retainedUpdateFrontend
      (task completionHistory 4 8)
  expect (completed.finalState.phase == 2 &&
      completed.matchedCommands.map (·.eventId) == #[6] &&
      completed.completion.intents.map Replay.kindOfIntent ==
        #[.protocolMessage] &&
      completed.completion.messages.map (·.id) ==
        #["update-live/request/complete"])
    "later Workflow Task did not complete its retained Update"

  let replayedCompletionHistory := completionHistory ++ #[
    workflowTaskCompleted 9 7 8,
    updateCompleted 10 6 "update-live",
    workflowTaskScheduled 11,
    workflowTaskStarted 12 11
  ]
  let replayed ← getOk "cross-task Update completion replay failed" <|
    Engine.run "payments" retainedUpdateFrontend
      (task replayedCompletionHistory 8 12)
  expect (replayed.finalState.phase == 3 &&
      replayed.matchedCommands.map (·.eventId) == #[6, 10] &&
      replayed.matchedCommands.map (·.kind) ==
        #[.protocolMessage, .protocolMessage] &&
      replayed.completion.intents.isEmpty &&
      replayed.completion.messages.isEmpty)
    "cross-task Update lifecycle did not replay to a quiet current activation"

private def testRetainedSessionUpdateLifecycle : IO Unit := do
  let initialHistory := #[
    workflowStarted,
    updateAdmitted 2 "update-live",
    workflowTaskScheduled 3,
    workflowTaskStarted 4 3
  ]
  let started ← getOk "retained Update session start failed" <|
    Engine.startSession "payments" retainedUpdateFrontend
      (task initialHistory 0 4)
  expect (started.finalState.phase == 1 &&
      started.completion.messages.map (·.id) ==
        #["update-live/request/accept"])
    "retained Update session did not preserve its accepted request"

  let acceptanceDelta := #[
    workflowTaskCompleted 5 3 4,
    updateAccepted 6 2 "update-live/request" "update-live",
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7
  ]
  let completed ← getOk "retained Update session completion failed" <|
    Engine.advanceSession "payments" started.session
      (task acceptanceDelta 4 8)
  expect (completed.finalState.phase == 2 &&
      completed.matchedCommands.map (·.eventId) == #[6] &&
      completed.completion.messages.map (·.id) ==
        #["update-live/request/complete"])
    "retained Update acceptance ledger or request state was lost"

  let completionDelta := #[
    workflowTaskCompleted 9 7 8,
    updateCompleted 10 6 "update-live",
    workflowTaskScheduled 11,
    workflowTaskStarted 12 11
  ]
  let settled ← getOk "retained Update session settlement failed" <|
    Engine.advanceSession "payments" completed.session
      (task completionDelta 8 12)
  expect (settled.finalState.phase == 3 &&
      settled.matchedCommands.map (·.eventId) == #[10] &&
      settled.matchedCommands.map (·.kind) == #[.protocolMessage] &&
      settled.completion.intents.isEmpty &&
      settled.completion.messages.isEmpty)
    "retained Update completion ledger did not settle on the next task"

  let fullHistory := initialHistory ++ acceptanceDelta ++ completionDelta
  let replayed ← getOk "full replay of retained Update session failed" <|
    Engine.run "payments" retainedUpdateFrontend (task fullHistory 8 12)
  expect (replayed.finalState.phase == settled.finalState.phase &&
      replayed.completion.intents.isEmpty &&
      replayed.completion.messages.isEmpty &&
      replayed.completion.commands.isEmpty &&
      replayed.matchedCommands.map (·.eventId) == #[6, 10])
    "retained Update session diverged from full replay"

private def mutatingQueryFrontend
    (emitIntent forceCreateNewWorkflowTask : Bool) :
    Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    if activation.metadata.workflowTaskStartedEventId.isSome then
      pure { state := (), store }
    else
      let store ←
        if emitIntent then
          fromStore "query mutation emission failed" <|
            Machine.Store.emitImmediate store (.upsertSearchAttributes {})
        else
          pure store
      pure {
        state := ()
        store
        queryResults := #[{
          id := .legacy
          outcome := .answered {}
        }]
        forceCreateNewWorkflowTask
      }
}

private def testDirectQueryMutationIsRejected : IO Unit := do
  match Engine.run "payments" (mutatingQueryFrontend true false)
      directQueryTask with
  | .error (.querySnapshotMutation 1 false) => pure ()
  | .error error => fail s!"direct-query command error changed: {repr error}"
  | .ok _ => fail "a direct-query command was silently discarded"
  match Engine.run "payments" (mutatingQueryFrontend false true)
      directQueryTask with
  | .error (.querySnapshotMutation 0 true) => pure ()
  | .error error => fail s!"direct-query force error changed: {repr error}"
  | .ok _ => fail "a direct-query follow-up request was silently discarded"

private structure CountState where
  calls : Nat := 0
  startedEventId : Int64 := 0

private def countingFrontend : Frontend CountState String := {
  initial := {}
  activate := fun state store activation =>
    pure {
      state := {
        calls := state.calls + 1
        startedEventId := activation.metadata.workflowTaskStartedEventId.map
          (·.toInt64) |>.getD 0
      }
      store
    }
}

private def testFailedPhysicalAttemptIsFolded : IO Unit := do
  let history := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2,
    workflowTaskFailed 4 2 3,
    workflowTaskScheduled 5,
    workflowTaskStarted 6 5
  ]
  let result ← getOk "failed physical attempt was not folded" <|
    Engine.run "payments" countingFrontend (task history 0 6)
  expect (result.activationCount == 1 &&
      result.finalState.calls == 1 &&
      result.finalState.startedEventId == 6)
    "a failed physical attempt created a frontend activation"
  let timeout := { event 6 Temporal.Proto.eventWorkflowTaskTimedOut with
    attributes := some (.workflow_task_timed_out_event_attributes {
      scheduled_event_id := 5
      started_event_id := 0
      timeout_type := .TIMEOUT_TYPE_SCHEDULE_TO_START
    }) }
  let prefixEvents := #[workflowStarted, workflowTaskScheduled 2,
    workflowTaskStarted 3 2, workflowTaskCompleted 4 2 3,
    workflowTaskScheduled 5, timeout]
  let recovered ← getOk "sticky timeout prevented normal queue recovery" <|
    Engine.run "payments" countingFrontend (task (prefixEvents ++
      #[workflowTaskScheduled 7, workflowTaskStarted 8 7]) 3 8)
  expect (recovered.activationCount == 2 && recovered.finalState.startedEventId == 8)
    "unstarted sticky timeout created an activation"
  expect (History.normalizeQuerySnapshot (task prefixEvents 3 0)).isOk
    "unstarted sticky timeout poisoned the direct Query snapshot"
  expect (!(History.normalizeQuerySnapshot (task (prefixEvents.pop.push
    (workflowTaskTimedOut 6 5 0)) 3 0)).isOk)
    "accepted an unstarted timeout without a schedule-to-start cause"

private def terminalFrontend (duplicate : Bool) : Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => do
    let allocation ← fromStore "terminal Timer allocation failed" <|
      Machine.Store.createTimer store {
        timer_id := "before-close"
      }
    let store ← fromStore "terminal selection failed" <|
      Machine.Store.selectTerminal allocation.store (.completeWorkflow {})
    let store ←
      if duplicate then
        fromStore "duplicate terminal selection failed early" <|
          Machine.Store.selectTerminal store (.cancelWorkflow {})
      else
        pure store
    pure { state := (), store }
}

private def testTerminalFinalization : IO Unit := do
  let result ← getOk "ordered terminal completion failed" <|
    Engine.run "payments" (terminalFrontend false) currentOnlyTask
  expect (result.completion.intents.size == 2)
    "terminal completion command count changed"
  let some first := result.completion.intents[0]?
    | fail "the command before terminal was missing"
  let some second := result.completion.intents[1]?
    | fail "the terminal command was missing"
  match first, second with
  | .startTimer attributes, .completeWorkflow _ =>
      expect (attributes.timer_id == "before-close")
        "the command before terminal changed"
  | _, _ => fail "terminal command was not final"
  match Engine.run "payments" (terminalFrontend true) currentOnlyTask with
  | .error (.machineFinalization (.terminal
      (.duplicateTerminalIntent 1 2))) => pure ()
  | .error error => fail s!"duplicate terminal error changed: {repr error}"
  | .ok _ => fail "duplicate terminal intents were finalized"

private structure SessionState where
  phase : Nat := 0
  timerSeq : Option Activation.OperationSeq := none
  startedEventIds : Array Int64 := #[]
  historyLengths : Array Nat := #[]
  contexts : Array Activation.WorkflowContext := #[]
  timerResolved : Bool := false
  queryCalls : Nat := 0
  queryHistoryLengths : Array Nat := #[]
  queryTimestamps : Array Int64 := #[]
  queryContexts : Array Activation.WorkflowContext := #[]

private def sameDurableContext
    (left right : Activation.WorkflowContext) : Bool :=
  left.temporalNamespace == right.temporalNamespace &&
    left.workflowId == right.workflowId &&
    left.runId == right.runId &&
    left.workflowType == right.workflowType &&
    left.taskQueue == right.taskQueue &&
    left.originalExecutionRunId == right.originalExecutionRunId &&
    left.firstExecutionRunId == right.firstExecutionRunId &&
    left.continuedExecutionRunId == right.continuedExecutionRunId &&
    left.attempt == right.attempt &&
    left.historyLength == right.historyLength &&
    left.historySizeBytes == right.historySizeBytes &&
    left.continueAsNewSuggested == right.continueAsNewSuggested &&
    left.suggestContinueAsNewReasons == right.suggestContinueAsNewReasons &&
    left.targetWorkerDeploymentVersionChanged ==
      right.targetWorkerDeploymentVersionChanged

private def sameDurableContexts
    (left right : Array Activation.WorkflowContext) : Bool :=
  left.size == right.size &&
    (left.zip right).all fun contexts =>
      sameDurableContext contexts.1 contexts.2

private def expectedContext
    (historyLength : Nat) (historySizeBytes : UInt64)
    (isReplaying : Bool)
    (continueAsNewSuggested : Bool := false)
    (suggestContinueAsNewReasons :
      Array Activation.SuggestContinueAsNewReason := #[])
    (targetWorkerDeploymentVersionChanged : Bool := false) :
    Activation.WorkflowContext := {
  temporalNamespace := "payments"
  workflowId := "workflow-1"
  runId := "run-1"
  workflowType := "EngineWorkflow"
  taskQueue := "workflow-queue"
  originalExecutionRunId := "run-1"
  firstExecutionRunId := "run-1"
  continuedExecutionRunId := ""
  attempt := 1
  isReplaying
  historyLength
  historySizeBytes
  continueAsNewSuggested
  suggestContinueAsNewReasons
  targetWorkerDeploymentVersionChanged
}

private def initialSessionContext (isReplaying : Bool) :
    Activation.WorkflowContext :=
  expectedContext 3 300 isReplaying

private def timerSessionContext (isReplaying : Bool) :
    Activation.WorkflowContext :=
  expectedContext 8 800 isReplaying true #[
    .SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE,
    .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_HISTORY_EVENTS
  ] true

private def caughtUpSessionContext (isReplaying : Bool) :
    Activation.WorkflowContext :=
  expectedContext 12 1200 isReplaying true #[
    .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES
  ]

private def sessionFrontend : Frontend SessionState String := {
  initial := {}
  activate := fun state store activation =>
    match activation.metadata.workflowTaskStartedEventId with
    | some startedEventId => do
        let startedEventId := startedEventId.toInt64
        let state := {
          state with
          startedEventIds := state.startedEventIds.push startedEventId
          historyLengths := state.historyLengths.push
            activation.metadata.historyLength
          contexts := state.contexts.push activation.metadata.workflowContext
        }
        match state.phase with
        | 0 => do
            unless startedEventId == 3 do
              throw "retained Workflow start moved to another task"
            unless activation.jobs.size == 1 do
              throw "retained Workflow start job count changed"
            let some startJob := activation.jobs[0]?
              | throw "retained Workflow start job was missing"
            match startJob.variant with
            | .startWorkflow _ => pure ()
            | _ => throw "retained Workflow start job changed family"
            let allocation ← fromStore "retained Timer allocation failed" <|
              Machine.Store.createTimer store timerAttributes
            pure {
              state := {
                state with
                phase := 1
                timerSeq := some allocation.seq
              }
              store := allocation.store
            }
        | 1 => do
            unless activation.jobs.size == 1 do
              throw "retained Timer activation job count changed"
            let some timerJob := activation.jobs[0]?
              | throw "retained Timer resolution was missing"
            let some expectedSeq := state.timerSeq
              | throw "retained Timer sequence was lost"
            match timerJob.variant with
            | .resolveTimer resolution =>
                unless resolution.seq == expectedSeq &&
                    resolution.resolution == .fired do
                  throw "retained Timer resolution changed"
            | _ => throw "retained Timer resolution changed family"
            let allocation ← fromStore "retained Activity allocation failed" <|
              Machine.Store.createActivity store .TRY_CANCEL activityAttributes
            pure {
              state := {
                state with
                phase := 2
                timerResolved := true
              }
              store := allocation.store
              forceCreateNewWorkflowTask := true
            }
        | _ => do
            unless activation.jobs.isEmpty do
              throw "quiet retained activation received an unexpected job"
            pure {
              state := { state with phase := state.phase + 1 }
              store
            }
    | none => do
        unless activation.jobs.size == 1 do
          throw "retained Query activation job count changed"
        let some queryJob := activation.jobs[0]?
          | throw "retained Query job was missing"
        match queryJob.variant with
        | .queryWorkflow query =>
            unless query.id == .legacy && query.name == "status" do
              throw "retained Query identity changed"
        | _ => throw "retained Query job changed family"
        pure {
          state := {
            state with
            queryCalls := state.queryCalls + 1
            queryHistoryLengths := state.queryHistoryLengths.push
              activation.metadata.historyLength
            queryTimestamps := state.queryTimestamps.push
              activation.metadata.timestamp.seconds
            queryContexts := state.queryContexts.push
              activation.metadata.workflowContext
          }
          store
          queryResults := #[{
            id := .legacy
            outcome := .answered {
              payloads := #[{ data := bytes #[UInt8.ofNat state.phase] }]
            }
          }]
        }
}

private def sessionInitialHistory : Array Event := #[
  workflowStarted,
  workflowTaskScheduled 2,
  workflowTaskStarted 3 2 (historySizeBytes := 300)
]

private def sessionDeltaHistory : Array Event := #[
  workflowTaskCompleted 4 2 3,
  timerStarted 5 4,
  timerFired 6 5,
  workflowTaskScheduled 7,
  workflowTaskStarted 8 7 1_700_000_100
    (historySizeBytes := 800)
    (continueAsNewSuggested := true)
    (suggestContinueAsNewReasons := #[
      .SUGGEST_CONTINUE_AS_NEW_REASON_HISTORY_SIZE_TOO_LARGE,
      .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_HISTORY_EVENTS
    ])
    (targetWorkerDeploymentVersionChanged := true)
]

private def sessionInitialTask : WorkflowTask :=
  task sessionInitialHistory 0 3

private def sessionDeltaTask : WorkflowTask :=
  task sessionDeltaHistory 3 8

private def encodeWireCommand
    (detail : String) (command : Engine.WireCommand) : IO ByteArray :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .ok encoded => pure encoded
  | .error _ => fail detail

private def assertAdvancedSessionShape
    (result : SessionResult SessionState String) : IO Unit := do
  expect (result.finalState.phase == 2 &&
      result.finalState.timerResolved &&
      result.finalState.timerSeq.map (·.value) == some 1 &&
      result.finalState.startedEventIds == #[3, 8])
    "retained Timer state did not advance exactly once"
  expect (result.finalState.historyLengths == #[3, 8])
    "incremental activation did not report each absolute History frontier"
  expect (result.finalState.contexts == #[
      initialSessionContext false,
      timerSessionContext false
    ])
    "incremental activation changed canonical Workflow context metadata"
  expect (result.activationCount == 1)
    "an incremental poll executed the wrong number of logical activations"
  expect (result.matchedCommands.map (·.eventId) == #[5] &&
      result.matchedCommands.map (·.kind) == #[.startTimer])
    "incremental execution did not settle the cached Timer command"
  expect (result.finalStore.nextOperationSeq == 3 &&
      result.finalStore.timers.size == 1 &&
      result.finalStore.activities.size == 1 &&
      Machine.Store.commandPlanSize result.finalStore == 0)
    "incremental operation-store shape diverged"
  let some timer := result.finalStore.timers[0]?
    | fail "incremental Timer machine was missing"
  expect (timer.machine.state == .fired &&
      timer.startedEventId.map (·.toInt64) == some 5)
    "incremental Timer machine did not retain its durable identity"
  let some activity := result.finalStore.activities[0]?
    | fail "incremental Activity machine was missing"
  match activity.machine.state with
  | .scheduled none => pure ()
  | _ => fail "incremental Activity was not finalized for the current completion"
  expect (result.finalStore.lastHistoryEventId.map (·.toInt64) == some 8 &&
      result.finalStore.lastWorkflowTaskCompletedEventId.map (·.toInt64) ==
        some 4)
    "incremental store History frontier changed"
  expect (result.completion.intents.size == 1 &&
      result.completion.commands.size == 1 &&
      result.completion.messages.isEmpty &&
      result.completion.queryResults.isEmpty &&
      result.completion.legacyQueryResult.isNone &&
      result.completion.forceCreateNewWorkflowTask &&
      result.completion.coreUsedFlags ==
        #[SdkMetadata.coreIdAndTypeChecks])
    "incremental current completion shape changed"
  let some outgoing := result.completion.intents[0]?
    | fail "incremental current completion lost its Activity"
  match outgoing with
  | .scheduleActivity attributes =>
      expect (attributes.activity_id == "after-timer" &&
          attributes.activity_type.map (·.name) == some "Process")
        "incremental Activity command identity changed"
  | _ => fail "incremental current completion lost its Activity"

private def retainedLegacyQueryTask
    (events : Option (Array Event) := none)
    (previousStartedEventId : Int64 := 3) : WorkflowTask := {
  sessionInitialTask with
  history := events.map fun events => { events }
  previous_started_event_id := previousStartedEventId
  started_event_id := 0
  query := some { query_type := "status" }
}

private def assertRetainedLegacyAnswer
    (detail : String) (expectedPhase : UInt8)
    (result : Result SessionState) : IO Unit := do
  let some legacy := result.completion.legacyQueryResult
    | fail s!"{detail}: legacy result was missing"
  expect (legacy.result_type == Temporal.Proto.queryResultTypeAnswered)
    s!"{detail}: legacy result was not answered"
  let some answer := legacy.answer
    | fail s!"{detail}: legacy answer payloads were missing"
  let some payload := answer.payloads[0]?
    | fail s!"{detail}: legacy answer payload was missing"
  expect (payload.data == bytes #[expectedPhase])
    s!"{detail}: legacy answer observed the wrong cached phase"
  expect (result.completion.intents.isEmpty &&
      result.completion.commands.isEmpty &&
      result.completion.messages.isEmpty &&
      result.completion.queryResults.isEmpty &&
      !result.completion.forceCreateNewWorkflowTask)
    s!"{detail}: retained Query fabricated Workflow Task output"

private def testRetainedLegacyQueryIsImmutable : IO Unit := do
  let started ← getOk "retained Query session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask

  let cached ← getOk "History-free retained Query failed" <|
    Engine.querySession "payments" started.session retainedLegacyQueryTask
  assertRetainedLegacyAnswer "History-free retained Query" 1 cached
  expect (cached.activationCount == 1 &&
      cached.matchedCommands.isEmpty &&
      cached.finalState.phase == 1 &&
      cached.finalState.queryCalls == 1 &&
      cached.finalState.queryHistoryLengths == #[3] &&
      cached.finalState.queryTimestamps == #[1_700_000_000] &&
      cached.finalState.queryContexts == #[initialSessionContext true])
    "History-free retained Query did not use the exact cached snapshot"

  let settledTail := #[
    workflowTaskCompleted 4 2 3,
    timerStarted 5 4
  ]
  let settled ← getOk "retained Query settlement delta failed" <|
    Engine.querySession "payments" started.session
      (retainedLegacyQueryTask (some settledTail))
  assertRetainedLegacyAnswer "retained Query settlement delta" 1 settled
  expect (settled.activationCount == 1 &&
      settled.finalState.queryCalls == 1 &&
      settled.finalState.queryHistoryLengths == #[5] &&
      settled.finalState.queryTimestamps == #[1_700_000_000] &&
      settled.finalState.queryContexts == #[expectedContext 5 300 true] &&
      settled.matchedCommands.map (·.eventId) == #[5] &&
      settled.matchedCommands.map (·.kind) == #[.startTimer])
    "retained Query did not validate its optional command-settlement delta"
  let some timer := settled.finalStore.timers[0]?
    | fail "retained Query settlement lost its Timer machine"
  match timer.machine.state with
  | .started => pure ()
  | _ => fail "retained Query settlement did not start its Timer machine"

  for (name, outcome) in #[
      ("failed", workflowTaskFailed 8 6 7),
      ("timed-out", workflowTaskTimedOut 8 6 7)
    ] do
    let physicalAttempt := #[
      workflowTaskCompleted 4 2 3,
      timerStarted 5 4,
      workflowTaskScheduled 6,
      workflowTaskStarted 7 6 1_700_000_050
        (historySizeBytes := 700)
        (continueAsNewSuggested := true)
        (suggestContinueAsNewReasons := #[
          .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES
        ])
        (targetWorkerDeploymentVersionChanged := true),
      outcome
    ]
    let folded ← getOk s!"retained Query {name} attempt failed" <|
      Engine.querySession "payments" started.session
        (retainedLegacyQueryTask (some physicalAttempt))
    assertRetainedLegacyAnswer s!"retained Query {name} attempt" 1 folded
    expect (folded.activationCount == 1 &&
        folded.finalState.phase == 1 &&
        folded.finalState.queryHistoryLengths == #[8] &&
        folded.finalState.queryTimestamps == #[1_700_000_050] &&
        folded.finalState.queryContexts == #[expectedContext 8 700 true true #[
          .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES
        ] true] &&
        folded.matchedCommands.map (·.eventId) == #[5])
      s!"retained Query activated a {name} physical Workflow Task"

  let catchUpTail := sessionDeltaHistory ++ #[
    workflowTaskCompleted 9 7 8,
    activityScheduled 10 9
  ]
  let caughtUp ← getOk "retained Query replay catch-up failed" <|
    Engine.querySession "payments" started.session
      (retainedLegacyQueryTask (some catchUpTail) 8)
  assertRetainedLegacyAnswer "retained Query replay catch-up" 2 caughtUp
  expect (caughtUp.activationCount == 2 &&
      caughtUp.finalState.phase == 2 &&
      caughtUp.finalState.timerResolved &&
      caughtUp.finalState.queryCalls == 1 &&
      caughtUp.finalState.queryHistoryLengths == #[10] &&
      caughtUp.finalState.queryTimestamps == #[1_700_000_100] &&
      caughtUp.finalState.queryContexts == #[{
        timerSessionContext true with historyLength := 10
      }] &&
      caughtUp.matchedCommands.map (·.eventId) == #[5, 10] &&
      caughtUp.matchedCommands.map (·.kind) ==
        #[.startTimer, .scheduleActivity])
    "retained Query did not replay committed activations on its cursor copy"

  let repeated ← getOk "repeated retained Query failed" <|
    Engine.querySession "payments" started.session retainedLegacyQueryTask
  assertRetainedLegacyAnswer "repeated retained Query" 1 repeated
  expect (repeated.finalState.queryCalls == 1 &&
      repeated.finalState.queryHistoryLengths == #[3] &&
      repeated.finalState.queryTimestamps == #[1_700_000_000] &&
      repeated.finalState.queryContexts == #[initialSessionContext true] &&
      repeated.matchedCommands.isEmpty)
    "retained Query-local state or settlement leaked into the cached session"

  let advanced ← getOk "retained session changed after Query" <|
    Engine.advanceSession "payments" started.session sessionDeltaTask
  expect (advanced.finalState.queryCalls == 0 &&
      advanced.finalState.queryHistoryLengths.isEmpty &&
      advanced.finalState.queryTimestamps.isEmpty &&
      advanced.finalState.queryContexts.isEmpty)
    "retained Query state was published into the execution session"
  assertAdvancedSessionShape advanced

private def testRetainedLegacyQueryValidation : IO Unit := do
  let started ← getOk "retained Query validation session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask

  match Engine.querySession "other" started.session
      retainedLegacyQueryTask with
  | .error (.sessionNamespaceMismatch "payments" "other") => pure ()
  | .error error => fail s!"retained Query namespace error changed: {repr error}"
  | .ok _ => fail "a retained Query crossed namespaces"

  let wrongWorkflow : WorkflowTask := {
    retainedLegacyQueryTask with
    workflow_execution := some {
      workflow_id := "workflow-2"
      run_id := "run-1"
    }
  }
  match Engine.querySession "payments" started.session wrongWorkflow with
  | .error (.sessionWorkflowIdMismatch "workflow-1" "workflow-2") => pure ()
  | .error error =>
      fail s!"retained Query Workflow ID error changed: {repr error}"
  | .ok _ => fail "a retained Query crossed Workflow IDs"

  let wrongRun : WorkflowTask := {
    retainedLegacyQueryTask with
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := "run-2"
    }
  }
  match Engine.querySession "payments" started.session wrongRun with
  | .error (.sessionRunIdMismatch "run-1" "run-2") => pure ()
  | .error error => fail s!"retained Query Run ID error changed: {repr error}"
  | .ok _ => fail "a retained Query crossed Run IDs"

  let wrongType : WorkflowTask := {
    retainedLegacyQueryTask with
    workflow_type := some { name := "OtherWorkflow" }
  }
  match Engine.querySession "payments" started.session wrongType with
  | .error (.sessionWorkflowTypeMismatch
      "EngineWorkflow" "OtherWorkflow") => pure ()
  | .error error =>
      fail s!"retained Query Workflow type error changed: {repr error}"
  | .ok _ => fail "a retained Query crossed Workflow types"

  match Engine.querySession "payments" started.session
      (retainedLegacyQueryTask none 4) with
  | .error (.history (.previousStartedEventMismatch 4 3)) => pure ()
  | .error error => fail s!"retained Query frontier error changed: {repr error}"
  | .ok _ => fail "a retained Query moved ahead without History"

  let wrongCompletion := #[workflowTaskCompleted 4 2 99]
  match Engine.querySession "payments" started.session
      (retainedLegacyQueryTask (some wrongCompletion)) with
  | .error (.semanticHistory
      (.workflowTaskOutcomeStartMismatch 4 3 99)) => pure ()
  | .error error =>
      fail s!"retained Query completion-reference error changed: {repr error}"
  | .ok _ => fail "a retained Query settled a foreign cached Workflow Task"

  let gappedCompletion := #[workflowTaskCompleted 5 2 3]
  match Engine.querySession "payments" started.session
      (retainedLegacyQueryTask (some gappedCompletion)) with
  | .error (.history (.noncontiguousEventId 4 5)) => pure ()
  | .error error => fail s!"retained Query Event gap error changed: {repr error}"
  | .ok _ => fail "a retained Query accepted an Event ID gap"

  let unstable := #[
    workflowTaskCompleted 4 2 3,
    timerStarted 5 4,
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6
  ]
  match Engine.querySession "payments" started.session
      (retainedLegacyQueryTask (some unstable) 7) with
  | .error (.history .querySnapshotNotStable) => pure ()
  | .error error => fail s!"retained Query stability error changed: {repr error}"
  | .ok _ => fail "a retained Query accepted an open Workflow Task"

  match Engine.querySession "payments" started.session {
      retainedLegacyQueryTask with next_page_token := bytes #[0xaa]
    } with
  | .error (.incompleteHistory 1) => pure ()
  | .error error => fail s!"retained Query pagination error changed: {repr error}"
  | .ok _ => fail "a partially paginated retained Query was executed"

  match Engine.querySession "payments" started.session {
      retainedLegacyQueryTask with query := none
    } with
  | .error .missingRetainedLegacyQuery => pure ()
  | .error error => fail s!"missing retained Query error changed: {repr error}"
  | .ok _ => fail "retained Query execution admitted a non-Query task"

  let mutating ← getOk "mutating retained Query session start failed" <|
    Engine.startSession "payments" (mutatingQueryFrontend true false)
      currentOnlyTask
  match Engine.querySession "payments" mutating.session
      retainedLegacyQueryTask with
  | .error (.querySnapshotMutation 1 false) => pure ()
  | .error error => fail s!"retained Query mutation error changed: {repr error}"
  | .ok _ => fail "a retained Query command was silently discarded"

private def testRetainedSessionMatchesFullReplay : IO Unit := do
  let started ← getOk "retained session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask
  expect (started.activationCount == 1 &&
      started.finalState.phase == 1 &&
      started.finalState.startedEventIds == #[3] &&
      started.finalState.historyLengths == #[3] &&
      started.finalState.contexts == #[initialSessionContext false] &&
      started.matchedCommands.isEmpty &&
      started.completion.intents.size == 1)
    "retained session start result changed"
  let some outgoing := started.completion.intents[0]?
    | fail "retained session start did not emit its Timer"
  match outgoing with
  | .startTimer attributes =>
      expect (attributes.timer_id == "wake")
        "retained session start Timer identity changed"
  | _ => fail "retained session start did not emit its Timer"

  let advanced ← getOk "retained session advance failed" <|
    Engine.advanceSession "payments" started.session
      sessionDeltaTask
  assertAdvancedSessionShape advanced

  let replayed ← getOk "equivalent full replay failed" <|
    Engine.run "payments" sessionFrontend <|
      task (sessionInitialHistory ++ sessionDeltaHistory) 3 8
  expect (replayed.activationCount == 2 &&
      replayed.finalState.phase == advanced.finalState.phase &&
      replayed.finalState.timerResolved == advanced.finalState.timerResolved &&
      replayed.finalState.timerSeq.map (·.value) ==
        advanced.finalState.timerSeq.map (·.value) &&
      replayed.finalState.startedEventIds ==
        advanced.finalState.startedEventIds &&
      replayed.finalState.historyLengths == #[3, 8] &&
      replayed.finalState.contexts == #[
        initialSessionContext true,
        timerSessionContext false
      ] &&
      sameDurableContexts replayed.finalState.contexts
        advanced.finalState.contexts)
    "retained execution diverged from full replay state"
  expect (replayed.matchedCommands.map (·.eventId) == #[5] &&
      replayed.finalStore.nextOperationSeq ==
        advanced.finalStore.nextOperationSeq &&
      replayed.finalStore.timers.size == advanced.finalStore.timers.size &&
      replayed.finalStore.activities.size ==
        advanced.finalStore.activities.size)
    "retained execution diverged from full replay machinery"
  let incrementalBytes ← encodeWireCommand
    "incremental Activity command did not encode"
    advanced.completion.commands[0]!
  let replayBytes ← encodeWireCommand
    "full-replay Activity command did not encode"
    replayed.completion.commands[0]!
  expect (incrementalBytes == replayBytes)
    "retained execution did not produce byte-identical current output"
  expect (replayed.completion.forceCreateNewWorkflowTask ==
      advanced.completion.forceCreateNewWorkflowTask &&
      replayed.completion.coreUsedFlags ==
        advanced.completion.coreUsedFlags)
    "retained completion flags diverged from full replay"

private def testRetainedSessionValidationAndRollback : IO Unit := do
  let started ← getOk "validation session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask

  match Engine.advanceSession "other" started.session
      sessionDeltaTask with
  | .error (.sessionNamespaceMismatch "payments" "other") => pure ()
  | .error error => fail s!"session namespace error changed: {repr error}"
  | .ok _ => fail "a retained session crossed namespaces"

  let wrongWorkflowId : WorkflowTask := {
    sessionDeltaTask with
    workflow_execution := some {
      workflow_id := "workflow-2"
      run_id := "run-1"
    }
  }
  match Engine.advanceSession "payments" started.session
      wrongWorkflowId with
  | .error (.sessionWorkflowIdMismatch "workflow-1" "workflow-2") => pure ()
  | .error error => fail s!"session Workflow ID error changed: {repr error}"
  | .ok _ => fail "a retained session crossed Workflow IDs"

  let wrongRunId : WorkflowTask := {
    sessionDeltaTask with
    workflow_execution := some {
      workflow_id := "workflow-1"
      run_id := "run-2"
    }
  }
  match Engine.advanceSession "payments" started.session
      wrongRunId with
  | .error (.sessionRunIdMismatch "run-1" "run-2") => pure ()
  | .error error => fail s!"session Run ID error changed: {repr error}"
  | .ok _ => fail "a retained session crossed Run IDs"

  let wrongWorkflowType : WorkflowTask := {
    sessionDeltaTask with
    workflow_type := some { name := "OtherWorkflow" }
  }
  match Engine.advanceSession "payments" started.session
      wrongWorkflowType with
  | .error (.sessionWorkflowTypeMismatch
      "EngineWorkflow" "OtherWorkflow") => pure ()
  | .error error => fail s!"session Workflow type error changed: {repr error}"
  | .ok _ => fail "a retained session crossed Workflow types"

  let wrongFrontier := task sessionDeltaHistory 2 8
  match Engine.advanceSession "payments" started.session
      wrongFrontier with
  | .error (.history (.invalidReplayFrontier 2 8)) => pure ()
  | .error error => fail s!"session frontier error changed: {repr error}"
  | .ok _ => fail "a retained session accepted a stale frontier"

  let gapHistory := sessionDeltaHistory.set! 0
    (workflowTaskCompleted 5 2 3)
  match Engine.advanceSession "payments" started.session
      (task gapHistory 3 8) with
  | .error (.history (.noncontiguousEventId 4 5)) => pure ()
  | .error error => fail s!"session Event ID gap error changed: {repr error}"
  | .ok _ => fail "a retained session accepted an Event ID gap"

  let failedCachedHistory := sessionDeltaHistory.set! 0
    (workflowTaskFailed 4 2 3)
  match Engine.advanceSession "payments" started.session
      (task failedCachedHistory 3 8) with
  | .error (.semanticHistory
      (.incrementalHistoryDoesNotBeginWithWorkflowTaskCompletion 4 _)) =>
      pure ()
  | .error error => fail s!"failed cached-task error changed: {repr error}"
  | .ok _ => fail "a failed cached Workflow Task advanced retained state"

  match Engine.advanceSession "payments" started.session {
      sessionDeltaTask with next_page_token := bytes #[0xaa]
    } with
  | .error (.incompleteHistory 1) => pure ()
  | .error error => fail s!"incremental pagination error changed: {repr error}"
  | .ok _ => fail "a partially paginated incremental History was executed"

  match Engine.startSession "payments" sessionFrontend directQueryTask with
  | .error .retainedLegacyQuery => pure ()
  | .error error => fail s!"retained start Query error changed: {repr error}"
  | .ok _ => fail "a direct Query created a retained session"
  match Engine.advanceSession "payments" started.session {
      sessionDeltaTask with query := some { query_type := "status" }
    } with
  | .error .retainedLegacyQuery => pure ()
  | .error error => fail s!"retained advance Query error changed: {repr error}"
  | .ok _ => fail "a direct Query advanced a retained session"

  let recovered ← getOk "session did not roll back after validation error" <|
    Engine.advanceSession "payments" started.session
      sessionDeltaTask
  assertAdvancedSessionShape recovered

private def testRetainedSessionFoldsFailedPhysicalAttempt : IO Unit := do
  let started ← getOk "failed-attempt session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask
  let delta := #[
    workflowTaskCompleted 4 2 3,
    timerStarted 5 4,
    timerFired 6 5,
    workflowTaskScheduled 7,
    workflowTaskStarted 8 7 1_700_000_100,
    workflowTaskFailed 9 7 8,
    workflowTaskScheduled 10,
    workflowTaskStarted 11 10 1_700_000_200
  ]
  let result ← getOk "incremental failed attempt was not folded" <|
    Engine.advanceSession "payments" started.session
      (task delta 3 11)
  expect (result.activationCount == 1 &&
      result.finalState.phase == 2 &&
      result.finalState.startedEventIds == #[3, 11] &&
      result.finalState.historyLengths == #[3, 11] &&
      result.matchedCommands.map (·.eventId) == #[5])
    "a failed physical attempt created a retained activation"

private def testRetainedSessionCatchesUpSuccessfulTask : IO Unit := do
  let started ← getOk "catch-up session start failed" <|
    Engine.startSession "payments" sessionFrontend sessionInitialTask
  let delta := sessionDeltaHistory ++ #[
    workflowTaskCompleted 9 7 8,
    activityScheduled 10 9,
    workflowTaskScheduled 11,
    workflowTaskStarted 12 11 1_700_000_200
      (historySizeBytes := 1200)
      (continueAsNewSuggested := true)
      (suggestContinueAsNewReasons := #[
        .SUGGEST_CONTINUE_AS_NEW_REASON_TOO_MANY_UPDATES
      ])
  ]
  let advanced ← getOk "retained successful-task catch-up failed" <|
    Engine.advanceSession "payments" started.session
      (task delta 8 12)
  expect (advanced.activationCount == 2 &&
      advanced.finalState.phase == 3 &&
      advanced.finalState.startedEventIds == #[3, 8, 12] &&
      advanced.finalState.historyLengths == #[3, 8, 12] &&
      advanced.finalState.contexts == #[
        initialSessionContext false,
        timerSessionContext true,
        caughtUpSessionContext false
      ] &&
      advanced.matchedCommands.map (·.eventId) == #[5, 10] &&
      advanced.matchedCommands.map (·.kind) ==
        #[.startTimer, .scheduleActivity] &&
      advanced.completion.intents.isEmpty)
    "retained catch-up did not replay only the skipped successful task"
  let replayed ← getOk "full catch-up comparison replay failed" <|
    Engine.run "payments" sessionFrontend <|
      task (sessionInitialHistory ++ delta) 8 12
  expect (replayed.activationCount == 3 &&
      replayed.finalState.phase == advanced.finalState.phase &&
      replayed.finalState.startedEventIds ==
        advanced.finalState.startedEventIds &&
      replayed.finalState.historyLengths == #[3, 8, 12] &&
      replayed.finalState.contexts == #[
        initialSessionContext true,
        timerSessionContext true,
        caughtUpSessionContext false
      ] &&
      sameDurableContexts replayed.finalState.contexts
        advanced.finalState.contexts &&
      replayed.matchedCommands.map (·.eventId) == #[5, 10] &&
      replayed.completion.intents.isEmpty)
    "retained catch-up diverged from full replay"

private def sideEffectPayload (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := bytes #[value] }]
}

private def sideEffectRecorded
    (eventId workflowTaskCompletedEventId : Int64)
    (value : UInt8) : Event :=
  let marker := SideEffect.markerAttributes (sideEffectPayload value)
  {
    event eventId Temporal.Proto.eventMarkerRecorded with
    attributes := some (.marker_recorded_event_attributes {
      marker_name := marker.marker_name
      details := marker.details
      workflow_task_completed_event_id := workflowTaskCompletedEventId
    })
  }

private structure SessionSideEffectState where
  phase : Nat := 0
  startedEventIds : Array Int64 := #[]
  replayedSequences : Array Nat := #[]

private def emitSessionSideEffect
    (store : Machine.Store.Store) (value : UInt8) :
    Except String Machine.Store.Store :=
  fromStore "retained SideEffect marker emission failed" <|
    Machine.Store.emitImmediate store (.recordMarker
      (SideEffect.markerAttributes (sideEffectPayload value)))

private def sessionSideEffectFrontend :
    Frontend SessionSideEffectState String := {
  initial := {}
  activate := fun state store activation => do
    let some startedEventId :=
        activation.metadata.workflowTaskStartedEventId.map (·.toInt64)
      | throw "retained SideEffect activation omitted its Started Event ID"
    let state := {
      state with
      startedEventIds := state.startedEventIds.push startedEventId
    }
    match state.phase with
    | 0 => do
        unless !activation.metadata.replaying &&
            activation.sideEffects.isEmpty do
          throw "initial retained SideEffect activation was not live"
        let store ← emitSessionSideEffect store 1
        pure { state := { state with phase := 1 }, store }
    | 1 => do
        unless !activation.metadata.replaying &&
            activation.sideEffects.isEmpty do
          throw "first retained SideEffect advance was not live"
        let store ← emitSessionSideEffect store 2
        pure { state := { state with phase := 2 }, store }
    | 2 => do
        unless activation.metadata.replaying &&
            activation.sideEffects.size == 1 do
          throw "committed retained activation omitted its replay marker"
        let some marker := activation.sideEffects[0]?
          | throw "committed retained activation lost its replay marker"
        unless marker.sequence == 3 do
          throw s!"retained SideEffect sequence changed: {marker.sequence}"
        let some payload := marker.value.payloads[0]?
          | throw "retained SideEffect marker omitted its value"
        unless payload.data == bytes #[3] do
          throw "retained SideEffect marker value changed"
        let store ← fromStore "replayed SideEffect marker emission failed" <|
          Machine.Store.emitImmediate store (.recordMarker
            (SideEffect.markerAttributes marker.value))
        pure {
          state := {
            state with
            phase := 3
            replayedSequences := state.replayedSequences.push marker.sequence
          }
          store
        }
    | _ => do
        unless !activation.metadata.replaying &&
            activation.sideEffects.isEmpty do
          throw "current retained activation received replay SideEffects"
        pure { state := { state with phase := state.phase + 1 }, store }
}

private def testRetainedSessionSideEffectSequence : IO Unit := do
  let started ← getOk "SideEffect session start failed" <|
    Engine.startSession "payments" sessionSideEffectFrontend
      sessionInitialTask
  expect (started.finalState.phase == 1 &&
      started.completion.intents.map Replay.kindOfIntent == #[.recordMarker])
    "live WFT 3 did not emit SideEffect marker sequence 1"

  let firstDelta := #[
    workflowTaskCompleted 4 2 3,
    sideEffectRecorded 5 4 1,
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_100
  ]
  let first ← getOk "first SideEffect session advance failed" <|
    Engine.advanceSession "payments" started.session (task firstDelta 3 7)
  expect (first.activationCount == 1 &&
      first.finalState.phase == 2 &&
      first.finalState.startedEventIds == #[3, 7] &&
      first.matchedCommands.map (·.eventId) == #[5] &&
      first.matchedCommands.map (·.kind) == #[.recordMarker] &&
      first.completion.intents.map Replay.kindOfIntent == #[.recordMarker])
    "first retained advance did not settle sequence 1 and emit sequence 2"

  let secondDelta := #[
    workflowTaskCompleted 8 6 7,
    sideEffectRecorded 9 8 2,
    workflowTaskScheduled 10,
    workflowTaskStarted 11 10 1_700_000_200,
    workflowTaskCompleted 12 10 11,
    sideEffectRecorded 13 12 3,
    workflowTaskScheduled 14,
    workflowTaskStarted 15 14 1_700_000_300
  ]
  let second ← getOk "SideEffect replay catch-up failed" <|
    Engine.advanceSession "payments" first.session
      (task secondDelta 11 15)
  expect (second.activationCount == 2 &&
      second.finalState.phase == 4 &&
      second.finalState.startedEventIds == #[3, 7, 11, 15] &&
      second.finalState.replayedSequences == #[3] &&
      second.matchedCommands.map (·.eventId) == #[9, 13] &&
      second.matchedCommands.map (·.kind) ==
        #[.recordMarker, .recordMarker] &&
      second.completion.intents.isEmpty)
    "retained SideEffect ledger did not preserve sequence 3 across advances"

private def testPollValidationBeforeFrontend : IO Unit := do
  match Engine.run "payments" countingFrontend
      (task #[workflowStarted, workflowTaskScheduled 2,
        workflowTaskStarted 3 2] 0 3 {} (bytes #[0xaa])) with
  | .error (.incompleteHistory 1) => pure ()
  | .error error => fail s!"partial History error changed: {repr error}"
  | .ok _ => fail "a partially paginated poll was executed"
  let noTimestamp := { workflowTaskStarted 3 2 with event_time := none }
  match Engine.run "payments" countingFrontend
      (task #[workflowStarted, workflowTaskScheduled 2, noTimestamp] 0 3) with
  | .error (.activationBuilder (.invalidStartedTimestamp 3)) => pure ()
  | .error error => fail s!"activation metadata error changed: {repr error}"
  | .ok _ => fail "a Workflow Task without deterministic time was executed"
  let missingAttributes := event 1 Temporal.Proto.eventWorkflowExecutionStarted
  match Engine.run "payments" countingFrontend
      (task #[missingAttributes, workflowTaskScheduled 2,
        workflowTaskStarted 3 2] 0 3) with
  | .error (.semanticHistory (.missingExpectedAttributes 1 _)) => pure ()
  | .error error => fail s!"semantic History error changed: {repr error}"
  | .ok _ => fail "malformed semantic History reached the frontend"

def runTests : IO Unit := do
  testReplayToValidatedCurrentCompletion
  testReplayMismatchPrecedesMachineRouting
  testImmediateCommandReplay
  testTypedMachineHistoryFailure
  testLocalJobQuiescenceAndElision
  testReplayQueryMisuse
  testReplayUpdateProtocolSettlement
  testCurrentAdmittedUpdateSettlement
  testRetainedUpdateAcrossWorkflowTasks
  testRetainedSessionUpdateLifecycle
  testDirectQueryMutationIsRejected
  testFailedPhysicalAttemptIsFolded
  testTerminalFinalization
  testRetainedLegacyQueryIsImmutable
  testRetainedLegacyQueryValidation
  testRetainedSessionMatchesFullReplay
  testRetainedSessionValidationAndRollback
  testRetainedSessionFoldsFailedPhysicalAttempt
  testRetainedSessionCatchesUpSuccessfulTask
  testRetainedSessionSideEffectSequence
  testPollValidationBeforeFrontend
  IO.println "Temporal pure Workflow engine tests passed"

end Temporal.Test.Engine

def main : IO Unit :=
  Temporal.Test.Engine.runTests
