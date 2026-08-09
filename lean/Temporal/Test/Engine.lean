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
    (seconds : Int64 := 1_700_000_000) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds, nanos := 123 }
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

private def workflowTaskFailed
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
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
        Machine.Store.createActivity store .tryCancel activityAttributes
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
        Machine.Store.createActivity store .tryCancel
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
    Engine.run "payments" countingFrontend (task history 3 6)
  expect (result.activationCount == 1 &&
      result.finalState.calls == 1 &&
      result.finalState.startedEventId == 6)
    "a failed physical attempt created a frontend activation"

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
  testDirectQueryMutationIsRejected
  testFailedPhysicalAttemptIsFolded
  testTerminalFinalization
  testPollValidationBeforeFrontend
  IO.println "Temporal pure non-sticky Workflow engine tests passed"

end Temporal.Test.Engine

def main : IO Unit :=
  Temporal.Test.Engine.runTests
