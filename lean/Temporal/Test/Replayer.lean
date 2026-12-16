import Temporal.Workflow.Replayer

namespace Temporal.Test.Replayer

open Temporal.Workflow.Command
open Temporal.Workflow.History
open Temporal.Workflow.Replayer
open Temporal.Workflow.TaskChunk

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (id : Int64) (eventType : EventType) : Event := {
  event_id := id
  event_type := eventType
}

private def workflowStart : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "ReplayWorkflow" }
  })
}

private def wftScheduled (id : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes {})
}

private def wftStarted (id scheduled : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskStarted with
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduled
  })
}

private def wftCompleted
    (id scheduled started : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduled
    started_event_id := started
  })
}

private def wftCompletedWithPatchUpserts
    (id scheduled started : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduled
    started_event_id := started
    sdk_metadata := some { core_used_flags := #[2] }
  })
}

private def patchMarker
    (id workflowTaskCompletedEventId : Int64) (patchId : String) : Event := {
  event id Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := Temporal.Workflow.Patch.markerName
    details := (Temporal.Workflow.Patch.markerAttributes patchId false).details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def patchVisibilityUpsert
    (id workflowTaskCompletedEventId : Int64) : Event := {
  event id Temporal.Proto.eventUpsertWorkflowSearchAttributes with
  attributes := some (.upsert_workflow_search_attributes_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    search_attributes := some {
      indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
        Temporal.Workflow.Patch.versionSearchAttributeKey {}
    }
  })
}

private def wftFailed
    (id scheduled started : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    scheduled_event_id := scheduled
    started_event_id := started
  })
}

private def wftTimedOut
    (id scheduled started : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowTaskTimedOut with
  attributes := some (.workflow_task_timed_out_event_attributes {
    scheduled_event_id := scheduled
    started_event_id := started
  })
}

private def timerStarted
    (id workflowTaskCompletedEventId : Int64)
    (timerId : String := "timer") : Event := {
  event id Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (id startedEventId : Int64)
    (timerId : String := "timer") : Event := {
  event id Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def protocolIntent
    (messageId : String) (expectedEvent : ProtocolEvent) : Intent :=
  .protocolMessage {
    attributes := { message_id := messageId }
    expectedEvent
  }

private def updateRequest (updateId : String) :
    _root_.temporal.api.update.v1.Request := {
  «meta» := some {
    update_id := updateId
    identity := "replay-client"
  }
  input := some {
    name := "replay-update"
    args := some { payloads := #[] }
  }
  request_id := s!"{updateId}-request"
}

private def updateAccepted
    (eventId sequencingEventId : Int64)
    (requestMessageId updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED with
  attributes := some (.workflow_execution_update_accepted_event_attributes {
    protocol_instance_id := updateId
    accepted_request_message_id := requestMessageId
    accepted_request_sequencing_event_id := sequencingEventId
    accepted_request := some (updateRequest updateId)
  })
}

private def updateCompleted
    (eventId acceptedEventId : Int64) (updateId : String) : Event := {
  event eventId .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED with
  attributes := some (.workflow_execution_update_completed_event_attributes {
    «meta» := some { update_id := updateId }
    accepted_event_id := acceptedEventId
    outcome := some { value := some (.success {}) }
  })
}

private def workflowTerminated (id : Int64) : Event := {
  event id Temporal.Proto.eventWorkflowExecutionTerminated with
  attributes := some (.workflow_execution_terminated_event_attributes {})
}

private def closedActivityHistory : Array Event := #[
  workflowStart,
  wftScheduled 2,
  wftStarted 3 2,
  wftCompleted 4 2 3,
  { event 5 Temporal.Proto.eventActivityTaskScheduled with
    attributes := some (.activity_task_scheduled_event_attributes {
      activity_id := "a"
      activity_type := some { name := "Activity" }
      workflow_task_completed_event_id := 4
    }) },
  { event 6 Temporal.Proto.eventActivityTaskStarted with
    attributes := some (.activity_task_started_event_attributes {
      scheduled_event_id := 5
    }) },
  { event 7 Temporal.Proto.eventActivityTaskCompleted with
    attributes := some (.activity_task_completed_event_attributes {
      scheduled_event_id := 5
      started_event_id := 6
    }) },
  wftScheduled 8,
  wftStarted 9 8,
  wftCompleted 10 8 9,
  { event 11 Temporal.Proto.eventWorkflowExecutionCompleted with
    attributes := some (.workflow_execution_completed_event_attributes {
      workflow_task_completed_event_id := 10
    }) }
]

private def endingStartedId (chunk : Chunk) : Int64 :=
  match chunk.ending with
  | .workflowTask eventId => eventId
  | .workflowExecution _ => 0

private def happyFrontend : Frontend Nat := {
  initial := 0
  activate := fun state chunk =>
    match endingStartedId chunk with
    | 3 => pure (state + 1, #[.scheduleActivity {
        activity_id := "a"
        activity_type := some { name := "Activity" }
      }])
    | 9 => pure (state + 1, #[.completeWorkflow {}])
    | eventId => throw s!"unexpected activation at {eventId}"
}

private def testClosedReplay : IO Unit := do
  let result ← match run happyFrontend closedActivityHistory with
    | .ok result => pure result
    | .error error => fail s!"closed replay failed: {repr error}"
  expect (result.finalState == 2) "frontend state was not retained across replay"
  expect (result.activationCount == 2) "closed replay activation count changed"
  expect (result.matchedCommands.map (·.eventId) == #[5, 11])
    "closed replay did not match both persisted commands"
  expect result.outgoingCommands.isEmpty
    "closed replay leaked an outgoing command"

private def testNondeterminismIsReported : IO Unit := do
  let changed : Frontend Unit := {
    initial := ()
    activate := fun state chunk =>
      if endingStartedId chunk == 3 then
        pure (state, #[.startTimer {
          timer_id := "changed"
          start_to_fire_timeout := some { seconds := 1 }
        }])
      else
        pure (state, #[.completeWorkflow {}])
  }
  match run changed closedActivityHistory with
  | .error (.commandReplay (.commandKindMismatch 5 0
      .startTimer .scheduleActivity)) => pure ()
  | .error error => fail s!"nondeterminism classification changed: {repr error}"
  | .ok _ => fail "changed Workflow decisions replayed successfully"

private def testCurrentTaskReturnsOnlyOutgoingCommands : IO Unit := do
  let history := #[workflowStart, wftScheduled 2, wftStarted 3 2]
  let frontend : Frontend Unit := {
    initial := ()
    activate := fun state _ => pure (state, #[.startTimer {
      timer_id := "new"
      start_to_fire_timeout := some { seconds := 5 }
    }])
  }
  let result ← match run frontend history (.currentTask 0) with
    | .ok result => pure result
    | .error error => fail s!"current replay failed: {repr error}"
  expect (result.activationCount == 1) "current task did not activate exactly once"
  expect (result.matchedCommands.isEmpty) "current command was treated as replay"
  expect (result.outgoingCommands.size == 1)
    "current command was not returned to the Worker"
  match result.outgoingCommands[0]? with
  | some (Intent.startTimer attributes) =>
      expect (attributes.timer_id == "new") "outgoing Timer identity changed"
  | _ => fail "outgoing command family changed"

private def firstFailedRetryHistory : Array Event := #[
  workflowStart,
  wftScheduled 2,
  wftStarted 3 2,
  wftFailed 4 2 3,
  wftScheduled 5,
  wftStarted 6 5
]

private def retryFrontend : Frontend Nat := {
  initial := 0
  activate := fun state chunk =>
    if endingStartedId chunk == 6 then
      pure (state + 1, #[.startTimer {
        timer_id := "retry-timer"
        start_to_fire_timeout := some { seconds := 2 }
      }])
    else
      throw s!"failed physical attempt activated at {endingStartedId chunk}"
}

private def testFirstFailureThenCurrentRetry : IO Unit := do
  let result ← match run retryFrontend firstFailedRetryHistory
      (.currentTask 0) with
    | .ok result => pure result
    | .error error => fail s!"first failed-attempt replay failed: {repr error}"
  expect (result.finalState == 1 && result.activationCount == 1)
    "the first failed attempt activated the frontend"
  expect result.matchedCommands.isEmpty
    "the failed attempt tried to match an uncommitted completion"
  expect (result.outgoingCommands.size == 1)
    "the current retry did not return its new command"

private def testCommittedCommandsThenFailedRetry : IO Unit := do
  let history := #[
    workflowStart,
    wftScheduled 2,
    wftStarted 3 2,
    wftCompleted 4 2 3,
    timerStarted 5 4,
    timerFired 6 5,
    wftScheduled 7,
    wftStarted 8 7,
    wftFailed 9 7 8,
    wftScheduled 10,
    wftStarted 11 10
  ]
  let frontend : Frontend (Array Int64) := {
    initial := #[]
    activate := fun activations chunk =>
      let started := endingStartedId chunk
      match started with
      | 3 => pure (activations.push started, #[.startTimer {
          timer_id := "timer"
          -- Timer duration is not replay identity.
          start_to_fire_timeout := some { seconds := 99 }
        }])
      | 11 => pure (activations.push started, #[.completeWorkflow {}])
      | _ => throw s!"failed physical attempt activated at {started}"
  }
  let result ← match run frontend history (.currentTask 3) with
    | .ok result => pure result
    | .error error => fail s!"failed-retry command replay failed: {repr error}"
  expect (result.finalState == #[3, 11])
    "the failed retry changed logical activation order"
  expect (result.activationCount == 2)
    "the failed retry created an extra activation"
  expect (result.matchedCommands.map (·.eventId) == #[5])
    "the committed Timer command was not matched exactly once"
  expect (result.outgoingCommands.size == 1)
    "the current retry did not retain its outgoing close command"

private def testMultipleFailedAttemptsFoldTogether : IO Unit := do
  let history := #[
    workflowStart,
    wftScheduled 2,
    wftStarted 3 2,
    wftFailed 4 2 3,
    wftScheduled 5,
    wftStarted 6 5,
    wftTimedOut 7 5 6,
    wftScheduled 8,
    wftStarted 9 8,
    wftFailed 10 8 9,
    wftScheduled 11,
    wftStarted 12 11
  ]
  let frontend : Frontend (Array Int64) := {
    initial := #[]
    activate := fun state chunk =>
      let started := endingStartedId chunk
      if started == 12 then
        pure (state.push started, #[.startTimer { timer_id := "current" }])
      else
        throw s!"failed or timed-out attempt activated at {started}"
  }
  let result ← match run frontend history (.currentTask 0) with
    | .ok result => pure result
    | .error error => fail s!"multi-attempt replay failed: {repr error}"
  expect (result.finalState == #[12] && result.activationCount == 1)
    "failed and timed-out attempts were not folded into one activation"
  expect (result.matchedCommands.isEmpty && result.outgoingCommands.size == 1)
    "folded failed attempts changed command ownership"

private def testReplayEmptySuccessfulTaskSequence : IO Unit := do
  let history := #[
    workflowStart,
    wftScheduled 2,
    wftStarted 3 2,
    wftCompleted 4 2 3,
    timerStarted 5 4,
    timerFired 6 5,
    wftScheduled 7,
    wftStarted 8 7,
    wftCompleted 9 7 8,
    wftScheduled 10,
    wftStarted 11 10,
    wftCompleted 12 10 11,
    wftScheduled 13,
    wftStarted 14 13
  ]
  let frontend : Frontend (Array Int64) := {
    initial := #[]
    activate := fun activations chunk =>
      let started := endingStartedId chunk
      match started with
      | 3 => pure (activations.push started,
          #[.startTimer { timer_id := "timer" }])
      | 8 => pure (activations.push started, #[])
      | 11 => pure (activations.push started, #[])
      | 14 => pure (activations.push started,
          #[.completeWorkflow {}])
      | _ => throw s!"unexpected successful task activated at {started}"
  }
  let result ← match run frontend history (.currentTask 11) with
    | .ok result => pure result
    | .error error => fail s!"empty successful-task replay failed: {repr error}"
  expect (result.finalState == #[3, 8, 11, 14])
    "empty successful task did not retain its replay activation"
  expect (result.activationCount == 4)
    "empty successful-task activation count changed"
  expect (result.matchedCommands.map (·.eventId) == #[5])
    "heartbeat replay changed committed command matching"
  expect (result.outgoingCommands.size == 1)
    "heartbeat replay lost the current command"

private def testAbruptTerminalAfterFailedAttempt : IO Unit := do
  let noCalls : Frontend Unit := {
    initial := ()
    activate := fun _ chunk =>
      throw s!"failed attempt activated at {endingStartedId chunk}"
  }
  let result ← match run noCalls #[
      workflowStart,
      wftScheduled 2,
      wftStarted 3 2,
      wftFailed 4 2 3,
      workflowTerminated 5
    ] with
    | .ok result => pure result
    | .error error =>
        fail s!"failed-attempt abrupt termination failed: {repr error}"
  expect (result.activationCount == 0)
    "a failed attempt before abrupt termination activated the frontend"
  expect (result.matchedCommands.isEmpty && result.outgoingCommands.isEmpty)
    "abrupt termination manufactured command ownership"

private def testExactPreviousStartedFrontier : IO Unit := do
  let expectInvalid
      (history : Array Event) (previous current : Int64)
      (detail : String) : IO Unit :=
    match run retryFrontend history (.currentTask previous) with
    | .error (.invalidOpenFrontier actualPrevious actualCurrent) =>
        expect (actualPrevious == previous && actualCurrent == current) detail
    | .error error => fail s!"{detail}: wrong error {repr error}"
    | .ok _ => fail s!"{detail}: invalid frontier was accepted"
  expectInvalid firstFailedRetryHistory 3 6
    "a failed physical start advanced the successful frontier"
  expectInvalid firstFailedRetryHistory 4 6
    "a WorkflowTaskFailed event was accepted as the previous-start frontier"

  let successfulHistory := #[
    workflowStart,
    wftScheduled 2,
    wftStarted 3 2,
    wftCompleted 4 2 3,
    wftScheduled 5,
    wftStarted 6 5,
    wftCompleted 7 5 6,
    wftScheduled 8,
    wftStarted 9 8
  ]
  let successfulFrontend : Frontend Unit := {
    initial := ()
    activate := fun state chunk =>
      if #[3, 6, 9].contains (endingStartedId chunk) then pure (state, #[])
      else throw "unexpected successful task boundary"
  }
  match run successfulFrontend successfulHistory (.currentTask 3) with
  | .error (.invalidOpenFrontier 3 6) => pure ()
  | .error error => fail s!"stale successful-task frontier error changed: {repr error}"
  | .ok _ => fail "a stale successful-task frontier was accepted"
  match run successfulFrontend successfulHistory (.currentTask 6) with
  | .ok result =>
      expect (result.activationCount == 3)
        "the exact successful-task frontier changed activation count"
  | .error error =>
      fail s!"the exact successful-task frontier failed: {repr error}"

private def testClosedAndContiguousRequirements : IO Unit := do
  match run happyFrontend #[workflowStart, wftScheduled 2, wftStarted 3 2] with
  | .error (.historyStillOpen 3) => pure ()
  | .error error => fail s!"open-history classification changed: {repr error}"
  | .ok _ => fail "closed replayer accepted an open history"
  let ignored := {
    event 3 (_root_.temporal.api.enums.v1.EventType.fromInt32 9001) with
    worker_may_ignore := true
  }
  let noCalls : Frontend Unit := {
    initial := ()
    activate := fun _ _ => throw "should not activate"
  }
  match run noCalls #[workflowStart, ignored] with
  | .error (.noncontiguousEventId 2 3) => pure ()
  | .error error => fail s!"event gap classification changed: {repr error}"
  | .ok _ => fail "replayer accepted an event ID gap"

private def testAbruptExternalCloseDoesNotActivate : IO Unit := do
  let terminated := {
    event 4 Temporal.Proto.eventWorkflowExecutionTerminated with
    attributes := some (.workflow_execution_terminated_event_attributes {})
  }
  let frontend : Frontend Unit := {
    initial := ()
    activate := fun _ _ => throw "abruptly closed attempt was activated"
  }
  let result ← match run frontend #[
      workflowStart, wftScheduled 2, wftStarted 3 2, terminated
    ] with
    | .ok result => pure result
    | .error error => fail s!"abrupt close replay failed: {repr error}"
  expect (result.activationCount == 0)
    "abruptly closed Workflow Task became an activation"

private def testPatchUpsertFlagPersistsAcrossTasks : IO Unit := do
  let history := #[
    workflowStart,
    wftScheduled 2,
    wftStarted 3 2,
    wftCompletedWithPatchUpserts 4 2 3,
    patchMarker 5 4 "first-change",
    patchVisibilityUpsert 6 4,
    wftScheduled 7,
    wftStarted 8 7,
    wftCompleted 9 7 8,
    patchMarker 10 9 "later-change",
    patchVisibilityUpsert 11 9,
    wftScheduled 12,
    wftStarted 13 12
  ]
  let frontend : Frontend (Array Int64) := {
    initial := #[]
    activate := fun state chunk =>
      let started := endingStartedId chunk
      match started with
      | 3 => pure (state.push started, #[.setPatchMarker {
          id := "first-change"
          deprecated := false
        }])
      | 8 => pure (state.push started, #[.setPatchMarker {
          id := "later-change"
          deprecated := false
        }])
      | 13 => pure (state.push started, #[])
      | _ => throw s!"unexpected patch activation at {started}"
  }
  let result ← match run frontend history (.currentTask 8) with
    | .ok result => pure result
    | .error error => fail s!"cumulative patch flag replay failed: {repr error}"
  expect (result.finalState == #[3, 8, 13] && result.activationCount == 3)
    "cumulative patch replay changed activation order"
  expect (result.matchedCommands.map (·.eventId) == #[5, 10])
    "offline replayer did not retain Core's patch-upsert flag"
  expect result.outgoingCommands.isEmpty
    "offline patch replay manufactured an outgoing command"

private inductive UpdateReplayTail where
  | quiet
  | duplicateProtocolInstance
  | duplicateRequestMessage

private def updateReplayFrontend (tail : UpdateReplayTail) :
    Frontend (Array Int64) := {
  initial := #[]
  activate := fun state chunk =>
    let started := endingStartedId chunk
    match started with
    | 3 => pure (state.push started, #[
        protocolIntent "request-1/accept"
          (.updateAccepted "update-1" "request-1" 3)
      ])
    | 7 => pure (state.push started, #[
        protocolIntent "request-1/complete" (.updateCompleted "update-1")
      ])
    | 11 => pure (state.push started, match tail with
        | .quiet => #[]
        | .duplicateProtocolInstance => #[
          protocolIntent "request-2/accept"
            (.updateAccepted "update-1" "request-2" 11)
        ]
        | .duplicateRequestMessage => #[
          protocolIntent "request-1/reaccept"
            (.updateAccepted "update-2" "request-1" 11)
        ])
    | 15 => pure (state.push started, #[])
    | _ => throw s!"unexpected Update replay activation at {started}"
}

private def crossTaskUpdateHistory : Array Event := #[
  workflowStart,
  wftScheduled 2,
  wftStarted 3 2,
  wftCompleted 4 2 3,
  updateAccepted 5 3 "request-1" "update-1",
  wftScheduled 6,
  wftStarted 7 6,
  wftCompleted 8 6 7,
  updateCompleted 9 5 "update-1",
  wftScheduled 10,
  wftStarted 11 10
]

private def testUpdateLedgerPersistsAcrossTasks : IO Unit := do
  let result ← match run (updateReplayFrontend .quiet)
      crossTaskUpdateHistory (.currentTask 7) with
    | .ok result => pure result
    | .error error =>
        fail s!"cross-task offline Update replay failed: {repr error}"
  expect (result.finalState == #[3, 7, 11] && result.activationCount == 3)
    "cross-task offline Update replay changed activation order"
  expect (result.matchedCommands.map (·.eventId) == #[5, 9])
    "offline replayer did not correlate Update completion to prior acceptance"
  expect result.outgoingCommands.isEmpty
    "cross-task offline Update replay manufactured an outgoing command"

  let duplicateHistory := crossTaskUpdateHistory ++ #[
    wftCompleted 12 10 11,
    updateAccepted 13 11 "request-2" "update-1",
    wftScheduled 14,
    wftStarted 15 14
  ]
  match run (updateReplayFrontend .duplicateProtocolInstance)
      duplicateHistory (.currentTask 11) with
  | .error (.commandReplay (.operationIdentityMismatch 13 0
      .protocolMessage "protocol_instance_id")) => pure ()
  | .error error =>
      fail s!"terminal Update reuse produced the wrong error: {repr error}"
  | .ok _ => fail "offline replayer reused a terminal Update ID"

  let requestMessageDuplicateHistory := crossTaskUpdateHistory ++ #[
    wftCompleted 12 10 11,
    updateAccepted 13 11 "request-1" "update-2",
    wftScheduled 14,
    wftStarted 15 14
  ]
  match run (updateReplayFrontend .duplicateRequestMessage)
      requestMessageDuplicateHistory (.currentTask 11) with
  | .error (.commandReplay (.operationIdentityMismatch 13 0
      .protocolMessage "accepted_request_message_id")) => pure ()
  | .error error =>
      fail s!"terminal request-message reuse error changed: {repr error}"
  | .ok _ => fail "offline replayer reused a terminal request-message ID"

def runTests : IO Unit := do
  testClosedReplay
  testNondeterminismIsReported
  testCurrentTaskReturnsOnlyOutgoingCommands
  testFirstFailureThenCurrentRetry
  testCommittedCommandsThenFailedRetry
  testMultipleFailedAttemptsFoldTogether
  testReplayEmptySuccessfulTaskSequence
  testAbruptTerminalAfterFailedAttempt
  testExactPreviousStartedFrontier
  testClosedAndContiguousRequirements
  testAbruptExternalCloseDoesNotActivate
  testPatchUpsertFlagPersistsAcrossTasks
  testUpdateLedgerPersistsAcrossTasks
  IO.println "Temporal offline Workflow replayer tests passed"

end Temporal.Test.Replayer

def main : IO Unit :=
  Temporal.Test.Replayer.runTests
