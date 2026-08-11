import Temporal.Workflow.Machine.Store

namespace Temporal.Test.MachineStore

open Temporal.Workflow
open Temporal.Workflow.Machine.Store

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: invalid store operation was accepted"

private def activityAttributes
    (activityId : String := "activity-1")
    (activityType : String := "ExampleActivity") :
    Command.ScheduleActivityAttributes := {
  activity_id := activityId
  activity_type := some { name := activityType }
}

private def timerAttributes
    (timerId : String := "timer-1") : Command.StartTimerAttributes := {
  timer_id := timerId
  start_to_fire_timeout := some { seconds := 10 }
}

private def childAttributes
    (workflowId : String := "child-1") :
    Command.StartChildWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := workflowId
  workflow_type := some { name := "ChildWorkflow" }
}

private def nexusAttributes : Command.ScheduleNexusOperationAttributes := {
  endpoint := "payments-endpoint"
  service := "payments.Service"
  operation := "authorize"
  input := some { data := "request".toUTF8 }
}

private def signalAttributes
    (control : String := "") : Command.SignalExternalWorkflowAttributes := {
  «namespace» := "payments"
  execution := some {
    workflow_id := "external-1"
    run_id := "external-run"
  }
  signal_name := "wake"
  control := control
}

private def cancelAttributes
    (control : String := "") :
    Command.RequestCancelExternalWorkflowAttributes := {
  «namespace» := "payments"
  workflow_id := "external-2"
  run_id := "external-cancel-run"
  control := control
}

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowTaskCompleted (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {})
}

private def activityScheduled
    (eventId : Int64) (activityId : String := "activity-1")
    (workflowTaskCompletedEventId : Int64 := 4)
    (activityType : String := "ExampleActivity") : Event := {
  event eventId Temporal.Proto.eventActivityTaskScheduled with
  attributes := some (.activity_task_scheduled_event_attributes {
    activity_id := activityId
    activity_type := some { name := activityType }
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def activityStarted
    (eventId scheduledEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventActivityTaskStarted with
  attributes := some (.activity_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def activityCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventActivityTaskCompleted with
  attributes := some (.activity_task_completed_event_attributes {
    result := some { payloads := #[] }
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def timerStarted
    (eventId : Int64) (timerId : String := "timer-1")
    (workflowTaskCompletedEventId : Int64 := 4) : Event := {
  event eventId Temporal.Proto.eventTimerStarted with
  attributes := some (.timer_started_event_attributes {
    timer_id := timerId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def timerFired
    (eventId startedEventId : Int64) (timerId : String := "timer-1") : Event := {
  event eventId Temporal.Proto.eventTimerFired with
  attributes := some (.timer_fired_event_attributes {
    timer_id := timerId
    started_event_id := startedEventId
  })
}

private def childInitiated
    (eventId : Int64) (control : String)
    (workflowTaskCompletedEventId : Int64 := 4)
    (temporalNamespace : String := "payments")
    (workflowId : String := "child-1") : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionInitiated with
  attributes := some (.start_child_workflow_execution_initiated_event_attributes {
    «namespace» := temporalNamespace
    workflow_id := workflowId
    workflow_type := some { name := "ChildWorkflow" }
    control := control
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def childStarted
    (eventId initiatedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionStarted with
  attributes := some (.child_workflow_execution_started_event_attributes {
    «namespace» := "payments"
    initiated_event_id := initiatedEventId
    workflow_execution := some {
      workflow_id := "child-1"
      run_id := "child-run"
    }
    workflow_type := some { name := "ChildWorkflow" }
  })
}

private def childStartFailed
    (eventId initiatedEventId workflowTaskCompletedEventId : Int64)
    (control : String) : Event := {
  event eventId Temporal.Proto.eventStartChildWorkflowExecutionFailed with
  attributes := some (.start_child_workflow_execution_failed_event_attributes {
    «namespace» := "payments"
    workflow_id := "child-1"
    workflow_type := some { name := "ChildWorkflow" }
    cause :=
      .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS
    initiated_event_id := initiatedEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    control := control
  })
}

private def childCompleted
    (eventId initiatedEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionCompleted with
  attributes := some (.child_workflow_execution_completed_event_attributes {
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := "child-1"
      run_id := "child-run"
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := initiatedEventId
    started_event_id := startedEventId
  })
}

private def nexusScheduled
    (eventId : Int64) (requestId : String)
    (workflowTaskCompletedEventId : Int64 := 4) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
  attributes := some (.nexus_operation_scheduled_event_attributes {
    endpoint := "payments-endpoint"
    service := "payments.Service"
    operation := "authorize"
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    request_id := requestId
  })
}

private def nexusStarted
    (eventId scheduledEventId : Int64) (requestId : String)
    (operationToken : String := "operation-token") : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_STARTED with
  attributes := some (.nexus_operation_started_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    operation_token := operationToken
  })
}

private def nexusCompleted
    (eventId scheduledEventId : Int64) (requestId : String) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_COMPLETED with
  attributes := some (.nexus_operation_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    result := some { data := "result".toUTF8 }
  })
}

private def nexusCancelRequested
    (eventId scheduledEventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED with
  attributes := some (.nexus_operation_cancel_requested_event_attributes {
    scheduled_event_id := scheduledEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def nexusCancelRequestCompleted
    (eventId requestedEventId workflowTaskCompletedEventId
      scheduledEventId : Int64) : Event := {
  event eventId .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED with
  attributes := some
    (.nexus_operation_cancel_request_completed_event_attributes {
      requested_event_id := requestedEventId
      workflow_task_completed_event_id := workflowTaskCompletedEventId
      scheduled_event_id := scheduledEventId
    })
}

private def signalInitiated
    (eventId : Int64) (control : String)
    (workflowTaskCompletedEventId : Int64 := 4) : Event := {
  event eventId Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated with
  attributes := some
    (.signal_external_workflow_execution_initiated_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := "external-1"
      run_id := "external-run"
    }
    signal_name := "wake"
    control := control
  })
}

private def signalSucceeded
    (eventId initiatedEventId : Int64) (control : String) : Event := {
  event eventId Temporal.Proto.eventExternalWorkflowExecutionSignaled with
  attributes := some (.external_workflow_execution_signaled_event_attributes {
    initiated_event_id := initiatedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := "external-1"
      run_id := "external-run"
    }
    control := control
  })
}

private def cancelInitiated
    (eventId : Int64) (control workflowId runId : String)
    (workflowTaskCompletedEventId : Int64 := 4) : Event := {
  event eventId
    Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated with
  attributes := some
    (.request_cancel_external_workflow_execution_initiated_event_attributes {
      workflow_task_completed_event_id := workflowTaskCompletedEventId
      «namespace» := "payments"
      workflow_execution := some {
        workflow_id := workflowId
        run_id := runId
      }
      control := control
      child_workflow_only := workflowId == "child-1"
    })
}

private def cancelRequested
    (eventId initiatedEventId : Int64) (workflowId runId : String) : Event := {
  event eventId Temporal.Proto.eventExternalWorkflowExecutionCancelRequested with
  attributes := some
    (.external_workflow_execution_cancel_requested_event_attributes {
    initiated_event_id := initiatedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
  })
}

private def cancelFailed
    (eventId initiatedEventId workflowTaskCompletedEventId : Int64)
    (control workflowId runId : String) : Event := {
  event eventId Temporal.Proto.eventRequestCancelExternalWorkflowExecutionFailed with
  attributes := some
    (.request_cancel_external_workflow_execution_failed_event_attributes {
    cause :=
      .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := workflowId
      run_id := runId
    }
    initiated_event_id := initiatedEventId
    control := control
  })
}

private def workflowCompleted
    (eventId workflowTaskCompletedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCompleted with
  attributes := some (.workflow_execution_completed_event_attributes {
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private inductive CommandKind where
  | scheduleActivity
  | startTimer
  | startChild
  | scheduleNexus
  | cancelNexus
  | signalExternal
  | cancelExternal
  | acceptUpdate
  | completeUpdate
  | completeWorkflow
  | failWorkflow
  | other
deriving BEq, DecidableEq, Repr

private def commandKind : Command.Intent → CommandKind
  | .scheduleActivity _ => .scheduleActivity
  | .startTimer _ => .startTimer
  | .startChildWorkflow _ => .startChild
  | .scheduleNexusOperation _ => .scheduleNexus
  | .requestCancelNexusOperation _ => .cancelNexus
  | .signalExternalWorkflow _ => .signalExternal
  | .requestCancelExternalWorkflow _ => .cancelExternal
  | .protocolMessage protocol =>
      match protocol.expectedEvent with
      | .updateAccepted _ _ _ => .acceptUpdate
      | .updateCompleted _ => .completeUpdate
  | .completeWorkflow _ => .completeWorkflow
  | .failWorkflow _ => .failWorkflow
  | _ => .other

private def acceptanceEffect
    (protocolInstanceId messageId requestMessageId : String) :
    Command.ProtocolEffect := {
  envelope := {
    id := messageId
    protocol_instance_id := protocolInstanceId
  }
  intent := some {
    attributes := { message_id := messageId }
    expectedEvent := .updateAccepted protocolInstanceId requestMessageId 7
  }
}

private def completionEffect
    (protocolInstanceId messageId : String) : Command.ProtocolEffect := {
  envelope := {
    id := messageId
    protocol_instance_id := protocolInstanceId
  }
  intent := some {
    attributes := { message_id := messageId }
    expectedEvent := .updateCompleted protocolInstanceId
  }
}

private def rejectionEffect
    (protocolInstanceId messageId : String) : Command.ProtocolEffect := {
  envelope := {
    id := messageId
    protocol_instance_id := protocolInstanceId
  }
}

private def acceptedUpdateIds
    (commands : Array Command.Intent) : Array String :=
  commands.filterMap fun
    | .protocolMessage protocol =>
        match protocol.expectedEvent with
        | .updateAccepted protocolInstanceId _ _ => some protocolInstanceId
        | .updateCompleted _ => none
    | _ => none

private def childControl (commands : Array Command.Intent) : IO String := do
  let some command := commands.find? fun
      | .startChildWorkflow _ => true
      | _ => false
    | fail "missing StartChildWorkflow command"
  match command with
  | .startChildWorkflow attributes => pure attributes.control
  | _ => fail "child command lookup returned another family"

private def signalControl (commands : Array Command.Intent) : IO String := do
  let some command := commands.find? fun
      | .signalExternalWorkflow _ => true
      | _ => false
    | fail "missing SignalExternalWorkflow command"
  match command with
  | .signalExternalWorkflow attributes => pure attributes.control
  | _ => fail "signal command lookup returned another family"

private def cancelCommand
    (commands : Array Command.Intent) :
    IO Command.RequestCancelExternalWorkflowAttributes := do
  let some command := commands.find? fun
      | .requestCancelExternalWorkflow _ => true
      | _ => false
    | fail "missing RequestCancelExternalWorkflow command"
  match command with
  | .requestCancelExternalWorkflow attributes => pure attributes
  | _ => fail "cancel command lookup returned another family"

private def sourceIds (jobs : Array Activation.Job) : Array (Option Int64) :=
  jobs.map fun job => job.sourceEventId.map (·.toInt64)

private def jobSeq (job : Activation.Job) : Activation.OperationSeq :=
  match job.variant with
  | .resolveActivity value => value.seq
  | .resolveTimer value => value.seq
  | .resolveChildStart value => .ofNat value.seq.toNat
  | .resolveChild value => .ofNat value.seq.toNat
  | .resolveNexusStart value => .ofNat value.seq.toNat
  | .resolveNexus value => .ofNat value.seq.toNat
  | .resolveExternalSignal value => value.seq
  | .resolveExternalCancellation value => value.seq
  | _ => .ofNat 0

private def testGlobalSequenceAndCommandOrder : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .TRY_CANCEL activityAttributes)
  let timer ← getOk "Timer allocation failed"
    (createTimer activity.store timerAttributes)
  let child ← getOk "Child allocation failed"
    (createChild timer.store childAttributes)
  let signal ← getOk "Signal allocation failed"
    (createExternalSignal child.store signalAttributes)
  let cancellation ← getOk "external cancellation allocation failed"
    (createExternalCancel signal.store cancelAttributes)
  expect (#[(activity.seq.value), timer.seq.value, child.seq.value,
      signal.seq.value, cancellation.seq.value] == #[1, 2, 3, 4, 5])
    "operation sequences were not globally monotone"
  let store ← getOk "terminal selection failed"
    (selectTerminal cancellation.store (.completeWorkflow {}))
  let finalized ← getOk "cross-family finalization failed"
    (finalizeCommands store)
  expect (finalized.commands.map commandKind == #[
      .scheduleActivity, .startTimer, .startChild, .signalExternal,
      .cancelExternal, .completeWorkflow
    ]) "cross-family API call order changed"
  let childId ← childControl finalized.commands
  let signalId ← signalControl finalized.commands
  let cancel ← cancelCommand finalized.commands
  expect (!childId.isEmpty && !signalId.isEmpty && !cancel.control.isEmpty)
    "store did not assign deterministic command IDs"
  match finalized.store.terminal with
  | .pending pending =>
      expect (pending.commandIndex == 5)
        "terminal command index did not use effective command order"
  | _ => fail "terminal intent was not retained pending replay"

private def testUpdateAcceptanceReservations : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .TRY_CANCEL activityAttributes)
  let store ← getOk "Update acceptance reservation failed"
    (reserveUpdateAcceptance activity.store "update-1")
  let timer ← getOk "post-admission Timer allocation failed"
    (createTimer store timerAttributes)
  let store ← getOk "Update completion reservation failed"
    (reserveUpdateCompletion timer.store "update-1")
  let store ← getOk "reserved Update acceptance failed"
    (emitProtocol store
      (acceptanceEffect "update-1" "message-1/accept" "message-1"))
  let store ← getOk "Update completion failed"
    (emitProtocol store (completionEffect "update-1" "message-1/complete"))
  let store ← getOk "terminal selection failed"
    (selectTerminal store (.completeWorkflow {}))
  let finalized ← getOk "reserved Update finalization failed"
    (finalizeCommands store)
  expect (finalized.commands.map commandKind == #[
      .scheduleActivity, .acceptUpdate, .startTimer, .completeUpdate,
      .completeWorkflow
    ]) "Update acceptance moved after handler-emitted commands"
  expect (finalized.messages.map (·.id) == #[
      "message-1/accept", "message-1/complete"
    ]) "Update protocol message order changed"

  let store ← getOk "first Update acceptance reservation failed"
    (reserveUpdateAcceptance empty "update-a")
  let store ← getOk "second Update acceptance reservation failed"
    (reserveUpdateAcceptance store "update-b")
  let timer ← getOk "post-reservation Timer allocation failed"
    (createTimer store (timerAttributes "timer-after-updates"))
  let store ← getOk "second Update acceptance failed"
    (emitProtocol timer.store
      (acceptanceEffect "update-b" "message-b/accept" "message-b"))
  let store ← getOk "first Update acceptance failed"
    (emitProtocol store
      (acceptanceEffect "update-a" "message-a/accept" "message-a"))
  let finalized ← getOk "out-of-order acceptance finalization failed"
    (finalizeCommands store)
  expect (finalized.commands.map commandKind == #[
      .acceptUpdate, .acceptUpdate, .startTimer
    ]) "out-of-order acceptance emission changed reserved command order"
  expect (acceptedUpdateIds finalized.commands == #["update-a", "update-b"])
    "Update acceptances did not fill their matching reservations"
  expect (finalized.messages.map (·.id) == #[
      "message-b/accept", "message-a/accept"
    ]) "outbound Update messages did not retain emission order"

  let store ← getOk "earlier Update completion reservation failed"
    (reserveUpdateCompletion empty "update-a")
  let activity ← getOk "intervening Activity allocation failed"
    (createActivity store .TRY_CANCEL
      (activityAttributes "activity-between-updates"))
  let store ← getOk "later Update acceptance reservation failed"
    (reserveUpdateAcceptance activity.store "update-b")
  let store ← getOk "earlier Update completion failed"
    (emitProtocol store
      (completionEffect "update-a" "message-a/complete"))
  let store ← getOk "later Update acceptance failed"
    (emitProtocol store
      (acceptanceEffect "update-b" "message-b/accept" "message-b"))
  let finalized ← getOk "cross-Update causal finalization failed"
    (finalizeCommands store)
  expect (finalized.commands.map commandKind == #[
      .completeUpdate, .scheduleActivity, .acceptUpdate
    ]) "later Update acceptance crossed an earlier Update completion"
  expect (finalized.messages.map (·.id) == #[
      "message-a/complete", "message-b/accept"
    ]) "cross-Update protocol message order changed"

private def testUpdateAcceptanceReservationErrors : IO Unit := do
  expectError
    (reserveUpdateAcceptance empty "")
    (.command (.missingIdentity .protocolInstanceId))
    "empty Update acceptance reservation identity"
  expectError
    (reserveUpdateAcceptance empty "   ")
    (.command (.invalidIdentity .protocolInstanceId "   "))
    "blank Update acceptance reservation identity"

  let reserved ← getOk "Update acceptance reservation failed"
    (reserveUpdateAcceptance empty "update-1")
  expectError
    (reserveUpdateAcceptance reserved "update-1")
    (.duplicateUpdateAcceptanceReservation "update-1")
    "duplicate Update acceptance reservation"
  expectError
    (finalizeCommands reserved)
    (.unresolvedUpdateAcceptanceReservation "update-1")
    "unresolved Update acceptance reservation"

  let reservedCompletion ← getOk "Update completion reservation failed"
    (reserveUpdateCompletion empty "update-1")
  expectError
    (reserveUpdateCompletion reservedCompletion "update-1")
    (.duplicateUpdateCompletionReservation "update-1")
    "duplicate Update completion reservation"
  expectError
    (finalizeCommands reservedCompletion)
    (.unresolvedUpdateCompletionReservation "update-1")
    "unresolved Update completion reservation"

  let wrong ← getOk "unrelated Update acceptance failed"
    (emitProtocol reserved
      (acceptanceEffect "update-2" "message-2/accept" "message-2"))
  expectError
    (finalizeCommands wrong)
    (.unresolvedUpdateAcceptanceReservation "update-1")
    "foreign Update acceptance filled a reservation"

  let accepted ← getOk "unreserved Update acceptance failed"
    (emitProtocol empty
      (acceptanceEffect "update-3" "message-3/accept" "message-3"))
  let acceptedFinal ← getOk "unreserved acceptance finalization failed"
    (finalizeCommands accepted)
  expect (acceptedFinal.commands.map commandKind == #[.acceptUpdate] &&
      acceptedFinal.messages.map (·.id) == #["message-3/accept"])
    "unreserved synchronous Update acceptance changed behavior"

  let rejected ← getOk "Update rejection failed"
    (emitProtocol empty (rejectionEffect "update-4" "message-4/reject"))
  let rejectedFinal ← getOk "Update rejection finalization failed"
    (finalizeCommands rejected)
  expect (rejectedFinal.commands.isEmpty &&
      rejectedFinal.messages.map (·.id) == #["message-4/reject"])
    "message-only Update rejection changed behavior"

  let completed ← getOk "Update completion failed"
    (emitProtocol empty (completionEffect "update-5" "message-5/complete"))
  let completedFinal ← getOk "Update completion finalization failed"
    (finalizeCommands completed)
  expect (completedFinal.commands.map commandKind == #[.completeUpdate] &&
      completedFinal.messages.map (·.id) == #["message-5/complete"])
    "Update completion changed behavior"

private def testStartElisionAndLocalJobs : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .TRY_CANCEL activityAttributes)
  let timer ← getOk "Timer allocation failed"
    (createTimer activity.store timerAttributes)
  let child ← getOk "Child allocation failed"
    (createChild timer.store childAttributes)
  let signal ← getOk "Signal allocation failed"
    (createExternalSignal child.store signalAttributes)
  let store ← getOk "local Activity cancellation failed"
    (cancelActivity signal.store activity.seq)
  let store ← getOk "local Timer cancellation failed"
    (cancelTimer store timer.seq)
  let store ← getOk "local Child cancellation failed"
    (cancelChild store child.seq)
  let store ← getOk "local Signal cancellation failed"
    (cancelExternalSignal store signal.seq)
  let finalized ← getOk "elided finalization failed" (finalizeCommands store)
  expect finalized.commands.isEmpty
    "same-activation cancellations materialized initial commands"
  let drained := drainJobs finalized.store
  expect (drained.jobs.size == 4)
    "local cancellation did not resolve every operation once"
  expect (drained.jobs.map (· |> jobSeq |>.value) == #[1, 2, 3, 4])
    "local resolutions changed deterministic API order"
  expect (sourceIds drained.jobs == #[none, none, none, none])
    "local resolutions invented History sources"

private def testRootCancellationScopesAndOrder : IO Unit := do
  let signal ← getOk "inherited Signal allocation failed"
    (createExternalSignal empty (signalAttributes "root-signal"))
  let detachedActivity ← getOk "detached Activity allocation failed"
    (createActivity signal.store .TRY_CANCEL
      (activityAttributes "detached-activity") .detached)
  let child ← getOk "inherited Child allocation failed"
    (createChild detachedActivity.store (childAttributes "root-child"))
  let externalCancel ← getOk "external cancellation allocation failed"
    (createExternalCancel child.store (cancelAttributes "external-cancel"))
  let timer ← getOk "inherited Timer allocation failed"
    (createTimer externalCancel.store (timerAttributes "root-timer"))
  let activity ← getOk "inherited Activity allocation failed"
    (createActivity timer.store .TRY_CANCEL
      (activityAttributes "root-activity"))
  let detachedSignal ← getOk "detached Signal allocation failed"
    (createExternalSignal activity.store
      (signalAttributes "detached-signal") .detached)
  let canceled ← getOk "root cancellation fanout failed"
    (cancelRootOperations detachedSignal.store { reason := "root requested" })
  let lateInherited ← getOk "late inherited Timer allocation failed"
    (createTimer canceled (timerAttributes "late-inherited"))
  let lateDetached ← getOk "late detached Timer allocation failed"
    (createTimer lateInherited.store (timerAttributes "late-detached") .detached)
  let finalized ← getOk "root cancellation finalization failed"
    (finalizeCommands lateDetached.store)
  expect (finalized.commands.map commandKind == #[
      .scheduleActivity, .cancelExternal, .signalExternal, .startTimer
    ])
    "root cancellation did not preserve detached and external-cancel commands"
  let drained := drainJobs finalized.store
  expect (drained.jobs.map (fun job => (jobSeq job).value) == #[1, 3, 5, 6, 8])
    "root cancellation callbacks did not follow global allocation order"
  expect (sourceIds drained.jobs == #[none, none, none, none, none])
    "root cancellation invented History sources"
  expect (externalCancel.seq.value == 4 && lateDetached.seq.value == 9)
    "root cancellation consumed or renumbered public operations"

  let durableChild ← getOk "durable Child allocation failed"
    (createChild empty (childAttributes "durable-child"))
  let first ← getOk "durable Child start finalization failed"
    (finalizeCommands durableChild.store)
  let control ← childControl first.commands
  let initiated ← getOk "durable Child initiation failed"
    (applyEvents first.store #[childInitiated 20 control 19
      (workflowId := "durable-child")])
  let rootCanceled ← getOk "durable Child root cancellation failed"
    (cancelRootOperations initiated { reason := "root child reason" })
  let second ← getOk "durable Child cancellation finalization failed"
    (finalizeCommands rootCanceled)
  let cancellation ← cancelCommand second.commands
  expect (cancellation.reason == "root child reason" &&
      cancellation.child_workflow_only)
    "root cancellation did not preserve the Child cancellation reason"

  let pendingActivity ← getOk "pending Activity allocation failed"
    (createActivity empty .TRY_CANCEL
      (activityAttributes "pending-root-activity"))
  let sent ← getOk "pending Activity finalization failed"
    (finalizeCommands pendingActivity.store)
  let retainedCancel ← getOk "pending Activity root cancellation failed"
    (cancelRootOperations sent.store { reason := "root before schedule event" })
  let scheduled ← getOk "pending Activity schedule routing failed"
    (applyEvents retainedCancel #[
      activityScheduled 30 "pending-root-activity"
    ])
  let drained := drainJobs scheduled
  let cancellationFinal ← getOk "deferred Activity cancellation failed"
    (finalizeCommands drained.store)
  match (cancellationFinal.commands[0]? : Option Command.Intent) with
  | some (.requestCancelActivity attributes) =>
      expect (attributes.scheduled_event_id == 30)
        "retained root cancellation used the wrong Activity schedule event"
  | _ => fail "retained root cancellation stranded a pending Activity"
  match drained.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveActivity resolution =>
          expect (resolution.seq == pendingActivity.seq)
            "deferred root cancellation resolved the wrong Activity"
      | _ => fail "deferred root cancellation produced the wrong job family"
  | none => fail "deferred root cancellation omitted its Activity resolution"

private def testLocalCancellationScope : IO Unit := do
  let scope := CancellationScope.local 7 true
  let signal ← getOk "local-scope Signal allocation failed"
    (createExternalSignal empty (signalAttributes "local-signal") scope)
  let detached ← getOk "local-scope detached Activity allocation failed"
    (createActivity signal.store .TRY_CANCEL
      (activityAttributes "local-detached") .detached)
  let child ← getOk "local-scope Child allocation failed"
    (createChild detached.store (childAttributes "local-child") scope)
  let inherited ← getOk "local-scope inherited Timer allocation failed"
    (createTimer child.store (timerAttributes "root-timer"))
  let activity ← getOk "local-scope Activity allocation failed"
    (createActivity inherited.store .TRY_CANCEL
      (activityAttributes "local-activity") scope)
  let nexus ← getOk "local-scope Nexus allocation failed"
    (createNexus activity.store nexusAttributes scope)
  let canceled ← getOk "local cancellation fanout failed"
    (cancelLocalScopeOperations nexus.store 7 { reason := "local requested" })
  let repeated ← getOk "repeated local cancellation failed"
    (cancelLocalScopeOperations canceled 7 { reason := "ignored" })
  let lateScoped ← getOk "late local-scope Timer allocation failed"
    (createTimer repeated (timerAttributes "late-local") scope)
  let otherScope ← getOk "other local-scope Timer allocation failed"
    (createTimer lateScoped.store (timerAttributes "other-local") (.local 8 true))
  let finalized ← getOk "local cancellation finalization failed"
    (finalizeCommands otherScope.store)
  expect (finalized.commands.map commandKind == #[
      .scheduleActivity, .startTimer, .startTimer
    ])
    "local cancellation did not isolate detached, inherited, and other scopes"
  let drained := drainJobs finalized.store
  expect (drained.jobs.map (fun job => (jobSeq job).value) == #[1, 3, 5, 6, 7])
    "local cancellation callbacks did not follow operation order"
  expect (otherScope.seq.value == 8)
    "local cancellation consumed or renumbered public operations"
  match finalized.store.localCancellations with
  | [(7, cancellation)] =>
      expect (cancellation.reason == "local requested")
        "repeated local cancellation replaced first metadata"
  | _ => fail "local cancellation registry changed shape"

  let inheritedLocal ← getOk "root-inheriting local Timer allocation failed"
    (createTimer empty (timerAttributes "root-local") (.local 1 true))
  let detachedLocal ← getOk "detached local Timer allocation failed"
    (createTimer inheritedLocal.store (timerAttributes "detached-local")
      (.local 2 false))
  let rootCanceled ← getOk "root cancellation of local scope failed"
    (cancelRootOperations detachedLocal.store { reason := "root stop" })
  let lateInheritedLocal ← getOk "late root-local Timer allocation failed"
    (createTimer rootCanceled (timerAttributes "late-root-local")
      (.local 1 true))
  let lateDetachedLocal ← getOk "late detached-local Timer allocation failed"
    (createTimer lateInheritedLocal.store (timerAttributes "late-detached-local")
      (.local 2 false))
  let rootFinalized ← getOk "root-local cancellation finalization failed"
    (finalizeCommands lateDetachedLocal.store)
  expect (rootFinalized.commands.map commandKind == #[.startTimer, .startTimer])
    "root cancellation did not distinguish inherited and detached local scopes"
  let rootDrained := drainJobs rootFinalized.store
  expect (rootDrained.jobs.map (fun job => (jobSeq job).value) == #[1, 3])
    "root cancellation did not bind current and late local-scope members"

private def testActivityAndTimerRouting : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .TRY_CANCEL activityAttributes)
  let timer ← getOk "Timer allocation failed"
    (createTimer activity.store timerAttributes)
  let finalized ← getOk "Activity/Timer finalization failed"
    (finalizeCommands timer.store)
  let routed ← getOk "Activity/Timer History routing failed"
    (applyEvents finalized.store #[
      activityScheduled 10,
      timerStarted 11,
      activityStarted 12 10,
      timerFired 13 11,
      activityCompleted 14 10 12
    ])
  let drained := drainJobs routed
  expect (sourceIds drained.jobs == #[some 13, some 14])
    "Activity/Timer resolutions did not follow History order"
  match drained.jobs[0]?, drained.jobs[1]? with
  | some first, some second =>
      match first.variant, second.variant with
      | .resolveTimer timer, .resolveActivity activity =>
          expect (timer.seq.value == 2 && activity.seq.value == 1)
            "Activity/Timer events routed to the wrong operations"
      | _, _ => fail "Activity/Timer events produced the wrong job families"
  | _, _ => fail "Activity/Timer routing omitted resolutions"

  expectError
    (applyEvents routed #[activityCompleted 15 10 12])
    (.activity (.illegalTransition (.applyEvent .completed) .terminal))
    "retained Activity did not reject a duplicate terminal event"

private def testChildAndExternalRouting : IO Unit := do
  let child ← getOk "Child allocation failed"
    (createChild empty childAttributes)
  let signal ← getOk "Signal allocation failed"
    (createExternalSignal child.store signalAttributes)
  let cancellation ← getOk "cancel allocation failed"
    (createExternalCancel signal.store cancelAttributes)
  let finalized ← getOk "Child/external finalization failed"
    (finalizeCommands cancellation.store)
  let childId ← childControl finalized.commands
  let signalId ← signalControl finalized.commands
  let cancel ← cancelCommand finalized.commands
  let routed ← getOk "Child/external History routing failed"
    (applyEvents finalized.store #[
      childInitiated 1 childId,
      signalInitiated 2 signalId,
      cancelInitiated 3 cancel.control "external-2" "external-cancel-run",
      childStarted 4 1,
      signalSucceeded 5 2 signalId,
      cancelRequested 6 3 "external-2" "external-cancel-run",
      childCompleted 7 1 4
    ])
  let drained := drainJobs routed
  expect (sourceIds drained.jobs == #[some 4, some 5, some 6, some 7])
    "Child/external jobs changed History order"
  match drained.jobs[0]?, drained.jobs[1]?, drained.jobs[2]?,
      drained.jobs[3]? with
  | some first, some second, some third, some fourth =>
      match first.variant, second.variant, third.variant, fourth.variant with
      | .resolveChildStart start, .resolveExternalSignal _,
          .resolveExternalCancellation _, .resolveChild result =>
          expect (start.seq.toNat == child.seq.value &&
              result.seq.toNat == child.seq.value)
            "Child jobs did not retain the public operation sequence"
          match start.status, result.result.bind (·.status) with
          | some (.succeeded started), some (.completed completed) =>
              expect (started.run_id == "child-run" && completed.result.isNone)
                "Child jobs did not use canonical generated resolutions"
          | _, _ =>
              fail "Child jobs did not use canonical generated resolutions"
      | _, _, _, _ => fail "Child/external events routed to wrong job families"
  | _, _, _, _ => fail "Child/external routing omitted jobs"

  expectError
    (applyEvents finalized.store #[childInitiated 1 "wrong-control"])
    (.child (.nondeterminism (.commandIdMismatch 1 childId "wrong-control")))
    "Child initiation accepted a foreign command ID"
  expectError
    (applyEvents finalized.store #[childInitiated 1 childId
      (temporalNamespace := "other")])
    (.child (.nondeterminism (.namespaceMismatch 1 "payments" "other")))
    "Child initiation accepted namespace drift"

private def testNexusPlanRoutingAndCancellation : IO Unit := do
  let first ← getOk "first Nexus allocation failed"
    (createNexus empty nexusAttributes)
  let second ← getOk "second identical Nexus allocation failed"
    (createNexus first.store nexusAttributes)
  let finalized ← getOk "Nexus schedule finalization failed"
    (finalizeCommands second.store)
  expect (finalized.commands.map commandKind == #[.scheduleNexus, .scheduleNexus])
    "identical Nexus schedules changed command order"
  let scheduled ← getOk "Nexus FIFO schedule routing failed"
    (applyEvents finalized.store #[
      nexusScheduled 10 "request-a",
      nexusScheduled 11 "request-b"
    ])
  match scheduled.nexusOperations[0]?, scheduled.nexusOperations[1]? with
  | some firstEntry, some secondEntry =>
      expect (firstEntry.machine.scheduledEventId.map (·.toInt64) == some 10 &&
          secondEntry.machine.scheduledEventId.map (·.toInt64) == some 11)
        "identical Nexus schedules were not FIFO-bound"
  | _, _ => fail "Nexus schedules were not retained"
  let completed ← getOk "out-of-allocation Nexus completion routing failed"
    (applyEvents scheduled #[
      nexusCompleted 12 11 "request-b",
      nexusCompleted 13 10 "request-a"
    ])
  let completedDrain := drainJobs completed
  expect (sourceIds completedDrain.jobs == #[some 12, some 12, some 13, some 13])
    "synchronous Nexus jobs changed event/source order"
  expect (completedDrain.jobs.map (fun job => (jobSeq job).value) ==
      #[second.seq.value, second.seq.value, first.seq.value, first.seq.value])
    "Nexus terminal events did not route by scheduled event ID"
  match completedDrain.jobs[0]?, completedDrain.jobs[1]? with
  | some start, some result =>
      match start.variant, result.variant with
      | .resolveNexusStart start, .resolveNexus result =>
          match start.status, result.result.bind (·.status) with
          | some (.started_sync true), some (.completed _) => pure ()
          | _, _ =>
              fail "synchronous Nexus completion used malformed generated payloads"
      | _, _ => fail "synchronous Nexus jobs used the wrong variants"
  | _, _ => fail "synchronous Nexus completion omitted jobs"

  let canceledBeforeSend ← getOk "pre-send Nexus allocation failed"
    (createNexus empty nexusAttributes)
  let rootCanceled ← getOk "pre-send Nexus root cancellation failed"
    (cancelRootOperations canceledBeforeSend.store { reason := "stop" })
  let elided ← getOk "pre-send Nexus finalization failed"
    (finalizeCommands rootCanceled)
  expect elided.commands.isEmpty
    "pre-send root cancellation did not elide Nexus schedule"
  let elidedDrain := drainJobs elided.store
  expect (elidedDrain.jobs.size == 1 && sourceIds elidedDrain.jobs == #[none])
    "pre-send Nexus cancellation did not settle start exactly once"

  let waitRequested ← getOk "wait-requested Nexus allocation failed"
    (createNexus empty nexusAttributes
      (cancellationType := .WAIT_CANCELLATION_REQUESTED))
  let firstCompletion ← getOk "wait-requested schedule finalization failed"
    (finalizeCommands waitRequested.store)
  let durable ← getOk "wait-requested schedule routing failed"
    (applyEvents firstCompletion.store #[nexusScheduled 20 "request-c" 19])
  let canceled ← getOk "wait-requested Nexus cancellation failed"
    (cancelNexus durable waitRequested.seq)
  let cancelCompletion ← getOk "Nexus cancel command finalization failed"
    (finalizeCommands canceled)
  expect (cancelCompletion.commands.map commandKind == #[.cancelNexus])
    "wait-requested Nexus emitted the wrong cancel command"
  match (cancelCompletion.commands[0]? : Option Command.Intent) with
  | some (.requestCancelNexusOperation attributes) =>
      expect (attributes.scheduled_event_id == 20)
        "Nexus cancellation targeted the wrong schedule"
  | _ => fail "Nexus cancellation omitted its API command"
  expect (drainJobs cancelCompletion.store).jobs.isEmpty
    "wait-requested Nexus resolved before acknowledgment"
  let acknowledged ← getOk "Nexus cancellation acknowledgment failed"
    (applyEvents cancelCompletion.store #[
      nexusCancelRequested 21 20 30,
      nexusCancelRequestCompleted 22 21 30 20,
      nexusStarted 23 20 "request-c",
      nexusCompleted 24 20 "request-c"
    ])
  let acknowledgedDrain := drainJobs acknowledged
  expect (sourceIds acknowledgedDrain.jobs == #[some 22, some 23])
    "Nexus acknowledgment race resolved twice or lost start custody"
  match acknowledgedDrain.jobs[0]?, acknowledgedDrain.jobs[1]? with
  | some result, some start =>
      match result.variant, start.variant with
      | .resolveNexus _, .resolveNexusStart _ => pure ()
      | _, _ => fail "Nexus acknowledgment race changed job families"
  | _, _ => fail "Nexus acknowledgment race omitted a resolution"
  expectError
    (applyEvents acknowledgedDrain.store #[
      nexusCancelRequestCompleted 25 21 30 20
    ])
    (.nexus (.nondeterminism (.illegalEvent (.closed .completed) 25
      .cancelRequestCompleted)))
    "duplicate Nexus cancellation acknowledgment"

private structure ChildCancellationFixture where
  store : Store
  seq : Activation.OperationSeq
  startControl : String
  command : Command.RequestCancelExternalWorkflowAttributes

private def childCancellationFixture
    (policy : Machine.Child.CancellationType) : IO ChildCancellationFixture := do
  let child ← getOk "Child allocation failed"
    (createChild empty childAttributes (cancellationType := policy))
  let first ← getOk "Child start finalization failed"
    (finalizeCommands child.store)
  let childId ← childControl first.commands
  let initiatedStore ← getOk "Child initiation failed"
    (applyEvents first.store #[childInitiated 10 childId 9])
  let canceled ← getOk "post-initiation Child cancellation failed"
    (cancelChild initiatedStore child.seq "parent canceled")
  let second ← getOk "Child cancellation command finalization failed"
    (finalizeCommands canceled)
  expect (second.commands.map commandKind == #[.cancelExternal])
    "Child cancellation did not materialize through External.CancelRequest"
  let command ← cancelCommand second.commands
  expect (command.workflow_id == "child-1" && command.run_id.isEmpty &&
      command.child_workflow_only && !command.control.isEmpty)
    "Child cancellation auxiliary changed target identity"
  pure {
    store := second.store
    seq := child.seq
    startControl := childId
    command
  }

private def testChildCancellationAuxiliary : IO Unit := do
  let tryCancel ← childCancellationFixture .TRY_CANCEL
  let localDrain := drainJobs tryCancel.store
  expect (localDrain.jobs.size == 1 &&
      sourceIds localDrain.jobs == #[none])
    "TRY_CANCEL did not publish exactly one immediate Child result"
  match localDrain.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveChild resolution =>
          expect (resolution.seq.toNat == tryCancel.seq.value)
            "TRY_CANCEL resolved the wrong Child operation"
          match resolution.result.bind (·.status) with
          | some (.cancelled cancelled) =>
              expect cancelled.failure.isSome
                "TRY_CANCEL omitted the canonical cancellation failure"
          | _ => fail "TRY_CANCEL emitted a malformed Child result"
      | _ => fail "TRY_CANCEL exposed a non-Child resolution"
  | none => fail "TRY_CANCEL omitted its immediate result"
  let nextTimer ← getOk "post-cancellation Timer allocation failed"
    (createTimer localDrain.store (timerAttributes "timer-after-child-cancel"))
  expect (nextTimer.seq.value == tryCancel.seq.value + 1)
    "internal Child cancellation consumed a public operation sequence"
  let raced ← getOk "Child cancellation race History failed"
    (applyEvents localDrain.store #[
      childStarted 11 10,
      cancelInitiated 12 tryCancel.command.control "child-1" "child-run" 9,
      cancelRequested 13 12 "child-1" "child-run",
      childCompleted 14 10 11
    ])
  let afterRace := drainJobs raced
  expect afterRace.jobs.isEmpty
    "TRY_CANCEL emitted a late start after its immediate result"
  match afterRace.store.children[0]? with
  | some entry =>
      expect (entry.machine.state == .closed .completed)
        "racing Child completion was not consumed"
  | none => fail "Child machine was discarded during cancellation race"
  match afterRace.store.externalCancels[0]? with
  | some entry =>
      expect (entry.resolutionOwner == .child tryCancel.seq &&
          entry.machine.state == .requested)
        "internal External.CancelRequest lost explicit Child ownership"
  | none => fail "Child cancellation auxiliary was not retained"

  let waitRequested ← childCancellationFixture .WAIT_CANCELLATION_REQUESTED
  let beforeAck := drainJobs waitRequested.store
  expect beforeAck.jobs.isEmpty
    "WAIT_CANCELLATION_REQUESTED resolved before acknowledgment"
  let acknowledged ← getOk "Child cancellation acknowledgment routing failed"
    (applyEvents beforeAck.store #[
      childStarted 11 10,
      cancelInitiated 12 waitRequested.command.control
        "child-1" "child-run" 9,
      cancelRequested 13 12 "child-1" "child-run"
    ])
  let acknowledgedDrain := drainJobs acknowledged
  expect (sourceIds acknowledgedDrain.jobs == #[some 11, some 13])
    "WAIT_CANCELLATION_REQUESTED changed start/acknowledgment order"
  match acknowledgedDrain.jobs[0]?, acknowledgedDrain.jobs[1]? with
  | some first, some second =>
      match first.variant, second.variant with
      | .resolveChildStart start, .resolveChild result =>
          expect (start.seq.toNat == waitRequested.seq.value &&
              result.seq.toNat == waitRequested.seq.value)
            "WAIT_CANCELLATION_REQUESTED resolved the wrong Child"
          match start.status, result.result.bind (·.status) with
          | some (.succeeded started), some (.cancelled cancelled) =>
              expect (started.run_id == "child-run" &&
                  cancelled.failure.isSome)
                "WAIT_CANCELLATION_REQUESTED malformed its generated jobs"
          | _, _ =>
              fail "WAIT_CANCELLATION_REQUESTED malformed its generated jobs"
      | _, _ =>
          fail "WAIT_CANCELLATION_REQUESTED exposed an external-cancel job"
  | _, _ => fail "WAIT_CANCELLATION_REQUESTED omitted a Child resolution"
  let afterAckTerminal ← getOk "acknowledgment-first Child terminal failed"
    (applyEvents acknowledgedDrain.store #[childCompleted 14 10 11])
  expect (drainJobs afterAckTerminal).jobs.isEmpty
    "acknowledgment-first race resolved the Child twice"

  let terminalFirst ← childCancellationFixture .WAIT_CANCELLATION_REQUESTED
  let terminalFirstRouted ← getOk "terminal-first Child race failed"
    (applyEvents terminalFirst.store #[
      childStarted 11 10,
      childCompleted 12 10 11,
      cancelInitiated 13 terminalFirst.command.control
        "child-1" "child-run" 9,
      cancelRequested 14 13 "child-1" "child-run"
    ])
  let terminalFirstDrain := drainJobs terminalFirstRouted
  expect (sourceIds terminalFirstDrain.jobs == #[some 11, some 12])
    "terminal-first acknowledgment race resolved twice"

  let failedRequest ← childCancellationFixture .WAIT_CANCELLATION_REQUESTED
  let failedRouted ← getOk "failed Child cancellation request routing failed"
    (applyEvents failedRequest.store #[
      childStarted 11 10,
      cancelInitiated 12 failedRequest.command.control
        "child-1" "child-run" 9,
      cancelFailed 13 12 9 failedRequest.command.control
        "child-1" "child-run",
      childCompleted 14 10 11
    ])
  let failedDrain := drainJobs failedRouted
  expect (sourceIds failedDrain.jobs == #[some 11, some 14])
    "failed cancellation request suppressed or replaced the Child result"
  match failedDrain.store.externalCancels[0]? with
  | some entry =>
      expect (entry.resolutionOwner == .child failedRequest.seq &&
          entry.machine.state == .failed)
        "failed Child cancellation auxiliary lost retained ownership"
  | none => fail "failed Child cancellation auxiliary was discarded"

  let waitCompleted ← childCancellationFixture .WAIT_CANCELLATION_COMPLETED
  let waitCompletedAck ← getOk "WAIT_CANCELLATION_COMPLETED routing failed"
    (applyEvents waitCompleted.store #[
      childStarted 11 10,
      cancelInitiated 12 waitCompleted.command.control
        "child-1" "child-run" 9,
      cancelRequested 13 12 "child-1" "child-run"
    ])
  let waitCompletedDrain := drainJobs waitCompletedAck
  expect (sourceIds waitCompletedDrain.jobs == #[some 11])
    "WAIT_CANCELLATION_COMPLETED resolved on request acknowledgment"
  let waitCompletedTerminal ← getOk "wait-completed terminal routing failed"
    (applyEvents waitCompletedDrain.store #[childCompleted 14 10 11])
  expect (sourceIds (drainJobs waitCompletedTerminal).jobs == #[some 14])
    "WAIT_CANCELLATION_COMPLETED omitted the actual Child result"

  let abandoned ← getOk "ABANDON Child allocation failed"
    (createChild empty childAttributes (cancellationType := .ABANDON))
  let abandonedFirst ← getOk "ABANDON Child start finalization failed"
    (finalizeCommands abandoned.store)
  let abandonedControl ← childControl abandonedFirst.commands
  let abandonedInitiated ← getOk "ABANDON Child initiation failed"
    (applyEvents abandonedFirst.store #[childInitiated 10 abandonedControl 9])
  let abandonedCanceled ← getOk "ABANDON Child cancellation failed"
    (cancelChild abandonedInitiated abandoned.seq "leave running")
  let abandonedFinal ← getOk "ABANDON Child finalization failed"
    (finalizeCommands abandonedCanceled)
  expect (abandonedFinal.commands.isEmpty &&
      abandonedFinal.store.externalCancels.isEmpty)
    "ABANDON emitted or retained an external cancellation request"
  let abandonedDrain := drainJobs abandonedFinal.store
  expect (abandonedDrain.jobs.size == 1 &&
      sourceIds abandonedDrain.jobs == #[none])
    "ABANDON did not publish one immediate Child result"
  match abandonedDrain.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveChild result =>
          expect (result.seq.toNat == abandoned.seq.value)
            "ABANDON resolved the wrong Child operation"
          match result.result.bind (·.status) with
          | some (.cancelled cancelled) =>
              expect cancelled.failure.isSome
                "ABANDON omitted the canonical cancellation failure"
          | _ => fail "ABANDON emitted a malformed Child result"
      | _ => fail "ABANDON exposed a non-Child resolution"
  | none => fail "ABANDON omitted its immediate Child result"
  let abandonedHistory ← getOk "ABANDON late Child history failed"
    (applyEvents abandonedDrain.store #[
      childStarted 11 10,
      childCompleted 12 10 11
    ])
  let abandonedHistoryDrain := drainJobs abandonedHistory
  expect abandonedHistoryDrain.jobs.isEmpty
    "ABANDON emitted a late start or repeated its Child result"

  let failedAfterResult ← childCancellationFixture .TRY_CANCEL
  let failedAfterResultDrain := drainJobs failedAfterResult.store
  let failedHistory ← getOk "TRY_CANCEL late start failure failed"
    (applyEvents failedAfterResultDrain.store #[
      childStartFailed 11 10 9 failedAfterResult.startControl
    ])
  expect (drainJobs failedHistory).jobs.isEmpty
    "TRY_CANCEL emitted a late start failure after its immediate result"

private def testTerminalOrderAndCorrelation : IO Unit := do
  let timer ← getOk "Timer allocation failed" (createTimer empty timerAttributes)
  let selected ← getOk "terminal selection failed"
    (selectTerminal timer.store (.completeWorkflow {}))
  let finalized ← getOk "terminal finalization failed"
    (finalizeCommands selected)
  let closed ← getOk "terminal History correlation failed"
    (applyEvents finalized.store #[
      workflowTaskCompleted 10,
      timerStarted 11 (workflowTaskCompletedEventId := 10),
      workflowCompleted 12 10
    ])
  match closed.terminal with
  | .closed value =>
      expect (value.family == .completed && value.eventId == 12)
        "terminal close evidence changed"
  | _ => fail "terminal event did not close retained terminal state"
  expectError
    (applyEvents closed #[workflowCompleted 13 10])
    (.terminal (.duplicateRecordedTerminal 12 13))
    "duplicate terminal event was not checked"

  let selected ← getOk "correlation terminal selection failed"
    (selectTerminal empty (.completeWorkflow {}))
  let finalized ← getOk "correlation terminal finalization failed"
    (finalizeCommands selected)
  expectError
    (applyEvents finalized.store #[
      workflowTaskCompleted 20,
      workflowCompleted 21 99
    ])
    (.terminal (.workflowTaskCompletionMismatch 21 0 20 99))
    "terminal event accepted a foreign Workflow Task completion"

  let selected ← getOk "ordering terminal selection failed"
    (selectTerminal empty (.completeWorkflow {}))
  let timer ← getOk "post-terminal Timer allocation failed"
    (createTimer selected timerAttributes)
  expectError
    (finalizeCommands timer.store)
    (.terminal (.commandAfterTerminal 0 1))
    "effective command followed a terminal command"

  let selected ← getOk "first duplicate terminal selection failed"
    (selectTerminal empty (.completeWorkflow {}))
  let selected ← getOk "second duplicate terminal selection failed"
    (selectTerminal selected (.failWorkflow {
      failure := some { «message» := "duplicate" }
    }))
  expectError
    (finalizeCommands selected)
    (.terminal (.duplicateTerminalIntent 0 1))
    "two terminal intents were accepted"

  expectError
    (selectTerminal empty (.failWorkflow {}))
    (.command .missingFailure)
    "invalid terminal command bypassed command validation"

  let selected ← getOk "missing-reference terminal selection failed"
    (selectTerminal empty (.completeWorkflow {}))
  let finalized ← getOk "missing-reference finalization failed"
    (finalizeCommands selected)
  expectError
    (applyEvents finalized.store #[workflowCompleted 1 1])
    (.missingWorkflowTaskCompletion 1)
    "terminal correlation proceeded without a Workflow Task completion"

private def testDuplicateIdsAndMissingRoutes : IO Unit := do
  let firstActivity ← getOk "first Activity allocation failed"
    (createActivity empty .TRY_CANCEL
      (activityAttributes "activity-1" "ActivityA"))
  let secondActivity ← getOk "reused Activity ID allocation failed"
    (createActivity firstActivity.store .TRY_CANCEL
      (activityAttributes "activity-1" "ActivityB"))
  let finalizedActivities ← getOk "reused Activity ID finalization failed"
    (finalizeCommands secondActivity.store)
  expect (finalizedActivities.commands.map commandKind ==
      #[.scheduleActivity, .scheduleActivity])
    "reused Activity IDs changed command order"
  let completedActivities ← getOk "reused Activity ID routing failed"
    (applyEvents finalizedActivities.store #[
      activityScheduled 10 (activityType := "ActivityA"),
      activityScheduled 11 (activityType := "ActivityB"),
      activityStarted 12 10,
      activityStarted 13 11,
      activityCompleted 14 11 13,
      activityCompleted 15 10 12
    ])
  let drained := drainJobs completedActivities
  expect (drained.jobs.map jobSeq ==
      #[secondActivity.seq, firstActivity.seq])
    "reused Activity IDs did not route by their scheduled event IDs"

  let thirdActivity ← getOk "terminal Activity ID reuse failed"
    (createActivity drained.store .TRY_CANCEL
      (activityAttributes "activity-1" "ActivityC"))
  let finalizedThird ← getOk "terminal Activity ID reuse finalization failed"
    (finalizeCommands thirdActivity.store)
  let scheduledThird ← getOk "terminal Activity ID reuse routing failed"
    (applyEvents finalizedThird.store #[
      activityScheduled 16 (activityType := "ActivityC")
    ])
  expect (scheduledThird.activities.any fun entry =>
      entry.machine.seq == thirdActivity.seq &&
        entry.scheduledEventId.map Activation.EventId.toInt64 == some 16)
    "terminal Activity ID reuse was routed to an older retained machine"

  let orderedFirst ← getOk "ordered Activity allocation failed"
    (createActivity empty .TRY_CANCEL
      (activityAttributes "activity-a" "ActivityA"))
  let orderedSecond ← getOk "second ordered Activity allocation failed"
    (createActivity orderedFirst.store .TRY_CANCEL
      (activityAttributes "activity-b" "ActivityB"))
  let orderedFinalized ← getOk "ordered Activity finalization failed"
    (finalizeCommands orderedSecond.store)
  expectError
    (applyEvents orderedFinalized.store #[
      activityScheduled 1 "activity-b" (activityType := "ActivityB")
    ])
    (.activity (.activityIdMismatch "activity-a" "activity-b"))
    "reordered Activity schedule event bypassed positional matching"

  let timer ← getOk "first Timer allocation failed"
    (createTimer empty timerAttributes)
  expectError
    (createTimer timer.store timerAttributes)
    (.duplicateStableId .timer "timer-1")
    "duplicate Timer ID"
  let child ← getOk "first Child allocation failed"
    (createChild empty childAttributes)
  expectError
    (createChild child.store childAttributes)
    (.duplicateStableId .child "child-1")
    "duplicate Child Workflow ID"
  let signal ← getOk "first explicit Signal allocation failed"
    (createExternalSignal empty (signalAttributes "same-control"))
  expectError
    (createExternalSignal signal.store (signalAttributes "same-control"))
    (.duplicateStableId .externalSignal "same-control")
    "duplicate external Signal command ID"

  expectError
    (cancelTimer empty (.ofNat 99))
    (.missingOperation .timer (.ofNat 99))
    "missing language operation route"
  expectError
    (applyEvents empty #[activityScheduled 1])
    (.unroutableKnownMachineEvent 1
      Temporal.Proto.eventActivityTaskScheduled.toInt32)
    "missing History operation route"
  expectError
    (applyEvents empty #[event 1 Temporal.Proto.eventMarkerRecorded])
    (.unroutableKnownMachineEvent 1
      Temporal.Proto.eventMarkerRecorded.toInt32)
    "malformed persisted marker was accepted"
  let immediate ← getOk "persisted immediate commands were rejected" <|
    applyEvents empty #[
      { event 1 Temporal.Proto.eventMarkerRecorded with
        attributes := some (.marker_recorded_event_attributes {}) },
      { event 2 Temporal.Proto.eventUpsertWorkflowSearchAttributes with
        attributes := some
          (.upsert_workflow_search_attributes_event_attributes {}) },
      { event 3 Temporal.Proto.eventWorkflowPropertiesModified with
        attributes := some (.workflow_properties_modified_event_attributes {}) }
    ]
  expect (immediate.lastHistoryEventId.map (·.toInt64) == some 3)
    "immediate command history did not advance the durable cursor"
  expectError
    (applyEvents empty #[{
      event 1 Temporal.Proto.eventMarkerRecorded with
      worker_may_ignore := true
    }])
    (.unroutableKnownMachineEvent 1
      Temporal.Proto.eventMarkerRecorded.toInt32)
    "ignorable flag bypassed malformed known command history"
  expectError
    (applyEvents empty #[event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 1 Temporal.Proto.eventWorkflowTaskStarted])
    (.historyEventOutOfOrder 2 1)
    "out-of-order History was accepted"

private def workflowStarted (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    attempt := 1
  })
}

private def workflowSignal (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
  })
}

private def workflowCancelRequested (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCancelRequested with
  attributes := some (.workflow_execution_cancel_requested_event_attributes {
    cause := "stop"
  })
}

private def workflowTaskFailed
    (eventId : Int64)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause)
    (newRunId : String := "") : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    cause
    new_run_id := newRunId
  })
}

private def workflowReset
    (eventId : Int64) (newRunId : String := "reset-run") : Event :=
  workflowTaskFailed eventId
    .WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW newRunId

private def testMergedHistoryJobOrder : IO Unit := do
  let timer ← getOk "Timer allocation failed" (createTimer empty timerAttributes)
  let finalized ← getOk "Timer finalization failed"
    (finalizeCommands timer.store)
  let routed ← getOk "merged History routing failed"
    (applyEvents finalized.store #[
      workflowStarted 1,
      timerStarted 2,
      workflowSignal 3,
      workflowReset 4,
      timerFired 5 2,
      workflowCancelRequested 6
    ])
  let drained := drainJobs routed
  expect (sourceIds drained.jobs == #[some 1, some 3, some 4, some 5, some 6])
    "direct and machine jobs did not retain History order"
  match drained.jobs[0]?, drained.jobs[1]?, drained.jobs[2]?,
      drained.jobs[3]?, drained.jobs[4]? with
  | some first, some second, some third, some fourth, some fifth =>
      match first.variant, second.variant, third.variant, fourth.variant,
          fifth.variant with
      | .startWorkflow _, .signalWorkflow _, .updateRandomSeed seed,
          .resolveTimer _, .cancelWorkflow _ =>
          expect (seed == Temporal.Workflow.Random.seedOfRunId "reset-run")
            "merged reset job used the wrong randomness seed"
      | _, _, _, _, _ => fail "merged History jobs used wrong variants"
  | _, _, _, _, _ => fail "merged History routing omitted jobs"

  let structural ← getOk "non-reset Workflow Task failure was rejected" <|
    applyEvents empty #[workflowTaskFailed 1
      .WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
      "ignored-run"]
  expect (drainJobs structural).jobs.isEmpty
    "non-reset Workflow Task failure emitted a job"
  expectError
    (applyEvents empty #[event 1 Temporal.Proto.eventWorkflowTaskFailed])
    (.eventJobs (.missingAttributes .workflowTaskFailed 1))
    "Workflow Task failure without attributes"
  expectError
    (applyEvents empty #[workflowReset 1 ""])
    (.eventJobs (.missingResetRunId 1))
    "Workflow reset without its new run ID"

private def testServerOwnedInformationalHistory : IO Unit := do
  let routed ← getOk "server-owned informational History was rejected" <|
    applyEvents empty #[
      { event 1 .EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED_EXTERNALLY with
        attributes := some
          (.workflow_properties_modified_externally_event_attributes {}) },
      { event 2 .EVENT_TYPE_ACTIVITY_PROPERTIES_MODIFIED_EXTERNALLY with
        attributes := some
          (.activity_properties_modified_externally_event_attributes {}) },
      { event 3 .EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED with
        attributes := some
          (.workflow_execution_options_updated_event_attributes {}) },
      { event 4 .EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED with
        attributes := some (.workflow_execution_paused_event_attributes {}) },
      { event 5 .EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED with
        attributes := some (.workflow_execution_unpaused_event_attributes {}) },
      { event 6 .EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED with
        attributes := some
          (.workflow_execution_time_skipping_transitioned_event_attributes {}) }
    ]
  expect (routed.lastHistoryEventId.map (·.toInt64) == some 6 &&
      (drainJobs routed).jobs.isEmpty)
    "server-owned informational History changed deterministic execution"
  expectError
    (applyEvents empty #[event 1 .EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED])
    (.unroutableKnownMachineEvent 1
      (_root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED).toInt32)
    "malformed server-owned informational History was ignored"

def run : IO Unit := do
  testGlobalSequenceAndCommandOrder
  testUpdateAcceptanceReservations
  testUpdateAcceptanceReservationErrors
  testStartElisionAndLocalJobs
  testRootCancellationScopesAndOrder
  testLocalCancellationScope
  testActivityAndTimerRouting
  testChildAndExternalRouting
  testNexusPlanRoutingAndCancellation
  testChildCancellationAuxiliary
  testTerminalOrderAndCorrelation
  testDuplicateIdsAndMissingRoutes
  testMergedHistoryJobOrder
  testServerOwnedInformationalHistory
  IO.println "Temporal deterministic machine-store tests passed"

end Temporal.Test.MachineStore

def main : IO Unit :=
  Temporal.Test.MachineStore.run
