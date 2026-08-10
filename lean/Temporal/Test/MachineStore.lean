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

private def childCompleted
    (eventId initiatedEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventChildWorkflowExecutionCompleted with
  attributes := some (.child_workflow_execution_completed_event_attributes {
    result := some { payloads := #[] }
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
  | .resolveChildStart value => value.seq
  | .resolveChild value => value.seq
  | .resolveExternalSignal value => value.seq
  | .resolveExternalCancellation value => value.seq
  | _ => .ofNat 0

private def testGlobalSequenceAndCommandOrder : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .tryCancel activityAttributes)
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
    (createActivity empty .tryCancel activityAttributes)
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
    (createActivity store .tryCancel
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
    (createActivity empty .tryCancel activityAttributes)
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
    (createActivity signal.store .tryCancel
      (activityAttributes "detached-activity") .detached)
  let child ← getOk "inherited Child allocation failed"
    (createChild detachedActivity.store (childAttributes "root-child"))
  let externalCancel ← getOk "external cancellation allocation failed"
    (createExternalCancel child.store (cancelAttributes "external-cancel"))
  let timer ← getOk "inherited Timer allocation failed"
    (createTimer externalCancel.store (timerAttributes "root-timer"))
  let activity ← getOk "inherited Activity allocation failed"
    (createActivity timer.store .tryCancel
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
    (createActivity empty .tryCancel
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

private def testActivityAndTimerRouting : IO Unit := do
  let activity ← getOk "Activity allocation failed"
    (createActivity empty .tryCancel activityAttributes)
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
      | .resolveChildStart _, .resolveExternalSignal _,
          .resolveExternalCancellation _, .resolveChild _ => pure ()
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

private def testChildCancellationAuxiliary : IO Unit := do
  let child ← getOk "Child allocation failed" (createChild empty childAttributes)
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
  let cancel ← cancelCommand second.commands
  expect (cancel.workflow_id == "child-1" && cancel.run_id.isEmpty &&
      cancel.child_workflow_only && !cancel.control.isEmpty)
    "Child cancellation auxiliary changed target identity"
  let localDrain := drainJobs second.store
  expect (localDrain.jobs.size == 2 &&
      sourceIds localDrain.jobs == #[none, none])
    "pre-start Child cancellation did not settle both awaits"
  let nextTimer ← getOk "post-cancellation Timer allocation failed"
    (createTimer localDrain.store (timerAttributes "timer-after-child-cancel"))
  expect (nextTimer.seq.value == child.seq.value + 1)
    "internal Child cancellation consumed a public operation sequence"
  match localDrain.jobs[0]?, localDrain.jobs[1]? with
  | some first, some second =>
      match first.variant, second.variant with
      | .resolveChildStart _, .resolveChild _ => pure ()
      | _, _ => fail "Child cancellation local jobs used wrong order"
  | _, _ => fail "Child cancellation omitted a local resolution"

  let raced ← getOk "Child cancellation race History failed"
    (applyEvents localDrain.store #[
      childStarted 11 10,
      cancelInitiated 12 cancel.control "child-1" "child-run" 9,
      cancelRequested 13 12 "child-1" "child-run",
      childCompleted 14 10 11
    ])
  let afterRace := drainJobs raced
  expect afterRace.jobs.isEmpty
    "Child cancellation auxiliary or racing terminal resolved twice"
  match afterRace.store.children[0]? with
  | some entry =>
      expect (entry.machine.state == .closed .completed)
        "racing Child completion was not consumed"
  | none => fail "Child machine was discarded during cancellation race"
  match afterRace.store.externalCancels[0]? with
  | some entry =>
      expect (!entry.deliverResolution && entry.machine.state == .requested)
        "internal External.CancelRequest was not retained and suppressed"
  | none => fail "Child cancellation auxiliary was not retained"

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
    (createActivity empty .tryCancel
      (activityAttributes "activity-1" "ActivityA"))
  let secondActivity ← getOk "reused Activity ID allocation failed"
    (createActivity firstActivity.store .tryCancel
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
    (createActivity drained.store .tryCancel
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
    (createActivity empty .tryCancel
      (activityAttributes "activity-a" "ActivityA"))
  let orderedSecond ← getOk "second ordered Activity allocation failed"
    (createActivity orderedFirst.store .tryCancel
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

private def testMergedHistoryJobOrder : IO Unit := do
  let timer ← getOk "Timer allocation failed" (createTimer empty timerAttributes)
  let finalized ← getOk "Timer finalization failed"
    (finalizeCommands timer.store)
  let routed ← getOk "merged History routing failed"
    (applyEvents finalized.store #[
      workflowStarted 1,
      timerStarted 2,
      workflowSignal 3,
      timerFired 4 2,
      workflowCancelRequested 5
    ])
  let drained := drainJobs routed
  expect (sourceIds drained.jobs == #[some 1, some 3, some 4, some 5])
    "direct and machine jobs did not retain History order"
  match drained.jobs[0]?, drained.jobs[1]?, drained.jobs[2]?,
      drained.jobs[3]? with
  | some first, some second, some third, some fourth =>
      match first.variant, second.variant, third.variant, fourth.variant with
      | .startWorkflow _, .signalWorkflow _, .resolveTimer _,
          .cancelWorkflow _ => pure ()
      | _, _, _, _ => fail "merged History jobs used wrong variants"
  | _, _, _, _ => fail "merged History routing omitted jobs"

def run : IO Unit := do
  testGlobalSequenceAndCommandOrder
  testUpdateAcceptanceReservations
  testUpdateAcceptanceReservationErrors
  testStartElisionAndLocalJobs
  testRootCancellationScopesAndOrder
  testActivityAndTimerRouting
  testChildAndExternalRouting
  testChildCancellationAuxiliary
  testTerminalOrderAndCorrelation
  testDuplicateIdsAndMissingRoutes
  testMergedHistoryJobOrder
  IO.println "Temporal deterministic machine-store tests passed"

end Temporal.Test.MachineStore

def main : IO Unit :=
  Temporal.Test.MachineStore.run
