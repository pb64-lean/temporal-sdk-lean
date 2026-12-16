module

import all Temporal.Worker.ActivityRateLimiter
import all Temporal.Worker.Runtime
meta import Temporal.Worker.Runtime

namespace Temporal.Test.Runtime

private abbrev WorkerRuntime := Temporal.Worker.Runtime.Runtime
private abbrev WorkerError := Temporal.Worker.Runtime.Error
private abbrev Service := Temporal.WorkerClient.Service
private abbrev ActivitySnapshot :=
  Temporal.Worker.Runtime.ActivitySupervisorSnapshot
private abbrev WorkflowQueryResult :=
  _root_.temporal.api.query.v1.WorkflowQueryResult
private abbrev ProtocolMessage := _root_.temporal.api.protocol.v1.Message
private abbrev UpdateRequest := _root_.temporal.api.update.v1.Request
private abbrev Failure := _root_.temporal.api.failure.v1.Failure
private abbrev WorkflowCompletionRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def applicationInfo?
    (failure : Failure) :
    Option _root_.temporal.api.failure.v1.ApplicationFailureInfo :=
  match failure.failure_info with
  | some (.application_failure_info info) => some info
  | _ => none

private def canceledInfo?
    (failure : Failure) :
    Option _root_.temporal.api.failure.v1.CanceledFailureInfo :=
  match failure.failure_info with
  | some (.canceled_failure_info info) => some info
  | _ => none

private def expectWorkerShutdownFailure
    (failure : Failure) (detail : String) : IO Unit := do
  expectEq failure.«message»
    "Worker is shutting down and this activity did not complete in time"
    s!"{detail} changed its diagnostic"
  let some info := applicationInfo? failure
    | fail s!"{detail} omitted its application failure metadata"
  expectEq info.«type» "WorkerShutdown"
    s!"{detail} changed its failure type"
  expectEq info.non_retryable false
    s!"{detail} became non-retryable"

private def exampleWorkflowType : String := "ExampleWorkflow"
private def reportWorkflowType : String := "ReportWorkflow"
private def exampleActivityType : String := "ExampleActivity"

private def workflowResourceId : String := "workflow-1"

private def expectWorkflowResourceId
    (actual : String) (detail : String) : IO Unit :=
  expectEq actual workflowResourceId detail

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private def cancelled : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def peerCancelled : Temporal.WorkerClient.Error :=
  cancelled

private def ownerCancelled : Temporal.WorkerClient.Error :=
  .transport .ownerCancelled

private def localDeadlineExceeded : Temporal.WorkerClient.Error :=
  .transport .localDeadlineExceeded

private def unavailable : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .unavailable "retry response"))

private def workflowTask
    (nextPageToken : ByteArray := ByteArray.empty) :
    Temporal.WorkerClient.PollWorkflowResponse := {
  task_token := ByteArray.mk #[1, 0, 2]
  workflow_execution := some {
    workflow_id := workflowResourceId
    run_id := "run-1"
  }
  workflow_type := some { name := exampleWorkflowType }
  history := some { events := #[{
    event_id := 1
    event_type := Temporal.Proto.eventWorkflowExecutionStarted
  }] }
  next_page_token := nextPageToken
}

private def activityTask :
    Temporal.WorkerClient.PollActivityResponse := {
  task_token := ByteArray.mk #[3, 0, 4]
  workflow_namespace := "default"
  workflow_type := some { name := exampleWorkflowType }
  workflow_execution := some {
    workflow_id := workflowResourceId
    run_id := "run-1"
  }
  activity_type := some {
    name := exampleActivityType
  }
  activity_id := "activity-1"
  input := some { payloads := #[] }
}

private def completeCommand :
    _root_.temporal.api.command.v1.Command := {
  command_type :=
    Temporal.Proto.commandCompleteWorkflowExecution
  attributes := some (.complete_workflow_execution_command_attributes {
    result := some { payloads := #[] }
  })
}

private def encodedBody {ε : Type}
    (context : String) (encoded : Except ε ByteArray) : IO ByteArray :=
  match encoded with
  | .ok bytes => pure bytes
  | .error _ => fail s!"{context} did not encode"

private def markerCommand (name : String) :
    _root_.temporal.api.command.v1.Command := {
  command_type := Temporal.Proto.commandRecordMarker
  attributes := some (.record_marker_command_attributes {
    marker_name := name
  })
}

private def expectedWorkflowCompletionRequest
    (commands : Array _root_.temporal.api.command.v1.Command)
    (forceCreateNewWorkflowTask : Bool := false) : WorkflowCompletionRequest := {
  task_token := workflowTask.task_token
  commands
  identity := "worker-1"
  worker_instance_key := "worker-1"
  force_create_new_workflow_task := forceCreateNewWorkflowTask
  «namespace» := "default"
  resource_id := workflowResourceId
  sdk_metadata := some
    (Temporal.Worker.Capabilities.workflowTaskCompletedMetadataWithCoreFlags #[])
}

private def encodedWorkflowCompletion
    (request : WorkflowCompletionRequest) : IO ByteArray :=
  match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode
        request
  with
  | .ok bytes => pure bytes
  | .error _ => fail "Workflow Task completion request did not encode"

private def encodedWorkflowCompletions
    (requests : Array WorkflowCompletionRequest) : IO (Array ByteArray) := do
  let mut result := Array.emptyWithCapacity requests.size
  for request in requests do
    result := result.push (← encodedWorkflowCompletion request)
  pure result

private def paginationFixture
    (request : WorkflowCompletionRequest) (minimumPages : Nat := 2) :
    IO (Nat × Array WorkflowCompletionRequest) := do
  let fullSize := (← encodedWorkflowCompletion request).size
  for maximumRequestBytes in [1:fullSize] do
    match Temporal.Worker.WorkflowTaskCompletion.plan true
        maximumRequestBytes 0 request with
    | .ok planned =>
        let pages := planned.pages
        if pages.size >= minimumPages then
          return (maximumRequestBytes, pages)
    | .error _ => pure ()
  fail s!"could not construct a {minimumPages}-page completion fixture"

private def workflowTaskCompletionBufferLost :
    IO Temporal.WorkerClient.Error := do
  let detail ← encodedBody "Workflow Task completion buffer-loss detail" <|
    _root_.temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure.encode
      {}
  let status ← encodedBody "Workflow Task completion buffer-loss status" <|
    _root_.google.rpc.Status.encode {
      code := 10
      «message» := "buffer lost"
      details := #[{
        type_url :=
          Temporal.Worker.RpcDetails.workflowTaskCompletionBufferLostTypeUrl
        value := detail
      }]
    }
  pure (.transport (.rpc
    (Grpc.Status.error .aborted "Workflow Task completion buffer lost")
    (some status)))

private def updateRequest (updateId : String) : UpdateRequest := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name := "set-status"
    args := some { payloads := #[] }
  }
  request_id := s!"{updateId}-request"
}

private def updateRequestMessage
    (messageId updateId : String) (sequencingEventId : Int64 := 1) :
    IO ProtocolMessage := do
  let body ← encodedBody "Update request" <|
    _root_.temporal.api.update.v1.Request.encode (updateRequest updateId)
  pure {
    id := messageId
    protocol_instance_id := updateId
    sequencing_id := some (.event_id sequencingEventId)
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Request"
      value := body
    }
  }

private def updateAcceptanceMessage
    (messageId requestMessageId updateId : String)
    (sequencingEventId : Int64 := 1) : IO ProtocolMessage := do
  let body ← encodedBody "Update acceptance" <|
    _root_.temporal.api.update.v1.Acceptance.encode {
      accepted_request_message_id := requestMessageId
      accepted_request_sequencing_event_id := sequencingEventId
      accepted_request := some (updateRequest updateId)
    }
  pure {
    id := messageId
    protocol_instance_id := updateId
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Acceptance"
      value := body
    }
  }

private def updateRejectionMessage
    (messageId requestMessageId updateId : String)
    (sequencingEventId : Int64 := 1) : IO ProtocolMessage := do
  let body ← encodedBody "Update rejection" <|
    _root_.temporal.api.update.v1.Rejection.encode {
      rejected_request_message_id := requestMessageId
      rejected_request_sequencing_event_id := sequencingEventId
      rejected_request := some (updateRequest updateId)
      failure := some { «message» := "Update rejected" }
    }
  pure {
    id := messageId
    protocol_instance_id := updateId
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Rejection"
      value := body
    }
  }

private def updateResponseMessage
    (messageId updateId : String) : IO ProtocolMessage := do
  let body ← encodedBody "Update response" <|
    _root_.temporal.api.update.v1.Response.encode {
      «meta» := some {
        update_id := updateId
        identity := "client-1"
      }
      outcome := some {
        value := some (.success { payloads := #[] })
      }
    }
  pure {
    id := messageId
    protocol_instance_id := updateId
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Response"
      value := body
    }
  }

private def protocolCommand (messageId : String) :
    _root_.temporal.api.command.v1.Command := {
  command_type := Temporal.Proto.commandProtocolMessage
  attributes := some (.protocol_message_command_attributes {
    message_id := messageId
  })
}

private def eagerActivityCommandFor
    (activityId : String) (taskQueue : String := "queue-1") :
    _root_.temporal.api.command.v1.Command := {
  command_type :=
    Temporal.Proto.commandScheduleActivityTask
  attributes := some (.schedule_activity_task_command_attributes {
    activity_id := activityId
    activity_type := some {
      name := exampleActivityType
    }
    task_queue := some {
      name := taskQueue
      kind := Temporal.Proto.taskQueueKindNormal
    }
    request_eager_execution := true
  })
}

private def handlers :
    Temporal.Worker.Runtime.Handlers := {
  supportedWorkflowTypes := some #[exampleWorkflowType]
  workflow := fun _ => pure (.ok { commands := #[completeCommand] })
  activity := fun _ => pure (.ok (.completed none))
}

private def runtime
    (service : Service)
    (handlers : Temporal.Worker.Runtime.Handlers := handlers)
    (effects : Temporal.Worker.Runtime.Effects := {})
    (maxConcurrentActivities : Nat := 512)
    (maxConcurrentWorkflowTasks : Nat := 1)
    (maxConcurrentLocalActivities : Nat := 100)
    (maxEagerActivityReservationsPerWorkflowTask : Nat := 3)
    (workflowTaskCompletionPaginationSupported : Bool := false)
    (workflowTaskCompletionSizeLimitError : Nat := 0)
    (workflowTaskCompletionMaximumRequestBytes : Nat :=
      Grpc.defaultMaxMessageBytes)
    (activitySlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier :=
      none)
    (workflowSlotSupplier : Option Temporal.Worker.SlotSupplier.Supplier :=
      none)
    (tuner : Option Temporal.Worker.SlotSupplier.Tuner := none)
    (plugins : Array Temporal.Worker.Runtime.Plugin := #[])
    (externalStorage : Option Temporal.ExternalStorage.Config := none)
    (logger : Option Temporal.Logging.Logger := none) :
    WorkerRuntime :=
  Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" handlers effects maxConcurrentActivities
    (maxConcurrentWorkflowTasks := maxConcurrentWorkflowTasks)
    (maxConcurrentLocalActivities := maxConcurrentLocalActivities)
    (maxEagerActivityReservationsPerWorkflowTask :=
      maxEagerActivityReservationsPerWorkflowTask)
    (workflowTaskCompletionPaginationSupported :=
      workflowTaskCompletionPaginationSupported)
    (workflowTaskCompletionSizeLimitError :=
      workflowTaskCompletionSizeLimitError)
    (workflowTaskCompletionMaximumRequestBytes :=
      workflowTaskCompletionMaximumRequestBytes)
    (activitySlotSupplier := activitySlotSupplier)
    (workflowSlotSupplier := workflowSlotSupplier)
    (tuner := tuner)
    (plugins := plugins)
    (externalStorage := externalStorage)
    (logger := logger)

private partial def waitForActivityOwnership
    (owner : Temporal.Worker.Runtime.Owner)
    (expected : Nat) (remaining : Nat := 500) : IO ActivitySnapshot := do
  let snapshot ← owner.activitySupervisorSnapshot
  if snapshot.owned == expected then
    pure snapshot
  else if remaining == 0 then
    fail s!"Activity ownership did not reach {expected}: {repr snapshot}"
  else
    IO.sleep 1
    waitForActivityOwnership owner expected (remaining - 1)

private def testActivitySupervisorSnapshotRejectsInvalidOwnership : IO Unit := do
  let valid : ActivitySnapshot := {
    configuredCapacity := 3
    nextSequence := 4
    owned := 3
    activeSequences := [1, 2, 3]
    pendingSequences := [2, 3]
    claimedSequences := [1]
  }
  expect valid.valid
    "valid activity ownership snapshot failed its production invariant"
  let invalid : Array ActivitySnapshot := #[
    { valid with activeSequences := [1, 1, 3] },
    {
      valid with
      reservedSequences := [2]
      pendingSequences := [2, 3]
    },
    {
      valid with
      reservedSequences := [1]
      claimedSequences := [1]
    },
    {
      valid with
      reservedSequences := [9]
    },
    {
      valid with
      reservedSequences := [2, 2]
      pendingSequences := [3]
    },
    { valid with pendingSequences := [2, 2] },
    { valid with claimedSequences := [1, 1] },
    { valid with pendingSequences := [2, 9] },
    { valid with claimedSequences := [1, 9] },
    { valid with claimedSequences := [1, 2] },
    { valid with claimedSequences := [] },
    { valid with owned := 2 },
    { valid with owned := 4 },
    {
      valid with
      owned := 2
      activeSequences := [1]
      pendingSequences := []
      claimedSequences := []
    },
    { valid with nextSequence := 3 },
    { valid with configuredCapacity := 0 }
  ]
  for snapshot in invalid do
    expect (!snapshot.valid)
      s!"invalid activity ownership snapshot was accepted: {repr snapshot}"

  let successor :=
    Temporal.Worker.Runtime.ActivitySupervisorSnapshot.validSuccessor
  let claimedTwo : ActivitySnapshot := {
    valid with
    pendingSequences := [3]
    claimedSequences := [1, 2]
  }
  expect (successor valid claimedTwo)
    "pending-to-claimed handoff was not an invariant-preserving successor"
  let retiredClaimed : ActivitySnapshot := {
    valid with
    owned := 2
    activeSequences := [2, 3]
    pendingSequences := [2, 3]
    claimedSequences := []
  }
  expect (successor valid retiredClaimed)
    "retiring a previously claimed owner was rejected"
  let freshReservation : ActivitySnapshot := {
    retiredClaimed with
    nextSequence := 5
    owned := 3
    activeSequences := [2, 3, 4]
    reservedSequences := [4]
  }
  expect (successor retiredClaimed freshReservation)
    "a fresh private reservation at the prior frontier was rejected"
  let promotedReservation : ActivitySnapshot := {
    freshReservation with
    reservedSequences := []
    pendingSequences := [2, 3, 4]
  }
  expect (successor freshReservation promotedReservation)
    "a reserved owner could not promote to pending publication"

  let allClaimed : ActivitySnapshot := {
    valid with
    pendingSequences := []
    claimedSequences := [1, 2, 3]
  }
  expect (successor valid allClaimed)
    "claiming every concrete pending slot was rejected"
  let drained : ActivitySnapshot := {
    configuredCapacity := 3
    nextSequence := 4
    owned := 0
    activeSequences := []
    pendingSequences := []
    claimedSequences := []
  }
  expect (successor allClaimed drained)
    "retiring exactly the previously claimed owners was rejected"

  expect (!successor valid {
      valid with
      owned := 2
      activeSequences := [1, 3]
      pendingSequences := [3]
    })
    "a pending, unclaimed owner was dropped"
  expect (!successor valid {
      valid with
      owned := 1
      activeSequences := [3]
      pendingSequences := [3]
      claimedSequences := []
    })
    "retirement was allowed to consume an unclaimed owner"
  expect (!successor allClaimed {
      allClaimed with
      pendingSequences := [1]
      claimedSequences := [2, 3]
    })
    "a claimed owner moved backward to pending custody"
  expect (!successor drained { drained with nextSequence := 3 })
    "activity sequence high-water regression was accepted"
  expect (!successor drained { drained with configuredCapacity := 4 })
    "activity supervisor capacity mutation was accepted"
  expect (!successor drained {
      drained with
      owned := 1
      activeSequences := [1]
      pendingSequences := [1]
    })
    "a retired activity sequence was resurrected below the fresh high-water mark"
  expect (!successor drained {
      drained with
      nextSequence := 5
      owned := 1
      activeSequences := [4]
      pendingSequences := [4]
    })
    "a fresh owner bypassed reserved custody and appeared directly as pending"
  expect (!successor drained {
      drained with
      nextSequence := 5
      owned := 1
      activeSequences := [4]
      claimedSequences := [4]
    })
    "a fresh owner bypassed reserved and pending custody to become claimed"

private def blockingWorkflowPoll
    (entered exited : IO.Promise (Option Unit))
    (calls : IO.Ref Nat) :
    Grpc.Cancellation →
      Temporal.WorkerClient.PollWorkflowRequest →
      IO (Except Temporal.WorkerClient.Error
        (Option Temporal.WorkerClient.PollWorkflowResponse)) :=
  fun cancellation _ => do
    calls.modify (· + 1)
    entered.resolve (some ())
    Grpc.Cancellation.wait cancellation
    exited.resolve (some ())
    pure (.error cancelled)

private def blockingActivityPoll
    (entered exited : IO.Promise (Option Unit))
    (calls : IO.Ref Nat)
    (completion : Temporal.WorkerClient.Error := cancelled) :
    Grpc.Cancellation →
      Temporal.WorkerClient.PollActivityRequest →
      IO (Except Temporal.WorkerClient.Error
        (Option Temporal.WorkerClient.PollActivityResponse)) :=
  fun cancellation _ => do
    calls.modify (· + 1)
    entered.resolve (some ())
    Grpc.Cancellation.wait cancellation
    exited.resolve (some ())
    pure (.error completion)

private def baseService
    (pollWorkflow :
      Grpc.Cancellation →
        Temporal.WorkerClient.PollWorkflowRequest →
        IO (Except Temporal.WorkerClient.Error
          (Option Temporal.WorkerClient.PollWorkflowResponse)))
    (pollActivity :
      Grpc.Cancellation →
        Temporal.WorkerClient.PollActivityRequest →
        IO (Except Temporal.WorkerClient.Error
          (Option Temporal.WorkerClient.PollActivityResponse))) :
    Service := {
  pollWorkflowTask := pollWorkflow
  pollActivityTask := pollActivity
  completeWorkflowTask := fun _ => pure (.ok {})
  failWorkflowTask := fun _ => pure (.ok ())
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  getHistoryPage := fun _ _ => pure (.ok {})
}

private def lifecyclePlugin
    (name : String) (events : IO.Ref (Array String))
    (contexts : Option (IO.Ref (Array Temporal.Worker.Runtime.PluginContext)) :=
      none)
    (startFailure : Option String := none)
    (stopFailure : Option String := none)
    (version : String := "") : Temporal.Worker.Runtime.Plugin := {
  name
  version
  start := fun context => do
    if let some contexts := contexts then contexts.modify (·.push context)
    events.modify (·.push s!"start:{name}")
    if let some detail := startFailure then
      pure (.error detail)
    else
      pure (.ok {
        stop := do
          events.modify (·.push s!"stop:{name}")
          match stopFailure with
          | none => pure (.ok ())
          | some detail => pure (.error detail)
      })
}

private def pluginTestService
    (polls : IO.Ref Nat) : Service :=
  baseService
    (fun _ _ => fail "an Activity-only plugin fixture polled Workflow Tasks")
    (fun cancellation _ => do
      polls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))

private def testWorkerPluginLifecycle : IO Unit := do
  let events ← IO.mkRef (#[] : Array String)
  let contexts ← IO.mkRef
    (#[] : Array Temporal.Worker.Runtime.PluginContext)
  let polls ← IO.mkRef 0
  let activityOnly := { handlers with pollerMode := .activityOnly }
  let configured := runtime (pluginTestService polls) activityOnly
    (plugins := #[
      lifecyclePlugin "first" events (some contexts),
      lifecyclePlugin "second" events (some contexts)
    ])
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"plugin Worker failed to start: {repr error}"
  expect ((← events.get) == #["start:first", "start:second"])
    "Worker plugins did not start in declaration order"
  let observedContexts ← contexts.get
  expect (observedContexts.size == 2 &&
      observedContexts.all fun context =>
        Temporal.Identifiers.isSafeNonBlank context.workerInstanceKey &&
          context.workerInstanceKey == observedContexts[0]!.workerInstanceKey &&
          context.temporalNamespace == "default" &&
          context.taskQueue == "queue-1" &&
          context.workerIdentity == "worker-1")
    "Worker plugins did not share the immutable Worker identity"
  let firstClose ← IO.asTask owner.close Task.Priority.dedicated
  let secondClose ← IO.asTask owner.close Task.Priority.dedicated
  for closing in #[firstClose, secondClose] do
    match ← IO.wait closing with
    | .ok (.ok ()) => pure ()
    | .ok (.error error) =>
        fail s!"plugin Worker close failed: {repr error}"
    | .error _ => fail "plugin Worker close threw"
  expect ((← events.get) ==
      #["start:first", "start:second", "stop:second", "stop:first"])
    "Worker plugins were not stopped exactly once in reverse order"

private def testWorkerPluginPartialStartUnwinds : IO Unit := do
  let events ← IO.mkRef (#[] : Array String)
  let polls ← IO.mkRef 0
  let activityOnly := { handlers with pollerMode := .activityOnly }
  let configured := runtime (pluginTestService polls) activityOnly
    (plugins := #[
      lifecyclePlugin "acquired" events,
      lifecyclePlugin "rejected" events (startFailure := some "no")
    ])
  match ← configured.start with
  | .ok owner =>
      discard <| owner.close
      fail "Worker survived a plugin start rejection"
  | .error error =>
      expect (error.phase == .supervisor &&
          error.detail.contains "plugin 'rejected' start failed")
        "plugin start rejection changed its failure classification"
  expect ((← events.get) ==
      #["start:acquired", "start:rejected", "stop:acquired"])
    "partial plugin start did not unwind acquired instances"

private def testWorkerPluginStopFailureStillUnwinds : IO Unit := do
  let events ← IO.mkRef (#[] : Array String)
  let polls ← IO.mkRef 0
  let activityOnly := { handlers with pollerMode := .activityOnly }
  let configured := runtime (pluginTestService polls) activityOnly
    (plugins := #[
      lifecyclePlugin "first" events,
      lifecyclePlugin "failing" events (stopFailure := some "no")
    ])
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"stop-failure plugin Worker did not start: {repr error}"
  match ← owner.close with
  | .ok () => fail "plugin stop rejection reported clean Worker shutdown"
  | .error error =>
      expect (error.phase == .supervisor &&
          error.detail.contains "plugin 'failing' stop failed")
        "plugin stop rejection changed its failure classification"
  expect ((← events.get) ==
      #["start:first", "start:failing", "stop:failing", "stop:first"])
    "plugin stop rejection prevented remaining reverse cleanup"

private def testWorkerPluginValidationPrecedesPolling : IO Unit := do
  let events ← IO.mkRef (#[] : Array String)
  let polls ← IO.mkRef 0
  let activityOnly := { handlers with pollerMode := .activityOnly }
  let configured := runtime (pluginTestService polls) activityOnly
    (plugins := #[
      lifecyclePlugin "duplicate" events,
      lifecyclePlugin "duplicate" events
    ])
  match ← configured.start with
  | .ok owner =>
      discard <| owner.close
      fail "Worker accepted duplicate plugin names"
  | .error error =>
      expect (error.phase == .configuration)
        "duplicate plugin names changed failure classification"
  expect ((← polls.get) == 0 && (← events.get).isEmpty)
    "invalid plugin configuration performed Worker effects"
  let invalidVersion := runtime (pluginTestService polls) activityOnly
    (plugins := #[lifecyclePlugin "versioned" events (version := "\n")])
  match ← invalidVersion.start with
  | .ok owner =>
      discard <| owner.close
      fail "Worker accepted an invalid plugin version"
  | .error error =>
      expect (error.phase == .configuration)
        "invalid plugin version changed failure classification"
  expect ((← polls.get) == 0 && (← events.get).isEmpty)
    "invalid plugin version performed Worker effects"

private def testWorkflowContextCallbackPreferenceAndPropagation : IO Unit := do
  let delivered ← IO.mkRef false
  let legacyCalls ← IO.mkRef (0 : Nat)
  let contextCalls ← IO.mkRef (0 : Nat)
  let logEvents ← IO.mkRef (#[] : Array Temporal.Logging.Event)
  let logger : Temporal.Logging.Logger := {
    sink := { emit := fun event => logEvents.modify (·.push event) }
  }
  let deliveredTask := { workflowTask with attempt := 7 }
  let observedShutdown ← IO.mkRef
    (none : Option Grpc.Cancellation)
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      pure (.ok (some deliveredTask))
    else
      repolled.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let workerService : Service := {
    base with
    completeWorkflowTask := fun _ => do
      completed.resolve (some ())
      pure (.ok {})
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => do
      legacyCalls.modify (· + 1)
      pure (.error "contextual Workflow handling used its legacy fallback")
    handleWithContext? := some fun context => do
      contextCalls.modify (· + 1)
      expect (context.temporalNamespace == "default" &&
          context.taskQueue == "queue-1" &&
          context.workerIdentity == "worker-1")
        "Workflow context lost its Worker routing identity"
      expect (context.task.task_token == deliveredTask.task_token)
        "Workflow context changed the polled task"
      let some contextLogger := context.logger
        | fail "Workflow context lost its configured logger"
      contextLogger.info "Workflow Task context"
      expect (!(← context.shutdown.isCancelled))
        "Workflow context received an already-canceled shutdown signal"
      observedShutdown.set (some context.shutdown)
      pure (.ok { commands := #[completeCommand] })
    startRetainedWithContext? := some fun _ =>
      pure (.error "non-sticky fixture unexpectedly started a retained session")
  }
  let workflowOnly := Temporal.Worker.Runtime.Handlers.ofWorkflowHandler
    handler (some #[exampleWorkflowType])
  let withActivities := Temporal.Worker.Runtime.Handlers.ofRegistry
    (some #[exampleWorkflowType]) handler
    Temporal.Worker.Runtime.Registry.empty
  expect workflowOnly.workflowWithContext?.isSome
    "Workflow-only assembly dropped the contextual callback"
  expect workflowOnly.startRetainedWithContext?.isSome
    "Workflow-only assembly dropped the contextual retained-start callback"
  expect withActivities.workflowWithContext?.isSome
    "Workflow-and-Activity assembly dropped the contextual callback"

  expect withActivities.startRetainedWithContext?.isSome
    "Workflow-and-Activity assembly dropped the contextual retained-start callback"
  let owner ← match ← (runtime workerService workflowOnly
      (logger := some logger)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"contextual Workflow worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"contextual Workflow worker close failed: {repr error}"
  expectEq (← contextCalls.get) 1
    "contextual Workflow callback was not invoked exactly once"
  expectEq (← legacyCalls.get) 0
    "contextual Workflow callback invoked its legacy fallback"
  let some shutdown ← observedShutdown.get
    | fail "contextual Workflow callback lost its shutdown signal"
  expect (← shutdown.isCancelled)
    "worker close did not cancel the Workflow Task context"
  let taskEvents := (← logEvents.get).filter
    (·.«message» == "Workflow Task context")
  expect (taskEvents.size == 1 &&
      taskEvents[0]!.metadata.workflowTaskAttempt == 7 &&
      taskEvents[0]!.metadata.workflowAttempt == 0)
    "Workflow Task logging confused task attempts with execution attempts"

/-- Only the fresh Start carries the matching task and backlink. After wire
containment, ExactStart must never confirm a retry that lacks both. -/
private def testMalformedEagerStart : IO Unit := do
  let starts ← IO.mkRef 0
  let settled ← IO.mkRef (#[] : Array ByteArray)
  let wire := Temporal.WorkflowClient.Client.ofTrustedInvoker {
    invoke := fun method encode decode _ _ request => do
      let bytes ← if method == Temporal.Proto.startWorkflowExecutionMethod then do
        let fresh ← starts.modifyGet fun n => (n == 0, n + 1)
        encodedBody "Start" <|
          _root_.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse.encode {
            run_id := "run-1"
            started := fresh
            first_execution_run_id := if fresh then "conflicting-run" else ""
            eager_workflow_task := if fresh then some workflowTask else none
            link := if fresh then some { variant := some (.workflow {
              «namespace» := "default", workflow_id := "origin", run_id := "origin-run"
            }) } else none
          }
      else if method == Temporal.Proto.getSystemInfoMethod then
        encodedBody "capabilities" <|
          _root_.temporal.api.workflowservice.v1.GetSystemInfoResponse.encode {
            capabilities := some { sdk_metadata := true }
          }
      else if method == Temporal.Proto.respondWorkflowTaskFailedMethod then do
        let .ok bytes := encode request | return .error .requestEncoding
        let .ok failed :=
            _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest.decode bytes
          | return .error .requestEncoding
        settled.modify (·.push failed.task_token)
        pure ByteArray.empty
      else return .error .actionFailed
      pure <| (decode bytes).mapError fun _ => .responseDecoding
  }
  let .ok client := Temporal.Client.Client.ofService wire.service {
      temporalNamespace := "default", defaultTaskQueue := "queue-1", identity := "client-1"
    } { next := pure "eager-request" } { sleepMs := fun _ => pure (), maximumAttempts := 3 }
    | fail "could not construct the eager Client"
  let codec : Temporal.Payloads.Codec Unit := { encode := fun _ => {}, decode := fun _ => .ok () }
  let result ← client.startWorkflowEager {
      name := exampleWorkflowType, inputCodec := codec, resultCodec := codec
    } () { workflowId := workflowResourceId } {
      temporalNamespace := "default"
      taskQueue := "queue-1"
      accept := fun _ => fail "invalid eager Start reached the Worker"
      contain := fun _ _ => fail "the Worker received an already settled task"
    }
  expect ((← settled.get) == #[workflowTask.task_token]) "eager task was not settled exactly once"
  expectEq (← starts.get) 1 "Client retried Start after settling a malformed response"
  let .error (.exactStart (.eagerTaskHandoff "eager Start returned an invalid Start response")) :=
      result | fail "Client lost the invalid eager Start handoff error"

private def testTransferredEagerWorkflowTaskUsesWorkerRuntime : IO Unit := do
  let completions ← IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let failures ← IO.mkRef (#[] : Array ByteArray)
  let base := baseService
    (fun _ _ => fail "eager handoff used the base Workflow poll")
    (fun _ _ => fail "eager handoff polled Activities")
  let queries ← IO.mkRef (#[] : Array ByteArray)
  let service : Service := {
    base with
    namespaceIdentity := fun _ => pure (.ok "namespace-1")
    respondQueryTaskCompleted := fun request => do
      queries.modify (·.push request.task_token)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completions.modify (·.push request)
      pure (.ok {})
    failWorkflowTask := fun request => do
      failures.modify (·.push request.task_token)
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  let handoff ← (runtime service eagerHandlers).eagerWorkflowTaskHandoff
  match ← handoff.accept workflowTask with
  | .ok () => pure ()
  | .error error => fail error
  let requests ← completions.get
  expect (requests.size == 1 &&
      requests[0]!.task_token == workflowTask.task_token &&
      requests[0]!.commands.size == 1)
    "transferred eager Workflow Task bypassed ordinary Worker settlement"
  let query := { workflowTask with query := some { query_type := "legacy" } }
  let .ok () ← handoff.accept query | fail "legacy eager query did not settle"
  expect ((← queries.get) == #[query.task_token]) "legacy query settlement lost its token"
  for (identity, supported) in [("different", true), ("namespace-1", false)] do
    let selected ← IO.mkRef 0
    let configured := { runtime service eagerHandlers with
      namespaceIdentity := "namespace-1"
      runWorkerGenerationForTest := some fun action => do
        selected.modify (· + 1)
        pure (.ok (← action { service with
          namespaceIdentity := fun _ => pure (.ok identity)
          sdkMetadataSupported := pure (.ok supported) })) }
    let checked ← configured.eagerWorkflowTaskHandoff
    let .error _ ← checked.acceptOrContain workflowTask | fail "unverified eager generation ran"
    expectEq (← selected.get) 1 "eager rejection selected another generation"
    expectEq (← completions.get).size 1 "unverified eager task reached settlement"
    expect (← failures.get).isEmpty "an unverified generation received the eager token"
  let pinnedFailures ← IO.mkRef (#[] : Array ByteArray)
  let verified := { runtime service eagerHandlers with
    namespaceIdentity := "namespace-1"
    runWorkerGenerationForTest := some fun action => do
      pure (.ok (← action { service with
        failWorkflowTask := fun request => do
          pinnedFailures.modify (·.push request.task_token)
          pure (.ok ()) })) }
  let checked ← verified.eagerWorkflowTaskHandoff
  let .ok () ← checked.contain workflowTask "cannot dispatch"
    | fail "verified eager containment failed"
  expect ((← pinnedFailures.get) == #[workflowTask.task_token] && (← failures.get).isEmpty)
    "containment did not settle exclusively on the verified service"
  let unidentified := { service with namespaceIdentity := fun _ => pure (.ok "") }
  let unpinned ← (runtime unidentified eagerHandlers).eagerWorkflowTaskHandoff
  let .error _ ← unpinned.contain workflowTask "cannot dispatch"
    | fail "an empty namespace identity authorized containment"
  expect (← failures.get).isEmpty "containment used an unidentified namespace"

private def retirementTestChannel (connectCount : IO.Ref Nat) (closes : IO.Ref (Array Nat)) :
    IO (Grpc.ManagedChannel Nat) := do
  let endpoint ← match
      Grpc.Endpoint.parse "http://127.0.0.1:7233" with
    | .ok endpoint => pure endpoint
    | .error error => fail s!"retirement test endpoint failed: {repr error}"
  let configuration : Grpc.ManagedChannel.Config := { endpoint }
  let destinations ← match ← Grpc.NameResolver.resolveWith
      (fun _ _ => fail "literal retirement endpoint reached DNS") endpoint with
    | .ok destinations => pure destinations
    | .error error => fail s!"retirement test resolution failed: {error}"
  let nextResource ← IO.mkRef (100 : Nat)
  let dependencies : Grpc.ManagedChannel.Dependencies Nat := {
    resolve := fun _ => pure (.ok destinations)
    loadTrust := fail "plaintext retirement test loaded trust anchors"
    connector := {
      connect := fun _ register => do
        connectCount.modify (· + 1)
        let resource ← nextResource.get
        nextResource.set (resource + 1)
        let some receipt ← register resource
          | fail "retirement test connector registration was rejected"
        pure (.connected receipt)
      selectedAlpn := fun _ =>
        fail "plaintext retirement test queried ALPN"
      close := fun resource => closes.modify (·.push resource)
    }
  }
  Grpc.ManagedChannel.createWith dependencies configuration

/-- The sticky reset runs while closing the one-shot cache. Its UNAVAILABLE
retires the generation after the original completion has succeeded. -/
private def testEagerStickyRetirementAfterSettlement : IO Unit := do
  let calls ← IO.mkRef (#[] : Array String)
  let resets ← IO.mkRef (#[] : Array String)
  let cleanup ← IO.mkRef (#[] : Array String)
  let .ok client := Temporal.Client.Client.ofService {
      start := fun _ => do
        calls.modify (·.push "start")
        pure (.ok {
          workflowId := workflowResourceId, runId := "run-1", eagerWorkflowTask := some workflowTask
        })
      describe := fun _ => fail "unexpected Describe"
      requestCancel := fun _ => fail "unexpected Cancel"
      getClosePage := fun _ _ => fail "unexpected History"
    } { temporalNamespace := "default", defaultTaskQueue := "queue-1", identity := "client-1" }
      { next := pure "eager-request" }
    | fail "could not construct the eager Client"
  let callbacks := { handlers with
    startRetained? := some fun _ => pure (.ok {
      reply := { commands := #[] }
      retained := {
        advance := fun _ => fail "unexpected advance"
        query := fun _ => fail "unexpected query"
        dispose := calls.modify (·.push "dispose")
      }
    }) }
  let base := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun _ _ => fail "unexpected Activity poll")
  let connects ← IO.mkRef 0
  let closes ← IO.mkRef #[]
  let shared ← retirementTestChannel connects closes
  try
    let worker := { runtime base callbacks {
        reportStickyResetFailure := fun detail => resets.modify (·.push detail)
        reportWorkerShutdownFailure := fun detail => cleanup.modify (·.push detail)
      } (maxConcurrentWorkflowTasks := 2) with
      sticky := some { taskQueue := "sticky-queue", maxCachedWorkflows := 2 }
      runWorkerGenerationForTest := some fun action =>
        Grpc.ManagedChannel.TestSupport.withGeneration shared fun generation => do
          let result ← action { base with
            namespaceIdentity := fun _ => pure (.ok "namespace-1")
            completeWorkflowTask := fun request => do
              let sent ← generation.invoke fun _ _ => do
                let valid := request.task_token == workflowTask.task_token &&
                  !request.intermediate_page && request.sticky_attributes.isSome
                calls.modify (·.push (if valid then "complete" else "unexpected completion"))
                pure (.ok ())
              match sent with
              | .ok () => pure (.ok {})
              | .error error => pure (.error (.transport error))
            failWorkflowTask := fun _ => do
              calls.modify (·.push "fail")
              pure (.ok ())
            resetStickyTaskQueue := fun request => do
              let reset ← generation.invoke fun _ _ => do
                calls.modify (·.push s!"reset {request.executionD.run_id}")
                pure (.error (.rpc (Grpc.Status.error .unavailable "reset unavailable")))
              pure (reset.mapError .transport) }
          pure (.ok result) }
    let codec : Temporal.Payloads.Codec Unit := { encode := fun _ => {}, decode := fun _ => .ok () }
    let result ← client.startWorkflowEager {
        name := exampleWorkflowType, inputCodec := codec, resultCodec := codec
      } () { workflowId := workflowResourceId } (← worker.eagerWorkflowTaskHandoff)
    expectEq (← calls.get) #["start", "complete", "dispose", "reset run-1"]
      "sticky cleanup changed the eager settlement sequence"
    expectEq (← connects.get) 1 "sticky cleanup selected another generation"
    expectEq (← closes.get) #[100] "the sticky reset did not retire the generation"
    let .ok (.confirmed confirmation) := result
      | fail "generation retirement lost the confirmed eager Start"
    expect (confirmation.handle.identity.workflowId == workflowResourceId &&
        confirmation.handle.identity.runId == "run-1" && confirmation.taskTransferred)
      "generation retirement lost the exact handle or transfer evidence"
    let #[reset] ← resets.get | fail "missing sticky reset diagnostic"
    let #[retirement] ← cleanup.get | fail "missing generation cleanup diagnostic"
    expect (reset.contains "status code 14" && retirement.contains "status code 14" &&
        retirement.contains "after terminal settlement")
      "cleanup diagnostics lost the retirement cause"
  finally
    let .ok () ← shared.close | fail "could not close the eager test channel"

private def testEagerFallbackGeneration (retired : Bool) : IO Unit := do
  let current ← IO.mkRef "A"
  let calls ← IO.mkRef (#[] : Array String)
  let tokens ← IO.mkRef (#[] : Array ByteArray)
  let base := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun _ _ => fail "unexpected Activity poll")
  let worker := { runtime base with
    namespaceIdentity := "namespace-1"
    runWorkerGenerationForTest := some fun action => do
      let name ← current.get
      calls.modify (·.push s!"lease {name}")
      let result ← action { base with
        namespaceIdentity := fun _ => pure (.ok "namespace-1")
        sdkMetadataSupported := pure (.ok true)
        completeWorkflowTask := fun request => do
          tokens.modify (·.push request.task_token)
          calls.modify (·.push s!"complete {name}")
          -- A fresh selection would now find an equally capable B.
          current.set "B"
          if retired then return .error unavailable
          pure (.error (.transport (.rpc (Grpc.Status.error .invalidArgument "rejected"))))
        failWorkflowTask := fun request => do
          tokens.modify (·.push request.task_token)
          calls.modify (·.push s!"contain {name}")
          if retired && name == "A" then return .error (.transport .channelClosed)
          pure (.ok ()) }
      calls.modify (·.push s!"release {name}")
      pure (.ok result) }
  let handoff ← worker.eagerWorkflowTaskHandoff
  let result ← handoff.acceptOrContain workflowTask
  expect (result.isOk == !retired) "eager fallback ignored the original generation's failure"
  expectEq (← calls.get) #["lease A", "complete A", "contain A", "release A"]
    "eager containment crossed the original generation lease"
  expect ((← tokens.get) == #[workflowTask.task_token, workflowTask.task_token])
    "eager fallback changed the transferred token"

private def testEagerPluginFailureAfterSettlement : IO Unit := do
  let released ← IO.Promise.new
  let calls ← IO.mkRef (#[] : Array (String × ByteArray))
  let reports ← IO.mkRef (#[] : Array String)
  let service : Service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    namespaceIdentity := fun _ => pure (.ok "namespace-1")
    completeWorkflowTask := fun request => do
      calls.modify (·.push ("complete", request.task_token))
      pure (.ok {})
    failWorkflowTask := fun request => do
      calls.modify (·.push ("fail", request.task_token))
      pure (.ok ())
  }
  -- The used slot is released after the completion RPC has returned and
  -- the one-shot service has recorded settlement of the exact token.
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "workflow" {
    reserve := fun _ _ => pure (some {})
    tryReserve := fun _ => pure none
    release := fun _ used => do
      if used.isSome then released.resolve (some ())
  }
  let worker := runtime service handlers {
      reportWorkerShutdownFailure := fun detail => reports.modify (·.push detail)
    } (workflowSlotSupplier := some supplier) (plugins := #[{
      name := "late-rejection"
      start := fun _ => do
        awaitSignal released
        pure (.error "rejected after completion")
    }])
  let handoff ← worker.eagerWorkflowTaskHandoff
  let .ok () ← handoff.acceptOrContain workflowTask
    | fail "a late plugin rejection lost eager settlement"
  expect ((← calls.get) == #[("complete", workflowTask.task_token)])
    "plugin startup cleanup submitted a duplicate terminal response"
  expect ((← reports.get).any (·.contains "late-rejection"))
    "the plugin failure after settlement was lost"

private def testEagerWorkflowPolling : IO Unit := do
  let completed ← IO.mkRef (#[] : Array ByteArray)
  let service : Service := {
    baseService (fun _ _ => fail "unexpected base Workflow poll")
      (fun _ _ => fail "unexpected base Activity poll") with
    namespaceDescription? := some fun _ => pure (.ok {
      identity := "namespace-1"
      workerPollCompleteOnShutdownSupported := true
    })
    completeWorkflowTask := fun request => do
      completed.modify (·.push request.task_token)
      pure (.ok {})
  }
  let workflowOnly := { handlers with pollerMode := .workflowOnly }
  let spawned ← IO.mkRef (#[] : Array Nat)
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnWorkflowPoller := fun index action => do
      spawned.modify (·.push index)
      IO.asTask action Task.Priority.dedicated
  }
  -- Exercise shutdown independently of the public handoff's poller bound.
  -- Both pollers reach readiness, so one is waiting for local cancellation.
  let two := runtime service workflowOnly effects (maxConcurrentWorkflowTasks := 2)
  let .ok pinned ← two.pinGeneration service (← IO.mkRef none)
    | fail "could not pin the synthetic poll service"
  expect pinned.workerPollCompleteOnShutdownSupported "missing server shutdown capability"
  let .ok () ← pinned.runPinnedWorkflowTask workflowTask
    | fail "two synthetic pollers failed to join after settlement"
  expectEq (← spawned.get) #[0, 1] "the shutdown test did not run two pollers"
  expect ((← completed.get) == #[workflowTask.task_token]) "eager shutdown lost settlement"

  spawned.set #[]
  let some supplier ← Temporal.Worker.SlotSupplier.fixed 1 | fail "missing Workflow slot"
  let three := runtime service workflowOnly effects (maxConcurrentWorkflowTasks := 3)
    (workflowSlotSupplier := some supplier)
  let handoff ← three.eagerWorkflowTaskHandoff
  let task := { workflowTask with task_token := "one-slot".toUTF8 }
  let .ok () ← handoff.accept task | fail "single-slot eager handoff failed"
  expectEq (← spawned.get) #[0] "eager startup waited for ordinary Workflow pollers"
  expect ((← completed.get) == #[workflowTask.task_token, task.task_token])
    "single-slot eager handoff did not settle exactly once"
  let some permit ← supplier.tryReserve {
      kind := .workflow, taskQueue := three.taskQueue, workerIdentity := three.identity }
    | fail "eager handoff retained the sole Workflow slot"
  discard <| permit.release

private def testZeroWorkflowTaskCapacityFailsBeforePolling : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok none))
    (fun _ _ => do
      activityPolls.modify (· + 1)
      pure (.ok none))
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  match ← (runtime service workflowOnly
      (maxConcurrentWorkflowTasks := 0)).start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "a Workflow worker started with zero Workflow Task capacity"
  | .error error =>
      expectEq error.phase .configuration
        "zero Workflow Task capacity changed failure classification"
  expectEq (← workflowPolls.get) 0
    "zero Workflow Task capacity was rejected after Workflow polling"
  expectEq (← activityPolls.get) 0
    "zero Workflow Task capacity reached Activity polling"
  match ← (runtime service workflowOnly
      (maxConcurrentLocalActivities := 0)).start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "a Workflow worker started with zero Local Activity capacity"
  | .error error =>
      expectEq error.phase .configuration
        "zero Local Activity capacity changed failure classification"
  expectEq (← workflowPolls.get) 0
    "zero Local Activity capacity was rejected after Workflow polling"
  expectEq (← activityPolls.get) 0
    "zero Local Activity capacity reached Activity polling"

private def testWorkerStartupLogging : IO Unit := do
  let events ← IO.mkRef (#[] : Array Temporal.Logging.Event)
  let logger : Temporal.Logging.Logger := {
    sink := { emit := fun event => events.modify (·.push event) }
  }
  let service := baseService
    (fun _ _ => fail "invalid Worker configuration reached Workflow polling")
    (fun _ _ => fail "invalid Worker configuration reached Activity polling")
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  match ← (runtime service workflowOnly
      (maxConcurrentWorkflowTasks := 0) (logger := some logger)).start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "Worker lifecycle logging changed invalid startup"
  | .error _ => pure ()
  let captured ← events.get
  expect (captured.size == 2 &&
      captured[0]!.source == .worker && captured[0]!.level == .info &&
      captured[0]!.«message» == "Temporal Worker starting" &&
      captured[1]!.source == .worker && captured[1]!.level == .error &&
      captured[1]!.«message» == "Temporal Worker failed to start" &&
      captured[1]!.metadata.temporalNamespace == "default" &&
      captured[1]!.metadata.taskQueue == "queue-1" &&
      captured[1]!.metadata.workerIdentity == "worker-1")
    "Worker startup logger lost severity, ordering, or stable metadata"

private def testRequiredRetentionConfigurationFailsBeforePolling : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok none))
    (fun _ _ => do
      activityPolls.modify (· + 1)
      pure (.ok none))
  let marked : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => pure (.ok { commands := #[completeCommand] })
    startRetained? := some fun _ =>
      pure (.error "retained fixture must not be invoked")
    requiresRetainedWorkflowTasks := true
  }
  let required := Temporal.Worker.Runtime.Handlers.ofWorkflowHandler
    marked (some #[exampleWorkflowType])
  expect required.requiresRetainedWorkflowTasks
    "Workflow handler assembly dropped its retained-execution requirement"
  let configured := fun sticky =>
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" required
      (maxConcurrentWorkflowTasks := 2) (sticky := sticky)
  for sticky in #[
      none,
      some ({
        taskQueue := "sticky-worker-1"
        maxCachedWorkflows := 1
        pollerCount := 1
      } : Temporal.Worker.Runtime.StickyConfig)
    ] do
    match ← (configured sticky).start with
    | .ok owner =>
        owner.requestClose
        discard <| owner.close
        fail "required retained execution started with an unsafe cache topology"
    | .error error =>
        expectEq error.phase .configuration
          "required retained execution changed configuration failure phase"
  expectEq (← workflowPolls.get) 0
    "required retained execution was rejected after Workflow polling"
  expectEq (← activityPolls.get) 0
    "required retained execution reached Activity polling"

private def testPartialWorkflowPollerAllocationDoesNotPoll : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let workflowHandlers ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok (some workflowTask)))
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      workflowHandlers.modify (· + 1)
      pure (.ok { commands := #[completeCommand] })
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnWorkflowPoller := fun index action => do
      if index == 1 then
        throw (IO.userError "reject the second Workflow poller allocation")
      else
        IO.asTask action Task.Priority.dedicated
  }
  match ← (runtime service workflowOnly effects
      (maxConcurrentWorkflowTasks := 2)).start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "partial Workflow poller allocation published a worker"
  | .error error =>
      expectEq error.phase .supervisor
        "partial Workflow poller allocation changed failure classification"
      expect (error.detail.contains "allocate a Temporal workflow poller")
        "partial Workflow poller allocation lost its exact context"
  expectEq (← workflowPolls.get) 0
    "a partially allocated Workflow topology reached Poll"
  expectEq (← workflowHandlers.get) 0
    "a partially allocated Workflow topology reached a user handler"

private def testAllWorkflowPollersReachReadinessAndJoin : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let workflowExits ← IO.mkRef (0 : Nat)
  let allEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allExited : IO.Promise (Option Unit) ← IO.Promise.new
  let thirdWaiting : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseThird : IO.Promise (Option Unit) ← IO.Promise.new
  let readinessStarted : IO.Promise (Option Unit) ← IO.Promise.new
  let readinessReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let readinessResult ← IO.mkRef (none : Option (Except WorkerError Unit))
  let service := baseService
    (fun cancellation _ => do
      let entered ← workflowPolls.modifyGet fun count =>
        let next := count + 1
        (next, next)
      if entered == 3 then
        allEntered.resolve (some ())
      Grpc.Cancellation.wait cancellation
      let exited ← workflowExits.modifyGet fun count =>
        let next := count + 1
        (next, next)
      if exited == 3 then
        allExited.resolve (some ())
      pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    beforeWorkflowPollerStart := fun index => do
      if index == 2 then
        thirdWaiting.resolve (some ())
        awaitSignal releaseThird
      else
        pure ()
  }
  let owner ← match ← (runtime service workflowOnly effects
      (maxConcurrentWorkflowTasks := 3)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"multi-poller Workflow worker failed to start: {repr error}"
  let readinessTask ← IO.asTask (do
    readinessStarted.resolve (some ())
    readinessResult.set (some (← owner.awaitPollingStarted))
    readinessReturned.resolve (some ())) Task.Priority.dedicated
  awaitSignal readinessStarted
  awaitSignal thirdWaiting
  let prematureReadiness ← readinessReturned.isResolved
  releaseThird.resolve (some ())
  awaitSignal readinessReturned
  match ← IO.wait readinessTask with
  | .error _ => fail "aggregate Workflow readiness owner could not be joined"
  | .ok () => pure ()
  match ← readinessResult.get with
  | some (.ok ()) => pure ()
  | some (.error error) =>
      owner.requestClose
      discard <| owner.close
      fail s!"aggregate Workflow readiness failed: {repr error}"
  | none => fail "aggregate Workflow readiness did not publish its result"
  awaitSignal allEntered
  expectEq (← workflowPolls.get) 3
    "aggregate readiness did not start every Workflow poller"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"multi-poller Workflow close failed: {repr error}"
  awaitSignal allExited
  expectEq (← workflowExits.get) 3
    "Workflow close did not join every configured poller"
  expect (!prematureReadiness)
    "aggregate Workflow readiness returned before every poller started"

private def testSupplierStartupFailure : IO Unit := do
  for nexus in [false, true] do
    for throws in [false, true] do
      let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "early-exit" {
        reserve := fun _ _ =>
          if throws then fail "supplier failed" else pure none
        tryReserve := fun _ => pure none
      }
      let events ← IO.mkRef #[]
      let service := baseService (fun _ _ => fail "unexpected Workflow poll")
        (fun _ _ => fail "unexpected Activity poll")
      let callbacks := if nexus then
          Temporal.Worker.Runtime.Handlers.ofNexusRegistry .empty
        else { handlers with pollerMode := .workflowOnly }
      let configured := { runtime service callbacks
          (plugins := #[lifecyclePlugin "readiness" events]) with
        workflowSlotSupplier := some supplier
        nexusSlotSupplier := some supplier }
      match ← configured.start with
      | .ok owner =>
          discard <| owner.close
          fail "supplier exit falsely reported readiness"
      | .error error =>
          expect (error.phase == .supervisor && error.detail.contains "slot reservation")
            s!"supplier startup lost its error: {repr error}"
      expect (← events.get).isEmpty "a plugin started without polling readiness"

private def testLongEmptyWorkflowPollLoop : IO Unit := do
  let issued ← IO.mkRef 0
  let released ← IO.mkRef 0
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "counting" {
    reserve := fun _ _ => do
      unless (← issued.get) == (← released.get) do fail "overlapping leases"
      issued.modify (· + 1)
      pure (some {})
    tryReserve := fun _ => pure none
    release := fun _ _ => released.modify (· + 1)
  }
  let finished : IO.Promise (Option Unit) ← IO.Promise.new
  let service := baseService (fun cancellation _ => do
    if (← issued.get) <= 20000 then return .ok none
    finished.resolve (some ())
    cancellation.wait
    pure (.error cancelled)) (fun _ _ => fail "unexpected Activity poll")
  let .ok owner ← (runtime service { handlers with pollerMode := .workflowOnly }
      (workflowSlotSupplier := some supplier)).start | fail "empty poll startup failed"
  awaitSignal finished
  let .ok () ← owner.close | fail "empty polls did not drain"
  expectEq (← released.get) 20001 "empty polls accumulated leases"

private def testWorkflowPollerStartFailureResolvesReadiness : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let firstExited : IO.Promise (Option Unit) ← IO.Promise.new
  let service := baseService
    (fun cancellation _ => do
      workflowPolls.modify (· + 1)
      firstEntered.resolve (some ())
      Grpc.Cancellation.wait cancellation
      firstExited.resolve (some ())
      pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    beforeWorkflowPollerStart := fun index => do
      if index == 1 then
        awaitSignal firstEntered
        throw (IO.userError "reject the second Workflow poller")
      else
        pure ()
  }
  let owner ← match ← (runtime service workflowOnly effects
      (maxConcurrentWorkflowTasks := 2)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"start-observation worker failed synchronously: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () =>
      owner.requestClose
      discard <| owner.close
      fail "a failed Workflow poller reported ready"
  | .error error =>
      expectEq error.phase .supervisor
        "Workflow poller start failure changed readiness classification"
      expect (error.detail.contains "poller 2 start observation")
        "Workflow poller start failure lost its indexed context"
  match ← owner.await with
  | .ok () => fail "a failed Workflow poller reported clean completion"
  | .error error =>
      expectEq error.phase .supervisor
        "Workflow poller start failure changed worker classification"
  awaitSignal firstExited
  expectEq (← workflowPolls.get) 1
    "Workflow poller start failure did not contain its live peer"
  match ← owner.close with
  | .ok () => fail "close lost the Workflow poller start failure"
  | .error _ => pure ()

private def testConcurrentWorkflowCapacityAllowsPeerProgress : IO Unit := do
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseFirst : IO.Promise (Option Unit) ← IO.Promise.new
  let firstCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let secondCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let first := {
    workflowTask with
    task_token := ByteArray.mk #[0xd1, 0x00, 0x01]
    workflow_execution := some {
      workflow_id := "concurrent-first"
      run_id := "run-concurrent-first"
    }
  }
  let second := {
    workflowTask with
    task_token := ByteArray.mk #[0xd2, 0x00, 0x02]
    workflow_execution := some {
      workflow_id := "concurrent-second"
      run_id := "run-concurrent-second"
    }
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some first))
    else if call == 1 then
      pure (.ok (some second))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      if request.task_token == first.task_token then
        firstCompleted.resolve (some ())
      else if request.task_token == second.task_token then
        secondCompleted.resolve (some ())
      pure (.ok {})
  }
  let blockingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun task => do
      if task.task_token == first.task_token then
        firstEntered.resolve (some ())
        awaitSignal releaseFirst
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service blockingHandlers
      (maxConcurrentWorkflowTasks := 2)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"concurrent Workflow worker failed to start: {repr error}"
  awaitSignal firstEntered
  awaitSignal secondCompleted
  awaitSignal workflowRepoll
  let prematureFirstCompletion ← firstCompleted.isResolved
  expectEq (← workflowCalls.get) 3
    "the free Workflow owner did not continue polling while its peer blocked"
  releaseFirst.resolve (some ())
  awaitSignal firstCompleted
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"concurrent Workflow worker failed to close: {repr error}"
  let completions ← completedRequests.get
  expectEq completions.size 2
    "concurrent Workflow Tasks were not both completed exactly once"
  expect ((completions.map (·.task_token)).contains first.task_token)
    "concurrent Workflow completion lost the first opaque task token"
  expect ((completions.map (·.task_token)).contains second.task_token)
    "concurrent Workflow completion lost the second opaque task token"
  expect (!prematureFirstCompletion)
    "the blocked Workflow completed before its release"

private def testWorkflowCapacityOneBackpressuresPolling : IO Unit := do
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseFirst : IO.Promise (Option Unit) ← IO.Promise.new
  let secondPolled : IO.Promise (Option Unit) ← IO.Promise.new
  let firstCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let secondCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let first := {
    workflowTask with
    task_token := ByteArray.mk #[0xd3, 0x00, 0x03]
    workflow_execution := some {
      workflow_id := "backpressure-first"
      run_id := "run-backpressure-first"
    }
  }
  let second := {
    workflowTask with
    task_token := ByteArray.mk #[0xd4, 0x00, 0x04]
    workflow_execution := some {
      workflow_id := "backpressure-second"
      run_id := "run-backpressure-second"
    }
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some first))
    else if call == 1 then
      secondPolled.resolve (some ())
      pure (.ok (some second))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      if request.task_token == first.task_token then
        firstCompleted.resolve (some ())
      else if request.task_token == second.task_token then
        secondCompleted.resolve (some ())
      pure (.ok {})
  }
  let blockingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun task => do
      if task.task_token == first.task_token then
        firstEntered.resolve (some ())
        awaitSignal releaseFirst
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service blockingHandlers
      (maxConcurrentWorkflowTasks := 1)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"capacity-one Workflow worker failed to start: {repr error}"
  awaitSignal firstEntered
  let callsWhileBlocked ← workflowCalls.get
  let prematureSecondPoll ← secondPolled.isResolved
  releaseFirst.resolve (some ())
  awaitSignal firstCompleted
  awaitSignal secondPolled
  awaitSignal secondCompleted
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"capacity-one Workflow worker failed to close: {repr error}"
  expectEq (← workflowCalls.get) 3
    "capacity-one Workflow worker did not repoll after releasing capacity"
  expectEq callsWhileBlocked 1
    "capacity-one Workflow worker polled while its owner was occupied"
  expect (!prematureSecondPoll)
    "capacity-one Workflow worker acquired a second task too early"

private def testWorkflowCloseDrainsAllAcceptedTasks : IO Unit := do
  let bothEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseHandlers : IO.Promise (Option Unit) ← IO.Promise.new
  let allSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let closeStarted : IO.Promise (Option Unit) ← IO.Promise.new
  let closeReturned : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let settledRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let closeResult ← IO.mkRef (none : Option (Except WorkerError Unit))
  let first := {
    workflowTask with
    task_token := ByteArray.mk #[0xd5, 0x00, 0x05]
    workflow_execution := some {
      workflow_id := "drain-first"
      run_id := "run-drain-first"
    }
  }
  let second := {
    workflowTask with
    task_token := ByteArray.mk #[0xd6, 0x00, 0x06]
    workflow_execution := some {
      workflow_id := "drain-second"
      run_id := "run-drain-second"
    }
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some first))
    else if call == 1 then
      pure (.ok (some second))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      let settled ← settledRequests.modifyGet fun requests =>
        let next := requests.push request
        (next.size, next)
      if settled == 2 then
        allSettled.resolve (some ())
      pure (.ok {})
  }
  let blockingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      let entered ← handlerCalls.modifyGet fun count =>
        let next := count + 1
        (next, next)
      if entered == 2 then
        bothEntered.resolve (some ())
      awaitSignal releaseHandlers
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service blockingHandlers
      (maxConcurrentWorkflowTasks := 2)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"draining Workflow worker failed to start: {repr error}"
  awaitSignal bothEntered
  owner.requestClose
  let closeTask ← IO.asTask (do
    closeStarted.resolve (some ())
    closeResult.set (some (← owner.close))
    closeReturned.resolve (some ())) Task.Priority.dedicated
  awaitSignal closeStarted
  let prematureCloseReturn ← closeReturned.isResolved
  releaseHandlers.resolve (some ())
  awaitSignal allSettled
  awaitSignal closeReturned
  match ← IO.wait closeTask with
  | .error _ => fail "Workflow close owner could not be joined"
  | .ok () => pure ()
  match ← closeResult.get with
  | some (.ok ()) => pure ()
  | some (.error error) =>
      fail s!"Workflow drain returned an error: {repr error}"
  | none => fail "Workflow close did not publish its result"
  expectEq (← workflowCalls.get) 2
    "Workflow drain polled fresh work after close"
  let settlements ← settledRequests.get
  expectEq settlements.size 2
    "Workflow drain did not settle every accepted task exactly once"
  expect ((settlements.map (·.task_token)).contains first.task_token)
    "Workflow drain changed the first opaque task token"
  expect ((settlements.map (·.task_token)).contains second.task_token)
    "Workflow drain changed the second opaque task token"
  expect (!prematureCloseReturn)
    "Workflow close returned while accepted handlers were still live"

private def testWorkflowPollerFailureContainsAndJoinsPeer : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let peerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let peerExited : IO.Promise (Option Unit) ← IO.Promise.new
  let exactStatus := Grpc.Status.error .permissionDenied
    "Workflow poll is not authorized"
  let service := baseService
    (fun cancellation _ => do
      let call ← workflowPolls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        awaitSignal peerEntered
        pure (.error (.transport (.rpc exactStatus)))
      else
        peerEntered.resolve (some ())
        Grpc.Cancellation.wait cancellation
        peerExited.resolve (some ())
        pure (.error ownerCancelled))
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  let owner ← match ← (runtime service workflowOnly
      (maxConcurrentWorkflowTasks := 2)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"peer-containment Workflow worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "fatal Workflow poll failure reported clean completion"
  | .error error =>
      expectEq error.phase .workflowPoll
        "fatal Workflow poll changed failure classification"
      expectEq error.peerStatus? (some exactStatus)
        "fatal Workflow poll lost its exact peer status"
  awaitSignal peerExited
  expectEq (← workflowPolls.get) 2
    "fatal Workflow poll did not contain its peer exactly once"
  match ← owner.close with
  | .ok () => fail "repeated close lost the Workflow poll failure"
  | .error error =>
      expectEq error.peerStatus? (some exactStatus)
        "repeated close changed the retained Workflow poll failure"

private def testWorkflowWorkerRequiresSdkMetadataCapability : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok none))
    (fun _ _ => do
      activityPolls.modify (· + 1)
      pure (.ok none))
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers
      (sdkMetadataSupported := false)
  match ← configured.start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "a Workflow worker started without SDK metadata support"
  | .error error =>
      expectEq error.phase .configuration
        "missing SDK metadata support changed its failure phase"
  expectEq (← workflowPolls.get) 0
    "capability rejection happened after Workflow polling began"
  expectEq (← activityPolls.get) 0
    "capability rejection happened after Activity polling began"

private def testWorkflowTaskCompletionConfigHasDeterministicDefaults : IO Unit := do
  let service := baseService
    (fun _ _ => pure (.ok none))
    (fun _ _ => pure (.ok none))
  let defaults :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers
  expect (!defaults.workflowTaskCompletionPaginationSupported)
    "direct Runtime default fabricated Workflow Task completion pagination"
  expectEq defaults.workflowTaskCompletionSizeLimitError 0
    "direct Runtime default fabricated a Workflow Task completion size limit"
  expectEq defaults.workflowTaskCompletionMaximumRequestBytes
    Grpc.defaultMaxMessageBytes
    "direct Runtime changed the default transport request ceiling"
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers
      (workflowTaskCompletionPaginationSupported := true)
      (workflowTaskCompletionSizeLimitError := 4096)
      (workflowTaskCompletionMaximumRequestBytes := 8192)
  expect configured.workflowTaskCompletionPaginationSupported
    "direct Runtime seam lost Workflow Task completion pagination support"
  expectEq configured.workflowTaskCompletionSizeLimitError 4096
    "direct Runtime seam changed the Workflow Task completion size limit"
  expectEq configured.workflowTaskCompletionMaximumRequestBytes 8192
    "direct Runtime seam changed the transport request ceiling"

private def testGenerationScopesSdkMetadataCapabilityProbe : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000c1"
  let workflowProbes ← IO.mkRef (0 : Nat)
  let workflowPolls ← IO.mkRef (0 : Nat)
  let workflowBase := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok none))
    (fun _ _ => pure (.ok none))
  let workflowService : Service := {
    workflowBase with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
    sdkMetadataSupported := do
      workflowProbes.modify (· + 1)
      pure (.ok false)
  }
  let workflowRuntime :=
    Temporal.Worker.Runtime.Runtime.createForTest workflowService
      "default" "queue-1" "worker-1" handlers
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        pure (.ok (← action workflowService)))
  match ← workflowRuntime.start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "a generation-scoped Workflow worker skipped its capability gate"
  | .error error =>
      expectEq error.phase .configuration
        "generation capability rejection changed its failure phase"
  expectEq (← workflowProbes.get) 1
    "the Workflow generation did not probe SDK metadata exactly once"
  expectEq (← workflowPolls.get) 0
    "the Workflow generation polled before its capability proof"

  let activityProbes ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let activityBase := baseService
    (fun _ _ => fail "an Activity-only generation polled Workflow Tasks")
    (fun cancellation _ => do
      activityPolls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
  let activityService : Service := {
    activityBase with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
    sdkMetadataSupported := do
      activityProbes.modify (· + 1)
      pure (.ok false)
  }
  let activityHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
  }
  let activityRuntime :=
    Temporal.Worker.Runtime.Runtime.createForTest activityService
      "default" "queue-1" "worker-1" activityHandlers
      (namespaceIdentity := expectedNamespaceIdentity)
      (sdkMetadataSupported := false)
      (runWorkerGenerationForTest := some fun action => do
        pure (.ok (← action activityService)))
  let owner ← match ← activityRuntime.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"Activity-only generation required SDK metadata: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      fail s!"Activity-only capability test did not begin polling: {repr error}"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"Activity-only capability test did not close: {repr error}"
  expectEq (← activityProbes.get) 0
    "an Activity-only generation probed Workflow SDK metadata"
  expectEq (← activityPolls.get) 1
    "the Activity-only generation did not enter its Activity poll"

private def testAdditionalWorkflowTypeDispatch : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerTypes ← IO.mkRef (#[] : Array String)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let exact := {
    workflowTask with
    task_token := ByteArray.mk #[0x61, 0x00, 0xff, 0x62]
    workflow_type := some { name := reportWorkflowType }
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok {})
  }
  let admittedHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    supportedWorkflowTypes :=
      some #[exampleWorkflowType,
        reportWorkflowType]
    workflow := fun task => do
      handlerTypes.modify
        (·.push (task.workflow_type.map (·.name) |>.getD ""))
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service admittedHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"additional workflow admission failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"additional workflow admission failed: {repr error}"
  awaitSignal activityExited
  expectEq (← handlerTypes.get) #[reportWorkflowType]
    "admitted Report workflow did not reach the workflow handler exactly once"
  let requests ← completedRequests.get
  expectEq requests.size 1
    "admitted Report workflow was not completed exactly once"
  expect (requests[0]!.task_token == exact.task_token)
    "admitted Report workflow completion changed the opaque task token"

private def testWorkflowExternalStorageBoundaries : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let stored ← IO.mkRef (#[] : Array Temporal.Payloads.Payload)
  let storeContexts ← IO.mkRef (#[] : Array Temporal.ExternalStorage.StoreContext)
  let inputPayload := Temporal.Payloads.stringPayload "external-input"
  let indexed := { inputPayload with metadata := inputPayload.metadata.insert "type" "Keyword".toUTF8 }
  let reference ← match Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:worker-memory"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 with
    | .ok reference => pure reference
    | .error error => fail s!"Workflow external reference failed: {repr error}"
  let externalTask := {
    workflowTask with
    history := some { events := #[{
      event_id := 1
      event_type := Temporal.Proto.eventWorkflowExecutionStarted
      attributes := some (.workflow_execution_started_event_attributes {
        input := some { payloads := #[reference] }
      })
    }] }
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some externalTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok {})
  }
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:worker-memory"
    type := "MemoryDriver"
    store := fun context payloads => do
      storeContexts.modify (·.push context)
      stored.modify (· ++ payloads)
      pure (.ok <| payloads.mapIdx fun index _ =>
        ({} : Std.HashMap String String).insert "key" s!"output-{index}")
    retrieve := fun claims =>
      if claims.size == 1 && claims[0]!.get? "key" == some "input" then
        pure (.ok #[inputPayload])
      else
        pure (.error "unexpected claim")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"Workflow external storage config failed: {repr error}"
  let externalHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      let restored := task.history.bind (·.events[0]?) |>.bind fun event =>
        match event.attributes with
        | some (.workflow_execution_started_event_attributes attributes) =>
            attributes.input.bind (·.payloads[0]?)
        | _ => none
      expect (restored.any fun value => value.data == inputPayload.data &&
          !Temporal.ExternalStorage.isReference value)
        "Worker handler received an unresolved external payload reference"
      pure (.ok { commands := #[
        {
          command_type := Temporal.Proto.commandCompleteWorkflowExecution
          attributes := some (.complete_workflow_execution_command_attributes {
            result := some {
              payloads := #[Temporal.Payloads.stringPayload "external-output"]
            }
          })
        },
        {
          command_type := Temporal.Proto.commandStartChildWorkflowExecution
          attributes := some (.start_child_workflow_execution_command_attributes {
            workflow_id := "external-child"
            search_attributes := some {
              indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert "Customer" indexed
            }
            workflow_type := some { name := "ExternalChildWorkflow" }
            input := some {
              payloads := #[Temporal.Payloads.stringPayload "external-child-input"]
            }
          })
        }
      ] })
  }
  let owner ← match ← (runtime service externalHandlers
      (externalStorage := some storage)).start with
    | .ok owner => pure owner
    | .error error => fail s!"external-storage Worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"external-storage Worker failed: {repr error}"
  awaitSignal activityExited
  let requests ← completedRequests.get
  expectEq requests.size 1
    "external-storage Worker did not complete exactly one Workflow Task"
  let result := requests[0]!.commands[0]?.bind fun command =>
    match command.attributes with
    | some (.complete_workflow_execution_command_attributes attributes) =>
        attributes.result.bind (·.payloads[0]?)
    | _ => none
  let indexedResult := requests[0]!.commands[1]?.bind fun command =>
    match command.attributes with
    | some (.start_child_workflow_execution_command_attributes attributes) =>
        attributes.search_attributes.bind (·.indexed_fields.get? "Customer")
    | _ => none
  expect (indexedResult.any fun value =>
      value.data == indexed.data && value.metadata == indexed.metadata)
    "Worker replaced indexed child Search Attributes with a storage reference"
  expect ((← stored.get).size == 2) "Worker sent indexed Search Attributes to storage"
  expect (result.any Temporal.ExternalStorage.isReference)
    "Worker completion did not replace its result with an external reference"
  expect ((← stored.get).any fun value =>
      value.data == (Temporal.Payloads.stringPayload "external-output").data)
    "Worker storage driver did not receive the encoded Workflow result"
  expect ((← storeContexts.get).contains {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowType := exampleWorkflowType
        workflowId := workflowResourceId
        runId := "run-1"
      })
    })
    "Workflow storage driver lost its complete execution target"
  expect ((← storeContexts.get).contains {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowType := "ExternalChildWorkflow"
        workflowId := "external-child"
      })
    })
    "Child Workflow payload storage used the parent execution target"

private def testWorkflowExternalStorageFailureClassification : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let failures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some workflowTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      failures.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:failing-storage"
    type := "FailingDriver"
    store := fun _ _ => pure (.error "storage unavailable")
    retrieve := fun _ => pure (.ok #[])
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"failing storage config failed: {repr error}"
  let failingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => pure (.ok { commands := #[{
      command_type := Temporal.Proto.commandCompleteWorkflowExecution
      attributes := some (.complete_workflow_execution_command_attributes {
        result := some {
          payloads := #[Temporal.Payloads.stringPayload "cannot-store"]
        }
      })
    }] })
  }
  let owner ← match ← (runtime service failingHandlers
      (externalStorage := some storage)).start with
    | .ok owner => pure owner
    | .error error => fail s!"storage-failure Worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"storage-failure Worker did not stay healthy: {repr error}"
  awaitSignal activityExited
  let requests ← failures.get
  expect (requests.size == 1 &&
      requests[0]!.cause == .WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE &&
      requests[0]!.task_token == workflowTask.task_token)
    "external storage rejection changed Workflow Task failure classification"

private def testWorkflowExternalReferenceWithoutDriver : IO Unit := do
  let reference ← match Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:absent"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 with
    | .ok reference => pure reference
    | .error error => fail s!"driverless external reference failed: {repr error}"
  let task := {
    workflowTask with
    history := some { events := #[{
      event_id := 1
      event_type := Temporal.Proto.eventWorkflowExecutionStarted
      attributes := some (.workflow_execution_started_event_attributes {
        input := some { payloads := #[reference] }
      })
    }] }
  }
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef 0
  let failures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let service : Service := {
    baseService
      (fun cancellation _ => do
        if !(← delivered.get) then
          delivered.set true
          pure (.ok (some task))
        else
          Grpc.Cancellation.wait cancellation
          pure (.error cancelled))
      (fun _ _ => fail "driverless Workflow test polled Activity Tasks") with
    failWorkflowTask := fun request => do
      failures.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let driverlessHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands := #[] })
  }
  let owner ← match ← (runtime service driverlessHandlers).start with
    | .ok owner => pure owner
    | .error error => fail s!"driverless external Worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"driverless external Worker failed to close: {repr error}"
  let requests ← failures.get
  expect ((← handlerCalls.get) == 0 && requests.size == 1 &&
      requests[0]!.cause == .WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE &&
      requests[0]!.failureD.«message».contains "without a configured driver")
    "a driverless external reference reached Workflow application code"

private def testActivityExternalStorageBoundaries : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let stored ← IO.mkRef (#[] : Array Temporal.Payloads.Payload)
  let storeContexts ← IO.mkRef (#[] : Array Temporal.ExternalStorage.StoreContext)
  let inputPayload := Temporal.Payloads.stringPayload "activity-external-input"
  let reference ← match Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:activity-memory"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 with
    | .ok reference => pure reference
    | .error error => fail s!"Activity external reference failed: {repr error}"
  let task := {
    activityTask with
    workflow_type := none
    workflow_execution := none
    activity_run_id := "activity-run-1"
    input := some { payloads := #[reference] }
  }
  let completed ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let service : Service := {
    baseService
      (fun _ _ => fail "Activity-only external storage test polled Workflow Tasks")
      (fun cancellation _ => do
        if !(← delivered.get) then
          delivered.set true
          pure (.ok (some task))
        else
          repolled.resolve (some ())
          Grpc.Cancellation.wait cancellation
          pure (.error cancelled)) with
    completeActivityTask := fun request => do
      completed.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:activity-memory"
    type := "MemoryDriver"
    store := fun context payloads => do
      storeContexts.modify (·.push context)
      stored.modify (· ++ payloads)
      pure (.ok <| payloads.map fun _ =>
        ({} : Std.HashMap String String).insert "key" "output")
    retrieve := fun claims =>
      if claims.size == 1 && claims[0]!.get? "key" == some "input" then
        pure (.ok #[inputPayload])
      else pure (.error "unexpected claim")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"Activity storage config failed: {repr error}"
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
    activity := fun context => do
      expect (context.task.input.bind (·.payloads[0]?) |>.any fun value =>
          value.data == inputPayload.data &&
            !Temporal.ExternalStorage.isReference value)
        "Activity handler received an unresolved external payload reference"
      pure (.ok (.completed (some {
        payloads := #[Temporal.Payloads.stringPayload "activity-external-output"]
      })))
  }
  let owner ← match ← (runtime service activityOnly
      (externalStorage := some storage)).start with
    | .ok owner => pure owner
    | .error error => fail s!"external-storage Activity Worker failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"external-storage Activity close failed: {repr error}"
  let requests ← completed.get
  expect (requests.size == 1 &&
      (requests[0]!.result.bind (·.payloads[0]?)).any
        Temporal.ExternalStorage.isReference)
    "Activity result was not replaced by an external storage reference"
  expect ((← stored.get).any fun value =>
      value.data == (Temporal.Payloads.stringPayload
        "activity-external-output").data)
    "Activity storage driver did not receive the encoded result"
  expect ((← storeContexts.get).contains {
      target := some (.activity {
        temporalNamespace := "default"
        activityType := exampleActivityType
        activityId := "activity-1"
        runId := "activity-run-1"
      })
    })
    "standalone Activity storage driver lost its execution target"

/-- Block the first receipt sample while a canonical Worker Command batch
targets every returned token, including the last sibling in an eager batch. -/
private def testActivityReceiptClock (eager : Bool) (throws : Bool := false) : IO Unit := do
  let registry ← Temporal.Worker.WorkerCommands.Registry.create
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let first := { activityTask with start_to_close_timeout := some { seconds := 1 } }
  let tasks := if eager then
      #[first, { first with activity_id := "sibling", task_token := "sibling".toUTF8 }]
    else #[first]
  let delivered ← IO.mkRef false
  let base := baseService
    (fun cancellation _ => do
      if eager && !(← delivered.get) then
        delivered.set true
        return .ok (some workflowTask)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    (fun cancellation _ => do
      if !eager && !(← delivered.get) then
        delivered.set true
        return .ok (some first)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
  let replies ← IO.mkRef (#[] : Array (ByteArray × String))
  let record (token : ByteArray) (kind : String) := do
    let count ← replies.modifyGet fun prior => (prior.size + 1, prior.push (token, kind))
    if count == tasks.size then settled.resolve (some ())
    pure (.ok () : Except Temporal.WorkerClient.Error Unit)
  let service : Service := { base with
    completeWorkflowTask := fun _ => pure (.ok { activity_tasks := tasks })
    completeActivityTask := fun request => record request.task_token "completed"
    failActivityTask := fun request => record request.task_token request.failureD.«message»
    cancelActivityTask := fun request => record request.task_token "canceled"
  }
  let calls ← IO.mkRef 0
  let reads ← IO.mkRef 0
  let configuredHandlers := { handlers with
    pollerMode := if eager then handlers.pollerMode else .activityOnly
    workflow := fun _ => pure (.ok {
      commands := tasks.map fun task => eagerActivityCommandFor task.activity_id })
    activityLivenessEffects := { nowMilliseconds := do
      let read ← reads.modifyGet fun n => (n, n + 1)
      if read == 0 then
        entered.resolve (some ())
        awaitSignal release
        if throws then fail "receipt clock failed"
      pure 0 }
    activity := fun _ => do
      calls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let configured := { runtime service configuredHandlers with workerCommands := some registry }
  let .ok owner ← configured.start | fail "receipt-clock Worker failed to start"
  awaitSignal entered
  let registered ← registry.size
  let response ← registry.execute { commands := if throws then #[] else tasks.map fun task =>
    { type := some (.cancel_activity { task_token := task.task_token }) } }
  release.resolve (some ())
  awaitSignal settled
  let .ok () ← owner.close | fail "receipt-clock settlement stopped the Worker"
  expectEq registered tasks.size "the receipt clock ran before all tokens were registered"
  expectEq response.results.size (if throws then 0 else tasks.size) "missing command acknowledgment"
  expectEq (← reads.get) 1 "dispatch continued after receipt cancellation or clock failure"
  expectEq (← calls.get) 0 "an Activity ran after receipt cancellation or clock failure"
  let observed ← replies.get
  expectEq observed.size tasks.size "incorrect receipt settlement count"
  for task in tasks do
    expect (observed.any fun (token, kind) =>
      token == task.task_token && (if throws then kind.contains "receipt" else kind == "canceled"))
      "the receipt settlement lost its token or cancellation"
  expectEq (← registry.size) 0 "receipt settlement leaked an Activity registration"
  expectEq (← owner.activitySupervisorSnapshot).owned 0 "receipt settlement leaked a slot"

private inductive ActivityBeforeDispatch where
  | cancelBeforeOwner
  | cancelDuringMark
  | cancelDuringRateClock (read : Nat)
  | expiredDuringReservation (throwPacing : Bool)
  | expiredAfterAdmission (read : Nat)
  | cancelDuringDispatchClock
  | heartbeatTimeoutDuringDispatchClock
  | storageRejected
  | expiredDuringRetrieval
  | expiredDuringFailedRetrieval
  | expiredDuringRateWait (oversleep : Bool)
  | expiredOnReceipt
  | deadlineClockFailure (read : Nat)
  | rateClockFailure
  | cancelDuringRetrieval
  | shutdownDuringRetrieval
  | missingDriver

private def testActivityBeforeDispatch (scenario : ActivityBeforeDispatch)
    (failLivenessClock : Bool := false) : IO Unit := do
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let .ok reference := Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:cancel"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 | fail "could not encode the Activity input reference"
  let now ← IO.mkRef (0 : Nat)
  let reports ← IO.mkRef (#[] : Array String)
  let timed := { activityTask with start_to_close_timeout := some { seconds := 1 } }
  let task := match scenario with
    | .cancelBeforeOwner | .cancelDuringMark => activityTask
    | .heartbeatTimeoutDuringDispatchClock => { activityTask with
        heartbeat_timeout := some { seconds := 1 }
        start_to_close_timeout := some { seconds := 10 } }
    | .expiredOnReceipt => { timed with started_time := some { seconds := 1 } }
    | .cancelDuringRateClock _ | .cancelDuringDispatchClock | .expiredAfterAdmission _
    | .expiredDuringReservation _
    | .expiredDuringRateWait false | .deadlineClockFailure _ | .rateClockFailure => timed
    | .expiredDuringRateWait true =>
        { timed with start_to_close_timeout := some { seconds := 10, nanos := 1000000 } }
    | .expiredDuringRetrieval | .expiredDuringFailedRetrieval =>
        { timed with input := some { payloads := #[reference] } }
    | _ => { activityTask with input := some { payloads := #[reference] } }
  let .ok storage := Temporal.ExternalStorage.Config.create #[{
      name := "acme:cancel"
      type := "MemoryDriver"
      store := fun _ _ => fail "unexpected store during Activity cancellation"
      retrieve := fun _ => do
        match scenario with
        | .cancelDuringRetrieval =>
            expect (← commands.cancel task.task_token)
              "the Activity token was not registered during retrieval"
        | .expiredDuringRetrieval => now.set 10000
        | .expiredDuringFailedRetrieval =>
            now.set 10000
            return .error "storage unavailable after deadline"
        | .shutdownDuringRetrieval => signals.stopBodies
        | _ => fail "unexpected Activity retrieval"
        pure (.ok #[Temporal.Payloads.stringPayload "input"])
    }] | fail "could not configure Activity input retrieval"
  let externalStorage := match scenario with
    | .cancelDuringRetrieval | .shutdownDuringRetrieval
    | .expiredDuringRetrieval | .expiredDuringFailedRetrieval => some storage
    | _ => none
  let calls ← IO.mkRef (0 : Nat)
  let replies ← IO.mkRef (#[] : Array (ByteArray × Temporal.Worker.Runtime.ActivityReply))
  let service : Service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    completeActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .completed request.result))
      pure (.ok ())
    failActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .failed request.failureD))
      if let .storageRejected := scenario then
        return .error (.transport (.rpc (Grpc.Status.error .notFound "expired")))
      pure (.ok ())
    cancelActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .canceled request.details))
      pure (.ok ())
  }
  let activityOnly := {
    handlers with
    pollerMode := .activityOnly
    activity := fun _ => do
      calls.modify (· + 1)
      pure (.ok (.completed none))
  }
  -- After receipt and the two retrieval checks, the limiter reads the clock
  -- on four. Five precedes Liveness and six belongs to the body task.
  let gatedRead := match scenario with
    | .cancelDuringRateClock read => some read
    | .cancelDuringDispatchClock => some 5
    | _ => none
  let clockEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseClock : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyCancellation : IO.Promise (IO Unit) ← IO.Promise.new
  let reads ← IO.mkRef 0
  let activityOnly := { activityOnly with activityLivenessEffects := {
    observeBody := fun waitCancelled waitFinished => do
      bodyCancellation.resolve waitCancelled
      -- Keep the supervisor off the clock until the final dispatch check
      -- has run in the body.
      if scenario matches .cancelDuringRateClock 6 | .deadlineClockFailure 6 |
          .expiredAfterAdmission 6 then waitFinished
    beforeSupervise := do
      -- Keep the supervisor from taking the body's clock read.
      if let .cancelDuringDispatchClock := scenario then awaitSignal releaseClock
      if let .heartbeatTimeoutDuringDispatchClock := scenario then awaitSignal clockEntered
    nowMilliseconds := do
      let read ← reads.modifyGet fun n => (n + 1, n + 1)
      -- For a body joined by observeBody after read six, read seven is
      -- Liveness initialization. Its failure must preserve the body's outcome.
      if failLivenessClock && read == 7 then fail "Liveness clock failed"
      if let .heartbeatTimeoutDuringDispatchClock := scenario then
        -- Block the body on read five. The supervisor starts at zero on
        -- read six and expires the heartbeat on read seven.
        if read == 5 then
          clockEntered.resolve (some ())
          let some waitCancelled ← IO.wait bodyCancellation.result?
            | fail "missing Activity body cancellation signal"
          waitCancelled
          return 2000
        if read == 7 then return 2000
      if gatedRead == some read then
        clockEntered.resolve (some ())
        awaitSignal releaseClock
      if let .deadlineClockFailure target := scenario then
        if read == target then throw (IO.userError "deadline clock failed")
      if let .expiredDuringReservation throwPacing := scenario then
        if read == 4 then now.set 1000
        if !throwPacing && read == 5 then fail "deadline clock failed after expiry"
      if let .expiredAfterAdmission target := scenario then
        if read == target then now.set 1000
      now.get
  } }
  let limiter ← match scenario with
    | .cancelDuringRateClock _ | .expiredAfterAdmission _ | .expiredDuringReservation _
    | .deadlineClockFailure 5 | .deadlineClockFailure 6 =>
        let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
            nowNanos := do
              if let .expiredDuringReservation true := scenario then
                if (← reads.get) == 4 then fail "pacing clock failed after expiry"
              pure ((← now.get) * 1000000)
            sleepMilliseconds := fun ms => now.modify (· + ms)
            waitForRelease := fun _ _ => fail "the previous owner left its turn pending"
          } | fail "invalid limiter"
        pure (some limiter)
    | .rateClockFailure => do
        let first ← IO.mkRef true
        Temporal.Worker.ActivityRateLimiter.Limiter.create 1 {
          nowNanos := do
            if ← first.modifyGet fun pending => (pending, false) then fail "rate clock failed"
            IO.monoNanosNow
        }
    | .expiredDuringRateWait oversleep =>
        let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
            nowNanos := do pure ((← now.get) * 1000000)
            sleepMilliseconds := fun ms => now.modify fun current =>
              let wake := current + ms
              if oversleep && wake == 10000 then 10002 else wake
          } | fail "invalid limiter"
        discard <| limiter.wait signals.shutdown
        pure (some limiter)
    | _ => pure none
  let canceledAtMark ← IO.mkRef false
  let supplier ← match scenario with
    | .cancelDuringMark =>
        pure <| some <| Temporal.Worker.SlotSupplier.Supplier.custom "cancel-at-mark" {
          reserve := fun _ _ => pure (some {})
          tryReserve := fun _ => pure (some {})
          markUsed := fun _ _ => do
            canceledAtMark.set (← commands.cancel task.task_token)
        }
    | _ => Temporal.Worker.SlotSupplier.fixed 1
  -- Hold the owner behind a gate until submission has returned.
  let startOwner : IO.Promise (Option Unit) ← IO.Promise.new
  let owner ← IO.mkRef (none : Option Temporal.Worker.Runtime.ActivityOwnedTask)
  let effects : Temporal.Worker.Runtime.Effects := {
    reportAbandonedActivitySettlement := fun detail => reports.modify (·.push detail)
    spawnActivity := fun action => do
      let spawned ← IO.asTask (do
        awaitSignal startOwner
        action) Task.Priority.dedicated
      owner.set (some spawned)
      pure spawned
  }
  let configured := {
    runtime service activityOnly effects (maxConcurrentActivities := 1)
      (activitySlotSupplier := supplier)
      (externalStorage := externalStorage) with
    workerCommands := some commands
    activityRateLimiter := limiter
  }
  let configured := match scenario with
    | .heartbeatTimeoutDuringDispatchClock =>
        { configured with localActivityTimeoutBufferMilliseconds := 0 }
    | _ => configured
  let .ok supervisor ← Temporal.Worker.Runtime.ActivitySupervisor.create configured signals
    | fail "could not create an Activity supervisor without a rate limiter"
  let .ok () ← supervisor.submitReserved task (← supervisor.reserve)
    | fail "could not submit the Activity"
  let delivered ← match scenario with
    | .cancelBeforeOwner => commands.cancel task.task_token
    | _ => pure true
  startOwner.resolve (some ())
  if gatedRead.isSome then
    awaitSignal clockEntered
    let response ← commands.execute { commands := #[{
      type := some (.cancel_activity { task_token := task.task_token }) }] }
    releaseClock.resolve (some ())
    expectEq response.results.size 1 "missing cancellation acknowledgment"
  let some spawned ← owner.get | fail "Activity submission did not spawn an owner"
  -- Closing the supervisor also signals shutdown, so wait for the real outcome first.
  let .ok (.ok ()) ← IO.wait spawned | fail "pre-dispatch owner failed"
  expect (!(← signals.shutdown.isCancelled) || (match scenario with
      | .shutdownDuringRetrieval => true | _ => false))
    "pre-dispatch settlement stopped the Worker"
  expect delivered "the token was not registered when Activity submission returned"
  expectEq (← calls.get) 0 "a canceled or unreadable Activity reached the handler"
  expectEq (← commands.size) 0 "the first Activity leaked its token"
  let firstReplies ← replies.get
  let firstReads ← reads.get
  if failLivenessClock then
    expectEq firstReads 7 "the Liveness clock did not fail after the body finished"
  let reaper ← IO.asTask supervisor.reap Task.Priority.dedicated
  let next? ← if scenario matches .cancelDuringRateClock _ | .expiredDuringRateWait _ |
      .expiredDuringReservation _ |
      .expiredAfterAdmission _ | .expiredOnReceipt | .deadlineClockFailure _ | .rateClockFailure then
    if let .expiredDuringRateWait oversleep := scenario then
      expect firstReplies.isEmpty "an expired Activity raced the server timeout"
      expectEq (← now.get) (if oversleep then 10002 else 1000)
        "rate wait ignored the simulated wakeup"
    let next := { activityTask with
      task_token := "eligible".toUTF8
      start_to_close_timeout := some { seconds := 10 } }
    let .ok () ← supervisor.submitReserved next (← supervisor.reserve)
      | fail "could not submit the next eligible Activity"
    let some nextOwner ← owner.get | fail "no eligible Activity owner"
    let .ok (.ok ()) ← IO.wait nextOwner | fail "eligible Activity owner failed"
    pure (some next)
  else pure none
  supervisor.requestClose
  let .ok (.ok ()) ← IO.wait reaper | fail "the Activity supervisor failed to drain"
  if let some next := next? then
    if let .cancelDuringRateClock read := scenario then
      expectEq firstReads (if read == 6 then 7 else read)
        "the canceled Activity took an unexpected deadline clock read"
    if scenario matches .cancelDuringRateClock _ | .deadlineClockFailure 5 |
        .deadlineClockFailure 6 then
      expectEq (← now.get) 0 "a skipped handler consumed the available rate turn"
    if let .expiredDuringReservation throwPacing := scenario then
      expectEq firstReads (if throwPacing then 4 else 5) "missed the clock failure after expiry"
    if scenario matches .expiredAfterAdmission _ | .expiredDuringReservation _ then
      expectEq (← now.get) 1000 "an expired reservation delayed the next Activity"
    -- After a late wake the 10 s turn is already available. The next owner
    -- must start immediately at 10,002 ms without waiting for a 20 s turn.
    if let .expiredDuringRateWait oversleep := scenario then
      expectEq (← now.get) (if oversleep then 10002 else 10000)
        "the expired Activity consumed the next admission"
    expectEq (← calls.get) 1 "the next eligible Activity was not dispatched"
    let #[(token, .completed _)] := (← replies.get).extract firstReplies.size
      | fail "eligible Activity did not complete once"
    expect (token == next.task_token) "the wrong Activity was admitted"
  expectEq (← commands.size) 0 "the Activity owner leaked its token"
  expectEq (← supervisor.snapshot).owned 0 "the Activity owner leaked its slot"
  match scenario with
  | .expiredDuringRateWait _ | .expiredAfterAdmission _ | .expiredDuringReservation _ =>
      expect firstReplies.isEmpty "an expired Activity raced the server timeout"
      return
  | .heartbeatTimeoutDuringDispatchClock =>
      expectEq firstReads 7 "the heartbeat timeout did not overlap the final dispatch check"
      expect firstReplies.isEmpty "the timed-out body sent a terminal Activity reply"
      return
  | .expiredDuringRetrieval | .expiredDuringFailedRetrieval =>
      expect (← replies.get).isEmpty "an expired Activity raced the server timeout"
      if let .expiredDuringFailedRetrieval := scenario then
        expectEq (← now.get) 10000 "the failing retrieval did not run"
      return
  | _ => pure ()
  let #[(token, reply)] := firstReplies | fail "the Activity did not settle exactly once"
  expect (token == task.task_token) "the Activity settlement changed its task token"
  match scenario, reply with
  | .expiredOnReceipt, .failed failure =>
      expect (failure.«message».contains "expired") "an expired receipt lost its failure"
  | .deadlineClockFailure read, .failed failure =>
      -- After a failure inside the body, Liveness also reads its start clock.
      expectEq firstReads (if read == 6 then 7 else read)
        "Activity continued after a deadline clock failure"
      expect (failure.«message».contains (if read == 1 then "receipt" else "deadline"))
        "the Activity failure lost the deadline diagnostic"
  | .rateClockFailure, .failed failure =>
      expect (failure.«message».contains "rate admission")
        "the Activity failure lost the rate admission diagnostic"
  | .cancelDuringMark, .canceled none =>
      expect (← canceledAtMark.get) "markUsed observed no task registration"
  | .storageRejected, .failed failure =>
      expect (failure.«message».contains "external storage failure" &&
        (← reports.get).size == 1) "storage settlement rejection was not reported"
  | .cancelBeforeOwner, .canceled none
  | .cancelDuringRateClock _, .canceled none
  | .cancelDuringDispatchClock, .canceled none
  | .cancelDuringRetrieval, .canceled none => pure ()
  | .shutdownDuringRetrieval, .failed failure =>
      expectWorkerShutdownFailure failure "shutdown during Activity retrieval"
  | .missingDriver, .failed failure =>
      expect (failure.«message».contains "external storage failure")
        "a missing storage driver lost the Activity retrieval failure"
  | _, _ => fail "the Activity lost its pre-dispatch failure or cancellation"

private def testNexusExternalStorageBoundaries : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let stored ← IO.mkRef (#[] : Array Temporal.Payloads.Payload)
  let inputPayload := Temporal.Payloads.stringPayload "nexus-external-input"
  let reference ← match Temporal.ExternalStorage.encodeReference {
      driver_name := "acme:nexus-memory"
      claim_data := ({} : Std.HashMap String String).insert "key" "input"
    } 64 with
    | .ok reference => pure reference
    | .error error => fail s!"Nexus external reference failed: {repr error}"
  let task : Temporal.WorkerClient.PollNexusResponse := {
    task_token := ByteArray.mk #[9, 0, 9]
    request := some {
      endpoint := "endpoint-a"
      variant := some (.start_operation {
        service := "payments"
        operation := "charge"
        request_id := "request-a"
        payload := some reference
      })
    }
  }
  let completed ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondNexusTaskCompletedRequest)
  let service : Service := {
    baseService
      (fun _ _ => fail "Nexus-only external storage test polled Workflow Tasks")
      (fun _ _ => fail "Nexus-only external storage test polled Activity Tasks") with
    pollNexusTask := fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some task))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    completeNexusTask := fun request => do
      completed.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let some registry := Temporal.Worker.Nexus.Registry.empty.register?
      "payments" "charge" {
        start := fun context => do
          expect (context.request.payload.any fun value =>
              value.data == inputPayload.data &&
                !Temporal.ExternalStorage.isReference value)
            "Nexus handler received an unresolved external payload reference"
          pure (.ok {
            variant := some (.sync_success {
              payload := some (Temporal.Payloads.stringPayload
                "nexus-external-output")
            })
          })
      }
    | fail "Nexus external-storage handler registration failed"
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:nexus-memory"
    type := "MemoryDriver"
    store := fun _ payloads => do
      stored.modify (· ++ payloads)
      pure (.ok <| payloads.map fun _ =>
        ({} : Std.HashMap String String).insert "key" "output")
    retrieve := fun claims =>
      if claims.size == 1 && claims[0]!.get? "key" == some "input" then
        pure (.ok #[inputPayload])
      else pure (.error "unexpected claim")
  }
  let storage ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok storage => pure storage
    | .error error => fail s!"Nexus storage config failed: {repr error}"
  let nexusOnly := Temporal.Worker.Runtime.Handlers.ofNexusRegistry registry
  let owner ← match ← (runtime service nexusOnly
      (externalStorage := some storage)).start with
    | .ok owner => pure owner
    | .error error => fail s!"external-storage Nexus Worker failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"external-storage Nexus close failed: {repr error}"
  let requests ← completed.get
  let result := requests[0]?.bind (·.response) |>.bind fun response =>
    match response.variant with
    | some (.start_operation start) =>
        match start.variant with
        | some (.sync_success success) => success.payload
        | _ => none
    | _ => none
  expect (requests.size == 1 && result.any Temporal.ExternalStorage.isReference)
    "Nexus result was not replaced by an external storage reference"
  expect ((← stored.get).any fun value =>
      value.data == (Temporal.Payloads.stringPayload "nexus-external-output").data)
    "Nexus storage driver did not receive the encoded result"

private def testKeyedQueriesReachWorkflowCompletion : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let queryTask := {
    workflowTask with
    queries := ({} : Std.HashMap String
      _root_.temporal.api.query.v1.WorkflowQuery)
      |>.insert "query-b" { query_type := "status" }
      |>.insert "query-a" { query_type := "summary" }
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some queryTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok {})
  }
  let queryHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      expectEq task.queries.size 2
        "keyed queries were removed before Workflow dispatch"
      let results := ({} : Std.HashMap String
        _root_.temporal.api.query.v1.WorkflowQueryResult)
        |>.insert "query-a" {
          result_type := .QUERY_RESULT_TYPE_ANSWERED
          answer := some { payloads := #[] }
        }
        |>.insert "query-b" {
          result_type := .QUERY_RESULT_TYPE_FAILED
          error_message := "query failed"
          failure := some { «message» := "query failed" }
        }
      pure (.ok {
        commands := #[]
        queryResults := results
        forceCreateNewWorkflowTask := true
      })
  }
  let owner ← match ← (runtime service queryHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"keyed-query worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"keyed-query worker failed: {repr error}"
  awaitSignal activityExited
  let requests ← completedRequests.get
  expectEq requests.size 1
    "keyed-query Workflow Task was not completed exactly once"
  let request := requests[0]!
  expect request.force_create_new_workflow_task
    "Workflow follow-up request was not preserved"
  expectEq request.query_results.size 2
    "keyed query results were dropped from Workflow completion"
  let some answer := request.query_results.get? "query-a"
    | fail "answered keyed query was omitted"
  expectEq answer.result_type.toInt32 1
    "answered keyed query changed its result type"
  let some failure := request.query_results.get? "query-b"
    | fail "failed keyed query was omitted"
  expectEq ((failure.failure.map (·.«message»)).getD "") "query failed"
    "failed keyed query lost its structured Failure"

private def testProtocolMessagesReachWorkflowCompletion : IO Unit := do
  let acceptedRequest ← updateRequestMessage "request-accepted" "update-accepted"
  let rejectedRequest ← updateRequestMessage "request-rejected" "update-rejected"
  let acceptance ← updateAcceptanceMessage "request-accepted/accept"
    acceptedRequest.id acceptedRequest.protocol_instance_id
  let response ← updateResponseMessage "request-accepted/complete"
    acceptedRequest.protocol_instance_id
  let rejection ← updateRejectionMessage "request-rejected/reject"
    rejectedRequest.id rejectedRequest.protocol_instance_id
  let outgoingMessages := #[acceptance, response, rejection]
  let outgoingCommands := #[
    protocolCommand acceptance.id,
    protocolCommand response.id
  ]
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let exact := {
    workflowTask with
    task_token := ByteArray.mk #[0xe1, 0x00, 0xff, 0xe2]
    messages := #[acceptedRequest, rejectedRequest]
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some exact))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok {})
  }
  let protocolHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      expectEq (task.messages.map (·.id))
        #[acceptedRequest.id, rejectedRequest.id]
        "protocol messages changed before Workflow dispatch"
      pure (.ok {
        commands := outgoingCommands
        messages := outgoingMessages
      })
  }
  let owner ← match ← (runtime service protocolHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"protocol-message worker failed to start: {repr error}"
  awaitSignal settled
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"protocol-message worker failed: {repr error}"
  awaitSignal activityExited
  let requests ← completedRequests.get
  expectEq requests.size 1
    "protocol-message Workflow Task was not completed exactly once"
  let request := requests[0]!
  expectEq (request.messages.map (·.id))
    (outgoingMessages.map (·.id))
    "Workflow completion changed outgoing protocol-message order or IDs"
  expect ((request.messages.map fun envelope => envelope.body.map (·.value)) ==
    (outgoingMessages.map fun envelope => envelope.body.map (·.value)))
    "Workflow completion changed outgoing protocol-message bodies"
  let commandMessageIds := request.commands.map fun command =>
    match command.attributes with
    | some (.protocol_message_command_attributes attributes) =>
        attributes.message_id
    | _ => ""
  expectEq commandMessageIds #[acceptance.id, response.id]
    "Workflow completion changed protocol command correlation"

private def testStickyUpdateAcrossDeltas : IO Unit := do
  let updateId := "update-live"
  let request ← updateRequestMessage "update-live/request" updateId 2
  let acceptance ← updateAcceptanceMessage "update-live/request/accept" request.id updateId 2
  let response ← updateResponseMessage "update-live/request/complete" updateId
  let accepted : _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 6
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
    attributes := some (.workflow_execution_update_accepted_event_attributes {
      protocol_instance_id := updateId
      accepted_request_message_id := "update-live/request"
      accepted_request_sequencing_event_id := 2
      accepted_request := some (updateRequest updateId)
    })
  }
  let completed : _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 10
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED
    attributes := some (.workflow_execution_update_completed_event_attributes {
      «meta» := some { update_id := updateId }
      accepted_event_id := 6
      outcome := some { value := some (.success {}) }
    })
  }
  let delta := fun (previous : Int64) event => { workflowTask with
    task_token := ByteArray.mk #[previous.toInt.toNat.toUInt8]
    started_event_id := previous + 4
    previous_started_event_id := previous
    history := some { events := #[
      { event_id := previous + 1, event_type := Temporal.Proto.eventWorkflowTaskCompleted },
      event,
      { event_id := previous + 3, event_type := Temporal.Proto.eventWorkflowTaskScheduled },
      { event_id := previous + 4, event_type := Temporal.Proto.eventWorkflowTaskStarted }
    ] } }
  let empty : Temporal.Worker.Runtime.RecordedUpdates := {}
  let some pending := empty.observe (delta 4 accepted)
    | fail "valid recorded Update acceptance rejected"
  let some closed := pending.observe (delta 8 completed)
    | fail "valid recorded Update completion rejected"
  expect ((empty.observe (delta 8 completed)).isNone &&
      (pending.observe (delta 4 accepted)).isNone &&
      (closed.observe (delta 8 completed)).isNone &&
      (closed.observe (delta 4 accepted)).isNone)
    "sticky correlation accepted an orphan or duplicate Update"
  let initial := { workflowTask with
    started_event_id := 4
    messages := #[request]
    history := some { events := workflowTask.historyD.events ++ #[
      { event_id := 2, event_type := Temporal.Proto.eventWorkflowExecutionSignaled },
      { event_id := 3, event_type := Temporal.Proto.eventWorkflowTaskScheduled },
      { event_id := 4, event_type := Temporal.Proto.eventWorkflowTaskStarted }
    ] } }
  let tasks := #[initial, delta 4 accepted, delta 8 completed]
  let polled ← IO.mkRef 0
  let advanced ← IO.mkRef (#[] : Array Int64)
  let settled ← IO.mkRef (#[] : Array ByteArray)
  let done : IO.Promise (Option Unit) ← IO.Promise.new
  let base := baseService (fun cancellation request => do
    if request.task_queueD.name == "sticky-queue" then
      let i ← polled.modifyGet fun n => (n, n + 1)
      if let some task := tasks[i]? then return .ok (some task)
      done.resolve (some ())
    cancellation.wait
    pure (.error cancelled)) (fun _ _ => fail "unexpected Activity poll")
  let service := { base with
    completeWorkflowTask := fun request => do
      settled.modify (·.push request.task_token)
      pure (.ok {})
    resetStickyTaskQueue := fun _ => pure (.ok ()) }
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun task => do
      advanced.modify (·.push task.started_event_id)
      if task.started_event_id == 8 then
        return .ok { reply := {
          commands := #[protocolCommand response.id], messages := #[response] } }
      pure (.ok { reply := { commands := #[] } })
    query := fun _ => pure (.error "unexpected query")
  }
  let callbacks := { handlers with
    pollerMode := .workflowOnly
    startRetained? := some fun _ => pure (.ok {
      reply := { commands := #[protocolCommand acceptance.id], messages := #[acceptance] }
      retained }) }
  let configured := { runtime service callbacks (maxConcurrentWorkflowTasks := 2) with
    sticky := some { taskQueue := "sticky-queue", maxCachedWorkflows := 2 } }
  let .ok owner ← configured.start | fail "sticky Update Worker did not start"
  awaitSignal done
  let .ok () ← owner.close | fail "sticky Update Worker failed to drain"
  expectEq (← advanced.get) #[8, 12] "Update deltas escaped the retained session"
  expect ((← settled.get) == tasks.map (·.task_token))
    "completion in the following delta lost its prior acceptance"

private def testDurableUpdateProtocolShapesReachWorkflowCompletion : IO Unit := do
  let updateId := "update-durable"
  let requestMessageId := s!"{updateId}/request"
  let acceptance ← updateAcceptanceMessage "update-durable/accept"
    requestMessageId updateId 5
  let response ← updateResponseMessage "update-durable/complete" updateId
  let admittedEvent : _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 5
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED
    attributes := some (.workflow_execution_update_admitted_event_attributes {
      request := some (updateRequest updateId)
    })
  }
  let acceptedEvent : _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 9
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
    attributes := some (.workflow_execution_update_accepted_event_attributes {
      protocol_instance_id := updateId
      accepted_request_message_id := requestMessageId
      accepted_request_sequencing_event_id := 5
      accepted_request := some (updateRequest updateId)
    })
  }
  let admittedTask := {
    workflowTask with
    task_token := ByteArray.mk #[0xe3, 0x00, 0xff, 0xe4]
    started_event_id := 7
    previous_started_event_id := 3
    history := some { events := #[
      {
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
      },
      admittedEvent
    ] }
  }
  let completionTask := {
    workflowTask with
    task_token := ByteArray.mk #[0xe5, 0x00, 0xff, 0xe6]
    started_event_id := 11
    previous_started_event_id := 7
    history := some { events := #[
      {
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
      },
      admittedEvent,
      acceptedEvent
    ] }
  }
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some admittedTask))
    else if call == 1 then
      pure (.ok (some completionTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      if (← completedRequests.get).size == 2 then
        settled.resolve (some ())
      pure (.ok {})
  }
  let protocolHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      expect task.messages.isEmpty
        "durable Update protocol shape unexpectedly required task.messages"
      if task.task_token == admittedTask.task_token then
        pure (.ok {
          commands := #[protocolCommand acceptance.id]
          messages := #[acceptance]
        })
      else if task.task_token == completionTask.task_token then
        pure (.ok {
          commands := #[protocolCommand response.id]
          messages := #[response]
        })
      else
        pure (.error "unexpected durable Update Workflow Task")
  }
  let owner ← match ← (runtime service protocolHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"durable-update worker failed to start: {repr error}"
  awaitSignal settled
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"durable-update worker failed: {repr error}"
  awaitSignal activityExited
  let requests ← completedRequests.get
  expectEq requests.size 2
    "durable Update protocol shapes were not both completed"
  expect (requests[0]!.task_token == admittedTask.task_token &&
      requests[0]!.messages.map (·.id) == #[acceptance.id])
    "durable Update admission did not preserve its Acceptance"
  expect (requests[1]!.task_token == completionTask.task_token &&
      requests[1]!.messages.map (·.id) == #[response.id])
    "accepted Update completion did not preserve its Response"
  let commandMessageIds := requests.map fun request =>
    request.commands.map fun command =>
      match command.attributes with
      | some (.protocol_message_command_attributes attributes) =>
          attributes.message_id
      | _ => ""
  expectEq commandMessageIds #[#[acceptance.id], #[response.id]]
    "durable Update protocol shapes changed command correlation"

private def testAdditionalActivityTypeDispatch : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerTypes ← IO.mkRef (#[] : Array String)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0x71, 0x00, 0xff, 0x72]
    workflow_type := some { name := reportWorkflowType }
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let admittedHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    supportedWorkflowTypes :=
      some #[exampleWorkflowType,
        reportWorkflowType]
    activity := fun context => do
      handlerTypes.modify
        (·.push (context.task.workflow_type.map (·.name) |>.getD ""))
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service admittedHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"additional activity admission failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"additional activity admission failed: {repr error}"
  awaitSignal workflowExited
  expectEq (← handlerTypes.get) #[reportWorkflowType]
    "admitted Report activity did not reach the activity handler exactly once"
  let requests ← completedRequests.get
  expectEq requests.size 1
    "admitted Report activity was not completed exactly once"
  expect (requests[0]!.task_token == exact.task_token)
    "admitted Report activity completion changed the opaque task token"

private def testUnsupportedWorkflowTypesSettleExactTokens : IO Unit := do
  do
    let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
    let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
    let activityCalls ← IO.mkRef (0 : Nat)
    let workflowCalls ← IO.mkRef (0 : Nat)
    let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
    let completed : IO.Promise (Option Unit) ← IO.Promise.new
    let handlerCalls ← IO.mkRef (0 : Nat)
    let failedRequests ← IO.mkRef
      (#[] : Array
        _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
    let completedRequests ← IO.mkRef
      (#[] : Array
        _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
    let bad := {
      workflowTask with
      task_token := ByteArray.mk #[0x81, 0x00, 0xff, 0x82]
      workflow_type := some { name := "UnknownWorkflow" }
    }
    let good := {
      workflowTask with
      task_token := ByteArray.mk #[0x83, 0x00, 0xff, 0x84]
    }
    let pollWorkflow := fun cancellation _ => do
      let call ← workflowCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal activityEntered
        pure (.ok (some bad))
      else if call == 1 then
        pure (.ok (some good))
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    let base := baseService pollWorkflow
      (blockingActivityPoll activityEntered activityExited activityCalls)
    let service : Service := {
      base with
      failWorkflowTask := fun request => do
        failedRequests.modify (·.push request)
        pure (.ok ())
      completeWorkflowTask := fun request => do
        completedRequests.modify (·.push request)
        completed.resolve (some ())
        pure (.ok {})
    }
    let countingHandlers : Temporal.Worker.Runtime.Handlers := {
      handlers with
      workflow := fun _ => do
        handlerCalls.modify (· + 1)
        pure (.ok { commands := #[completeCommand] })
    }
    let owner ← match ← (runtime service countingHandlers).start with
      | .ok owner => pure owner
      | .error error =>
          fail s!"unsupported workflow worker start failed: {repr error}"
    awaitSignal completed
    awaitSignal workflowRepoll
    expectEq (← activityCalls.get) 1
      "unsupported workflow type released or duplicated the activity poll owner"
    match ← owner.close with
    | .ok () => pure ()
    | .error error =>
        fail s!"a settled unsupported workflow type killed the worker: {repr error}"
    awaitSignal activityExited
    expectEq (← handlerCalls.get) 1
      "unsupported workflow admission did not isolate the valid successor"
    let requests ← failedRequests.get
    expectEq requests.size 1
      "unsupported workflow type did not settle its token exactly once"
    expect (requests[0]!.task_token == bad.task_token)
      "unsupported workflow failure changed the opaque task token"
    expectEq requests[0]!.cause.toInt32
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
      "unsupported workflow type changed its generic Temporal failure cause"
    let completions ← completedRequests.get
    expectEq completions.size 1
      "the valid task after unsupported work was not completed exactly once"
    expect (completions[0]!.task_token == good.task_token)
      "the valid task after unsupported work changed its opaque task token"
  do
    let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
    let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
    let workflowCalls ← IO.mkRef (0 : Nat)
    let delivered ← IO.mkRef false
    let handlerCalls ← IO.mkRef (0 : Nat)
    let failedRequests ← IO.mkRef
      (#[] : Array
        _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
    let exact := {
      activityTask with
      task_token := ByteArray.mk #[0x91, 0x00, 0xff, 0x92]
      workflow_type := some { name := "UnknownWorkflow" }
    }
    let pollActivity := fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        awaitSignal workflowEntered
        pure (.ok (some exact))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    let base := baseService
      (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
      pollActivity
    let service : Service := {
      base with
      failActivityTask := fun request => do
        failedRequests.modify (·.push request)
        pure (.ok ())
    }
    let countingHandlers : Temporal.Worker.Runtime.Handlers := {
      handlers with
      activity := fun _ => do
        handlerCalls.modify (· + 1)
        pure (.ok (.completed none))
    }
    let owner ← match ← (runtime service countingHandlers).start with
      | .ok owner => pure owner
      | .error error =>
          fail s!"unsupported activity worker start failed: {repr error}"
    match ← owner.await with
    | .ok () => fail "unsupported activity workflow type reported clean completion"
    | .error error =>
        expectEq error.phase .activityHandler
          "unsupported activity workflow type changed failure classification"
    awaitSignal workflowExited
    expectEq (← handlerCalls.get) 0
      "unsupported activity workflow type reached the activity handler"
    let requests ← failedRequests.get
    expectEq requests.size 1
      "unsupported activity workflow type did not settle its token exactly once"
    expect (requests[0]!.task_token == exact.task_token)
      "unsupported activity failure changed the opaque task token"
    match ← owner.close with
    | .error _ => pure ()
    | .ok () => fail "unsupported activity close lost the worker failure"

/--
Activity-only worker end-to-end: with no workflow-type admission list
(`supportedWorkflowTypes := none`) the worker is constructible and dispatches
an activity regardless of its scheduling workflow's type.  This test fails if
type gating returns to the ungated path: the delivered task's workflow type
is registered nowhere, so a gate would fail the task instead of completing it.
-/
private def testActivityOnlyWorkerDispatchesUngatedActivities : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerTypes ← IO.mkRef (#[] : Array String)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
    workflow_type := some { name := "ForeignSdkWorkflow" }
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let activityOnlyHandlers : Temporal.Worker.Runtime.Handlers := {
    supportedWorkflowTypes := none
    workflow := fun _ =>
      pure (.error "an activity-only worker executed a workflow task")
    activity := fun context => do
      handlerTypes.modify
        (·.push (context.task.workflow_type.map (·.name) |>.getD ""))
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service activityOnlyHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"activity-only worker start failed: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"activity-only worker failed: {repr error}"
  awaitSignal workflowExited
  expectEq (← handlerTypes.get) #["ForeignSdkWorkflow"]
    "the ungated activity did not reach the handler exactly once"
  expectEq (← failedRequests.get).size 0
    "an ungated activity was failed instead of executed"
  let requests ← completedRequests.get
  expectEq requests.size 1
    "the ungated activity was not completed exactly once"
  expect (requests[0]!.task_token == exact.task_token)
    "the ungated activity completion changed the opaque task token"

private def testInvalidWorkflowTypeAdmissionsFailBeforePolling : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.error cancelled))
    (fun _ _ => do
      activityPolls.modify (· + 1)
      pure (.error cancelled))
  let invalidAdmissions : Array (Array String) := #[
    #[],
    #[""],
    #[" \t"],
    #[exampleWorkflowType,
      exampleWorkflowType]
  ]
  for admission in invalidAdmissions do
    let invalidHandlers : Temporal.Worker.Runtime.Handlers := {
      handlers with supportedWorkflowTypes := some admission
    }
    match ← (runtime service invalidHandlers).start with
    | .error error =>
        expectEq error.phase .configuration
          "invalid workflow admission changed failure classification"
    | .ok owner =>
        owner.requestClose
        discard <| owner.close
        fail s!"invalid workflow admission reached worker startup: {repr admission}"
  expectEq (← workflowPolls.get) 0
    "invalid workflow admission reached workflow polling"
  expectEq (← activityPolls.get) 0
    "invalid workflow admission reached activity polling"

private def testCloseCancelsAndJoinsBothExactPolls : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let activityCalls ← IO.mkRef (0 : Nat)
  let service := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let owner ← match ← (runtime service).start with
    | .ok owner => pure owner
    | .error error => fail s!"worker start failed: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      owner.requestClose
      discard <| owner.close
      fail s!"worker poll readiness failed: {repr error}"
  -- Readiness proves that each poller reached the instruction immediately
  -- before its first call.  The callee-owned promises below are the stronger
  -- dispatch acknowledgement; observe them before inspecting callee state.
  awaitSignal workflowEntered
  awaitSignal activityEntered
  expectEq (← workflowCalls.get) 1
    "workflow readiness returned before first Poll dispatch"
  expectEq (← activityCalls.get) 1
    "activity readiness returned before first Poll dispatch"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"worker close failed: {repr error}"
  awaitSignal workflowExited
  awaitSignal activityExited
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"repeated worker close failed: {repr error}"
  expectEq (← workflowCalls.get) 1
    "workflow close repolled after shutdown"
  expectEq (← activityCalls.get) 1
    "activity close repolled after shutdown"

private def testRejectedClaimDrainsPublishedOwner : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let taskSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0xe1, 0x00, 0xff, 0x00, 0xe2]
    activity_id := "rejected-claim-owner"
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "activity interruption omitted its exact workflow resource ID"
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnActivity := fun action =>
      IO.asTask (do
        -- The rejected claim stops bodies before interrupting the Workflow poll.
        -- Run this published owner only once shutdown has won the race.
        awaitSignal workflowExited
        let result ← action
        taskSettled.resolve (some ())
        pure result) Task.Priority.dedicated
    auditActivitySupervisorSuccessor := fun previous candidate =>
      !(previous.pendingSequences.any fun sequence =>
        candidate.claimedSequences.contains sequence &&
          !previous.claimedSequences.contains sequence)
  }
  let some supplier ← Temporal.Worker.SlotSupplier.fixed 1
    | fail "fixed supplier rejected capacity one"
  let owner ← match ← (runtime service testHandlers effects 1
      (activitySlotSupplier := some supplier)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"rejected-claim worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "rejected activity claim reported clean completion"
  | .error error =>
      expectEq error.phase .supervisor
        "rejected activity claim changed supervisor classification"
      expect (error.detail.contains "activity reaper claim")
        "rejected activity claim lost its exact transition context"
  awaitSignal workflowExited
  expect (← taskSettled.isResolved) "rejected claim did not join the published owner"
  let some replacement ← supplier.tryReserve {
      kind := .activity, taskQueue := "queue-1", workerIdentity := "worker-1"
    } | fail "quarantined owner leaked the supplier permit"
  discard <| replacement.release
  expectEq (← handlerCalls.get) 0 "rejected claim dispatched an Activity after shutdown"
  let quarantined ← owner.activitySupervisorSnapshot
  expect quarantined.valid
    "rejected activity claim damaged the last proof-bearing state"
  expectEq quarantined.nextSequence 2
    "rejected activity claim regressed or reused its sequence"
  expectEq quarantined.owned 1
    "rejected activity claim lost its quarantined capacity owner"
  expectEq quarantined.activeSequences [1]
    "rejected activity claim lost its active owner"
  expectEq quarantined.reservedSequences []
    "rejected activity claim moved its published owner back to reserved custody"
  expectEq quarantined.pendingSequences [1]
    "rejected activity claim moved or dropped its concrete pending slot"
  expectEq quarantined.claimedSequences []
    "rejected activity claim published an uncertified claimed slot"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "rejected activity claim did not settle its transferred token exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "rejected activity claim changed the transferred token"
  let some failure := failures[0]!.failure
    | fail "rejected activity claim omitted its local-interruption failure"
  expectWorkerShutdownFailure failure "rejected activity claim interruption"
  match ← owner.close with
  | .error error =>
      expectEq error.phase .supervisor
        "rejected activity claim close lost the original failure"
  | .ok () => fail "rejected-claim worker close reported success"

private def testHistoryAndImmutableReplyRetry : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let pollAfterReply : IO.Promise (Option Unit) ← IO.Promise.new
  let completionAck : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let historyCalls ← IO.mkRef (0 : Nat)
  let completionRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let sleeps ← IO.mkRef (0 : Nat)
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      pure (.ok (some (workflowTask (ByteArray.mk #[9]))))
    else
      pollAfterReply.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    getHistoryPage := fun _ request => do
      historyCalls.modify (· + 1)
      expect (request.next_page_token == ByteArray.mk #[9])
        "history continuation changed its token"
      pure (.ok {
        history := some { events := #[{
          event_id := 2
          event_type := Temporal.Proto.eventWorkflowTaskScheduled
        }] }
      })
    completeWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "workflow completion omitted its exact workflow resource ID"
      completionRequests.modify (·.push request)
      if (← completionRequests.get).size == 1 then
        pure (.error unavailable)
      else
        completionAck.resolve (some ())
        pure (.ok {})
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      handlerCalls.modify (· + 1)
      expectEq (task.history.map (·.events.size)) (some 2)
        "handler received partial paginated history"
      pure (.ok { commands := #[completeCommand] })
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let owner ← match ← (runtime service testHandlers effects).start with
    | .ok owner => pure owner
    | .error error => fail s!"retry worker start failed: {repr error}"
  awaitSignal completionAck
  awaitSignal pollAfterReply
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"retry worker close failed: {repr error}"
  expectEq (← handlerCalls.get) 1
    "response retry reran the workflow body"
  expectEq (← historyCalls.get) 1
    "history continuation was not fetched exactly once"
  expectEq (← sleeps.get) 1
    "immutable response was not retried exactly once"
  let requests ← completionRequests.get
  expectEq requests.size 2
    "workflow completion retry count changed"
  expect ((← encodedWorkflowCompletion requests[0]!) ==
    (← encodedWorkflowCompletion requests[1]!))
    "workflow completion retry mutated the terminal response"

private def testPaginatedCompletionRestartsFrozenPages : IO Unit := do
  let commands := #[
    markerCommand (String.ofList (List.replicate 220 'a')),
    markerCommand (String.ofList (List.replicate 220 'b')),
    markerCommand (String.ofList (List.replicate 220 'c'))
  ]
  let expectedRequest :=
    expectedWorkflowCompletionRequest commands true
  let (maximumRequestBytes, pages) ← paginationFixture expectedRequest 3
  let bufferLost ← workflowTaskCompletionBufferLost
  let delivered ← IO.mkRef false
  let lost ← IO.mkRef false
  let handlerCalls ← IO.mkRef 0
  let sleeps ← IO.mkRef 0
  let failures ← IO.mkRef 0
  let completionAck : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let service := baseService
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some workflowTask))
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only pagination worker polled Activities")
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      if request.page_number == 1 && !(← lost.get) then
        lost.set true
        pure (.error bufferLost)
      else if request.intermediate_page then
        pure (.ok {})
      else
        completionAck.resolve (some ())
        pure (.ok {})
    failWorkflowTask := fun _ => do
      failures.modify (· + 1)
      pure (.ok ())
  }
  let pagedHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok {
        commands
        forceCreateNewWorkflowTask := true
      })
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let worker := runtime service pagedHandlers effects
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"paginated Workflow worker failed to start: {repr error}"
  awaitSignal completionAck
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"paginated Workflow worker failed to close: {repr error}"
  expectEq (← handlerCalls.get) 1
    "completion buffer-loss restart reran the Workflow handler"
  expectEq (← sleeps.get) 1
    "completion buffer loss did not use exactly one restart delay"
  expectEq (← failures.get) 0
    "successful completion pagination failed the Workflow Task"
  let observed ← encodedWorkflowCompletions (← completionRequests.get)
  let expected ← encodedWorkflowCompletions
    (pages.extract 0 2 ++ pages)
  expect (observed == expected)
    "completion buffer loss did not restart the exact frozen page sequence"
  expect (pages.drop 1 |>.all fun page =>
      page.task_token == pages[0]!.task_token)
    "pagination fixture changed the opaque Workflow Task token"
  expect (pages[0]!.intermediate_page &&
      !pages.back!.intermediate_page &&
      pages.back!.force_create_new_workflow_task &&
      pages.back!.sdk_metadata.isSome)
    "paginated completion changed its intermediate/final field boundary"

private def testExhaustedBufferLossSettlesOriginalLease : IO Unit := do
  let commands := #[
    markerCommand (String.ofList (List.replicate 220 'l')),
    markerCommand (String.ofList (List.replicate 220 'm')),
    markerCommand (String.ofList (List.replicate 220 'n'))
  ]
  let expectedRequest := expectedWorkflowCompletionRequest commands
  let (maximumRequestBytes, pages) ← paginationFixture expectedRequest 3
  let bufferLost ← workflowTaskCompletionBufferLost
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef 0
  let sleeps ← IO.mkRef 0
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let service := baseService
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some workflowTask))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only buffer-loss worker polled Activities")
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      if request.page_number == 1 then
        pure (.error bufferLost)
      else
        pure (.ok {})
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let pagedHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands })
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let worker := runtime service pagedHandlers effects
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"buffer-loss exhaustion worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "buffer-loss exhaustion reported clean completion"
  | .error error =>
      expectEq error.phase .workflowResponse
        "buffer-loss exhaustion changed its failure phase"
      expectEq (error.peerStatus?.map (·.code)) (some .aborted)
        "buffer-loss exhaustion lost its canonical peer status"
  expectEq (← handlerCalls.get) 1
    "buffer-loss exhaustion reran the Workflow handler"
  expectEq (← sleeps.get) 2
    "buffer-loss exhaustion changed its bounded restart count"
  let observed ← encodedWorkflowCompletions (← completionRequests.get)
  let epoch ← encodedWorkflowCompletions (pages.extract 0 2)
  expect (observed == epoch ++ epoch ++ epoch)
    "buffer-loss exhaustion changed its exact page-zero restart epochs"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "buffer-loss exhaustion did not settle the original task exactly once"
  expect (failures[0]!.task_token == workflowTask.task_token)
    "buffer-loss exhaustion changed the original Workflow Task token"
  let some failure := failures[0]!.failure
    | fail "buffer-loss exhaustion omitted its settlement diagnostic"
  expect (failure.«message».contains "buffer-loss restart budget")
    "buffer-loss exhaustion lost its bounded settlement diagnostic"
  match ← owner.close with
  | .ok () => fail "close lost the buffer-loss exhaustion failure"
  | .error error =>
      expectEq error.phase .workflowResponse
        "close changed the buffer-loss exhaustion failure"

private def testPaginationRetainsEagerReservationAcrossRestart : IO Unit := do
  let eagerId := "paginated-eager"
  let commands := #[
    eagerActivityCommandFor eagerId,
    markerCommand (String.ofList (List.replicate 220 'd')),
    markerCommand (String.ofList (List.replicate 220 'e'))
  ]
  let expectedRequest := expectedWorkflowCompletionRequest commands
  let (maximumRequestBytes, pages) ← paginationFixture expectedRequest 3
  let eagerWasBuffered := pages.extract 0 (pages.size - 1) |>.any fun page =>
    page.commands.any fun command =>
      match command.attributes with
      | some (.schedule_activity_task_command_attributes attributes) =>
          attributes.activity_id == eagerId &&
            attributes.request_eager_execution
      | _ => false
  expect eagerWasBuffered
    "eager pagination fixture did not place its reservation on an intermediate page"
  let bufferLost ← workflowTaskCompletionBufferLost
  let returned := {
    activityTask with
    task_token := ByteArray.mk #[0x81, 0x00, 0xfb, 0x82]
    activity_id := eagerId
  }
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let bufferLossEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowBufferLoss : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowDelivered ← IO.mkRef false
  let activityPollCalls ← IO.mkRef 0
  let workflowHandlerCalls ← IO.mkRef 0
  let activityHandlerCalls ← IO.mkRef 0
  let lost ← IO.mkRef false
  let activityFailures ← IO.mkRef 0
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      awaitSignal activityPollEntered
      pure (.ok (some workflowTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      if request.page_number == 1 && !(← lost.get) then
        bufferLossEntered.resolve (some ())
        awaitSignal allowBufferLoss
        lost.set true
        pure (.error bufferLost)
      else if request.intermediate_page then
        pure (.ok {})
      else
        pure (.ok { activity_tasks := #[returned] })
    completeActivityTask := fun request => do
      expect (request.task_token == returned.task_token)
        "paginated eager execution changed its returned Activity token"
      activityCompleted.resolve (some ())
      pure (.ok ())
    failActivityTask := fun _ => do
      activityFailures.modify (· + 1)
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => do
      workflowHandlerCalls.modify (· + 1)
      pure (.ok { commands })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => pure ()
  }
  let worker := runtime service eagerHandlers effects 2
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"paginated eager worker failed to start: {repr error}"
  awaitSignal bufferLossEntered
  let buffered ← owner.activitySupervisorSnapshot
  expect buffered.valid
    "paginated eager reservation violated the Activity ownership invariant"
  expectEq buffered.owned 2
    "paginated eager reservation did not remain owned across pages"
  expectEq buffered.reservedSequences.length 2
    "paginated eager reservation escaped private custody before the final page"
  expectEq (← workflowHandlerCalls.get) 1
    "paginated eager preparation reran the Workflow handler"
  expectEq (← activityHandlerCalls.get) 0
    "paginated eager Activity executed before the final response"
  allowBufferLoss.resolve (some ())
  awaitSignal activityCompleted
  awaitSignal workflowRepoll
  expectEq (← workflowHandlerCalls.get) 1
    "buffer-loss restart reran paginated eager preparation"
  let afterActivity ← waitForActivityOwnership owner 1
  expect afterActivity.valid
    "paginated eager execution damaged Activity ownership"
  expectEq (← activityHandlerCalls.get) 1
    "paginated eager Activity did not execute exactly once"
  expectEq (← activityFailures.get) 0
    "paginated eager Activity was defensively failed"
  let observed ← encodedWorkflowCompletions (← completionRequests.get)
  let expected ← encodedWorkflowCompletions
    (pages.extract 0 2 ++ pages)
  expect (observed == expected)
    "paginated eager restart changed the frozen completion pages"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"paginated eager worker failed to close: {repr error}"
  awaitSignal activityPollExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "paginated eager close violated the Activity ownership invariant"
  expectEq closed.owned 0
    "paginated eager close retained Activity ownership"

private def testCompletionPlanningFailureFailsExactLeaseAndContinues :
    IO Unit := do
  let eagerId := "planning-failure-eager"
  let huge := markerCommand (String.ofList (List.replicate 2000 'z'))
  let badCommands := #[eagerActivityCommandFor eagerId, huge]
  let badRequest := expectedWorkflowCompletionRequest badCommands
  let emptyFinal := { badRequest with commands := #[], page_number := 1 }
  let emptyIntermediate : WorkflowCompletionRequest := {
    task_token := badRequest.task_token
    identity := badRequest.identity
    «namespace» := badRequest.«namespace»
    resource_id := badRequest.resource_id
    worker_instance_key := badRequest.worker_instance_key
    intermediate_page := true
  }
  let eagerIntermediate := {
    emptyIntermediate with commands := #[badCommands[0]!]
  }
  let maximumRequestBytes := max
    (← encodedWorkflowCompletion emptyFinal).size
    (← encodedWorkflowCompletion eagerIntermediate).size
  match Temporal.Worker.WorkflowTaskCompletion.plan true
      maximumRequestBytes 0 badRequest with
  | .error (.commandTooLarge 1) => pure ()
  | .error error =>
      fail s!"planning-failure fixture changed its error: {repr error}"
  | .ok _ => fail "planning-failure fixture unexpectedly fit"
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x61, 0x00, 0xfe, 0x62]
  }
  let workflowPolls ← IO.mkRef 0
  let handlerCalls ← IO.mkRef 0
  let activityHandlerCalls ← IO.mkRef 0
  let activityFailures ← IO.mkRef 0
  let activityPollCalls ← IO.mkRef 0
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let goodCompletion : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let service := baseService
    (fun cancellation _ => do
      let call ← workflowPolls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        awaitSignal activityPollEntered
        pure (.ok (some workflowTask))
      else if call == 1 then
        pure (.ok (some good))
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      goodCompletion.resolve (some ())
      pure (.ok {})
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
    failActivityTask := fun _ => do
      activityFailures.modify (· + 1)
      pure (.ok ())
  }
  let planningHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      handlerCalls.modify (· + 1)
      if task.task_token == workflowTask.task_token then
        pure (.ok { commands := badCommands })
      else
        pure (.ok { commands := #[] })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let worker := runtime service planningHandlers {} 2
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"planning-failure Workflow worker failed to start: {repr error}"
  awaitSignal goodCompletion
  awaitSignal workflowRepoll
  expectEq (← handlerCalls.get) 2
    "planning failure reran or blocked a Workflow handler"
  let afterPlanningFailure ← waitForActivityOwnership owner 1
  expect afterPlanningFailure.valid
    "planning failure cleanup damaged Activity ownership"
  expectEq afterPlanningFailure.reservedSequences.length 1
    "planning failure retained its private eager reservation"
  expectEq (← activityHandlerCalls.get) 0
    "planning failure executed an unreturned eager Activity"
  expectEq (← activityFailures.get) 0
    "planning failure fabricated an eager Activity token"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "planning failure did not settle the original Workflow Task exactly once"
  expect (failures[0]!.task_token == workflowTask.task_token)
    "planning failure changed the opaque Workflow Task token"
  expectEq failures[0]!.resource_id workflowResourceId
    "planning failure changed the Workflow resource ID"
  expectEq failures[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "planning failure changed its generic Temporal failure cause"
  let some failure := failures[0]!.failure
    | fail "planning failure omitted its bounded diagnostic"
  expect (failure.«message».contains "configured request limits")
    "planning failure lost its bounded request-limit diagnostic"
  let completions ← completionRequests.get
  expectEq completions.size 1
    "planning failure sent a partial page or blocked the valid successor"
  expect (completions[0]!.task_token == good.task_token)
    "the valid successor completion changed its opaque task token"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"settled planning failure killed the worker: {repr error}"
  awaitSignal activityPollExited

private def testEagerSettlementRequiresOriginalToken : IO Unit := do
  let commands := #[
    markerCommand (String.ofList (List.replicate 220 'x')),
    markerCommand (String.ofList (List.replicate 220 'y'))
  ]
  let (limit, _) ← paginationFixture (expectedWorkflowCompletionRequest commands)
  let followup := { workflowTask with task_token := "distinct-followup".toUTF8 }
  let workflowOnly := { handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => pure (.ok { commands }) }
  for legacyQuery in [false, true] do
    let settled ← IO.mkRef (#[] : Array ByteArray)
    let service : Service := {
      baseService (fun _ _ => fail "unexpected Workflow poll")
        (fun _ _ => fail "unexpected Activity poll") with
      namespaceDescription? := some fun _ => pure (.ok {
        identity := "namespace-1"
        workflowTaskCompletionPaginationSupported := true
      })
      completeWorkflowTask := fun request => do
        unless request.intermediate_page do fail "expected an intermediate page"
        pure (.ok { workflow_task := some { followup with
          query := if legacyQuery then some { query_type := "legacy" } else none } })
      respondQueryTaskCompleted := fun request => do
        settled.modify (·.push request.task_token)
        pure (.ok ())
      failWorkflowTask := fun request => do
        settled.modify (·.push request.task_token)
        if request.task_token == workflowTask.task_token then return .error unavailable
        pure (.ok ())
    }
    let worker := runtime service workflowOnly
      (workflowTaskCompletionMaximumRequestBytes := limit)
    let .ok pinned ← worker.pinGeneration service (← IO.mkRef none)
      | fail "could not pin the eager pagination service"
    let .error _ ← pinned.runPinnedWorkflowTask workflowTask
      | fail "settling a distinct follow-up masked failure of the eager token"
    expect ((← settled.get) == #[followup.task_token, workflowTask.task_token])
      "the distinct follow-up did not settle before the original token failed"

private def testIntermediateCompletionResponseContainsTransferredTokens :
    IO Unit := do
  let commands := #[
    markerCommand (String.ofList (List.replicate 220 'x')),
    markerCommand (String.ofList (List.replicate 220 'y'))
  ]
  let expectedRequest := expectedWorkflowCompletionRequest commands
  let (maximumRequestBytes, pages) ← paginationFixture expectedRequest 2
  let followup := {
    workflowTask with
    task_token := ByteArray.mk #[0x71, 0x00, 0xfd, 0x72]
    workflow_execution := some {
      workflow_id := "intermediate-followup"
      run_id := "intermediate-followup-run"
    }
  }
  let returnedActivity := {
    activityTask with
    task_token := ByteArray.mk #[0x73, 0x00, 0xfc, 0x74]
    activity_id := "intermediate-activity"
  }
  let workflowPolls ← IO.mkRef 0
  let handlerCalls ← IO.mkRef 0
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let workflowFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let activityFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let settlementOrder ← IO.mkRef (#[] : Array String)
  let service := baseService
    (fun cancellation _ => do
      let call ← workflowPolls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        pure (.ok (some workflowTask))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only anomaly worker polled Activities")
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      pure (.ok {
        workflow_task := some followup
        activity_tasks := #[returnedActivity]
        reset_history_event_id := 9
      })
    failActivityTask := fun request => do
      settlementOrder.modify (·.push "activity")
      activityFailures.modify (·.push request)
      pure (.ok ())
    failWorkflowTask := fun request => do
      if request.task_token == followup.task_token then
        settlementOrder.modify (·.push "workflow-followup")
      else
        settlementOrder.modify (·.push "workflow-original")
      workflowFailures.modify (·.push request)
      pure (.ok ())
  }
  let anomalyHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands })
  }
  let worker := runtime service anomalyHandlers
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"intermediate-response worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "intermediate response anomaly reported clean completion"
  | .error error =>
      expectEq error.phase .workflowResponse
        "intermediate response anomaly changed its failure phase"
  expectEq (← handlerCalls.get) 1
    "intermediate response anomaly reran the Workflow handler"
  expectEq (← workflowPolls.get) 1
    "intermediate response anomaly polled more Workflow work"
  let completions ← completionRequests.get
  expectEq completions.size 1
    "intermediate response anomaly sent a later completion page"
  expect ((← encodedWorkflowCompletion completions[0]!) ==
      (← encodedWorkflowCompletion pages[0]!))
    "intermediate response anomaly changed the first frozen page"
  let activitySettlements ← activityFailures.get
  expectEq activitySettlements.size 1
    "intermediate response anomaly did not settle its Activity token once"
  expect (activitySettlements[0]!.task_token == returnedActivity.task_token)
    "intermediate response anomaly changed its Activity task token"
  let workflowSettlements ← workflowFailures.get
  expectEq workflowSettlements.size 2
    "intermediate response anomaly did not settle both Workflow tokens once"
  expect (workflowSettlements[0]!.task_token == followup.task_token)
    "intermediate response anomaly changed its follow-up Workflow token"
  expectEq workflowSettlements[0]!.resource_id "intermediate-followup"
    "intermediate response anomaly changed the follow-up resource ID"
  expect (workflowSettlements[1]!.task_token == workflowTask.task_token)
    "intermediate response anomaly changed its original Workflow token"
  expectEq workflowSettlements[1]!.resource_id workflowResourceId
    "intermediate response anomaly changed the original resource ID"
  expectEq (← settlementOrder.get) #[
    "activity", "workflow-followup", "workflow-original"
  ]
    "intermediate response anomaly changed transferred-token containment order"
  match ← owner.close with
  | .ok () => fail "close lost the intermediate response anomaly"
  | .error error =>
      expectEq error.phase .workflowResponse
        "close changed the intermediate response anomaly"

private def testIntermediateCompletionResponseDefersOriginalTokenAlias :
    IO Unit := do
  let commands := #[
    markerCommand (String.ofList (List.replicate 220 'u')),
    markerCommand (String.ofList (List.replicate 220 'v'))
  ]
  let expectedRequest := expectedWorkflowCompletionRequest commands
  let (maximumRequestBytes, pages) ← paginationFixture expectedRequest 2
  let alias := {
    workflowTask with
    task_token := workflowTask.task_token
    workflow_execution := some {
      workflow_id := "untrusted-alias"
      run_id := "untrusted-alias-run"
    }
    query := some { query_type := "fabricated-query" }
  }
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef 0
  let completionRequests ←
    IO.mkRef (#[] : Array WorkflowCompletionRequest)
  let workflowFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let querySettlements ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest)
  let service := baseService
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some workflowTask))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only alias worker polled Activities")
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      pure (.ok { workflow_task := some alias })
    failWorkflowTask := fun request => do
      workflowFailures.modify (·.push request)
      pure (.ok ())
    respondQueryTaskCompleted := fun request => do
      querySettlements.modify (·.push request)
      pure (.ok ())
  }
  let aliasHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands })
  }
  let worker := runtime service aliasHandlers
    (workflowTaskCompletionPaginationSupported := true)
    (workflowTaskCompletionMaximumRequestBytes := maximumRequestBytes)
  let owner ← match ← worker.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"intermediate-alias worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "intermediate token alias reported clean completion"
  | .error error =>
      expectEq error.phase .workflowResponse
        "intermediate token alias changed its failure phase"
  expectEq (← handlerCalls.get) 1
    "intermediate token alias reran the Workflow handler"
  let completions ← completionRequests.get
  expectEq completions.size 1
    "intermediate token alias sent a later completion page"
  expect ((← encodedWorkflowCompletion completions[0]!) ==
      (← encodedWorkflowCompletion pages[0]!))
    "intermediate token alias changed the first frozen page"
  expectEq (← querySettlements.get).size 0
    "intermediate token alias trusted a fabricated query classification"
  let failures ← workflowFailures.get
  expectEq failures.size 1
    "intermediate token alias did not settle the original task exactly once"
  expect (failures[0]!.task_token == workflowTask.task_token)
    "intermediate token alias changed the original Workflow token"
  expectEq failures[0]!.resource_id workflowResourceId
    "intermediate token alias trusted a fabricated Workflow resource ID"
  match ← owner.close with
  | .ok () => fail "close lost the intermediate token-alias anomaly"
  | .error error =>
      expectEq error.phase .workflowResponse
        "close changed the intermediate token-alias anomaly"

private structure TaskLocalWorkflowFailureCase where
  name : String
  badTask : Temporal.WorkerClient.PollWorkflowResponse
  badHandler : Temporal.Worker.Runtime.WorkflowTaskHandler
  expectedHandlerCalls : Nat
  expectedCause : Int32 :=
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
  expectedFailureType : Option String := none
  expectedNonRetryable : Option Bool := none

private def rawQueryResultHandler
    (result : WorkflowQueryResult) :
    Temporal.Worker.Runtime.WorkflowTaskHandler :=
  Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback fun _ =>
    pure (.ok {
      commands := #[]
      queryResults := ({} : Std.HashMap String WorkflowQueryResult)
        |>.insert "query-1" result
    })

private def runLegacyQuerySettlementCase
    (name : String) (token : ByteArray)
    (handlerResult : Except
      Temporal.Worker.Runtime.WorkflowHandlerError
      Temporal.Worker.Runtime.WorkflowReply)
    (expectedType : Int32)
    (expectedPayload : Option ByteArray := none)
    (expectedFailureMessage : Option String := none)
    (expectedCause : Int32 := 0) : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let queryRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest)
  let workflowCompletions ← IO.mkRef (0 : Nat)
  let workflowFailures ← IO.mkRef (0 : Nat)
  let exact := {
    workflowTask with
    task_token := token
    query := some { query_type := "legacy-status" }
    poller_group_id := s!"{name}-poller-group"
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal activityEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    respondQueryTaskCompleted := fun request => do
      queryRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    completeWorkflowTask := fun _ => do
      workflowCompletions.modify (· + 1)
      pure (.ok {})
    failWorkflowTask := fun _ => do
      workflowFailures.modify (· + 1)
      pure (.ok ())
  }
  let queryHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure handlerResult
  }
  let owner ← match ← (runtime service queryHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"{name} legacy-query worker start failed: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"{name} legacy-query worker failed: {repr error}"
  awaitSignal activityExited
  expectEq (← handlerCalls.get) 1
    s!"{name} legacy query crossed the handler boundary more than once"
  expectEq (← workflowCompletions.get) 0
    s!"{name} legacy query used RespondWorkflowTaskCompleted"
  expectEq (← workflowFailures.get) 0
    s!"{name} legacy query used RespondWorkflowTaskFailed"
  let requests ← queryRequests.get
  expectEq requests.size 1
    s!"{name} legacy query was not settled exactly once"
  let request := requests[0]!
  expect (request.task_token == token)
    s!"{name} legacy query changed its opaque task token"
  expectEq request.poller_group_id exact.poller_group_id
    s!"{name} legacy query changed its poller group"
  expectEq request.«namespace» "default"
    s!"{name} legacy query changed its namespace"
  expectEq request.completed_type.toInt32 expectedType
    s!"{name} legacy query changed its result type"
  let payload := request.query_result.bind
    (fun result => result.payloads[0]?) |>.map (·.data)
  expect (payload == expectedPayload)
    s!"{name} legacy query changed its result payload"
  expectEq (request.failure.map (·.«message»)) expectedFailureMessage
    s!"{name} legacy query changed its structured failure"
  expectEq request.cause.toInt32 expectedCause
    s!"{name} legacy query changed its failure cause"

private def testLegacyQuerySettlesThroughDirectRpc : IO Unit := do
  runLegacyQuerySettlementCase "answered"
    (ByteArray.mk #[0xd1, 0x00, 0xff, 0xd2])
    (.ok {
      commands := #[]
      legacyQueryResult := some {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        answer := some { payloads := #[{ data := ByteArray.mk #[0x41] }] }
      }
    })
    Temporal.Proto.queryResultTypeAnswered.toInt32
    (expectedPayload := some (ByteArray.mk #[0x41]))

  runLegacyQuerySettlementCase "failed"
    (ByteArray.mk #[0xd3, 0x00, 0xff, 0xd4])
    (.ok {
      commands := #[]
      legacyQueryResult := some {
        result_type := .QUERY_RESULT_TYPE_FAILED
        error_message := "query failed"
        failure := some { «message» := "query failed" }
      }
    })
    Temporal.Proto.queryResultTypeFailed.toInt32
    (expectedFailureMessage := some "query failed")

  let leakedMessage ← updateRejectionMessage "legacy-request/reject"
    "legacy-request" "legacy-update"
  let isolationFailure :=
    "workflow handler emitted invalid protocol message correlation"
  runLegacyQuerySettlementCase "protocol-output"
    (ByteArray.mk #[0xd5, 0x00, 0xff, 0xd6])
    (.ok {
      commands := #[]
      messages := #[leakedMessage]
      legacyQueryResult := some {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        answer := some { payloads := #[{ data := ByteArray.mk #[0x42] }] }
      }
    })
    Temporal.Proto.queryResultTypeFailed.toInt32
    (expectedFailureMessage := some isolationFailure)
    (expectedCause :=
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32)

  let nondeterminism ← match
      Temporal.Workflow.TaskFailure.nondeterminism
        "legacy query replay was nondeterministic" with
    | .ok failure => pure failure
    | .error error =>
        fail s!"could not construct legacy-query failure: {repr error}"
  runLegacyQuerySettlementCase "engine-error"
    (ByteArray.mk #[0xd7, 0x00, 0xff, 0xd8])
    (.error (.taskFailure nondeterminism))
    Temporal.Proto.queryResultTypeFailed.toInt32
    (expectedFailureMessage :=
      some "legacy query replay was nondeterministic")
    (expectedCause :=
      Temporal.Proto.workflowTaskFailedCauseNonDeterministic.toInt32)

private def assertTaskLocalWorkflowFailureContinues
    (scenario : TaskLocalWorkflowFailureCase) : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0xb0, 0x00, 0xff, 0xb1]
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some scenario.badTask))
    else if call == 1 then
      pure (.ok (some good))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let scenarioHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun task => do
      handlerCalls.modify (· + 1)
      if task.task_token == scenario.badTask.task_token then
        scenario.badHandler.handle task
      else
        pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service scenarioHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"{scenario.name} worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  expectEq (← workflowCalls.get) 3
    s!"{scenario.name} did not continue through the valid successor"
  expectEq (← activityCalls.get) 1
    s!"{scenario.name} released or duplicated the activity poll owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"settled {scenario.name} killed the worker: {repr error}"
  awaitSignal activityExited
  expectEq (← handlerCalls.get) scenario.expectedHandlerCalls
    s!"{scenario.name} crossed the wrong workflow-handler boundary"
  let failures ← failedRequests.get
  expectEq failures.size 1
    s!"{scenario.name} did not fail exactly one Workflow Task"
  expect (failures[0]!.task_token == scenario.badTask.task_token)
    s!"{scenario.name} changed the failed task's opaque token"
  expectEq failures[0]!.cause.toInt32 scenario.expectedCause
    s!"{scenario.name} changed its Temporal failure cause"
  expectEq (failures[0]!.failure.bind fun failure =>
      applicationInfo? failure |>.map (·.«type»))
    scenario.expectedFailureType
    s!"{scenario.name} changed its structured failure type"
  expectEq (failures[0]!.failure.bind fun failure =>
      applicationInfo? failure |>.map (·.non_retryable))
    scenario.expectedNonRetryable
    s!"{scenario.name} changed its structured retry policy"
  let completions ← completedRequests.get
  expectEq completions.size 1
    s!"the valid task after {scenario.name} was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    s!"the valid task after {scenario.name} changed its opaque token"

private def testWorkflowTaskLocalValidationFailuresContinue : IO Unit := do
  let nondeterminism ← match
      Temporal.Workflow.TaskFailure.nondeterminism
        "replayed command does not match History" with
    | .ok failure => pure failure
    | .error error =>
        fail s!"could not construct a typed nondeterminism failure: {repr error}"
  let acceptance ← updateAcceptanceMessage "correlation-request/accept"
    "correlation-request" "correlation-update"
  let rejection ← updateRejectionMessage "rejection-request/reject"
    "rejection-request" "rejection-update"
  let response ← updateResponseMessage "correlation-request/complete"
    "correlation-update"
  let incoming ← updateRequestMessage "incoming-request" "incoming-update"
  let correlationIncoming ← updateRequestMessage
    "correlation-request" "correlation-update"
  let missingInput ← encodedBody "Update request without input" <|
    _root_.temporal.api.update.v1.Request.encode {
      updateRequest "incoming-update" with input := none
    }
  let malformedIncoming : ProtocolMessage := {
    incoming with
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Request"
      value := ByteArray.mk #[0xff, 0xff]
    }
  }
  let malformedAcceptance : ProtocolMessage := {
    acceptance with
    id := "malformed-request/accept"
    body := some {
      type_url := "type.googleapis.com/temporal.api.update.v1.Acceptance"
      value := ByteArray.mk #[0xff, 0xff]
    }
  }
  let invalidKeyedQuery := {
    workflowTask with
    task_token := ByteArray.mk #[0xa2, 0x00, 0xff, 0xa3]
    queries := ({} : Std.HashMap String
      _root_.temporal.api.query.v1.WorkflowQuery)
      |>.insert "" { query_type := "status" }
  }
  let missingQueryResult := {
    workflowTask with
    task_token := ByteArray.mk #[0xa4, 0x00, 0xff, 0xa5]
    queries := ({} : Std.HashMap String
      _root_.temporal.api.query.v1.WorkflowQuery)
      |>.insert "query-1" { query_type := "status" }
  }
  let malformedQueryResult := {
    missingQueryResult with
    task_token := ByteArray.mk #[0xaa, 0x00, 0xff, 0xab]
  }
  let invalidCommand :
      _root_.temporal.api.command.v1.Command := {
    command_type := .«Unknown.Value» 999
  }
  let mismatchedNexusScheduleCommand :
      _root_.temporal.api.command.v1.Command := {
    command_type := Temporal.Proto.commandRequestCancelNexusOperation
    attributes := some (.schedule_nexus_operation_command_attributes {
      endpoint := "billing"
      service := "payments"
      operation := "charge"
    })
  }
  let mismatchedNexusCancelCommand :
      _root_.temporal.api.command.v1.Command := {
    command_type := Temporal.Proto.commandScheduleNexusOperation
    attributes := some (.request_cancel_nexus_operation_command_attributes {
      scheduled_event_id := 5
    })
  }
  let recordedAcceptance : _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 5
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
    attributes := some (.workflow_execution_update_accepted_event_attributes {
      protocol_instance_id := "correlation-update"
      accepted_request_message_id := "correlation-request"
      accepted_request_sequencing_event_id := 1
      accepted_request := some (updateRequest "correlation-update")
    })
  }
  let malformedRecordedAcceptance :
      _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 5
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED
    attributes := some (.workflow_execution_update_accepted_event_attributes {
      protocol_instance_id := "correlation-update"
      accepted_request_message_id := "correlation-request"
      accepted_request_sequencing_event_id := 1
    })
  }
  let wronglyLinkedCompletion :
      _root_.temporal.api.history.v1.HistoryEvent := {
    event_id := 6
    event_type := .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED
    attributes := some (.workflow_execution_update_completed_event_attributes {
      «meta» := some { update_id := "correlation-update" }
      accepted_event_id := 4
      outcome := some { value := some (.success {}) }
    })
  }
  let unsupportedSdkMetadata := {
    workflowTask with
    task_token := ByteArray.mk #[0x8c, 0x00, 0xff, 0x8d]
    previous_started_event_id := 3
    started_event_id := 6
    history := some { events := #[
      {
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
        attributes := some (.workflow_execution_started_event_attributes {
          workflow_type := some { name := exampleWorkflowType }
        })
      },
      {
        event_id := 2
        event_type := Temporal.Proto.eventWorkflowTaskScheduled
        attributes := some (.workflow_task_scheduled_event_attributes {})
      },
      {
        event_id := 3
        event_type := Temporal.Proto.eventWorkflowTaskStarted
        attributes := some (.workflow_task_started_event_attributes {
          scheduled_event_id := 2
        })
      },
      {
        event_id := 4
        event_type := Temporal.Proto.eventWorkflowTaskCompleted
        attributes := some (.workflow_task_completed_event_attributes {
          scheduled_event_id := 2
          started_event_id := 3
          sdk_metadata := some { core_used_flags := #[99] }
        })
      },
      {
        event_id := 5
        event_type := Temporal.Proto.eventWorkflowTaskScheduled
        attributes := some (.workflow_task_scheduled_event_attributes {})
      },
      {
        event_id := 6
        event_type := Temporal.Proto.eventWorkflowTaskStarted
        attributes := some (.workflow_task_started_event_attributes {
          scheduled_event_id := 5
        })
      }
    ] }
  }
  let scenarios : Array TaskLocalWorkflowFailureCase := #[
    {
      name := "unsupported inbound Workflow SDK metadata"
      badTask := unsupportedSdkMetadata
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => fail "unsupported SDK metadata reached the raw handler"
      expectedHandlerCalls := 1
      expectedFailureType := some "UnsupportedWorkflowFeatureError"
      expectedNonRetryable := some true
    },
    {
      name := "Update request without admission response"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x90, 0x00, 0xff, 0x91]
        messages := #[incoming]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[] })
      expectedHandlerCalls := 2
    },
    {
      -- Invalid wire fails payload traversal before the handler. A valid
      -- protobuf missing its Update input still reaches protocol validation.
      name := "malformed inbound Update wire"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x92, 0x00, 0xff, 0x93]
        messages := #[malformedIncoming]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => fail "malformed Update wire reached the raw handler"
      expectedHandlerCalls := 1
      expectedCause := (.WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE :
        _root_.temporal.api.enums.v1.WorkflowTaskFailedCause).toInt32
    },
    {
      name := "inbound Update request without input"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x92, 0x01, 0xff, 0x93]
        messages := #[{
          incoming with body := some { incoming.bodyD with value := missingInput }
        }]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[] })
      expectedHandlerCalls := 2
    },
    {
      name := "Update admission response correlation mismatch"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x94, 0x00, 0xff, 0x95]
        messages := #[incoming]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand acceptance.id]
          messages := #[acceptance]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "Update lifecycle without an inbound request"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x96, 0x00, 0xff, 0x97]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[
            protocolCommand acceptance.id,
            protocolCommand response.id
          ]
          messages := #[acceptance, response]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "Update completion command before acceptance"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x98, 0x00, 0xff, 0x99]
        messages := #[correlationIncoming]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[
            protocolCommand response.id,
            protocolCommand acceptance.id
          ]
          messages := #[acceptance, response]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "Update completion with wrong accepted Event ID"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x9a, 0x00, 0xff, 0x9b]
        previous_started_event_id := 3
        started_event_id := 7
        history := some { events := #[
          {
            event_id := 1
            event_type := Temporal.Proto.eventWorkflowExecutionStarted
          },
          recordedAcceptance,
          wronglyLinkedCompletion
        ] }
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[] })
      expectedHandlerCalls := 2
    },
    {
      name := "Update completion after malformed recorded acceptance"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0x9c, 0x00, 0xff, 0x9d]
        previous_started_event_id := 3
        started_event_id := 7
        history := some { events := #[
          {
            event_id := 1
            event_type := Temporal.Proto.eventWorkflowExecutionStarted
          },
          malformedRecordedAcceptance
        ] }
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand response.id]
          messages := #[response]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "orphaned protocol command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa0, 0x00, 0xff, 0xa1]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand acceptance.id]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "acceptance without protocol command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa2, 0x00, 0xff, 0xa3]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[]
          messages := #[acceptance]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "completion without protocol command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa4, 0x00, 0xff, 0xa5]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[]
          messages := #[response]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "completion without recorded acceptance"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa5, 0x00, 0xff, 0xa6]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand response.id]
          messages := #[response]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "rejection with protocol command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa6, 0x00, 0xff, 0xa7]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand rejection.id]
          messages := #[rejection]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "duplicate protocol message ID"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa8, 0x00, 0xff, 0xa9]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[]
          messages := #[rejection, rejection]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "duplicate protocol command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xaa, 0x00, 0xff, 0xab]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[
            protocolCommand acceptance.id,
            protocolCommand acceptance.id
          ]
          messages := #[acceptance]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "malformed protocol message body"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xac, 0x00, 0xff, 0xad]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[protocolCommand malformedAcceptance.id]
          messages := #[malformedAcceptance]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "invalid keyed-query work"
      badTask := invalidKeyedQuery
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[completeCommand] })
      expectedHandlerCalls := 1
    },
    {
      name := "missing keyed-query result"
      badTask := missingQueryResult
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[] })
      expectedHandlerCalls := 2
    },
    {
      name := "unspecified keyed-query result type"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_UNSPECIFIED
        answer := some { payloads := #[] }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "unknown keyed-query result type"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .«Unknown.Value» 99
        failure := some { «message» := "unknown result type" }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "answered keyed query without an answer"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
      }
      expectedHandlerCalls := 2
    },
    {
      name := "answered keyed query with the failure arm"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        failure := some { «message» := "wrong arm" }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "answered keyed query with both arms"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        answer := some { payloads := #[] }
        failure := some { «message» := "extra arm" }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "answered keyed query with an error message"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        error_message := "incompatible failure text"
        answer := some { payloads := #[] }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "failed keyed query without a failure"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_FAILED
      }
      expectedHandlerCalls := 2
    },
    {
      name := "failed keyed query without an error message"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_FAILED
        failure := some { «message» := "structured failure" }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "failed keyed query with the answer arm"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_FAILED
        answer := some { payloads := #[] }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "failed keyed query with both arms"
      badTask := malformedQueryResult
      badHandler := rawQueryResultHandler {
        result_type := .QUERY_RESULT_TYPE_FAILED
        answer := some { payloads := #[] }
        failure := some { «message» := "expected arm" }
      }
      expectedHandlerCalls := 2
    },
    {
      name := "unsupported workflow command"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa6, 0x00, 0xff, 0xa7]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[invalidCommand] })
      expectedHandlerCalls := 2
    },
    {
      name := "Nexus schedule attributes with cancellation command type"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xb6, 0x00, 0xff, 0xb7]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[mismatchedNexusScheduleCommand] })
      expectedHandlerCalls := 2
    },
    {
      name := "Nexus cancellation attributes with schedule command type"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xb8, 0x00, 0xff, 0xb9]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok { commands := #[mismatchedNexusCancelCommand] })
      expectedHandlerCalls := 2
    },
    {
      name := "unknown outbound Core feature flag"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xae, 0x00, 0xff, 0xaf]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[completeCommand]
          coreUsedFlags := #[99]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "duplicate outbound Core feature flag"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xb2, 0x00, 0xff, 0xb3]
      }
      badHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
        fun _ => pure (.ok {
          commands := #[completeCommand]
          coreUsedFlags := #[2, 2]
        })
      expectedHandlerCalls := 2
    },
    {
      name := "typed workflow nondeterminism"
      badTask := {
        workflowTask with
        task_token := ByteArray.mk #[0xa8, 0x00, 0xff, 0xa9]
      }
      badHandler :=
        Temporal.Worker.Runtime.WorkflowTaskHandler.ofTaskFailureCallback
          fun _ => pure (.error nondeterminism)
      expectedHandlerCalls := 2
      expectedCause :=
        Temporal.Proto.workflowTaskFailedCauseNonDeterministic.toInt32
      expectedFailureType := some Temporal.Failure.nondeterminismFailureType
      expectedNonRetryable := some true
    }
  ]
  for scenario in scenarios do
    assertTaskLocalWorkflowFailureContinues scenario

private def testHandlerFailureFailsLeaseAndContinues : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let bad := {
    workflowTask with
    task_token := ByteArray.mk #[0x21, 0x00, 0xff, 0x22]
  }
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x23, 0x00, 0xff, 0x24]
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some bad))
    else if call == 1 then
      pure (.ok (some good))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "workflow failure omitted its exact workflow resource ID"
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let legacyHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
    fun task =>
      if task.task_token == bad.task_token then
        pure (.error "deterministic replay failed")
      else
        pure (.ok { commands := #[completeCommand] })
  let failingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with workflow := legacyHandler.handle
  }
  let owner ← match ← (runtime service failingHandlers).start with
    | .ok owner => pure owner
    | .error error => fail s!"failure worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  expectEq (← activityCalls.get) 1
    "handler failure released or duplicated the peer activity poll owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"a settled handler failure killed the worker: {repr error}"
  awaitSignal activityExited
  let failures ← failedRequests.get
  expectEq failures.size 1
    "handler failure did not fail its task token exactly once"
  expect (failures[0]!.task_token == bad.task_token)
    "handler failure changed the opaque task token"
  expectEq failures[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "handler failure changed its generic Temporal failure cause"
  expectEq (failures[0]!.failure.map (·.«message»))
    (some "deterministic replay failed")
    "handler failure changed its safe Temporal failure"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the valid task after a handler failure was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    "the valid task after a handler failure changed its opaque task token"

private def testWorkflowFailureSettlementFailureStaysFatal : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let bad := {
    workflowTask with
    task_token := ByteArray.mk #[0x25, 0x00, 0xff, 0x26]
  }
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x27, 0x00, 0xff, 0x28]
  }
  let pollWorkflow := fun _ _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some bad))
    else
      pure (.ok (some good))
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.error (.transport (.rpc
        (Grpc.Status.error .permissionDenied
          "workflow failure settlement denied"))))
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      pure (.ok {})
  }
  let legacyHandler := Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback
    fun _ => do
      handlerCalls.modify (· + 1)
      pure (.error "task-local handler failure")
  let failingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with workflow := legacyHandler.handle
  }
  let owner ← match ← (runtime service failingHandlers).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"workflow-settlement failure worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "a rejected Workflow Task failure settlement was ignored"
  | .error error =>
      expectEq error.phase .workflowResponse
        "a rejected Workflow Task failure changed its fatal phase"
      match error.client with
      | some (.transport (.rpc status _)) =>
          expectEq status.code .permissionDenied
            "a rejected Workflow Task failure lost its transport status"
      | other =>
          fail s!"a rejected Workflow Task failure changed provenance: {repr other}"
  awaitSignal activityExited
  expectEq (← workflowCalls.get) 1
    "a rejected Workflow Task failure allowed a successor poll"
  expectEq (← activityCalls.get) 1
    "a rejected Workflow Task failure duplicated the peer poll owner"
  expectEq (← handlerCalls.get) 1
    "a rejected Workflow Task failure reran the handler"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "a rejected Workflow Task failure was retried or repeated"
  expect (failures[0]!.task_token == bad.task_token)
    "a rejected Workflow Task failure changed its opaque task token"
  expectEq failures[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "a rejected legacy handler failure changed its generic cause"
  expectEq (← completedRequests.get).size 0
    "a successor completed after its failed lease settlement killed the worker"
  match ← owner.close with
  | .error error =>
      expectEq error.phase .workflowResponse
        "close lost the Workflow Task settlement failure"
  | .ok () => fail "a worker with rejected failure settlement closed cleanly"

private def testMissingWorkflowResourceSettlesExactTokens : IO Unit := do
  let workflowCalls ← IO.mkRef (0 : Nat)
  let handlerCalls ← IO.mkRef (0 : Nat)
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let missing := {
    workflowTask with
    task_token := ByteArray.mk #[0x35, 0x00, 0xff]
    workflow_execution := none
  }
  let blank := {
    workflowTask with
    task_token := ByteArray.mk #[0x36, 0x00, 0xfe]
    workflow_execution := some { workflow_id := "" }
  }
  let blankRun := {
    workflowTask with
    task_token := ByteArray.mk #[0x38, 0x00, 0xfc]
    workflow_execution := some { workflow_id := workflowResourceId }
  }
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x37, 0x00, 0xfd]
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      pure (.ok (some missing))
    else if call == 1 then
      pure (.ok (some blank))
    else if call == 2 then
      pure (.ok (some blankRun))
    else if call == 3 then
      pure (.ok (some good))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun _ => do
      completed.resolve (some ())
      pure (.ok {})
  }
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service workflowOnly).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"missing-resource Workflow worker failed to start: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"settled missing Workflow resources killed the worker: {repr error}"
  expectEq (← handlerCalls.get) 1
    "a missing Workflow resource reached the user handler"
  let failures ← failedRequests.get
  expectEq failures.size 3
    "missing Workflow resources were not each settled exactly once"
  expect (failures[0]!.task_token == missing.task_token)
    "missing Workflow execution changed its opaque task token"
  expect (failures[1]!.task_token == blank.task_token)
    "blank Workflow ID changed its opaque task token"
  expect (failures[2]!.task_token == blankRun.task_token)
    "blank Workflow run ID changed its opaque task token"
  expect (failures[0]!.resource_id.isEmpty &&
      failures[1]!.resource_id.isEmpty &&
      failures[2]!.resource_id == workflowResourceId)
    "malformed Workflow identities changed their response resource IDs"

private def testMalformedWorkflowTaskSettlesAndContinues : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let token := ByteArray.mk #[0x00, 0xff, 0x00, 0x31]
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x00, 0xff, 0x00, 0x32]
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some {
        task_token := token
        workflow_execution := some { workflow_id := workflowResourceId }
      }))
    else if call == 1 then
      pure (.ok (some good))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    failWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "malformed workflow settlement omitted its resource ID"
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let owner ← match ← (runtime service).start with
    | .ok owner => pure owner
    | .error error => fail s!"malformed workflow worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  expectEq (← activityCalls.get) 1
    "malformed workflow task released or duplicated the activity poll owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"a settled malformed workflow task killed the worker: {repr error}"
  awaitSignal activityExited
  let requests ← failedRequests.get
  expectEq requests.size 1
    "malformed workflow task was not settled exactly once"
  expect (requests[0]!.task_token == token)
    "malformed workflow settlement changed the opaque task token"
  expectEq requests[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "malformed workflow task changed its generic Temporal failure cause"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the valid task after malformed work was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    "the valid task after malformed work changed its opaque task token"

private def testMalformedActivityTaskSettlesExactToken : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let token := ByteArray.mk #[0x41, 0x00, 0xff, 0x00]
  let malformed := {
    activityTask with
    task_token := token
    activity_type := none
    input := none
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some malformed))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "malformed activity settlement omitted its resource ID"
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let malformedHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service malformedHandlers).start with
    | .ok owner => pure owner
    | .error error => fail s!"malformed activity worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "malformed activity task reported clean completion"
  | .error error =>
      expectEq error.phase .activityPoll
        "malformed activity task changed failure phase"
  awaitSignal workflowExited
  let requests ← failedRequests.get
  expectEq requests.size 1
    "malformed activity task was not settled exactly once"
  expect (requests[0]!.task_token == token)
    "malformed activity settlement changed the opaque task token"
  expectEq (← handlerCalls.get) 0
    "an Activity missing only its activity type reached the user handler"
  match ← owner.close with
  | .error _ => pure ()
  | .ok () => fail "malformed activity owner close lost the failure"

private def testMissingActivityResourceSettlesExactToken : IO Unit := do
  let activityPolls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0x42, 0x00, 0xff, 0x01]
    workflow_execution := none
  }
  let service := baseService
    (fun _ _ => fail "an Activity-only worker polled Workflow Tasks")
    (fun cancellation _ => do
      activityPolls.modify (· + 1)
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    service with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service activityOnly).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"missing-resource Activity worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "missing Activity resource reported clean completion"
  | .error error =>
      expectEq error.phase .activityPoll
        "missing Activity resource changed failure classification"
  expect (decide (1 ≤ (← activityPolls.get)))
    "missing Activity resource never reached polling"
  expectEq (← handlerCalls.get) 0
    "missing Activity resource reached the user handler"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "missing Activity resource was not settled exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "missing Activity resource changed its opaque task token"
  expect failures[0]!.resource_id.isEmpty
    "missing Activity resource fabricated a response resource ID"
  match ← owner.close with
  | .ok () => fail "close lost the missing Activity resource failure"
  | .error _ => pure ()

private def invalidArgumentSettleRejection :
    Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .invalidArgument
    "unable to mark activity as canceled without activity being request canceled first"))

/--
Transport-failure regression guard: a terminal activity respond the frontend
rejects (INVALID_ARGUMENT) must not kill the worker. Java-SDK parity: the
respond error is reported and the task is abandoned to its server-side
timeouts while the worker keeps polling and settling later tasks.
-/
private def testRejectedActivitySettlementIsAbandonedNonfatally : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let deliveredCount ← IO.mkRef (0 : Nat)
  let rejectedSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let laterSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let reports ← IO.mkRef (#[] : Array String)
  let rejected := {
    activityTask with
    task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
    activity_id := "abandoned-settlement"
  }
  let later := {
    activityTask with
    task_token := ByteArray.mk #[0xa3, 0x00, 0xff, 0xa4]
    activity_id := "later-settlement"
  }
  let pollActivity := fun cancellation _ => do
    match ← deliveredCount.modifyGet fun value => (value, value + 1) with
    | 0 =>
        awaitSignal workflowEntered
        pure (.ok (some rejected))
    | 1 =>
        -- The worker only re-polls after the first settle finished; a second
        -- delivered-and-settled task therefore proves the poller survived the
        -- rejected respond.
        awaitSignal rejectedSettled
        pure (.ok (some later))
    | _ =>
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "rejected settlement omitted its exact workflow resource ID"
      failedRequests.modify (·.push request)
      rejectedSettled.resolve (some ())
      pure (.error invalidArgumentSettleRejection)
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      laterSettled.resolve (some ())
      pure (.ok ())
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun context => do
      if context.task.activity_id == "abandoned-settlement" then
        pure (.ok (.failed { «message» := "activity body failed" }))
      else
        pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    reportAbandonedActivitySettlement := fun detail =>
      reports.modify (·.push detail)
  }
  let owner ← match ← (runtime service testHandlers effects).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"rejected-settlement worker start failed: {repr error}"
  awaitSignal rejectedSettled
  awaitSignal laterSettled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"rejected activity settlement killed the worker: {repr error}"
  awaitSignal workflowExited
  let failures ← failedRequests.get
  expectEq failures.size 1
    "the rejected non-retryable settlement was retried or repeated"
  expect (failures[0]!.task_token == rejected.task_token)
    "the rejected settlement changed the opaque task token"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the worker did not settle the later task after abandoning the first"
  expect (completions[0]!.task_token == later.task_token)
    "the later settlement changed the opaque task token"
  let recorded ← reports.get
  expectEq recorded.size 1
    "the abandoned settlement was not reported exactly once"
  expect (recorded[0]!.contains "abandoned-settlement" &&
      recorded[0]!.contains "rejected")
    "the abandonment report lost its exact activity context"

/--
A body may acknowledge its worker-local cancellation, but without a server
cancellation request the runtime must fail the task with Temporal's retryable
`WorkerShutdown` application failure instead of attempting an illegal CANCELED
response.
-/
private def testLocalCancellationUsesFailedSettlement : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let handlerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let canceledRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let reports ← IO.mkRef (#[] : Array String)
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0xb1, 0x00, 0xff, 0xb2]
    activity_id := "abandoned-cancel"
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    cancelActivityTask := fun request => do
      canceledRequests.modify (·.push request)
      pure (.error invalidArgumentSettleRejection)
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun context => do
      handlerEntered.resolve (some ())
      Grpc.Cancellation.wait context.cancellation
      pure (.ok (.canceled none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    reportAbandonedActivitySettlement := fun detail =>
      reports.modify (·.push detail)
  }
  let owner ← match ← (runtime service testHandlers effects).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"rejected-cancel worker start failed: {repr error}"
  -- Close only after the body owns the task, so shutdown interrupts a live
  -- handler and exercises the local-cancellation settlement boundary.
  awaitSignal handlerEntered
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"rejected canceled settlement killed the worker: {repr error}"
  awaitSignal workflowExited
  let cancellations ← canceledRequests.get
  expectEq cancellations.size 0
    "worker-local cancellation attempted an unauthorized CANCELED response"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "worker-local cancellation did not fail its task exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "worker-local cancellation changed the opaque task token"
  let some failure := failures[0]!.failure
    | fail "worker-local cancellation omitted its failure"
  expectWorkerShutdownFailure failure "worker-local cancellation"
  let recorded ← reports.get
  expectEq recorded.size 0
    "a legal local-cancellation failure was falsely reported as abandoned"

private def testHistoryFailureSettlesAndContinues : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let token := ByteArray.mk #[0x51, 0x00, 0xff, 0x52]
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x53, 0x00, 0xff, 0x54]
  }
  let continuation := ByteArray.mk #[0x00, 0x19]
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      awaitSignal activityEntered
      pure (.ok (some {
        (workflowTask continuation) with task_token := token
      }))
    else if call == 1 then
      pure (.ok (some good))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    getHistoryPage := fun _ request => do
      expect (request.next_page_token == continuation)
        "history failure path changed the continuation token"
      pure (.error (.transport (.rpc
        (Grpc.Status.error .permissionDenied "history denied"))))
    failWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "history-failure settlement omitted its workflow resource ID"
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service testHandlers).start with
    | .ok owner => pure owner
    | .error error => fail s!"history failure worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  expectEq (← activityCalls.get) 1
    "history failure released or duplicated the activity poll owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"a settled history failure killed the worker: {repr error}"
  awaitSignal activityExited
  expectEq (← handlerCalls.get) 1
    "partial history reached the handler or blocked the valid successor"
  let requests ← failedRequests.get
  expectEq requests.size 1
    "history failure did not settle its workflow token exactly once"
  expect (requests[0]!.task_token == token)
    "history failure settlement changed the opaque task token"
  expectEq requests[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "history failure changed its generic Temporal failure cause"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the valid task after history failure was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    "the valid task after history failure changed its opaque task token"

private def testCompletionResponseSettlesEveryTransferredToken : IO Unit := do
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let workflowFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let activityFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let settlementOrder ← IO.mkRef (#[] : Array String)
  let followup := {
    workflowTask with
    task_token := ByteArray.mk #[0x38, 0x00, 0xfc]
    workflow_execution := some {
      workflow_id := "returned-followup"
      run_id := "returned-followup-run"
    }
  }
  let firstActivity := {
    activityTask with
    task_token := ByteArray.mk #[0x39, 0x00, 0xfb]
    activity_id := "returned-activity-1"
  }
  let secondActivity := {
    activityTask with
    task_token := ByteArray.mk #[0x3a, 0x00, 0xfa]
    activity_id := "returned-activity-2"
  }
  let service := baseService
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some workflowTask))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let service : Service := {
    service with
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      pure (.ok {
        workflow_task := some followup
        activity_tasks := #[firstActivity, secondActivity]
      })
    failWorkflowTask := fun request => do
      workflowFailures.modify (·.push request)
      settlementOrder.modify (·.push "workflow")
      pure (.ok ())
    failActivityTask := fun request => do
      activityFailures.modify (·.push request)
      settlementOrder.modify (·.push "activity")
      pure (.ok ())
  }
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .workflowOnly
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok { commands := #[completeCommand] })
  }
  let owner ← match ← (runtime service workflowOnly).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"transferred-token worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () =>
      fail "an unexpected returned Workflow Task reported clean completion"
  | .error error =>
      expectEq error.phase .workflowResponse
        "returned Workflow Task changed failure classification"
      expect (error.detail.contains "unexpected follow-up workflow task")
        "returned Workflow Task lost its protocol-failure context"
  expectEq (← handlerCalls.get) 1
    "returned task containment re-entered the Workflow handler"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the original Workflow Task was not completed exactly once"
  expect (completions[0]!.task_token == workflowTask.task_token)
    "the original Workflow completion changed its opaque task token"
  let workflowSettlements ← workflowFailures.get
  expectEq workflowSettlements.size 1
    "the returned Workflow Task was not failed exactly once"
  expect (workflowSettlements[0]!.task_token == followup.task_token)
    "the returned Workflow Task changed its opaque task token"
  expectEq workflowSettlements[0]!.resource_id "returned-followup"
    "the returned Workflow Task changed its resource ID"
  let activitySettlements ← activityFailures.get
  expectEq activitySettlements.size 2
    "returned Activity Tasks were not each failed exactly once"
  expect (activitySettlements.any fun request =>
      request.task_token == firstActivity.task_token)
    "the returned completion lost its first Activity token"
  expect (activitySettlements.any fun request =>
      request.task_token == secondActivity.task_token)
    "the returned completion lost its second Activity token"
  expectEq (← settlementOrder.get) #["activity", "activity", "workflow"]
    "returned completion did not settle Activity tokens before its Workflow token"
  match ← owner.close with
  | .ok () => fail "close lost the returned Workflow Task failure"
  | .error _ => pure ()

private inductive EagerBatchCase where
  | normal
  | released
  | throws
  | duplicateOwner
  | malformed
deriving BEq

private def testEagerActivityBatchRegistration (scenario : EagerBatchCase) : IO Unit := do
  let registry ← Temporal.Worker.WorkerCommands.Registry.create
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let tasks := #["A", "B", "C"].map fun id =>
    let task := { activityTask with activity_id := id, task_token := id.toUTF8 }
    if id == "A" && scenario == .malformed then { task with activity_type := none }
    else task
  let prior ← if scenario == .duplicateOwner then do
      let .ok registration ← registry.register "A".toUTF8 (← Grpc.Cancellation.create)
        | fail "could not register the original owner of A"
      pure (some registration)
    else pure none
  let delivered ← IO.mkRef false
  let releases ← IO.mkRef 0
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "batch" {
    reserve := fun _ _ => fail "unexpected ordinary reservation"
    tryReserve := fun _ => pure (some {})
    markUsed := fun _ info => do
      if info.activityId == "A" then
        delivered.set (← registry.cancel "B".toUTF8)
      if info.activityId == "B" && scenario == .throws then
        fail "the supplier failed to mark B used"
    release := fun _ used => do
      releases.modify (· + 1)
      if scenario == .duplicateOwner && used.isNone then
        delivered.set (← registry.cancel "B".toUTF8)
  }
  let ran ← IO.mkRef (#[] : Array String)
  let replies ← IO.mkRef (#[] : Array (ByteArray × String))
  let service : Service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    completeActivityTask := fun request => do
      replies.modify (·.push (request.task_token, "completed"))
      pure (.ok ())
    cancelActivityTask := fun request => do
      replies.modify (·.push (request.task_token, "canceled"))
      pure (.ok ())
    failActivityTask := fun request => do
      if scenario == .malformed && request.task_token == "A".toUTF8 then
        delivered.set (← registry.cancel "B".toUTF8)
      replies.modify (·.push (request.task_token, "failed"))
      pure (.ok ())
  }
  let batchHandlers := { handlers with
    activity := fun context => do
      ran.modify (·.push context.task.activity_id)
      pure (.ok (.completed none)) }
  -- Run each owner inline to observe the exact order of callbacks and replies.
  let configured := { runtime service batchHandlers {
      spawnActivity := fun action => do pure (Task.pure (.ok (← action)))
    } 3 (activitySlotSupplier := some supplier) with workerCommands := some registry }
  let .ok supervisor ← Temporal.Worker.Runtime.ActivitySupervisor.create configured signals
    | fail "could not create the batch supervisor"
  let .ok prepared ← Temporal.Worker.Runtime.prepareEagerWorkflowCompletion supervisor {
      commands := tasks.map fun task => eagerActivityCommandFor task.activity_id }
    | fail "could not reserve the eager batch"
  expectEq prepared.reservations.size 3 "incomplete eager batch"
  if scenario == .released then
    let some second := prepared.reservations[1]? | fail "missing second reservation"
    expect (← second.slot.supplierLease.release) "could not force a rejected markUsed"
  let result ← Temporal.Worker.Runtime.handleEagerActivityTasks supervisor
    workflowTask.workflow_execution exampleWorkflowType true prepared.reservations tasks
  supervisor.requestClose
  let .ok () ← supervisor.reap | fail "could not drain the eager batch"
  expect (← delivered.get) "A's callback could not cancel B"
  expectEq result.isOk (scenario == .normal || scenario == .malformed)
    "incorrect batch submission result"
  let firstReply := match scenario with
    | .duplicateOwner => #[]
    | .malformed => #[("A".toUTF8, "failed")]
    | _ => #[("A".toUTF8, "completed")]
  let ranA := scenario != .duplicateOwner && scenario != .malformed
  expectEq (← ran.get) (if ranA then #["A", "C"] else #["C"])
    "a rejected or canceled task ran, or a sibling was lost"
  let expected := if scenario == .released || scenario == .throws then "failed" else "canceled"
  expect ((← replies.get) == firstReply ++ #[("B".toUTF8, expected), ("C".toUTF8, "completed")])
    "incorrect eager batch settlement"
  if let some registration := prior then
    expect (← registry.cancel "A".toUTF8) "a rejected registration removed the original owner"
    registration.unregister
  expectEq (← releases.get) 3 "a batch permit was lost or released twice"
  expectEq (← registry.size) 0 "the eager batch leaked a registered token"
  expectEq (← supervisor.snapshot).owned 0 "the eager batch leaked a slot"

private def testEligibleEagerActivitiesExecuteAndReleaseUnusedReservation :
    IO Unit := do
  let workflowDelivered ← IO.mkRef false
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completionEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowCompletion : IO.Promise (Option Unit) ← IO.Promise.new
  let eagerCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let workflowCompletions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let activityCompletions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let activityFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let returned := {
    activityTask with
    task_token := ByteArray.mk #[0x41, 0x00, 0xee]
    workflow_namespace := "default"
    workflow_type := some { name := exampleWorkflowType }
    activity_type := some { name := exampleActivityType }
    activity_id := "eager-first"
    input := none
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      pure (.ok (some workflowTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      workflowCompletions.modify (·.push request)
      completionEntered.resolve (some ())
      awaitSignal allowCompletion
      pure (.ok { activity_tasks := #[returned] })
    completeActivityTask := fun request => do
      activityCompletions.modify (·.push request)
      eagerCompleted.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      activityFailures.modify (·.push request)
      eagerCompleted.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
  let some registry := registry.register?
      exampleActivityType
      (fun input =>
        if input.payloads.isEmpty then
          .ok ()
        else
          .error (.payloadCount "eager input" 0 input.payloads.size))
      (fun value => {
        payloads := #[Temporal.Payloads.stringPayload value]
      })
      (fun _ context _ => do
        activityHandlerCalls.modify (· + 1)
        expect (context.task.task_token == returned.task_token)
          "eager Activity execution changed the returned task token"
        expectEq context.task.activity_id returned.activity_id
          "eager Activity execution changed the returned activity ID"
        let some input := context.task.input
          | fail "eager Activity handler observed absent input after normalization"
        expect input.payloads.isEmpty
          "eager Activity handler observed nonempty canonical zero arguments"
        pure (.ok "empty-eager"))
    | fail "eager Activity registration was rejected"
  let workflowHandler :=
    Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback fun _ =>
      pure (.ok { commands := #[
      eagerActivityCommandFor returned.activity_id,
      eagerActivityCommandFor "eager-unused"
    ] })
  let eagerHandlers := Temporal.Worker.Runtime.Handlers.ofRegistry
    (some #[exampleWorkflowType]) workflowHandler registry
  let owner ← match ← (runtime service eagerHandlers {} 3).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"eligible eager-Activity worker failed to start: {repr error}"
  awaitSignal activityPollEntered
  awaitSignal completionEntered
  let completionRequests ← workflowCompletions.get
  expectEq completionRequests.size 1
    "eligible eager Workflow Task was not completed exactly once"
  let request := completionRequests[0]!
  expectEq request.commands.size 2
    "eligible eager Workflow completion changed its command count"
  for command in request.commands do
    match command.attributes with
    | some (.schedule_activity_task_command_attributes attributes) =>
        expect attributes.request_eager_execution
          "eligible same-queue Activity lost eager execution"
    | _ => fail "eligible eager Workflow completion changed its command shape"
  let reserved ← owner.activitySupervisorSnapshot
  expect reserved.valid
    "eager reservation violated the Activity supervisor invariant"
  expectEq reserved.owned 3
    "default eager admission did not reserve both bounded slots"
  expectEq reserved.reservedSequences.length 3
    "eager reservation escaped private reservation custody"
  expectEq reserved.pendingSequences []
    "eager reservation became reaper-visible before server acceptance"
  expectEq reserved.claimedSequences []
    "eager reservation was claimed before server acceptance"
  allowCompletion.resolve (some ())
  awaitSignal eagerCompleted
  awaitSignal workflowRepoll
  let afterEager ← waitForActivityOwnership owner 1
  expect afterEager.valid
    "eager completion violated the Activity supervisor invariant"
  expectEq afterEager.reservedSequences.length 1
    "fewer eager returns did not release the unused reservation"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"eligible eager-Activity worker close failed: {repr error}"
  awaitSignal activityPollExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "eager worker close violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "eager worker close retained Activity ownership"
  expectEq closed.reservedSequences []
    "eager worker close retained a private reservation"
  expectEq closed.pendingSequences []
    "eager worker close retained a pending owner"
  expectEq closed.claimedSequences []
    "eager worker close retained a claimed owner"
  expectEq (← activityHandlerCalls.get) 1
    "eligible eager Activity did not execute exactly once"
  let completions ← activityCompletions.get
  expectEq completions.size 1
    "eligible eager Activity was not completed exactly once"
  expect (completions[0]!.task_token == returned.task_token)
    "eager Activity completion changed the opaque task token"
  let some result := completions[0]!.result
    | fail "eager Activity completion omitted its result payloads"
  match Temporal.Payloads.stringAt result.payloads 0 "eager result" with
  | .ok value =>
      expectEq value "empty-eager"
        "eager Activity completion changed its registry result"
  | .error error =>
      fail s!"eager Activity completion returned invalid payloads: {repr error}"
  expectEq (← activityFailures.get).size 0
    "eligible eager Activity was failed instead of completed"

private def testEagerActivitySettlesBeforeRetainedPublishFailureSurfaces :
    IO Unit := do
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let publishEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowPublishFailure : IO.Promise (Option Unit) ← IO.Promise.new
  let activityBodyEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowActivityCompletion : IO.Promise (Option Unit) ← IO.Promise.new
  let activitySettled : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowPollCalls ← IO.mkRef (0 : Nat)
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let rawWorkflowCalls ← IO.mkRef (0 : Nat)
  let retainedStartCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let disposeCalls ← IO.mkRef (0 : Nat)
  let order ← IO.mkRef (#[] : Array String)
  let workflowCompletions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let activityCompletions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let activityFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let returned := {
    activityTask with
    task_token := ByteArray.mk #[0x61, 0x00, 0xec]
    workflow_namespace := "default"
    workflow_type := some { name := exampleWorkflowType }
    activity_type := some { name := exampleActivityType }
    activity_id := "publish-failure-eager"
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowPollCalls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      awaitSignal activityPollEntered
      pure (.ok (some workflowTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      workflowCompletions.modify (·.push request)
      pure (.ok { activity_tasks := #[returned] })
    completeActivityTask := fun request => do
      order.modify (·.push "activity-settled")
      activityCompletions.modify (·.push request)
      activitySettled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      order.modify (·.push "activity-failed")
      activityFailures.modify (·.push request)
      activitySettled.resolve (some ())
      pure (.ok ())
    resetStickyTaskQueue := fun _ => pure (.ok ())
  }
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ => pure (.error "publish-failure fixture advanced")
    query := fun _ => pure (.error "publish-failure fixture queried")
    dispose := disposeCalls.modify (· + 1)
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => do
      rawWorkflowCalls.modify (· + 1)
      pure (.error "publish-failure fixture used raw replay")
    startRetainedWithContext? := some fun _ => do
      retainedStartCalls.modify (· + 1)
      pure (.ok {
        reply := { commands := #[
          eagerActivityCommandFor returned.activity_id
        ] }
        publish := do
          publishEntered.resolve (some ())
          awaitSignal allowPublishFailure
          order.modify (·.push "publish-failed")
          throw (IO.userError "injected retained publication failure")
        retained
      })
    activity := fun context => do
      activityHandlerCalls.modify (· + 1)
      order.modify (·.push "activity-body")
      activityBodyEntered.resolve (some ())
      awaitSignal allowActivityCompletion
      expect (context.task.task_token == returned.task_token)
        "publish failure changed the returned eager task token"
      pure (.ok (.completed none))
  }
  let configured := {
    runtime service eagerHandlers {} 2 2 with
    sticky := some {
      taskQueue := "sticky-worker-1"
      maxCachedWorkflows := 2
      scheduleToStartTimeoutSeconds := 7
      pollerCount := 1
    }
  }
  let owner ← match ← configured.start with
  | .ok owner => pure owner
  | .error error =>
      fail s!"publish-failure eager worker failed to start: {repr error}"
  awaitSignal publishEntered
  awaitSignal activityBodyEntered
  let completions ← workflowCompletions.get
  expectEq completions.size 1
    "publish-failure fixture did not complete its Workflow Task once"
  let some command := completions[0]!.commands[0]?
    | fail "publish-failure Workflow completion omitted its eager command"
  match command.attributes with
  | some (.schedule_activity_task_command_attributes attributes) =>
      expect attributes.request_eager_execution
        "publish-failure Workflow completion cleared its eligible eager request"
  | _ => fail "publish-failure Workflow completion changed its command shape"
  let reserved ← owner.activitySupervisorSnapshot
  expectEq reserved.owned 2
    "publish-failure fixture did not retain its exact eager reservation"
  expectEq reserved.reservedSequences.length 1
    "publish-failure fixture changed the blocking long-poll reservation"
  expectEq (reserved.pendingSequences.length + reserved.claimedSequences.length) 1
    "publish-failure eager owner was not promoted into reaper custody"
  allowActivityCompletion.resolve (some ())
  awaitSignal activitySettled
  allowPublishFailure.resolve (some ())
  match ← owner.await with
  | .ok () => fail "retained publication failure reported clean completion"
  | .error error =>
      order.modify (·.push "worker-failure")
      expectEq error.phase .supervisor
        "retained publication failure changed its classification"
      expect (error.detail.contains "publish a retained Workflow session")
        "retained publication failure lost its exact context"
  expect (← activitySettled.isResolved)
    "retained publication failure surfaced before settling the eager token"
  awaitSignal activityPollExited
  let observedOrder ← order.get
  let some settlementIndex := observedOrder.findIdx?
      (· == "activity-settled")
    | fail "publish-failure ordering omitted Activity settlement"
  let some failureIndex := observedOrder.findIdx? (· == "worker-failure")
    | fail "publish-failure ordering omitted the worker failure"
  expect (decide (settlementIndex < failureIndex))
    "eager settlement did not precede the retained-cache failure surface"
  expectEq (← rawWorkflowCalls.get) 0
    "publish-failure retained work crossed raw replay"
  expectEq (← retainedStartCalls.get) 1
    "publish-failure retained work did not start exactly once"
  expectEq (← activityHandlerCalls.get) 1
    "publish-failure eager Activity did not execute exactly once"
  expectEq (← disposeCalls.get) 1
    "publish-failure retained candidate was not disposed exactly once"
  let activityResponses ← activityCompletions.get
  expectEq activityResponses.size 1
    "publish-failure eager Activity was not completed exactly once"
  expect (activityResponses[0]!.task_token == returned.task_token)
    "publish-failure eager completion changed the opaque token"
  expectEq (← activityFailures.get).size 0
    "publish-failure eager Activity was failed instead of completed"
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "publish-failure cleanup violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "publish-failure cleanup leaked an Activity reservation"
  expectEq closed.reservedSequences []
    "publish-failure cleanup retained private reservation custody"
  expectEq closed.pendingSequences []
    "publish-failure cleanup retained pending Activity ownership"
  expectEq closed.claimedSequences []
    "publish-failure cleanup retained claimed Activity ownership"
  match ← owner.close with
  | .ok () => fail "close lost the retained publication failure"
  | .error _ => pure ()

private def runEagerFlagSelectionCase
    (name : String)
    (commands : Array _root_.temporal.api.command.v1.Command)
    (capacity : Nat) (expected : Array Bool)
    (eagerLimit : Nat := 3)
    (workflowOnly : Bool := false) : IO Unit := do
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowDelivered ← IO.mkRef false
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let completions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      unless workflowOnly do
        awaitSignal activityPollEntered
      pure (.ok (some workflowTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let pollActivity := if workflowOnly then
      (fun _ _ => fail "a Workflow-only eager worker polled Activities")
    else
      blockingActivityPoll activityPollEntered activityPollExited
        activityPollCalls
  let base := baseService pollWorkflow pollActivity
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completions.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := if workflowOnly then .workflowOnly else .workflowAndActivity
    workflow := fun _ => pure (.ok { commands })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service eagerHandlers {} capacity
      (maxEagerActivityReservationsPerWorkflowTask := eagerLimit)).start with
    | .ok owner => pure owner
    | .error error => fail s!"{name} eager worker failed to start: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  let requests ← completions.get
  expectEq requests.size 1
    s!"{name} eager Workflow Task was not completed exactly once"
  let mut observed : Array Bool := #[]
  for command in requests[0]!.commands do
    match command.attributes with
    | some (.schedule_activity_task_command_attributes attributes) =>
        observed := observed.push attributes.request_eager_execution
    | _ => fail s!"{name} eager selection changed its command shape"
  expectEq observed expected
    s!"{name} eager selection changed its request flags"
  let expectedOwned := if workflowOnly then 0 else 1
  let afterCompletion ← waitForActivityOwnership owner expectedOwned
  expectEq afterCompletion.reservedSequences.length expectedOwned
    s!"{name} eager selection retained an unused reservation"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"{name} eager worker close failed: {repr error}"
  unless workflowOnly do
    awaitSignal activityPollExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid s!"{name} eager close violated the supervisor invariant"
  expectEq closed.owned 0 s!"{name} eager close retained Activity ownership"
  expectEq (← activityHandlerCalls.get) 0
    s!"{name} eager selection fabricated returned Activity work"

private def testEagerSelectionClearsIneligibleRequests :
    IO Unit := do
  runEagerFlagSelectionCase "saturated"
    #[eagerActivityCommandFor "saturated-eager"] 1 #[false]
  runEagerFlagSelectionCase "different queue"
    #[
      eagerActivityCommandFor "remote-eager" "remote-queue",
      eagerActivityCommandFor "local-eager"
    ] 2 #[false, true]
  runEagerFlagSelectionCase "disabled"
    #[eagerActivityCommandFor "disabled-eager"] 2 #[false] 0
  runEagerFlagSelectionCase "Workflow-only"
    #[eagerActivityCommandFor "workflow-only-eager"] 2 #[false]
    (workflowOnly := true)
  runEagerFlagSelectionCase "duplicate activity ID"
    #[
      eagerActivityCommandFor "duplicate-command-id",
      eagerActivityCommandFor "duplicate-command-id"
    ] 3 #[false, false]
  runEagerFlagSelectionCase "default per-task limit"
    #[
      eagerActivityCommandFor "bounded-eager-1",
      eagerActivityCommandFor "bounded-eager-2",
      eagerActivityCommandFor "bounded-eager-3",
      eagerActivityCommandFor "bounded-eager-4"
    ] 5 #[true, true, true, false]

private def testEagerReservationAuditFailureSettlesWorkflowToken :
    IO Unit := do
  let workflowPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowWorkflowTask : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowFailed : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowPollCalls ← IO.mkRef (0 : Nat)
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let workflowHandlerCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let workflowCompletions ← IO.mkRef (0 : Nat)
  let workflowFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let pollWorkflow := fun cancellation _ => do
    let call ← workflowPollCalls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      workflowPollEntered.resolve (some ())
      awaitSignal allowWorkflowTask
      pure (.ok (some workflowTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun _ => do
      workflowCompletions.modify (· + 1)
      pure (.ok {})
    failWorkflowTask := fun request => do
      workflowFailures.modify (·.push request)
      workflowFailed.resolve (some ())
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => do
      workflowHandlerCalls.modify (· + 1)
      pure (.ok { commands := #[
        eagerActivityCommandFor "audit-eager-1",
        eagerActivityCommandFor "audit-eager-2"
      ] })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    auditActivitySupervisorSuccessor := fun previous candidate =>
      !(previous.owned == 2 && candidate.owned == 3)
  }
  let owner ← match ← (runtime service eagerHandlers effects 3).start with
  | .ok owner => pure owner
  | .error error =>
      fail s!"eager reservation-audit worker failed to start: {repr error}"
  awaitSignal workflowPollEntered
  awaitSignal activityPollEntered
  allowWorkflowTask.resolve (some ())
  awaitSignal workflowFailed
  match ← owner.await with
  | .ok () => fail "eager reservation audit failure reported clean completion"
  | .error error =>
      expectEq error.phase .supervisor
        "eager reservation audit failure changed its classification"
      expect (error.detail.contains "activity reservation")
        "eager reservation audit failure lost its transition context"
  awaitSignal activityPollExited
  expectEq (← workflowHandlerCalls.get) 1
    "eager reservation audit failure reran the Workflow handler"
  expectEq (← workflowCompletions.get) 0
    "eager reservation audit failure sent Workflow completion"
  let failures ← workflowFailures.get
  expectEq failures.size 1
    "eager reservation audit failure did not fail the Workflow token once"
  expect (failures[0]!.task_token == workflowTask.task_token)
    "eager reservation audit failure changed the Workflow task token"
  expectEq failures[0]!.resource_id workflowResourceId
    "eager reservation audit failure changed the Workflow resource ID"
  expectEq failures[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "eager reservation audit failure changed its failure cause"
  expectEq (← activityHandlerCalls.get) 0
    "eager reservation audit failure fabricated Activity execution"
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "eager reservation audit containment violated the stored invariant"
  expectEq closed.owned 0
    "eager reservation audit containment leaked Activity ownership"
  expectEq closed.reservedSequences []
    "eager reservation audit containment retained private custody"
  expectEq closed.pendingSequences []
    "eager reservation audit containment retained pending custody"
  expectEq closed.claimedSequences []
    "eager reservation audit containment retained claimed custody"
  match ← owner.close with
  | .ok () => fail "close lost the eager reservation audit failure"
  | .error _ => pure ()

private def testEagerReservationsReleaseOnWorkflowCompletionFailure :
    IO Unit := do
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completionEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowCompletionFailure : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowDelivered ← IO.mkRef false
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let workflowCompletionRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let activityCompletions ← IO.mkRef (0 : Nat)
  let activityFailures ← IO.mkRef (0 : Nat)
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      awaitSignal activityPollEntered
      pure (.ok (some workflowTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      workflowCompletionRequests.modify (·.push request)
      completionEntered.resolve (some ())
      awaitSignal allowCompletionFailure
      pure (.error (.transport (.rpc
        (Grpc.Status.error .permissionDenied "completion denied"))))
    completeActivityTask := fun _ => do
      activityCompletions.modify (· + 1)
      pure (.ok ())
    failActivityTask := fun _ => do
      activityFailures.modify (· + 1)
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => pure (.ok {
      commands := #[eagerActivityCommandFor "completion-failure-eager"]
    })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service eagerHandlers {} 2).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"eager completion-failure worker failed to start: {repr error}"
  awaitSignal completionEntered
  let requests ← workflowCompletionRequests.get
  expectEq requests.size 1
    "eager completion failure did not issue one Workflow completion"
  let some command := requests[0]!.commands[0]?
    | fail "eager completion failure omitted its command"
  match command.attributes with
  | some (.schedule_activity_task_command_attributes attributes) =>
      expect attributes.request_eager_execution
        "eager completion failure did not reserve its eligible Activity"
  | _ => fail "eager completion failure changed its command shape"
  let reserved ← owner.activitySupervisorSnapshot
  expect reserved.valid
    "eager completion-failure reservation violated the supervisor invariant"
  expectEq reserved.owned 2
    "eager completion failure did not hold its exact reservation"
  expectEq reserved.reservedSequences.length 2
    "eager completion-failure reservation escaped private custody"
  allowCompletionFailure.resolve (some ())
  match ← owner.await with
  | .ok () => fail "eager Workflow completion failure reported clean shutdown"
  | .error error =>
      expectEq error.phase .workflowResponse
        "eager Workflow completion failure changed its classification"
  awaitSignal activityPollExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "eager completion-failure cleanup violated the supervisor invariant"
  expectEq closed.owned 0
    "Workflow completion failure retained an eager reservation"
  expectEq closed.reservedSequences []
    "Workflow completion failure retained private reservation custody"
  expectEq closed.pendingSequences []
    "Workflow completion failure retained a pending eager owner"
  expectEq closed.claimedSequences []
    "Workflow completion failure retained a claimed eager owner"
  expectEq (← activityHandlerCalls.get) 0
    "Workflow completion failure executed unreturned eager work"
  expectEq (← activityCompletions.get) 0
    "Workflow completion failure completed fabricated eager work"
  expectEq (← activityFailures.get) 0
    "Workflow completion failure failed fabricated eager work"
  match ← owner.close with
  | .ok () => fail "close lost the eager Workflow completion failure"
  | .error _ => pure ()

private def testDuplicateEagerTokenIsContainedOnceAndFailsClosed :
    IO Unit := do
  let activityPollEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completionEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let allowCompletion : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowDelivered ← IO.mkRef false
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let activityHandlerCalls ← IO.mkRef (0 : Nat)
  let activityCompletions ← IO.mkRef (0 : Nat)
  let activityFailures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let reports ← IO.mkRef (#[] : Array String)
  let duplicate := {
    activityTask with
    task_token := ByteArray.mk #[0x51, 0x00, 0xed]
    workflow_namespace := "default"
    workflow_type := some { name := exampleWorkflowType }
    activity_type := some { name := exampleActivityType }
    activity_id := "duplicate-eager"
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      awaitSignal activityPollEntered
      pure (.ok (some workflowTask))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityPollEntered activityPollExited
      activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun _ => do
      completionEntered.resolve (some ())
      awaitSignal allowCompletion
      pure (.ok { activity_tasks := #[duplicate, duplicate] })
    completeActivityTask := fun _ => do
      activityCompletions.modify (· + 1)
      pure (.ok ())
    failActivityTask := fun request => do
      activityFailures.modify (·.push request)
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ => pure (.ok {
      commands := #[eagerActivityCommandFor duplicate.activity_id]
    })
    activity := fun _ => do
      activityHandlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    reportAbandonedActivitySettlement := fun detail =>
      reports.modify (·.push detail)
  }
  let owner ← match ← (runtime service eagerHandlers effects 2).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"duplicate eager-token worker failed to start: {repr error}"
  awaitSignal completionEntered
  let reserved ← owner.activitySupervisorSnapshot
  expectEq reserved.owned 2
    "duplicate eager-token fixture did not hold its exact reservation"
  allowCompletion.resolve (some ())
  match ← owner.await with
  | .ok () => fail "duplicate eager token did not fail closed"
  | .error error =>
      expectEq error.phase .workflowResponse
        "duplicate eager token changed its failure classification"
  awaitSignal activityPollExited
  expectEq (← activityHandlerCalls.get) 0
    "duplicate eager token reached the Activity body"
  expectEq (← activityCompletions.get) 0
    "duplicate eager token produced an Activity completion"
  let failures ← activityFailures.get
  expectEq failures.size 1
    "duplicate eager token received more than one terminal settlement"
  expect (failures[0]!.task_token == duplicate.task_token)
    "duplicate eager containment changed the opaque task token"
  expect ((← reports.get).any (·.contains "same eager Activity task token"))
    "duplicate eager containment did not report its provenance failure"
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "duplicate eager cleanup violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "duplicate eager cleanup retained Activity ownership"
  expectEq closed.reservedSequences []
    "duplicate eager cleanup retained private reservation custody"
  expectEq closed.pendingSequences []
    "duplicate eager cleanup retained pending ownership"
  expectEq closed.claimedSequences []
    "duplicate eager cleanup retained claimed ownership"
  match ← owner.close with
  | .ok () => fail "close lost the duplicate eager-token failure"
  | .error _ => pure ()

private def testUnexpectedEagerTasksFailWithoutWaitingForCapacity : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let workflowDelivered ← IO.mkRef false
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let eagerSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let first := { activityTask with
    task_token := ByteArray.mk #[0x10, 0x00, 0xff]
    activity_id := "eager-1"
  }
  let second := { activityTask with
    task_token := ByteArray.mk #[0x20, 0x00, 0xfe]
    activity_id := "eager-2"
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      awaitSignal activityEntered
      pure (.ok (some workflowTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "unexpected-eager workflow completion omitted its workflow resource ID"
      expectEq request.commands.size 1
        "unexpected-eager workflow completion changed its command count"
      expect (request.commands[0]!.command_type ==
          Temporal.Proto.commandCompleteWorkflowExecution)
        "unexpected eager tasks followed an eager Activity request"
      pure (.ok { activity_tasks := #[first, second] })
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "unexpected eager failure omitted its workflow resource ID"
      failedRequests.modify (·.push request)
      if (← failedRequests.get).size == 2 then
        eagerSettled.resolve (some ())
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ =>
      pure (.ok { commands := #[completeCommand] })
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let owner ← match ← (runtime service eagerHandlers {} 1).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"unexpected-eager worker start failed: {repr error}"
  awaitSignal eagerSettled
  awaitSignal workflowRepoll
  let snapshot ← owner.activitySupervisorSnapshot
  expectEq snapshot.owned 1
    "unexpected eager settlement changed long-poll capacity ownership"
  expectEq snapshot.reservedSequences [1]
    "unexpected eager settlement promoted the outstanding long-poll reservation"
  expectEq snapshot.pendingSequences []
    "unexpected eager settlement created a reaper-visible pending owner"
  expectEq snapshot.claimedSequences []
    "unexpected eager settlement created a reaper-claimed owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"unexpected-eager worker close failed: {repr error}"
  awaitSignal activityExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "unexpected eager close violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "unexpected eager close retained Activity ownership"
  expectEq (← handlerCalls.get) 0
    "unexpected eager Activity tasks reached execution"
  let requests ← failedRequests.get
  expectEq requests.size 2
    "unexpected eager Activity tasks were not each failed exactly once"
  expect (requests.any fun request => request.task_token == first.task_token)
    "unexpected eager settlement lost the first opaque task token"
  expect (requests.any fun request => request.task_token == second.task_token)
    "unexpected eager settlement lost the second opaque task token"

private def testUnexpectedMalformedEagerDoesNotAbandonLaterToken : IO Unit := do
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollCalls ← IO.mkRef (0 : Nat)
  let workflowDelivered ← IO.mkRef false
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let eagerSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let reports ← IO.mkRef (#[] : Array String)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let malformedToken := ByteArray.mk #[0x31, 0x00, 0xff]
  let missingResource := {
    activityTask with
    task_token := ByteArray.mk #[0x33, 0x00, 0xfd]
    activity_id := "eager-missing-resource"
    workflow_execution := none
  }
  let later := { activityTask with
    task_token := ByteArray.mk #[0x32, 0x00, 0xfe]
    activity_id := "eager-after-malformed"
  }
  let pollWorkflow := fun cancellation _ => do
    if !(← workflowDelivered.get) then
      workflowDelivered.set true
      awaitSignal activityEntered
      pure (.ok (some workflowTask))
    else
      workflowRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (blockingActivityPoll activityEntered activityExited activityPollCalls)
  let service : Service := {
    base with
    completeWorkflowTask := fun _ =>
      pure (.ok {
        activity_tasks := #[
          {
            task_token := malformedToken
            workflow_execution := some {
              workflow_id := workflowResourceId
            }
          },
          missingResource,
          later
        ]
      })
    failActivityTask := fun request => do
      if request.task_token == missingResource.task_token then
        expect request.resource_id.isEmpty
          "missing-resource eager task fabricated a response resource ID"
      else
        expectWorkflowResourceId request.resource_id
          "unexpected malformed eager failure omitted its resource ID"
      failedRequests.modify (·.push request)
      if (← failedRequests.get).size == 3 then
        eagerSettled.resolve (some ())
      pure (.ok ())
  }
  let eagerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    workflow := fun _ =>
      pure (.ok { commands := #[completeCommand] })
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    reportAbandonedActivitySettlement := fun detail =>
      reports.modify (·.push detail)
  }
  let owner ← match ← (runtime service eagerHandlers effects 1).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"unexpected malformed-eager worker start failed: {repr error}"
  awaitSignal eagerSettled
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"unexpected malformed-eager worker close failed: {repr error}"
  awaitSignal activityExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "malformed eager close violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "malformed eager close retained Activity ownership"
  let failures ← failedRequests.get
  expectEq failures.size 3
    "unexpected eager batch did not fail every transferred token"
  expect (failures.any fun request => request.task_token == malformedToken)
    "unexpected eager settlement changed the malformed token"
  expect (failures.any fun request =>
      request.task_token == missingResource.task_token)
    "unexpected eager settlement abandoned the missing-resource token"
  expect (failures.any fun request => request.task_token == later.task_token)
    "unexpected eager settlement abandoned the later token"
  expect (← reports.get).isEmpty
    "successfully failed eager tokens were falsely reported as abandoned"

private def testOrdinaryAbsentActivityInputIsCanonicalized : IO Unit := do
  let activityPolls ← IO.mkRef (0 : Nat)
  let handlerCalls ← IO.mkRef (0 : Nat)
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let completions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let failures ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let reservations ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.ReservationContext)
  let used ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.SlotInfo)
  let releases ← IO.mkRef
    (#[] : Array (Option Temporal.Worker.SlotSupplier.SlotInfo))
  let nextPermit ← IO.mkRef (0 : Nat)
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "TestCustom" {
    reserve := fun context _ => do
      reservations.modify (·.push context)
      let permit ← nextPermit.modifyGet fun value =>
        ({ token := (toString value).toUTF8 }, value + 1)
      pure (some permit)
    tryReserve := fun _ => pure none
    markUsed := fun _ info => used.modify (·.push info)
    release := fun _ info => releases.modify (·.push info)
  }
  let some tuner ← Temporal.Worker.SlotSupplier.fixedSizeTuner 1 1 1 1
    | fail "could not allocate the Activity test tuner"
  let tuner := { tuner with activity := supplier }
  let exact := {
    activityTask with
    task_token := ByteArray.mk #[0x91, 0x00, 0xfe, 0x92]
    activity_id := "ordinary-zero-arguments"
    input := none
  }
  let pollActivity := fun cancellation _ => do
    let call ← activityPolls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      pure (.ok (some exact))
    else
      activityRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      activityPollExited.resolve (some ())
      pure (.error cancelled)
  let base := baseService
    (fun _ _ => fail "an Activity-only worker polled Workflow Tasks")
    pollActivity
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      completions.modify (·.push request)
      completed.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      failures.modify (·.push request)
      pure (.ok ())
  }
  let lowLevelHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
    activity := fun context => do
      handlerCalls.modify (· + 1)
      expect (context.temporalNamespace == "default" &&
          context.taskQueue == "queue-1" &&
          context.workerIdentity == "worker-1")
        "ordinary Activity context lost its Worker routing identity"
      expect (context.task.task_token == exact.task_token)
        "ordinary zero-argument Activity changed its task token"
      let some input := context.task.input
        | fail "ordinary low-level handler observed absent Activity input"
      expect input.payloads.isEmpty
        "ordinary low-level handler observed nonempty zero arguments"
      pure (.ok (.completed (some {})))
  }
  match ← (runtime service lowLevelHandlers {} 1
      (activitySlotSupplier := some supplier) (tuner := some tuner)).start with
  | .ok owner =>
      discard <| owner.close
      fail "Worker accepted a tuner together with an individual supplier"
  | .error _ => pure ()
  let owner ← match ← (runtime service lowLevelHandlers {} 1
      (tuner := some tuner)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"ordinary zero-argument Activity worker failed to start: {repr error}"
  awaitSignal completed
  awaitSignal activityRepoll
  let active ← waitForActivityOwnership owner 1
  expect active.valid
    "ordinary zero-argument execution violated the Activity supervisor invariant"
  expectEq active.reservedSequences.length 1
    "ordinary zero-argument repoll escaped private reservation custody"
  expectEq active.pendingSequences []
    "ordinary zero-argument repoll became reaper-visible"
  expectEq active.claimedSequences []
    "ordinary zero-argument repoll was claimed without a task"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"ordinary zero-argument Activity worker close failed: {repr error}"
  awaitSignal activityPollExited
  let closed ← owner.activitySupervisorSnapshot
  expect closed.valid
    "ordinary zero-argument close violated the Activity supervisor invariant"
  expectEq closed.owned 0
    "ordinary zero-argument close retained Activity ownership"
  expectEq closed.reservedSequences []
    "ordinary zero-argument close retained private reservation custody"
  expectEq closed.pendingSequences []
    "ordinary zero-argument close retained pending ownership"
  expectEq closed.claimedSequences []
    "ordinary zero-argument close retained claimed ownership"
  expectEq (← handlerCalls.get) 1
    "ordinary zero-argument Activity did not execute exactly once"
  let completedRequests ← completions.get
  expectEq completedRequests.size 1
    "ordinary zero-argument Activity was not completed exactly once"
  expect (completedRequests[0]!.task_token == exact.task_token)
    "ordinary zero-argument completion changed the opaque task token"
  let some result := completedRequests[0]!.result
    | fail "ordinary zero-argument completion omitted its result payloads"
  expect result.payloads.isEmpty
    "ordinary zero-argument completion fabricated a result payload"
  expectEq (← failures.get).size 0
    "ordinary zero-argument Activity was failed instead of completed"
  let reservationContexts ← reservations.get
  expect (decide (reservationContexts.size >= 2))
    "custom Activity supplier did not own task and repoll reservations"
  expect (reservationContexts.all fun context =>
      context.kind == .activity && context.taskQueue == "queue-1" &&
        context.workerIdentity == "worker-1")
    "custom Activity supplier observed incorrect reservation context"
  let usedSlots ← used.get
  expectEq usedSlots.size 1
    "custom Activity supplier did not mark the transferred task exactly once"
  let some usedSlot := usedSlots[0]?
    | fail "custom Activity supplier omitted transferred task metadata"
  expect (usedSlot.typeName == exampleActivityType &&
      usedSlot.activityId == exact.activity_id &&
      usedSlot.workflowId == "workflow-1" &&
      usedSlot.runId == "run-1")
    "custom Activity supplier observed incorrect task metadata"
  let releasedSlots ← releases.get
  expectEq releasedSlots.size reservationContexts.size
    "custom Activity supplier did not release every permit exactly once"
  expectEq (releasedSlots.filter Option.isSome).size 1
    "custom Activity supplier changed used-versus-unused release provenance"

private def testActivityCompletionReleasesCapacityOutOfOrder : IO Unit := do
  let first : IO.Promise (Option Unit) ← IO.Promise.new
  let third : IO.Promise (Option Unit) ← IO.Promise.new
  let finished : IO.Promise (Option Unit) ← IO.Promise.new
  let polls ← IO.mkRef 0
  let completions ← IO.mkRef (#[] : Array ByteArray)
  let base := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun cancellation _ => do
      let index ← polls.modifyGet fun n => (n, n + 1)
      if index < 3 then
        return .ok (some { activityTask with
          task_token := ByteArray.mk #[index.toUInt8], activity_id := toString index })
      cancellation.wait
      pure (.error cancelled))
  let service := { base with completeActivityTask := fun request => do
    completions.modify (·.push request.task_token)
    if (← completions.get).size == 3 then finished.resolve (some ())
    pure (.ok ()) }
  let callbacks := { handlers with
    pollerMode := .activityOnly
    activity := fun context => do
      match context.task.activity_id with
      | "0" => first.resolve (some ()); awaitSignal third
      | "1" => awaitSignal first
      | "2" => third.resolve (some ())
      | _ => fail "unexpected Activity"
      pure (.ok (.completed none)) }
  let .ok owner ← (runtime service callbacks (maxConcurrentActivities := 2)
      (activitySlotSupplier := ← Temporal.Worker.SlotSupplier.fixed 2)).start
    | fail "out-of-order Activity worker failed to start"
  awaitSignal finished
  let .ok () ← owner.close | fail "out-of-order Activity worker failed to drain"
  let tokens ← completions.get
  expect (tokens.size == 3 && tokens[0]? == some (ByteArray.mk #[1]) &&
      tokens.contains (ByteArray.mk #[0]) && tokens.contains (ByteArray.mk #[2]))
    "B did not free capacity for C while A waited on C"
  expectEq (← owner.activitySupervisorSnapshot).owned 0 "out-of-order join leaked capacity"

private def testOrdinaryActivityRepollsWhileBodyBlocksAndCloseJoins :
    IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let handlerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPollExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let owned := { activityTask with
    task_token := ByteArray.mk #[0xa1, 0x00, 0xff]
    activity_id := "ordinary-blocking"
  }
  let pollActivity := fun cancellation _ => do
    let call ← activityCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      pure (.ok (some owned))
    else
      activityRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      activityPollExited.resolve (some ())
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let blockingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun context => do
      handlerEntered.resolve (some ())
      Grpc.Cancellation.wait context.cancellation
      handlerExited.resolve (some ())
      pure (.ok (.canceled none))
  }
  let owner ← match ← (runtime service blockingHandlers).start with
    | .ok owner => pure owner
    | .error error => fail s!"ordinary concurrency worker start failed: {repr error}"
  awaitSignal workflowEntered
  awaitSignal handlerEntered
  awaitSignal activityRepoll
  let activeSnapshot ← owner.activitySupervisorSnapshot
  expect activeSnapshot.valid
    "live ordinary activity state violated its stored supervisor invariant"
  expectEq activeSnapshot.configuredCapacity 512
    "live activity state changed its configured capacity"
  expectEq activeSnapshot.nextSequence 3
    "the live task and pre-poll slot did not advance exact fresh sequences"
  expectEq activeSnapshot.owned 2
    "live activity or its pre-poll reservation lost capacity ownership"
  expectEq activeSnapshot.activeSequences [1, 2]
    "live activity or its pre-poll reservation lost sequence ownership"
  expectEq activeSnapshot.reservedSequences [2]
    "the next long poll was exposed as a reaper-visible publication"
  expect (activeSnapshot.reservedSequences.all
    (fun sequence => activeSnapshot.activeSequences.contains sequence))
    "live private reservation escaped active ownership"
  expect (activeSnapshot.pendingSequences.all
    (fun sequence => activeSnapshot.activeSequences.contains sequence))
    "live pending publication escaped active ownership"
  expect (activeSnapshot.claimedSequences.all
    (fun sequence => activeSnapshot.activeSequences.contains sequence))
    "live claimed publication escaped active ownership"
  expect (activeSnapshot.pendingSequences.all
    (fun sequence => !activeSnapshot.claimedSequences.contains sequence))
    "live publication had overlapping pending and claimed custody"
  expect (activeSnapshot.activeSequences.all
    (fun sequence =>
      activeSnapshot.reservedSequences.contains sequence ||
        activeSnapshot.pendingSequences.contains sequence ||
        activeSnapshot.claimedSequences.contains sequence))
    "live active owner lost its exact custody slot"
  expect (!(← handlerExited.isResolved))
    "ordinary activity body stopped before worker close"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"ordinary concurrency worker close failed: {repr error}"
  expect (← handlerExited.isResolved)
    "worker close returned before the ordinary activity body exited"
  let closedSnapshot ← owner.activitySupervisorSnapshot
  expect closedSnapshot.valid
    "closed ordinary activity state violated its stored supervisor invariant"
  expectEq closedSnapshot.configuredCapacity
    activeSnapshot.configuredCapacity
    "activity close changed the certified supervisor capacity"
  expect (decide (activeSnapshot.nextSequence ≤ closedSnapshot.nextSequence))
    "activity close regressed the fresh sequence high-water mark"
  expectEq closedSnapshot.nextSequence 3
    "activity close reused or regressed its issued sequence"
  expectEq closedSnapshot.owned 0
    "activity close retained a capacity owner"
  expectEq closedSnapshot.activeSequences []
    "activity close retained an active sequence owner"
  expectEq closedSnapshot.reservedSequences []
    "activity close retained a private reservation"
  expectEq closedSnapshot.pendingSequences []
    "activity close retained a pending publication"
  expectEq closedSnapshot.claimedSequences []
    "activity close retained a claimed publication"
  awaitSignal workflowExited
  awaitSignal activityPollExited
  expectEq (← activityCalls.get) 2
    "ordinary activity poller did not repoll while its body was blocked"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "ordinary blocking activity was not settled exactly once"
  expect (failures[0]!.task_token == owned.task_token)
    "ordinary blocking activity settlement changed its task token"
  let some failure := failures[0]!.failure
    | fail "ordinary blocking activity omitted its interruption failure"
  expectWorkerShutdownFailure failure "ordinary blocking activity interruption"

private def testCapacityBackpressureWaitsBeforeSecondPoll : IO Unit := do
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let firstEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseFirst : IO.Promise (Option Unit) ← IO.Promise.new
  let capacityWaiting : IO.Promise (Option Unit) ← IO.Promise.new
  let secondPolled : IO.Promise (Option Unit) ← IO.Promise.new
  let secondEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let firstCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let secondCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let first := { activityTask with
    task_token := ByteArray.mk #[0xc1, 0x00, 0xff]
    activity_id := "capacity-owner"
  }
  let second := { activityTask with
    task_token := ByteArray.mk #[0xc2, 0x00, 0xfe]
    activity_id := "capacity-successor"
  }
  let pollActivity := fun cancellation _ => do
    let call ← activityCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      pure (.ok (some first))
    else if call == 1 then
      secondPolled.resolve (some ())
      pure (.ok (some second))
    else
      activityRepoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (fun cancellation _ => do
      workflowCalls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    pollActivity
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      if request.task_token == first.task_token then
        firstCompleted.resolve (some ())
      else if request.task_token == second.task_token then
        secondCompleted.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let backpressureHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
    activity := fun context => do
      if context.task.activity_id == first.activity_id then
        firstEntered.resolve (some ())
        awaitSignal releaseFirst
      else if context.task.activity_id == second.activity_id then
        secondEntered.resolve (some ())
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    beforeActivityCapacityWait := capacityWaiting.resolve (some ())
  }
  let owner ← match ← (runtime service backpressureHandlers effects 1).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"capacity-backpressure worker start failed: {repr error}"
  awaitSignal firstEntered
  awaitSignal capacityWaiting
  expectEq (← activityCalls.get) 1
    "the Activity poller acquired a second task while capacity was full"
  expect (!(← secondPolled.isResolved))
    "the second Activity Poll RPC began while the first body was live"
  releaseFirst.resolve (some ())
  awaitSignal firstCompleted
  awaitSignal secondPolled
  awaitSignal secondEntered
  awaitSignal secondCompleted
  awaitSignal activityRepoll
  match ← owner.close with
  | .error error =>
      fail s!"capacity-backpressure worker close failed: {repr error}"
  | .ok () => pure ()
  expectEq (← workflowCalls.get) 0
    "the Activity-only capacity test invoked Workflow polling"
  expectEq (← activityCalls.get) 3
    "Activity polling did not resume after capacity was released"
  expectEq (← failedRequests.get).size 0
    "busy Activity capacity failed an acquired task"
  let completions ← completedRequests.get
  expectEq completions.size 2
    "capacity-backpressured Activity tasks were not both completed"
  expect (completions[0]!.task_token == first.task_token)
    "the first capacity owner changed its opaque task token"
  expect (completions[1]!.task_token == second.task_token)
    "the capacity successor changed its opaque task token"

private def testShutdownWhileCapacityWaitingJoinsCleanly : IO Unit := do
  let activityCalls ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let handlerEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerExited : IO.Promise (Option Unit) ← IO.Promise.new
  let capacityWaiting : IO.Promise (Option Unit) ← IO.Promise.new
  let unexpectedSecondPoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activitySettled : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let owned := { activityTask with
    task_token := ByteArray.mk #[0xc3, 0x00, 0xff]
    activity_id := "capacity-shutdown-owner"
  }
  let pollActivity := fun cancellation _ => do
    let call ← activityCalls.modifyGet fun value => (value, value + 1)
    if call == 0 then
      pure (.ok (some owned))
    else
      unexpectedSecondPoll.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (fun cancellation _ => do
      workflowCalls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      activitySettled.resolve (some ())
      pure (.ok ())
  }
  let blockingHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    pollerMode := .activityOnly
    activity := fun context => do
      handlerEntered.resolve (some ())
      Grpc.Cancellation.wait context.cancellation
      handlerExited.resolve (some ())
      pure (.ok (.canceled none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    beforeActivityCapacityWait := capacityWaiting.resolve (some ())
  }
  let owner ← match ← (runtime service blockingHandlers effects 1).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"capacity-wait shutdown worker start failed: {repr error}"
  awaitSignal handlerEntered
  awaitSignal capacityWaiting
  expectEq (← activityCalls.get) 1
    "the capacity-waiting worker began another Activity poll"
  expect (!(← unexpectedSecondPoll.isResolved))
    "the capacity-waiting worker acquired work before shutdown"
  match ← owner.close with
  | .error error =>
      fail s!"shutdown during Activity capacity wait failed: {repr error}"
  | .ok () => pure ()
  awaitSignal handlerExited
  awaitSignal activitySettled
  expectEq (← workflowCalls.get) 0
    "the Activity-only shutdown test invoked Workflow polling"
  expectEq (← activityCalls.get) 1
    "shutdown woke capacity waiting by starting another Activity poll"
  expect (!(← unexpectedSecondPoll.isResolved))
    "shutdown acquired a second Activity task while waking capacity wait"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "shutdown did not settle the live Activity exactly once"
  expect (failures[0]!.task_token == owned.task_token)
    "shutdown changed the live Activity's opaque task token"
  let some failure := failures[0]!.failure
    | fail "shutdown omitted the live Activity's interruption failure"
  expectWorkerShutdownFailure failure "live Activity shutdown"
  let snapshot ← owner.activitySupervisorSnapshot
  expect snapshot.valid
    "shutdown during capacity wait violated the supervisor invariant"
  expectEq snapshot.owned 0
    "shutdown during capacity wait retained a reservation"
  expectEq snapshot.reservedSequences []
    "shutdown during capacity wait retained private reservation custody"

private def testActivitySpawnFailureSettlesExactToken : IO Unit := do
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let registeredAtSpawn ← IO.mkRef (0 : Nat)
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := { activityTask with
    task_token := ByteArray.mk #[0xd1, 0x00, 0xff, 0x00]
    activity_id := "spawn-failure"
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
  }
  let testHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      pure (.ok (.completed none))
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnActivity := fun _ => do
      registeredAtSpawn.set (← commands.size)
      throw (IO.userError "injected activity spawn failure")
  }
  let configured := {
    runtime service testHandlers effects with workerCommands := some commands
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"spawn-failure worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "activity spawn failure reported clean completion"
  | .error error =>
      expectEq error.phase .supervisor
        "activity spawn failure changed failure phase"
      expect (error.detail.contains "allocate")
        "activity spawn failure lost its allocation diagnostic"
  awaitSignal workflowExited
  expectEq (← handlerCalls.get) 0
    "activity body ran without an allocated owner"
  expectEq (← registeredAtSpawn.get) 1 "activity token was not registered before spawn"
  expectEq (← commands.size) 0 "activity spawn failure leaked the registered token"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "activity spawn failure did not settle its token exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "activity spawn failure changed the opaque task token"
  match ← owner.close with
  | .error error =>
      expectEq error.phase .supervisor
        "spawn-failure close lost the original failure"
  | .ok () => fail "spawn-failed worker close reported success"

private def testActivityOwnerSetupFailureUnregistersToken : IO Unit := do
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let service := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun _ _ => fail "unexpected Activity poll")
  let startSetup : IO.Promise (Option Unit) ← IO.Promise.new
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnActivity := fun _ => IO.asTask (do
      awaitSignal startSetup
      throw (IO.userError "injected Activity owner setup failure")) Task.Priority.dedicated
  }
  let configured := {
    runtime service handlers effects (maxConcurrentActivities := 1)
      (activitySlotSupplier := ← Temporal.Worker.SlotSupplier.fixed 1) with
    workerCommands := some commands
  }
  let .ok supervisor ← Temporal.Worker.Runtime.ActivitySupervisor.create configured signals
    | fail "could not create the Activity supervisor"
  let .ok () ← supervisor.submitReserved activityTask (← supervisor.reserve)
    | fail "Activity submission failed before asynchronous setup"
  let registered ← commands.size
  startSetup.resolve (some ())
  supervisor.requestClose
  let .ok () ← supervisor.reap | fail "the Activity supervisor failed to drain"
  let some error ← supervisor.failure? | fail "the reaper lost the Activity setup failure"
  expect (error.phase == .supervisor && error.detail.contains "could not be joined")
    "the reaper did not observe the failed Activity owner task"
  expectEq registered 1 "the Activity token was not registered before setup"
  expectEq (← commands.size) 0 "the failed Activity owner leaked its token after reaping"
  expectEq (← supervisor.snapshot).owned 0 "the failed Activity owner leaked its slot"

private def testExactGenerationOwnsConcurrentTaskLifecycle : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000aa"
  let generationAcquires ← IO.mkRef (0 : Nat)
  let generationEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let generationExited : IO.Promise (Option Unit) ← IO.Promise.new
  let unscopedCalls ← IO.mkRef (0 : Nat)
  let events ← IO.mkRef (#[] : Array String)
  let workflowDelivered ← IO.mkRef false
  let activityDelivered ← IO.mkRef false
  let workflowCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let activityHeartbeat : IO.Promise (Option Unit) ← IO.Promise.new
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activitySettled : IO.Promise (Option Unit) ← IO.Promise.new
  let unscoped := baseService
    (fun _ _ => do
      unscopedCalls.modify (· + 1)
      pure (.error unavailable))
    (fun _ _ => do
      unscopedCalls.modify (· + 1)
      pure (.error unavailable))
  let generationBase := baseService
    (fun cancellation _ => do
      events.modify (·.push "g:workflow-poll")
      if !(← workflowDelivered.get) then
        workflowDelivered.set true
        pure (.ok (some (workflowTask (ByteArray.mk #[0x77]))))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun cancellation _ => do
      events.modify (·.push "g:activity-poll")
      if !(← activityDelivered.get) then
        activityDelivered.set true
        pure (.ok (some activityTask))
      else
        activityRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let generation : Service := {
    generationBase with
    namespaceIdentity := fun namespaceName => do
      events.modify (·.push "g:namespace")
      expectEq namespaceName "default"
        "worker generation probe changed the namespace name"
      pure (.ok expectedNamespaceIdentity)
    getHistoryPage := fun _ _ => do
      events.modify (·.push "g:history")
      pure (.ok { history := some {} })
    completeWorkflowTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "generation workflow completion omitted its resource ID"
      events.modify (·.push "g:workflow-complete")
      workflowCompleted.resolve (some ())
      pure (.ok {})
    heartbeatActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "generation activity heartbeat omitted its resource ID"
      events.modify (·.push "g:activity-heartbeat")
      activityHeartbeat.resolve (some ())
      pure (.ok {})
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "generation activity interruption omitted its resource ID"
      let some failure := request.failure
        | fail "generation activity interruption omitted its failure"
      expectWorkerShutdownFailure failure "generation activity interruption"
      events.modify (·.push "g:activity-fail")
      activitySettled.resolve (some ())
      pure (.ok ())
  }
  let generationHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
    activity := fun context => do
      match ← context.heartbeat none with
      | .error error => return .error s!"heartbeat failed: {repr error}"
      | .ok _ => pure ()
      Grpc.Cancellation.wait context.cancellation
      pure (.ok (.canceled none))
  }
  let selected :=
    Temporal.Worker.Runtime.Runtime.createForTest unscoped
      "default" "queue-1" "worker-1" generationHandlers
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        generationAcquires.modify (· + 1)
        generationEntered.resolve (some ())
        let result ← action generation
        generationExited.resolve (some ())
        pure (.ok result))
  let owner ← match ← selected.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"generation-scoped worker start failed: {repr error}"
  awaitSignal generationEntered
  expect (!(← generationExited.isResolved))
    "worker generation scope ended while poll/task owners were still live"
  awaitSignal workflowCompleted
  awaitSignal activityHeartbeat
  awaitSignal activityRepoll
  expect (!(← activitySettled.isResolved))
    "activity settled before the concurrent generation-scoped repoll"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"generation-scoped worker close failed: {repr error}"
  awaitSignal generationExited
  awaitSignal activitySettled
  expectEq (← generationAcquires.get) 1
    "one worker lifecycle selected more than one transport generation"
  expectEq (← unscopedCalls.get) 0
    "a task-token lifecycle escaped to the unscoped service"
  let recorded ← events.get
  expectEq recorded[0]? (some "g:namespace")
    "worker polling began before same-generation namespace proof"
  for required in #[
      "g:workflow-poll", "g:history", "g:workflow-complete",
      "g:activity-poll", "g:activity-heartbeat", "g:activity-fail"] do
    expect (recorded.contains required)
      s!"generation-scoped task lifecycle omitted {required}: {repr recorded}"

private def testExactGenerationRetriesLocalPollDeadline : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000bc"
  let workflowPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun cancellation _ => do
      let count ← workflowPolls.get
      workflowPolls.set (count + 1)
      if count == 0 then
        pure (.error localDeadlineExceeded)
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        workflowExited.resolve (some ())
        pure (.error ownerCancelled))
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let service : Service := {
    service with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        pure (.ok (← action service)))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"local-deadline worker start failed: {repr error}"
  awaitSignal workflowRepoll
  awaitSignal activityEntered
  expectEq (← workflowPolls.get) 2
    "local poll deadline did not repoll on the exact generation"
  expectEq (← sleeps.get) 1
    "local poll deadline did not use the bounded retry delay once"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"owner-cancelled exact worker close failed: {repr error}"
  awaitSignal workflowExited
  awaitSignal activityExited

private def testLocalPollDeadlineSuccessResetsStreak : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun cancellation _ => do
      let call ← workflowPolls.modifyGet fun current =>
        (current, current + 1)
      if call == 0 then
        pure (.error localDeadlineExceeded)
      else if call == 1 then
        pure (.ok none)
      else if call == 2 then
        pure (.error localDeadlineExceeded)
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        workflowExited.resolve (some ())
        pure (.error ownerCancelled))
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let owner ← match ← (runtime service handlers effects).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"deadline-reset worker start failed: {repr error}"
  awaitSignal workflowRepoll
  awaitSignal activityEntered
  expectEq (← workflowPolls.get) 4
    "successful empty poll did not reset the local deadline streak"
  expectEq (← sleeps.get) 2
    "reset local deadlines did not each receive one retry delay"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"deadline-reset worker close failed: {repr error}"
  awaitSignal workflowExited
  awaitSignal activityExited

private def testConsecutiveLocalPollDeadlinesFail : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      let call ← workflowPolls.modifyGet fun current =>
        (current, current + 1)
      if call == 0 then awaitSignal activityEntered else pure ()
      pure (.error localDeadlineExceeded))
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let owner ← match ← (runtime service handlers effects).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"consecutive-deadline worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "two consecutive local poll deadlines reported success"
  | .error error =>
      expectEq error.phase .workflowPoll
        "workflow local deadline limit changed its phase"
      match error.client with
      | some (.transport .localDeadlineExceeded) => pure ()
      | other =>
          fail s!"workflow deadline transport provenance changed: {repr other}"
      expect (error.detail.contains
        (toString Temporal.Worker.Runtime.maximumConsecutiveLocalPollDeadlines))
        "workflow local deadline limit lost its configured bound"
  awaitSignal activityExited
  expectEq (← workflowPolls.get) 2
    "workflow local deadline limit changed its poll count"
  expectEq (← sleeps.get) 1
    "second consecutive local deadline slept before failing"
  match ← owner.close with
  | .error error =>
      match error.client with
      | some (.transport .localDeadlineExceeded) => pure ()
      | other =>
          fail s!"repeated join changed deadline failure: {repr other}"
  | .ok () => fail "failed consecutive-deadline worker close reported success"

private def testCloseWinsDuringLocalPollDeadlineDelay : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let delayEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseDelay : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => do
      workflowPolls.modify (· + 1)
      awaitSignal activityEntered
      pure (.error localDeadlineExceeded))
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => do
      sleeps.modify (· + 1)
      delayEntered.resolve (some ())
      awaitSignal releaseDelay
  }
  let owner ← match ← (runtime service handlers effects).start with
    | .ok owner => pure owner
    | .error error => fail s!"deadline-delay worker start failed: {repr error}"
  awaitSignal delayEntered
  owner.requestClose
  releaseDelay.resolve (some ())
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"shutdown during deadline delay failed: {repr error}"
  awaitSignal activityExited
  expectEq (← workflowPolls.get) 1
    "shutdown during the retry delay issued another workflow poll"
  expectEq (← sleeps.get) 1
    "shutdown during the retry delay changed delay ownership"

private def testLocalPollDeadlineStreaksAreIndependent : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let service := baseService
    (fun cancellation _ => do
      let call ← workflowPolls.modifyGet fun current =>
        (current, current + 1)
      if call == 0 then
        pure (.error localDeadlineExceeded)
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        workflowExited.resolve (some ())
        pure (.error ownerCancelled))
    (fun cancellation _ => do
      let call ← activityPolls.modifyGet fun current =>
        (current, current + 1)
      if call == 0 then
        pure (.error localDeadlineExceeded)
      else
        activityRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        activityExited.resolve (some ())
        pure (.error ownerCancelled))
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
  }
  let owner ← match ← (runtime service handlers effects).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"independent-deadline worker start failed: {repr error}"
  awaitSignal workflowRepoll
  awaitSignal activityRepoll
  expectEq (← workflowPolls.get) 2
    "workflow deadline streak did not retain its own retry"
  expectEq (← activityPolls.get) 2
    "activity deadline streak did not retain its own retry"
  expectEq (← sleeps.get) 2
    "independent local deadlines shared a retry budget"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"independent-deadline worker close failed: {repr error}"
  awaitSignal workflowExited
  awaitSignal activityExited

/--
Transport-failure regression guard: a retirement-class transport failure on
the retained worker generation poisons exactly that generation.  Escalating a
dead long-lived connection to a fatal worker error would kill the worker on
every load-balancer reset; the generation supervisor must instead retire the
poisoned generation and rebuild.  Java-SDK parity
(`io.temporal.internal.worker.Poller`): the poll failure is logged, the poller
backs off, and polling resumes over a reconnected channel — the process never
dies.  This test proves the failed exact generation is retired once, a fresh
connection generation is selected after one bounded backoff, and polling
continues on it; the ambiguous poll is never replayed inside the poisoned
generation.
-/
private def testRetirementClassPollFailureSelectsFreshGeneration : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000bb"
  let connectCount ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (#[] : Array Nat)
  let shared ← retirementTestChannel connectCount closes
  let generationRuns ← IO.mkRef (0 : Nat)
  let workflowPolls ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let reports ← IO.mkRef (#[] : Array String)
  let secondGenerationRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let exactStatus := Grpc.Status.error .cancelled
    "peer cancelled the retained worker generation"
  let selectedService := baseService
    (fun _ _ => fail "ungated retirement workflow poll was invoked")
    (blockingActivityPoll activityEntered activityExited activityCalls
      ownerCancelled)
  let selectedService : Service := {
    selectedService with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
    reportWorkerReconnect := fun detail => reports.modify (·.push detail)
  }
  let runGeneration :
      Temporal.Worker.Runtime.GenerationRunner := fun action =>
    Grpc.ManagedChannel.TestSupport.withGeneration
        shared fun generation => do
      let run ← generationRuns.modifyGet fun value => (value, value + 1)
      let gatedService : Service :=
        if run == 0 then {
          selectedService with
          pollWorkflowTask := fun _ _ => do
            workflowPolls.modify (· + 1)
            awaitSignal activityEntered
            let result ← generation.invoke fun resource _ => do
              expectEq resource 100
                "peer cancellation reached the wrong retained resource"
              pure (.error (.rpc exactStatus) :
                Except Grpc.UnaryCall.Error
                  (Option Temporal.WorkerClient.PollWorkflowResponse))
            pure (result.mapError .transport)
        }
        else {
          selectedService with
          pollWorkflowTask := fun cancellation _ => do
            secondGenerationRepoll.resolve (some ())
            Grpc.Cancellation.wait cancellation
            pure (.error ownerCancelled)
        }
      pure (.ok (← action gatedService))
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest selectedService
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some runGeneration)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"retirement test start failed: {repr error}"
  awaitSignal secondGenerationRepoll
  expectEq (← generationRuns.get) 2
    "retirement-class poll failure did not rebuild exactly one fresh generation"
  expectEq (← connectCount.get) 2
    "retirement-class poll failure did not select a fresh transport generation"
  expectEq (← workflowPolls.get) 1
    "the ambiguous poll was replayed within the poisoned generation"
  expectEq (← sleeps.get) 1
    "generation rebuild did not use exactly one bounded reconnect delay"
  expectEq (← closes.get) #[100]
    "sticky peer cancellation did not retire its exact generation once"
  let recordedReports ← reports.get
  expectEq recordedReports.size 1
    "the generation rebuild was not reported exactly once"
  expect (recordedReports[0]!.contains "rebuilding")
    "the rebuild report lost its reconnect context"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"rebuilt worker lost its clean close: {repr error}"
  awaitSignal activityExited
  match ← Grpc.ManagedChannel.close shared with
  | .ok () => pure ()
  | .error error => fail s!"retirement test shared close failed: {repr error}"
  expectEq (← closes.get) #[100, 101]
    "retirement test changed exact generation close ownership"

/--
Java-SDK parity for the reconnect supervisor (`io.temporal.internal.worker.
Poller` + `BackoffThrottler`: unbounded attempts, exponential backoff from
100 ms doubling to a 60 s cap, reset by success).  A transport poll failure
inside a generation and a transport connect failure of the generation runner
itself must each rebuild a NEW generation and continue polling — the third
generation settles a real workflow task — while the backoff resets once a
rebuilt generation proves the connection with its namespace probe.  A
supervisor-fatal regression — retiring the worker on a transport failure
instead of rebuilding — stops after the first failure, so the settled-task
and repoll signals never resolve and this test fails.
-/
private def testTransportPollFailureRebuildsGenerationAndContinuesPolling :
    IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000cd"
  let generationRuns ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let reports ← IO.mkRef (#[] : Array String)
  let unscopedCalls ← IO.mkRef (0 : Nat)
  let healthyDelivered ← IO.mkRef false
  let taskSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let finalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let unscoped := baseService
    (fun _ _ => do
      unscopedCalls.modify (· + 1)
      pure (.error unavailable))
    (fun _ _ => do
      unscopedCalls.modify (· + 1)
      pure (.error unavailable))
  let generationService := fun (run : Nat) =>
    let base := baseService
      (fun cancellation _ => do
        if run == 0 then
          pure (.error unavailable)
        else if run == 2 then
          if !(← healthyDelivered.get) then
            healthyDelivered.set true
            pure (.ok (some workflowTask))
          else
            pure (.error unavailable)
        else
          finalRepoll.resolve (some ())
          Grpc.Cancellation.wait cancellation
          pure (.error ownerCancelled))
      (fun cancellation _ => do
        Grpc.Cancellation.wait cancellation
        pure (.error ownerCancelled))
    ({ base with
      namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
      completeWorkflowTask := fun request => do
        expectWorkflowResourceId request.resource_id
          "rebuilt-generation completion omitted its workflow resource ID"
        completedRequests.modify (·.push request)
        taskSettled.resolve (some ())
        pure (.ok {})
    } : Service)
  let runGeneration :
      Temporal.Worker.Runtime.GenerationRunner := fun action => do
    let run ← generationRuns.modifyGet fun value => (value, value + 1)
    if run == 1 then
      pure (.error (.rpc (Grpc.Status.error .unavailable
        "reconnect attempt could not open the Temporal channel")))
    else
      pure (.ok (← action (generationService run)))
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun milliseconds => sleeps.modify (·.push milliseconds)
    reportWorkerReconnect := fun detail => reports.modify (·.push detail)
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest unscoped
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some runGeneration)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"rebuild worker start failed: {repr error}"
  awaitSignal taskSettled
  awaitSignal finalRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"rebuilt worker lost its clean close: {repr error}"
  expectEq (← generationRuns.get) 4
    "transport failures did not rebuild exactly the expected generations"
  expectEq (← sleeps.get) #[100, 200, 100]
    "reconnect backoff lost its exact doubling-and-reset delay sequence"
  let recordedReports ← reports.get
  expectEq recordedReports.size 3
    "each generation rebuild was not reported exactly once"
  expect (recordedReports.all (·.contains "rebuilding"))
    "a rebuild report lost its reconnect context"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the rebuilt generation did not settle its workflow task exactly once"
  expect (completions[0]!.task_token == workflowTask.task_token)
    "the rebuilt generation changed the opaque workflow task token"
  expectEq (← unscopedCalls.get) 0
    "a rebuilt-generation call escaped to the unscoped service"

/-- A settled task-local failure continues inside the same generation. -/
private def testTaskLocalWorkflowFailureContinuesWithoutRebuild :
    IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000ce"
  let generationRuns ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let reports ← IO.mkRef (0 : Nat)
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let token := ByteArray.mk #[0x99, 0x00, 0xff, 0x9a]
  let good := {
    workflowTask with
    task_token := ByteArray.mk #[0x9b, 0x00, 0xff, 0x9c]
  }
  let base := baseService
    (fun cancellation _ => do
      let call ← workflowCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal activityEntered
        pure (.ok (some {
          task_token := token
          workflow_execution := some { workflow_id := workflowResourceId }
        }))
      else if call == 1 then
        pure (.ok (some good))
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (blockingActivityPoll activityEntered activityExited activityCalls)
  let service : Service := {
    base with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
    failWorkflowTask := fun request => do
      failedRequests.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun request => do
      completedRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
    reportWorkerReconnect := fun _ => reports.modify (· + 1)
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        generationRuns.modify (· + 1)
        pure (.ok (← action service)))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"protocol-failure worker start failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  expectEq (← generationRuns.get) 1
    "a settled task-local failure rebuilt the connection generation"
  expectEq (← sleeps.get) 0
    "a settled task-local failure entered the reconnect delay"
  expectEq (← reports.get) 0
    "a settled task-local failure reported a reconnect"
  expectEq (← activityCalls.get) 1
    "a settled task-local failure released or duplicated the activity poll owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"a settled task-local failure killed its generation: {repr error}"
  awaitSignal activityExited
  let failures ← failedRequests.get
  expectEq failures.size 1
    "the malformed workflow task was not settled exactly once"
  expect (failures[0]!.task_token == token)
    "the malformed workflow settlement changed the opaque task token"
  expectEq failures[0]!.cause.toInt32
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
    "the malformed workflow task changed its generic Temporal failure cause"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the valid successor was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    "the valid successor changed its opaque task token"

/--
Fail-closed boundary on the rebuild path: a rebuilt generation whose
namespace probe answers with a different immutable identity is a
worker-authentication/configuration failure and must retire the worker
instead of retrying.
-/
private def testRebuiltGenerationNamespaceMismatchStaysFatal : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000cf"
  let generationRuns ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let firstService :=
    let base := baseService
      (fun _ _ => pure (.error unavailable))
      (fun cancellation _ => do
        Grpc.Cancellation.wait cancellation
        pure (.error ownerCancelled))
    ({ base with
      namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
    } : Service)
  let mismatchedService :=
    let base := baseService
      (fun _ _ => fail "a mismatched generation reached workflow polling")
      (fun _ _ => fail "a mismatched generation reached activity polling")
    ({ base with
      namespaceIdentity := fun _ =>
        pure (.ok "11111111-1111-1111-1111-111111111111")
    } : Service)
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun milliseconds => sleeps.modify (·.push milliseconds)
    reportWorkerReconnect := fun _ => pure ()
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest firstService
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        let run ← generationRuns.modifyGet fun value => (value, value + 1)
        pure (.ok (← action
          (if run == 0 then firstService else mismatchedService))))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"mismatch worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "a mismatched rebuilt namespace reported clean completion"
  | .error error =>
      expectEq error.phase .configuration
        "a mismatched rebuilt namespace changed its failure phase"
      match error.client with
      | some .invalidNamespaceResponse => pure ()
      | other =>
          fail s!"a mismatched rebuilt namespace changed provenance: {repr other}"
  expectEq (← generationRuns.get) 2
    "the namespace mismatch was not observed on exactly the rebuilt generation"
  expectEq (← sleeps.get) #[100]
    "the first rebuild did not use exactly the initial reconnect delay"
  match ← owner.close with
  | .error error =>
      expectEq error.phase .configuration
        "close lost the rebuilt-generation namespace mismatch"
  | .ok () => fail "a namespace-mismatched worker close reported success"

/--
With no caller-supplied namespace identity, the runtime resolves the
immutable server namespace ID from the first generation's DescribeNamespace,
pins that observation, and verifies every rebuilt generation against it: the
worker starts without any identity argument, and a rebuilt generation
answering with a different identity is still fatal.
-/
private def testNamespaceIdentityIsResolvedInternallyAndPinned : IO Unit := do
  let firstObservedIdentity :=
    "00000000-0000-0000-0000-0000000000da"
  let generationRuns ← IO.mkRef (0 : Nat)
  let identityProbes ← IO.mkRef (0 : Nat)
  let firstService :=
    let base := baseService
      (fun _ _ => pure (.error unavailable))
      (fun cancellation _ => do
        Grpc.Cancellation.wait cancellation
        pure (.error ownerCancelled))
    ({ base with
      namespaceIdentity := fun _ => do
        identityProbes.modify (· + 1)
        pure (.ok firstObservedIdentity)
    } : Service)
  let driftedService :=
    let base := baseService
      (fun _ _ => fail "a drifted generation reached workflow polling")
      (fun _ _ => fail "a drifted generation reached activity polling")
    ({ base with
      namespaceIdentity := fun _ =>
        pure (.ok "22222222-2222-2222-2222-222222222222")
    } : Service)
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => pure ()
    reportWorkerReconnect := fun _ => pure ()
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest firstService
      "default" "queue-1" "worker-1" handlers effects
      (runWorkerGenerationForTest := some fun action => do
        let run ← generationRuns.modifyGet fun value => (value, value + 1)
        pure (.ok (← action
          (if run == 0 then firstService else driftedService))))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"internal namespace resolution start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "a drifted rebuilt namespace reported clean completion"
  | .error error =>
      expectEq error.phase .configuration
        "a drifted rebuilt namespace changed its failure phase"
      match error.client with
      | some .invalidNamespaceResponse => pure ()
      | other =>
          fail s!"a drifted rebuilt namespace changed provenance: {repr other}"
  expectEq (← generationRuns.get) 2
    "the pinned first observation was not verified on exactly the rebuilt \
      generation"
  expectEq (← identityProbes.get) 1
    "the first generation did not resolve the namespace identity exactly once"
  match ← owner.close with
  | .error error =>
      expectEq error.phase .configuration
        "close lost the internally pinned namespace mismatch"
  | .ok () => fail "an identity-drifted worker close reported success"

/--
A close requested during the reconnect backoff stops the supervisor without
building another generation, and the worker settles cleanly.
-/
private def testCloseDuringReconnectDelayStopsRebuilding : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000d0"
  let generationRuns ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let delayEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseDelay : IO.Promise (Option Unit) ← IO.Promise.new
  let base := baseService
    (fun _ _ => pure (.error unavailable))
    (fun cancellation _ => do
      Grpc.Cancellation.wait cancellation
      pure (.error ownerCancelled))
  let service : Service := {
    base with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => do
      sleeps.modify (· + 1)
      delayEntered.resolve (some ())
      awaitSignal releaseDelay
    reportWorkerReconnect := fun _ => pure ()
  }
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        generationRuns.modify (· + 1)
        pure (.ok (← action service)))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"delay-close worker start failed: {repr error}"
  awaitSignal delayEntered
  owner.requestClose
  releaseDelay.resolve (some ())
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"close during the reconnect delay failed: {repr error}"
  expectEq (← generationRuns.get) 1
    "close during the reconnect delay built another generation"
  expectEq (← sleeps.get) 1
    "close during the reconnect delay changed delay ownership"

/--
The startup generation stays fail-fast: a transport failure before the first
generation ever starts is returned synchronously by `start` and is not
retried, exactly as before reconnect supervision existed.
-/
private def testStartupGenerationFailureFailsStartSynchronously : IO Unit := do
  let generationRuns ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let service := baseService
    (fun _ _ => fail "a failed startup generation reached workflow polling")
    (fun _ _ => fail "a failed startup generation reached activity polling")
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => sleeps.modify (· + 1)
    reportWorkerReconnect := fun _ => pure ()
  }
  let exactStatus := Grpc.Status.error .unavailable
    "startup connect failed"
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" handlers effects
      (namespaceIdentity := "00000000-0000-0000-0000-0000000000d1")
      (runWorkerGenerationForTest := some fun _ => do
        generationRuns.modify (· + 1)
        pure (.error (.rpc exactStatus)))
  match ← configured.start with
  | .ok owner =>
      owner.requestClose
      discard <| owner.close
      fail "a failed startup generation reached worker startup"
  | .error error =>
      expectEq error.phase .supervisor
        "a failed startup generation changed its failure phase"
      expectEq error.peerStatus? (some exactStatus)
        "a failed startup generation changed its exact peer status"
  expectEq (← generationRuns.get) 1
    "a failed startup generation was retried"
  expectEq (← sleeps.get) 0
    "a failed startup generation entered the reconnect delay"

/--
The connection owner is authoritative for the polled queue, identity, and
local request ceiling: a record update on a connection-backed runtime is
rebound to the connection's published values before any poller starts, so
`Owner.taskQueue` and the polled queue can never diverge. The shared-queue
default also holds here: the restored queue is exactly the provider's queue,
with no suffix.
-/
private def testConnectionAuthorityRebindsQueueAndIdentity : IO Unit := do
  let connection ← match ← Temporal.Worker.Connection.createWithHooks
      (pure (.ok {
        address := "http://127.0.0.1:1"
        temporalNamespace := "authority-namespace"
        taskQueue := "authority-queue"
        maxSendMessageBytes := 65536
        maxReceiveMessageBytes := 131072
      })) {} with
    | .ok owner => pure owner
    | .error error =>
        fail s!"authority connection acquisition failed: {repr error}"
  try
    let options : Temporal.Worker.WorkerOptions := {
      expectedNamespaceIdentity := some "authority-namespace-id"
      maxConcurrentWorkflowTasks := 3
      maxConcurrentActivities := 7
      maxConcurrentLocalActivities := 5
      maxConcurrentActivityPollers := 2
      maxConcurrentNexusPollers := 4
      sticky := some {
        taskQueue := "authority-sticky"
        maxCachedWorkflows := 13
        scheduleToStartTimeoutSeconds := 17
        pollerCount := 1
      }
      defaultActivityHeartbeatThrottleMilliseconds := 111
      maximumActivityHeartbeatThrottleMilliseconds := 222
      localActivityTimeoutBufferMilliseconds := 333
      maxEagerActivityReservationsPerWorkflowTask := 6
      workflowPollerScalingMinimum := some 1
      activityPollerScalingMinimum := some 2
      nexusPollerScalingMinimum := some 3
      taskQueueActivitiesPerSecond := some 1.5
      workerActivitiesPerSecond := some 2.5
      workerLocalActivitiesPerSecond := some 3.5
      workerHeartbeatIntervalMilliseconds := 1234
    }
    let base := Temporal.Worker.Runtime.Runtime.ofConnectionWithOptions
      connection handlers options
    expectEq base.namespaceIdentity "authority-namespace-id"
      "structured Worker options lost the expected namespace identity"
    expect (base.maxConcurrentWorkflowTasks == 3 &&
        base.maxConcurrentActivities == 7 &&
        base.maxConcurrentLocalActivities == 5 &&
        base.maxConcurrentActivityPollers == 2 &&
        base.maxConcurrentNexusPollers == 4 &&
        base.sticky.any (fun sticky =>
          sticky.taskQueue == "authority-sticky" &&
            sticky.maxCachedWorkflows == 13 &&
            sticky.scheduleToStartTimeoutSeconds == 17 &&
            sticky.pollerCount == 1) &&
        base.defaultActivityHeartbeatThrottleMilliseconds == 111 &&
        base.maximumActivityHeartbeatThrottleMilliseconds == 222 &&
        base.localActivityTimeoutBufferMilliseconds == 333 &&
        base.maxEagerActivityReservationsPerWorkflowTask == 6 &&
        base.workflowPollerScalingMinimum == some 1 &&
        base.activityPollerScalingMinimum == some 2 &&
        base.nexusPollerScalingMinimum == some 3 &&
        base.taskQueueActivitiesPerSecond == some 1.5 &&
        base.workerActivitiesPerSecond == some 2.5 &&
        base.workerLocalActivitiesPerSecond == some 3.5 &&
        base.workerHeartbeatIntervalMilliseconds == 1234)
      "structured Worker options changed configured production fields"
    expectEq base.workflowTaskCompletionMaximumRequestBytes 65536
      "production Runtime lost the connection's outbound request ceiling"
    let hijacked := {
      base with
      temporalNamespace := "hijacked-namespace"
      taskQueue := "hijacked-queue"
      identity := "hijacked-identity"
      workflowTaskCompletionMaximumRequestBytes := 1
    }
    let restored := hijacked.withConnectionAuthority connection
    expectEq restored.taskQueue connection.taskQueue
      "connection authority did not restore the polled task queue"
    expectEq restored.temporalNamespace connection.temporalNamespace
      "connection authority did not restore the namespace"
    expectEq restored.identity connection.identity
      "connection authority did not restore the worker identity"
    expectEq restored.workflowTaskCompletionMaximumRequestBytes
      connection.maxSendMessageBytes
      "connection authority did not restore the outbound request ceiling"
    expectEq restored.taskQueue "authority-queue"
      "the shared-queue default changed the connection's polled queue"
  finally
    match ← connection.close with
    | .ok () => pure ()
    | .error _ => fail "authority connection close failed"

/-!
## Activity registry and workflow-handler seam
-/

private abbrev RegistryContext := Temporal.Worker.Runtime.ActivityContext
private abbrev EnvelopePayloads := Temporal.Payloads.Payloads

private def fastLiveness : Temporal.Worker.Liveness.Effects :=
  { sleepMilliseconds := fun _ _ => IO.sleep 1 }

private def echoDecode (input : EnvelopePayloads) : Except Temporal.Payloads.Error String :=
  Temporal.Payloads.stringAt input.payloads 0 "value"

private def echoEncode (value : String) : EnvelopePayloads :=
  { payloads := #[Temporal.Payloads.stringPayload value] }

private def echoInput (value : String) : EnvelopePayloads :=
  { payloads := #[Temporal.Payloads.stringPayload value] }

private def taggedCodec
    (tag context : String) : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[
      Temporal.Payloads.stringPayload tag,
      Temporal.Payloads.stringPayload value
    ]
  }
  decode := fun payloads => do
    if payloads.payloads.size != 2 then
      throw (.payloadCount context 2 payloads.payloads.size)
    let observedTag ← Temporal.Payloads.stringAt payloads.payloads 0 "tag"
    if observedTag != tag then
      throw (.invalidResult s!"{context} tag")
    Temporal.Payloads.stringAt payloads.payloads 1 "value"
}

private def activityEnvelopeStage : Temporal.PayloadCodec.Stage := {
  name := "test-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "E".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "E".toUTF8 do
      throw "test envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def activityEnvelopeChain : Temporal.PayloadCodec.Chain :=
  match Temporal.PayloadCodec.Chain.create #[activityEnvelopeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def sharedActivityDefinition :
    Temporal.Activity.Definition String String := {
  name := "SharedContractActivity"
  inputCodec := taggedCodec "shared-input" "shared Activity input"
  outputCodec := taggedCodec "shared-output" "shared Activity output"
  payloadCodecs := activityEnvelopeChain
}

private def registryTask
    (activityName : String)
    (input : Option EnvelopePayloads := some (echoInput "abc")) :
    Temporal.WorkerClient.PollActivityResponse := {
  activityTask with
  activity_type := some { name := activityName }
  input
}

private def registryContext
    (task : Temporal.WorkerClient.PollActivityResponse)
    (shutdown : Grpc.Cancellation)
    (heartbeats : IO.Ref Nat) : IO RegistryContext := do
  let cancellation ← Grpc.Cancellation.create
  pure {
    task
    shutdown
    cancellation
    cancellationInfo := pure none
    heartbeat := fun _ => do
      heartbeats.modify (· + 1)
      pure (.ok ())
  }

private def testActivityContextHeartbeatDetails : IO Unit := do
  let shutdown ← Grpc.Cancellation.create
  let recorded ← IO.mkRef (none : Option (Option EnvelopePayloads))
  let codec : Temporal.Payloads.Codec String := {
    encode := echoInput
    decode := echoDecode
  }
  let baseTask := registryTask "EchoActivity"
  let context ← registryContext baseTask shutdown (← IO.mkRef 0)
  expect (!context.hasHeartbeatDetails)
    "an Activity without retry details reported heartbeat details"
  match context.getHeartbeatDetails codec with
  | .ok none => pure ()
  | _ => fail "an Activity without retry details decoded a value"
  let retryContext := { context with
    task := { baseTask with heartbeat_details := some (echoInput "checkpoint") }
    heartbeat := fun details => do
      recorded.set (some details)
      pure (.ok ())
  }
  expect retryContext.hasHeartbeatDetails
    "retry heartbeat details were not detected"
  match retryContext.getHeartbeatDetails codec with
  | .ok (some "checkpoint") => pure ()
  | _ => fail "retry heartbeat details did not use the supplied codec"
  match ← retryContext.recordHeartbeat codec "next-checkpoint" with
  | .error error => fail s!"typed Activity heartbeat failed: {repr error}"
  | .ok () => pure ()
  match ← recorded.get with
  | some (some details) =>
      match echoDecode details with
      | .ok "next-checkpoint" => pure ()
      | _ => fail "typed Activity heartbeat changed its encoded details"
  | _ => fail "typed Activity heartbeat omitted its encoded details"
  let malformed := { retryContext with
    task := { baseTask with heartbeat_details := some {} }
  }
  match malformed.getHeartbeatDetails codec with
  | .error _ => pure ()
  | .ok _ => fail "malformed retry heartbeat details were accepted"

private def replyDocument
    (reply : Temporal.Worker.Runtime.ActivityReply) : IO String := do
  match reply with
  | .completed (some payloads) =>
      match Temporal.Payloads.stringAt payloads.payloads 0 "value" with
      | .ok value => pure value
      | .error error => fail s!"completed reply payload was invalid: {repr error}"
  | .completed none => fail "completed reply omitted its payloads"
  | .failed failure => fail s!"reply unexpectedly failed: {failure.«message»}"
  | .canceled _ => fail "reply was unexpectedly canceled"
  | .willCompleteAsync => fail "reply unexpectedly deferred completion"

private def expectFailedReply
    (reply : Temporal.Worker.Runtime.ActivityReply)
    (fragment : String) (detail : String) : IO Unit := do
  match reply with
  | .failed failure =>
      expect ((failure.«message».splitOn fragment).length > 1)
        s!"{detail}: failure message lost '{fragment}': {failure.«message»}"
  | .completed _ => fail s!"{detail}: reply unexpectedly completed"
  | .canceled _ => fail s!"{detail}: reply was unexpectedly canceled"
  | .willCompleteAsync => fail s!"{detail}: reply unexpectedly deferred completion"

private def testRegistryRegistrationIsUnambiguous : IO Unit := do
  let handler := fun (value : String) (_ : RegistryContext)
      (_ : Grpc.Cancellation) =>
    pure (.ok value : Except Temporal.Payloads.ActivityError String)
  let some registry := (Temporal.Worker.Runtime.Registry.empty).register?
      exampleActivityType echoDecode echoEncode handler
    | fail "a fresh activity registration was rejected"
  expectEq registry.names #[exampleActivityType]
    "a registered activity name was lost"
  expect ((registry.register?
      exampleActivityType echoDecode echoEncode handler).isNone)
    "a duplicate activity registration was accepted"
  expect (((Temporal.Worker.Runtime.Registry.empty).register? "" echoDecode echoEncode handler).isNone)
    "an empty activity name was accepted"
  expect (((Temporal.Worker.Runtime.Registry.empty).register?
      " \t" echoDecode echoEncode handler).isNone)
    "a blank activity name was accepted"
  let some both := registry.register?
      "SecondActivity" echoDecode echoEncode handler
    | fail "a second distinct activity registration was rejected"
  expectEq both.names #[exampleActivityType, "SecondActivity"]
    "registration order or names changed"

private def testRegistrySharedDefinitionUsesExactContract : IO Unit := do
  let observedInputs ← IO.mkRef (#[] : Array String)
  let handler : Temporal.Worker.Runtime.ActivityHandler String String :=
    fun value _ _ => do
      observedInputs.modify (·.push value)
      pure (.ok (value ++ "-handled"))
  let some registry :=
      (Temporal.Worker.Runtime.Registry.empty).registerDefinition?
        sharedActivityDefinition handler
    | fail "a shared Activity definition was rejected"
  expectEq registry.names #[sharedActivityDefinition.name]
    "shared Activity registration changed the definition name"
  expect ((registry.registerDefinition? sharedActivityDefinition handler).isNone)
    "shared Activity registration bypassed duplicate-name rejection"
  let unsafeDefinition := { sharedActivityDefinition with name := " " }
  expect (((Temporal.Worker.Runtime.Registry.empty).registerDefinition?
      unsafeDefinition handler).isNone)
    "shared Activity registration bypassed name validation"

  let shutdown ← Grpc.Cancellation.create
  let heartbeats ← IO.mkRef (0 : Nat)
  let encodedInput ← match
      sharedActivityDefinition.inputConverter.encode "contract-input" with
    | .ok payloads => pure payloads
    | .error error => fail s!"shared Activity input conversion failed: {repr error}"
  expect (encodedInput.payloads.all fun payload =>
      payload.data.extract 0 1 == "E".toUTF8)
    "shared Activity input bypassed its payload-codec chain"
  let context ← registryContext
    (registryTask sharedActivityDefinition.name (some encodedInput))
    shutdown heartbeats
  let reply ← match ← registry.dispatch context with
    | .ok reply => pure reply
    | .error detail => fail s!"shared Activity dispatch failed: {detail}"
  match reply with
  | .completed (some encodedOutput) =>
      expect (encodedOutput.payloads.all fun payload =>
          payload.data.extract 0 1 == "E".toUTF8)
        "shared Activity output bypassed its payload-codec chain"
      match sharedActivityDefinition.outputConverter.decode encodedOutput with
      | .ok value =>
          expectEq value "contract-input-handled"
            "shared Activity output did not round-trip through its definition"
      | .error error =>
          fail s!"shared Activity output codec rejected its result: {repr error}"
  | .completed none => fail "shared Activity dispatch omitted its encoded output"
  | .failed failure =>
      fail s!"shared Activity dispatch unexpectedly failed: {failure.«message»}"
  | .canceled _ => fail "shared Activity dispatch unexpectedly canceled"
  | .willCompleteAsync => fail "shared Activity dispatch unexpectedly deferred"
  expectEq (← observedInputs.get) #["contract-input"]
    "shared Activity dispatch did not use the definition input codec exactly once"

private def testRegistryAsyncDefinitionTransfersExactToken : IO Unit := do
  let observed ← IO.mkRef
    (none : Option (String × ByteArray × Bool))
  let handler : Temporal.Worker.Runtime.AsyncActivityHandler String String :=
    fun value context cancellation => do
      observed.set (some (value, context.task.task_token,
        ← Grpc.Cancellation.same cancellation context.cancellation))
      pure (.ok .willCompleteAsync)
  let some registry :=
      (Temporal.Worker.Runtime.Registry.empty).registerAsyncDefinition?
        sharedActivityDefinition handler
    | fail "asynchronous Activity definition was rejected"
  expect ((registry.registerAsyncDefinition?
      sharedActivityDefinition handler).isNone)
    "asynchronous Activity registration bypassed duplicate-name rejection"
  let shutdown ← Grpc.Cancellation.create
  let heartbeats ← IO.mkRef (0 : Nat)
  let token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
  let encodedInput ← match
      sharedActivityDefinition.inputConverter.encode "async-input" with
    | .ok payloads => pure payloads
    | .error error => fail s!"asynchronous Activity input failed: {repr error}"
  let context ← registryContext {
    registryTask sharedActivityDefinition.name (some encodedInput) with
    task_token := token
  } shutdown heartbeats
  match ← registry.dispatch context with
  | .ok .willCompleteAsync => pure ()
  | .ok _ => fail "asynchronous Activity returned a terminal reply"
  | .error detail => fail s!"asynchronous Activity dispatch failed: {detail}"
  expect ((← observed.get) == some ("async-input", token, true))
    "asynchronous Activity changed input, task token, or cancellation ownership"

private def testRegistryRoutesByActivityTypeWithDecodedInputs : IO Unit := do
  let echoInputs ← IO.mkRef (#[] : Array String)
  let reverseInputs ← IO.mkRef (#[] : Array String)
  let zeroArgumentCalls ← IO.mkRef (0 : Nat)
  let registry := Temporal.Worker.Runtime.Registry.empty (livenessEffects := fastLiveness)
  let some registry := registry.register? "EchoActivity" echoDecode echoEncode
      (fun value _ _ => do
        echoInputs.modify (·.push value)
        pure (.ok (value ++ "-echo")))
    | fail "echo registration was rejected"
  let some registry := registry.register? "ReverseActivity" echoDecode echoEncode
      (fun value _ _ => do
        reverseInputs.modify (·.push value)
        pure (.ok (String.ofList value.toList.reverse)))
    | fail "reverse registration was rejected"
  let some registry := registry.register?
      "ZeroArgumentActivity"
      (fun input =>
        if input.payloads.isEmpty then
          .ok ()
        else
          .error (.payloadCount "activity arguments" 0 input.payloads.size))
      echoEncode
      (fun _ context _ => do
        zeroArgumentCalls.modify (· + 1)
        let some input := context.task.input
          | fail "registered zero-argument Activity observed absent input"
        expect input.payloads.isEmpty
          "registered zero-argument Activity observed nonempty input"
        pure (.ok "zero"))
    | fail "zero-argument registration was rejected"
  let shutdown ← Grpc.Cancellation.create
  let heartbeats ← IO.mkRef (0 : Nat)
  let echoContext ← registryContext
    (registryTask "EchoActivity" (some (echoInput "abc"))) shutdown heartbeats
  let echoReply ← match ← registry.dispatch echoContext with
    | .ok reply => pure reply
    | .error detail => fail s!"echo dispatch failed: {detail}"
  expectEq (← replyDocument echoReply) "abc-echo"
    "echo activity result payload changed"
  let reverseContext ← registryContext
    (registryTask "ReverseActivity" (some (echoInput "abcd"))) shutdown heartbeats
  let reverseReply ← match ← registry.dispatch reverseContext with
    | .ok reply => pure reply
    | .error detail => fail s!"reverse dispatch failed: {detail}"
  expectEq (← replyDocument reverseReply) "dcba"
    "reverse activity result payload changed"
  let zeroContext ← registryContext
    (registryTask "ZeroArgumentActivity" none) shutdown heartbeats
  let zeroReply ← match ← registry.dispatch zeroContext with
    | .ok reply => pure reply
    | .error detail => fail s!"zero-argument dispatch failed: {detail}"
  expectEq (← replyDocument zeroReply) "zero"
    "zero-argument Activity result payload changed"
  expectEq (← echoInputs.get) #["abc"]
    "echo handler did not receive exactly its decoded input"
  expectEq (← reverseInputs.get) #["abcd"]
    "reverse handler did not receive exactly its decoded input"
  expectEq (← zeroArgumentCalls.get) 1
    "absent input did not execute the registered zero-argument Activity once"

private def testRegistryTaskLocalFailureShapes : IO Unit := do
  let handlerCalls ← IO.mkRef (0 : Nat)
  let registry := Temporal.Worker.Runtime.Registry.empty (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun value _ _ => do
        handlerCalls.modify (· + 1)
        pure (.ok value))
    | fail "echo registration was rejected"
  let shutdown ← Grpc.Cancellation.create
  let heartbeats ← IO.mkRef (0 : Nat)
  let dispatchReply := fun task => do
    let context ← registryContext task shutdown heartbeats
    match ← registry.dispatch context with
    | .ok reply => pure reply
    | .error detail =>
        fail s!"a task-local failure escalated to the worker: {detail}"
  expectFailedReply (← dispatchReply (registryTask "UnknownActivity"))
    "unsupported Temporal activity type 'UnknownActivity'"
    "an unroutable activity type changed its failure shape"
  expectFailedReply (← dispatchReply (registryTask "EchoActivity" none))
    "payload was invalid"
    "canonical empty input bypassed the registered codec"
  expectFailedReply (← dispatchReply {
      activityTask with
      activity_type := none
      input := some (echoInput "abc")
    })
    "omitted its type"
    "a missing-type task changed its failure shape"
  expectFailedReply
    (← dispatchReply (registryTask "EchoActivity" (some {
      payloads := #[{}]
    })))
    "payload was invalid"
    "a malformed nonempty payload changed its failure shape"
  expectEq (← handlerCalls.get) 0
    "a malformed or unroutable task reached a registered handler"

/--
A plain `String` handler error stays a message-only wire failure: no
application failure-info oneof is attached, exactly the pre-structured shape.
-/
private def testRegistryPlainStringFailureStaysMessageOnly : IO Unit := do
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "PlainFail" echoDecode echoEncode
      (fun (_ : String) (_ : RegistryContext) (_ : Grpc.Cancellation) =>
        pure (.error "plain failure detail"))
    | fail "plain-failure registration was rejected"
  let shutdown ← Grpc.Cancellation.create
  let heartbeats ← IO.mkRef (0 : Nat)
  let context ← registryContext (registryTask "PlainFail") shutdown heartbeats
  let reply ← match ← registry.dispatch
      context with
    | .ok reply => pure reply
    | .error detail => fail s!"plain-failure dispatch failed: {detail}"
  match reply with
  | .failed failure =>
      expectEq failure.«message» "plain failure detail"
        "the plain failure message changed"
      expect (applicationInfo? failure).isNone
        "a plain String failure gained application failure metadata"
  | .completed _ => fail "a failed plain body reported completion"
  | .canceled _ => fail "a failed plain body settled as canceled"
  | .willCompleteAsync => fail "a failed plain body deferred completion"

/--
A structured `ActivityFailure` reaches the wire: the runtime's
RespondActivityTaskFailed request carries application failure metadata with the
handler's failure type, non-retryable flag, and details payloads.
-/
private def testRegistryStructuredFailureReachesWire : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    registryTask "FailingActivity" (some (echoInput "order-41")) with
    task_token := ByteArray.mk #[0xb1, 0x00, 0xff, 0xb2]
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "FailingActivity" echoDecode echoEncode
      (fun (value : String) (_ : RegistryContext)
          (_ : Grpc.Cancellation) =>
        pure (.error (.application {
          «type» := "InvalidOrder"
          «message» := s!"{value} is invalid"
          nonRetryable := true
          details := some (echoInput value)
        })))
    | fail "structured-failure registration was rejected"
  let assembled := Temporal.Worker.Runtime.Handlers.ofRegistry
    (some #[exampleWorkflowType])
    (Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback fun _ =>
      pure (.ok { commands := #[completeCommand] }))
    registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"structured-failure worker start failed: {repr error}"
  awaitSignal settled
  -- The structured failure settles task-locally; the worker stays clean.
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"a structured activity failure killed the worker: {repr error}"
  awaitSignal workflowExited
  let failures ← failedRequests.get
  expectEq failures.size 1
    "the structured failure was not settled exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "the structured settlement changed the opaque task token"
  let some failure := failures[0]!.failure
    | fail "the structured settlement omitted its wire failure"
  expectEq failure.«message» "order-41 is invalid"
    "the structured failure message changed on the wire"
  let some info := applicationInfo? failure
    | fail "the structured settlement lost application failure metadata"
  expectEq info.«type» "InvalidOrder"
    "the structured failure type changed on the wire"
  expectEq info.non_retryable true
    "the structured non-retryable flag changed on the wire"
  let some details := info.details
    | fail "the structured settlement lost its details payloads"
  match Temporal.Payloads.stringAt details.payloads 0 "detail" with
  | .ok value =>
      expectEq value "order-41"
        "the structured failure details changed on the wire"
  | .error error =>
      fail s!"the structured failure details were invalid: {repr error}"

/-- A handler which never records a heartbeat must not acquire fake liveness. -/
private def testAsyncActivityHandoffSuppressesWorkerSettlement : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let handedOff : IO.Promise (Option Unit) ← IO.Promise.new
  let terminalCalls ← IO.mkRef (0 : Nat)
  let heartbeatCalls ← IO.mkRef (0 : Nat)
  let observedToken ← IO.mkRef ByteArray.empty
  let encodedInput ← match
      sharedActivityDefinition.inputConverter.encode "handoff" with
    | .ok payloads => pure payloads
    | .error error => fail s!"asynchronous handoff input failed: {repr error}"
  let exact := {
    registryTask sharedActivityDefinition.name (some encodedInput) with
    task_token := ByteArray.mk #[0xd1, 0x00, 0xff, 0xd2]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only async test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun _ => do
      heartbeatCalls.modify (· + 1)
      pure (.ok {})
    completeActivityTask := fun _ => do
      terminalCalls.modify (· + 1)
      pure (.ok ())
    failActivityTask := fun _ => do
      terminalCalls.modify (· + 1)
      pure (.ok ())
    cancelActivityTask := fun _ => do
      terminalCalls.modify (· + 1)
      pure (.ok ())
  }
  let some registry :=
      (Temporal.Worker.Runtime.Registry.empty
        (livenessEffects := fastLiveness)).registerAsyncDefinition?
        sharedActivityDefinition
        (fun (_ : String) context _ => do
          observedToken.set context.task.task_token
          handedOff.resolve (some ())
          pure (.ok .willCompleteAsync))
    | fail "asynchronous Activity runtime registration was rejected"
  let owner ← match ←
      (runtime service
        (Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry)).start with
    | .ok owner => pure owner
    | .error error => fail s!"asynchronous Activity worker failed: {repr error}"
  awaitSignal handedOff
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"asynchronous Activity worker close failed: {repr error}"
  expect ((← observedToken.get) == exact.task_token)
    "asynchronous Activity handoff changed the opaque task token"
  expectEq (← terminalCalls.get) 0
    "Worker sent a terminal response after asynchronous Activity handoff"
  expectEq (← heartbeatCalls.get) 0
    "asynchronous Activity handoff fabricated a heartbeat"

private def testRegistrySendsNoUnsolicitedHeartbeat : IO Unit := do
  let delivered ← IO.mkRef false
  let bodyEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseBody : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let heartbeats ← IO.mkRef (0 : Nat)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "quiet")) with
    task_token := ByteArray.mk #[0xc1, 0x00, 0xff, 0xc2]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only heartbeat test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun _ => do
      heartbeats.modify (· + 1)
      pure (.ok {})
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun value _ _ => do
        bodyEntered.resolve (some ())
        awaitSignal releaseBody
        pure (.ok value : Except Temporal.Payloads.ActivityError String))
    | fail "quiet-heartbeat registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"quiet-heartbeat worker start failed: {repr error}"
  awaitSignal bodyEntered
  IO.sleep 10
  let unsolicited ← heartbeats.get
  releaseBody.resolve (some ())
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"quiet-heartbeat worker close failed: {repr error}"
  expectEq unsolicited 0
    "an Activity which recorded nothing emitted an unsolicited heartbeat"
  expectEq (← heartbeats.get) 0
    "Activity completion emitted a synthetic heartbeat"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the heartbeat-free Activity did not complete exactly once"
  expect (completions[0]!.task_token == exact.task_token)
    "heartbeat-free completion changed the opaque task token"

/--
One explicit heartbeat crosses the runtime-owned RPC boundary. Every response
flag reaches the exact body cancellation owner, while cancel wins reset and
pause as the primary reason and the body's explicit acknowledgment details
remain authoritative for terminal settlement.
-/
private def testRegistryManagedHeartbeatCancellationEvidence : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let heartbeatRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest)
  let canceledRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest)
  let completed ← IO.mkRef (0 : Nat)
  let failed ← IO.mkRef (0 : Nat)
  let tokenIdentity ← IO.mkRef (false, false)
  let initialInfo ← IO.mkRef
    (none : Option Temporal.Worker.Runtime.ActivityCancellationInfo)
  let observedInfo ← IO.mkRef
    (none : Option Temporal.Worker.Runtime.ActivityCancellationInfo)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "cancel-me")) with
    task_token := ByteArray.mk #[0xc3, 0x00, 0xff, 0xc4]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only cancellation test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun request => do
      heartbeatRequests.modify (·.push request)
      pure (.ok {
        cancel_requested := true
        activity_paused := true
        activity_reset := true
      })
    cancelActivityTask := fun request => do
      canceledRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    completeActivityTask := fun _ => do
      completed.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun _ => do
      failed.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun (_ : String) context cancellation => do
        let isContextToken ← Grpc.Cancellation.same
          cancellation context.cancellation
        let isShutdownToken ← Grpc.Cancellation.same
          cancellation context.shutdown
        tokenIdentity.set (isContextToken, isShutdownToken)
        initialInfo.set (← context.cancellationInfo)
        match ← context.heartbeat (some (echoInput "progress-1")) with
        | .error error =>
            return .error s!"could not record heartbeat: {repr error}"
        | .ok () => pure ()
        Grpc.Cancellation.wait cancellation
        observedInfo.set (← context.cancellationInfo)
        pure (.error (.canceled (some (echoInput "acknowledged"))) :
          Except Temporal.Payloads.ActivityError String))
    | fail "server-cancellation registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"server-cancellation worker start failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"server-cancellation worker close failed: {repr error}"
  expectEq (← tokenIdentity.get) (true, false)
    "the registry did not pass its exact fresh Activity cancellation token"
  expectEq (← initialInfo.get) none
    "a fresh Activity began with cancellation evidence"
  let some info := ← observedInfo.get
    | fail "the heartbeat response did not publish cancellation evidence"
  expectEq info.primary
    Temporal.Worker.Liveness.CancellationReason.serverCancelled
    "heartbeat flag precedence did not select server cancellation"
  expect info.cancelRequested
    "the cancellation evidence dropped cancel_requested"
  expect info.activityPaused
    "the cancellation evidence dropped activity_paused"
  expect info.activityReset
    "the cancellation evidence dropped activity_reset"
  let heartbeatLog ← heartbeatRequests.get
  expectEq heartbeatLog.size 1
    "one explicit heartbeat did not produce exactly one heartbeat RPC"
  expect (heartbeatLog[0]!.task_token == exact.task_token)
    "the managed heartbeat changed the opaque task token"
  let some heartbeatDetails := heartbeatLog[0]!.details
    | fail "the managed heartbeat omitted its details"
  match Temporal.Payloads.stringAt heartbeatDetails.payloads 0 "progress" with
  | .ok value =>
      expectEq value "progress-1"
        "the managed heartbeat changed its details"
  | .error error =>
      fail s!"the managed heartbeat details were invalid: {repr error}"
  let cancellations ← canceledRequests.get
  expectEq cancellations.size 1
    "an acknowledged server cancellation did not settle exactly once"
  expect (cancellations[0]!.task_token == exact.task_token)
    "server-canceled settlement changed the opaque task token"
  let some acknowledgment := cancellations[0]!.details
    | fail "server-canceled settlement omitted acknowledgment details"
  match Temporal.Payloads.stringAt acknowledgment.payloads 0 "acknowledgment" with
  | .ok value =>
      expectEq value "acknowledged"
        "server-canceled settlement changed acknowledgment details"
  | .error error =>
      fail s!"cancellation acknowledgment details were invalid: {repr error}"
  expectEq (← completed.get) 0
    "an explicitly canceled body was completed"
  expectEq (← failed.get) 0
    "an authorized canceled body was failed"

/-- A process-shared Worker Command reaches the exact supervised Activity. -/
private def testWorkerCommandCancelsExactActivity : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let observedInfo ← IO.mkRef
    (none : Option Temporal.Worker.Runtime.ActivityCancellationInfo)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "command-cancel")) with
    task_token := ByteArray.mk #[0x91, 0x00, 0xa7]
  }
  let base := baseService
    (fun _ _ => fail "a command-cancellation test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let canceledRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest)
  let service : Service := {
    base with
    cancelActivityTask := fun request => do
      canceledRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun (_ : String) context cancellation => do
        bodyEntered.resolve (some ())
        Grpc.Cancellation.wait cancellation
        observedInfo.set (← context.cancellationInfo)
        pure (.error (.canceled none) :
          Except Temporal.Payloads.ActivityError String))
    | fail "command-cancellation registration was rejected"
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let configured := {
    runtime service (Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry)
      (maxConcurrentActivities := 1) with workerCommands := some commands
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"command-cancellation worker start failed: {repr error}"
  awaitSignal bodyEntered
  expect (← commands.cancel exact.task_token)
    "the active Activity task token was not claimed"
  awaitSignal settled
  -- The RPC signals settlement before the owner unregisters. With one slot,
  -- the next poll proves that the owner has finished and released the slot.
  awaitSignal repolled
  expect (!(← commands.cancel exact.task_token))
    "a settled Activity task token remained registered"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"command-cancellation worker close failed: {repr error}"
  let some info := ← observedInfo.get
    | fail "the command cancellation did not publish provenance"
  expectEq info.primary
    Temporal.Worker.Liveness.CancellationReason.serverCancelled
    "the command cancellation changed provenance"
  let cancellations ← canceledRequests.get
  expectEq cancellations.size 1
    "the command-cancelled Activity did not settle exactly once"
  expect (cancellations[0]!.task_token == exact.task_token)
    "the command-cancelled settlement changed the task token"

/-!
The first heartbeat stays in flight while the body records two successors.
The server's cancellation response must preserve the newest successor for the
pre-cancellation flush, and that flush must finish before the one terminal
CANCELED response.
-/
private def testRegistryCanceledFlushesLatestPendingHeartbeat : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let firstHeartbeatEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseFirstHeartbeat : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let events ← IO.mkRef (#[] : Array String)
  let heartbeatRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest)
  let canceledRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest)
  let completed ← IO.mkRef (0 : Nat)
  let failed ← IO.mkRef (0 : Nat)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "cancel-during-heartbeat")) with
    task_token := ByteArray.mk #[0xc9, 0x00, 0xff, 0xca]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only heartbeat-order test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun request => do
      heartbeatRequests.modify (·.push request)
      let some details := request.details
        | fail "heartbeat-order request omitted its details"
      let value ← match Temporal.Payloads.stringAt details.payloads 0 "progress" with
        | .ok value => pure value
        | .error error =>
            fail s!"heartbeat-order request details were invalid: {repr error}"
      match value with
      | "first" =>
          events.modify (·.push "heartbeat:first")
          firstHeartbeatEntered.resolve (some ())
          awaitSignal releaseFirstHeartbeat
          pure (.ok { cancel_requested := true })
      | "latest" =>
          events.modify (·.push "heartbeat:latest")
          pure (.ok {})
      | unexpected =>
          fail s!"a stale coalesced heartbeat reached the RPC seam: {unexpected}"
    cancelActivityTask := fun request => do
      canceledRequests.modify (·.push request)
      events.modify (·.push "terminal:canceled")
      settled.resolve (some ())
      pure (.ok ())
    completeActivityTask := fun _ => do
      completed.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun _ => do
      failed.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun (_ : String) context cancellation => do
        match ← context.heartbeat (some (echoInput "first")) with
        | .error error =>
            return .error s!"could not record first heartbeat: {repr error}"
        | .ok () => pure ()
        awaitSignal firstHeartbeatEntered
        match ← context.heartbeat (some (echoInput "stale")) with
        | .error error =>
            return .error s!"could not record stale heartbeat: {repr error}"
        | .ok () => pure ()
        match ← context.heartbeat (some (echoInput "latest")) with
        | .error error =>
            return .error s!"could not record latest heartbeat: {repr error}"
        | .ok () => pure ()
        releaseFirstHeartbeat.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error (.canceled (some (echoInput "acknowledged"))) :
          Except Temporal.Payloads.ActivityError String))
    | fail "heartbeat-order registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"heartbeat-order worker start failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"heartbeat-order worker close failed: {repr error}"
  expectEq (← events.get)
    #["heartbeat:first", "heartbeat:latest", "terminal:canceled"]
    "cancellation did not flush the latest pending heartbeat before settlement"
  let heartbeatLog ← heartbeatRequests.get
  expectEq heartbeatLog.size 2
    "in-flight heartbeat successors were not coalesced to one latest flush"
  for request in heartbeatLog do
    expect (request.task_token == exact.task_token)
      "heartbeat-order RPC changed the opaque task token"
  let some latestDetails := heartbeatLog[1]!.details
    | fail "the pending heartbeat flush omitted its latest details"
  match Temporal.Payloads.stringAt latestDetails.payloads 0 "latest progress" with
  | .ok value =>
      expectEq value "latest"
        "the pending heartbeat flush retained a stale record"
  | .error error =>
      fail s!"the pending heartbeat flush details were invalid: {repr error}"
  let cancellations ← canceledRequests.get
  expectEq cancellations.size 1
    "server cancellation did not produce exactly one terminal response"
  expect (cancellations[0]!.task_token == exact.task_token)
    "server cancellation settlement changed the opaque task token"
  let some acknowledgment := cancellations[0]!.details
    | fail "server cancellation settlement omitted body acknowledgment details"
  match Temporal.Payloads.stringAt acknowledgment.payloads 0 "acknowledgment" with
  | .ok value =>
      expectEq value "acknowledged"
        "server cancellation settlement changed body acknowledgment details"
  | .error error =>
      fail s!"server cancellation acknowledgment was invalid: {repr error}"
  expectEq ((← completed.get) + (← failed.get) + cancellations.size) 1
    "server cancellation emitted more than one terminal Activity response"

/-!
NOT_FOUND transfers ownership of the Activity token away from this worker.
It still cancels the exact body, but no terminal response may follow for that
already-gone token.
-/
private def testRegistryHeartbeatNotFoundSuppressesSettlement : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let bodyCanceled : IO.Promise (Option Unit) ← IO.Promise.new
  let heartbeatRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest)
  let completed ← IO.mkRef (0 : Nat)
  let failed ← IO.mkRef (0 : Nat)
  let canceled ← IO.mkRef (0 : Nat)
  let observedInfo ← IO.mkRef
    (none : Option Temporal.Worker.Runtime.ActivityCancellationInfo)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "missing-token")) with
    task_token := ByteArray.mk #[0xcb, 0x00, 0xff, 0xcc]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only NOT_FOUND test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun request => do
      heartbeatRequests.modify (·.push request)
      pure (.error (.transport (.rpc
        (Grpc.Status.error .notFound "Activity task token no longer exists"))))
    completeActivityTask := fun _ => do
      completed.modify (· + 1)
      pure (.ok ())
    failActivityTask := fun _ => do
      failed.modify (· + 1)
      pure (.ok ())
    cancelActivityTask := fun _ => do
      canceled.modify (· + 1)
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun (_ : String) context cancellation => do
        match ← context.heartbeat (some (echoInput "last-known")) with
        | .error error =>
            return .error s!"could not record NOT_FOUND heartbeat: {repr error}"
        | .ok () => pure ()
        Grpc.Cancellation.wait cancellation
        observedInfo.set (← context.cancellationInfo)
        bodyCanceled.resolve (some ())
        pure (.error (.canceled (some (echoInput "ignored"))) :
          Except Temporal.Payloads.ActivityError String))
    | fail "NOT_FOUND heartbeat registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"NOT_FOUND heartbeat worker start failed: {repr error}"
  awaitSignal bodyCanceled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"NOT_FOUND heartbeat worker close failed: {repr error}"
  let heartbeatLog ← heartbeatRequests.get
  expectEq heartbeatLog.size 1
    "a non-retryable NOT_FOUND heartbeat was repeated"
  expect (heartbeatLog[0]!.task_token == exact.task_token)
    "NOT_FOUND heartbeat changed the opaque task token"
  let some details := heartbeatLog[0]!.details
    | fail "NOT_FOUND heartbeat omitted its recorded details"
  match Temporal.Payloads.stringAt details.payloads 0 "last known progress" with
  | .ok value =>
      expectEq value "last-known"
        "NOT_FOUND heartbeat changed its recorded details"
  | .error error =>
      fail s!"NOT_FOUND heartbeat details were invalid: {repr error}"
  let some info := ← observedInfo.get
    | fail "NOT_FOUND did not publish Activity cancellation evidence"
  expectEq info.primary Temporal.Worker.Liveness.CancellationReason.notFound
    "NOT_FOUND did not cancel the body with token-loss provenance"
  expectEq (← completed.get) 0
    "NOT_FOUND was followed by a completed Activity response"
  expectEq (← failed.get) 0
    "NOT_FOUND was followed by a failed Activity response"
  expectEq (← canceled.get) 0
    "NOT_FOUND was followed by a canceled Activity response"
  let snapshot ← owner.activitySupervisorSnapshot
  expectEq snapshot.owned 0
    "NOT_FOUND retained an Activity capacity owner after worker close"

/-- A timer error after body closure still has to account for the last RPC. -/
private def testClosingHeartbeatAfterTimerFailure : IO Unit := do
  let recorded : IO.Promise (Option Unit) ← IO.Promise.new
  let sending : IO.Promise (Option Unit) ← IO.Promise.new
  let timerWon : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseReport : IO.Promise (Option Unit) ← IO.Promise.new
  let joinBody ← IO.mkRef (fail "missing body task" : IO Unit)
  let terminal ← IO.mkRef 0
  let reply := do
    terminal.modify (· + 1)
    pure (.ok () : Except Temporal.WorkerClient.Error Unit)
  let service : Service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    heartbeatActivityTask := fun _ => do
      sending.resolve (some ())
      awaitSignal releaseReport
      pure (.error (.transport (.rpc (Grpc.Status.error .notFound "gone"))))
    completeActivityTask := fun _ => reply
    failActivityTask := fun _ => reply
    cancelActivityTask := fun _ => reply
  }
  let configured := runtime service { handlers with
    activity := fun context => do
      let .ok () ← context.heartbeat none | fail "heartbeat rejected"
      recorded.resolve (some ())
      awaitSignal timerWon
      pure (.ok (.completed none))
    activityLivenessEffects := {
      observeBody := fun _ finished => joinBody.set finished
      beforeSupervise := awaitSignal recorded
      nowMilliseconds := pure 0
      sleepMilliseconds := fun _ _ => awaitSignal sending
      beforeInFlightTimeout := do
        timerWon.resolve (some ())
        (← joinBody.get)
        releaseReport.resolve (some ())
        fail "timer failed after body completion"
    }
  }
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let task := { activityTask with heartbeat_timeout := some { seconds := 1 } }
  let .ok false ← Temporal.Worker.Runtime.handleActivityTask configured signals task
      (← Grpc.Cancellation.create) (some { monotonicMs := 0, wallNanos := 0 })
    | fail "timer failure displaced the completed Activity"
  expectEq (← terminal.get) 0 "timer failure allowed a terminal RPC after NOT_FOUND"

/-- A Worker Command arriving during cancelAndJoin cannot acknowledge cancellation
on behalf of a handler that already started. -/
private def testCancellationDuringSupervisorFailure : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let joining : IO.Promise (Option Unit) ← IO.Promise.new
  let release : IO.Promise (Option Unit) ← IO.Promise.new
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let canceled ← IO.mkRef 0
  let completed ← IO.mkRef 0
  let failures ← IO.mkRef (#[] : Array (ByteArray × String))
  let service : Service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    cancelActivityTask := fun _ => do
      canceled.modify (· + 1)
      pure (.ok ())
    completeActivityTask := fun _ => do
      completed.modify (· + 1)
      pure (.ok ())
    failActivityTask := fun request => do
      failures.modify (·.push (request.task_token, request.failureD.«message»))
      pure (.ok ())
  }
  let activityHandlers := { handlers with
    activity := fun context => do
      entered.resolve (some ())
      context.cancellation.wait
      joining.resolve (some ())
      awaitSignal release
      pure (.ok (.completed none))
    activityLivenessEffects := {
      beforeSupervise := awaitSignal entered
      nowMilliseconds := fail "Liveness initialization clock failed"
    }
  }
  let configured := { runtime service activityHandlers with workerCommands := some commands }
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let .ok (serverCancellation, registration) ←
      Temporal.Worker.Runtime.registerActivityCancellation configured activityTask
    | fail "could not register the Activity for Worker Commands"
  -- Supply the receipt so the first clock read is Liveness initialization.
  let owner ← IO.asTask (Temporal.Worker.Runtime.handleActivityTask configured signals
    activityTask serverCancellation (some { monotonicMs := 0, wallNanos := 0 }))
    Task.Priority.dedicated
  awaitSignal joining
  discard <| commands.execute { commands := #[{
    type := some (.cancel_activity { task_token := activityTask.task_token }) }] }
  release.resolve (some ())
  let result ← IO.wait owner
  registration.unregister
  expect (← serverCancellation.isCancelled) "the Worker Command missed the live Activity"
  expectEq (← canceled.get) 0 "supervision failure fabricated a cancellation acknowledgment"
  expectEq (← completed.get) 0 "handler completion masked the supervision failure"
  let #[(token, detail)] ← failures.get | fail "expected exactly one Activity failure"
  expect (token == activityTask.task_token) "supervision failure changed the task token"
  let expected := Temporal.Worker.Liveness.Error.supervisorException
  expectEq detail s!"Temporal activity liveness failed: {repr expected}"
    "the Worker Command displaced the supervision failure"
  let .ok (.ok true) := result | fail "the Activity owner lost the supervision failure"

/-- A cancellation notification does not overwrite a body's successful result. -/
private def testRegistryCancellationPreservesBodyCompletion : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let canceled ← IO.mkRef (0 : Nat)
  let failed ← IO.mkRef (0 : Nat)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "finish-anyway")) with
    task_token := ByteArray.mk #[0xc5, 0x00, 0xff, 0xc6]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only completion test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    heartbeatActivityTask := fun _ =>
      pure (.ok { cancel_requested := true })
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    cancelActivityTask := fun _ => do
      canceled.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun _ => do
      failed.modify (· + 1)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun value context cancellation => do
        match ← context.heartbeat none with
        | .error error =>
            return .error s!"could not record heartbeat: {repr error}"
        | .ok () => pure ()
        Grpc.Cancellation.wait cancellation
        pure (.ok (value ++ "-completed") :
          Except Temporal.Payloads.ActivityError String))
    | fail "completion-authority registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"completion-authority worker start failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"completion-authority worker close failed: {repr error}"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "server cancellation overwrote the body's successful result"
  expect (completions[0]!.task_token == exact.task_token)
    "post-cancellation completion changed the opaque task token"
  let some result := completions[0]!.result
    | fail "post-cancellation completion omitted its result"
  match Temporal.Payloads.stringAt result.payloads 0 "result" with
  | .ok value =>
      expectEq value "finish-anyway-completed"
        "post-cancellation completion changed the body result"
  | .error error =>
      fail s!"post-cancellation completion result was invalid: {repr error}"
  expectEq (← canceled.get) 0
    "a successful post-cancellation body settled as canceled"
  expectEq (← failed.get) 0
    "a successful post-cancellation body settled as failed"

/-- The latest user record is attached to failure even if it remained coalesced. -/
private def testRegistryFailureRetainsLatestHeartbeatDetails : IO Unit := do
  let delivered ← IO.mkRef false
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    registryTask "EchoActivity" (some (echoInput "fail-after-heartbeat")) with
    task_token := ByteArray.mk #[0xc7, 0x00, 0xff, 0xc8]
  }
  let base := baseService
    (fun _ _ => fail "an Activity-only failure test polled Workflow Tasks")
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some exact))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun (_ : String) context _ => do
        match ← context.heartbeat (some (echoInput "first")) with
        | .error error =>
            return .error s!"could not record first heartbeat: {repr error}"
        | .ok () => pure ()
        match ← context.heartbeat (some (echoInput "latest")) with
        | .error error =>
            return .error s!"could not record latest heartbeat: {repr error}"
        | .ok () => pure ()
        pure (.error "intentional failure" :
          Except Temporal.Payloads.ActivityError String))
    | fail "failure-heartbeat registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"failure-heartbeat worker start failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"failure-heartbeat worker close failed: {repr error}"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "the heartbeat-recording failure did not settle exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "heartbeat-recording failure changed the opaque task token"
  let some details := failures[0]!.last_heartbeat_details
    | fail "the failed Activity omitted its latest heartbeat details"
  match Temporal.Payloads.stringAt details.payloads 0 "latest heartbeat" with
  | .ok value =>
      expectEq value "latest"
        "the failed Activity retained a stale heartbeat record"
  | .error error =>
      fail s!"the failed Activity heartbeat details were invalid: {repr error}"

private def testRegistryUnknownTypeSettlesExactTokenThroughRuntime :
    IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let exact := {
    registryTask "UnknownActivity" (some (echoInput "abc")) with
    task_token := ByteArray.mk #[0xf1, 0x00, 0xff, 0xf2]
    activity_id := "unroutable"
  }
  let pollActivity := fun cancellation _ => do
    if !(← delivered.get) then
      delivered.set true
      awaitSignal workflowEntered
      pure (.ok (some exact))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (blockingWorkflowPoll workflowEntered workflowExited workflowCalls)
    pollActivity
  let service : Service := {
    base with
    failActivityTask := fun request => do
      expectWorkflowResourceId request.resource_id
        "unroutable settlement omitted its exact workflow resource ID"
      failedRequests.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun value _ _ => do
        handlerCalls.modify (· + 1)
        pure (.ok value))
    | fail "echo registration was rejected"
  let assembled := Temporal.Worker.Runtime.Handlers.ofRegistry
    (some #[exampleWorkflowType])
    (Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback fun _ =>
      pure (.ok { commands := #[completeCommand] }))
    registry
  let owner ← match ← (runtime service assembled).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"registry-backed worker start failed: {repr error}"
  awaitSignal settled
  -- The unroutable type settles task-locally; the worker itself stays clean.
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"an unroutable activity type killed the worker: {repr error}"
  awaitSignal workflowExited
  expectEq (← handlerCalls.get) 0
    "an unroutable activity type reached a registered handler"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "an unroutable activity type was not settled exactly once"
  expect (failures[0]!.task_token == exact.task_token)
    "the unroutable settlement changed the opaque task token"
  expect (((((failures[0]!.failure.map (·.«message»)).getD "").splitOn
      "unsupported Temporal activity type")).length > 1)
    "the unroutable settlement lost its routing diagnostic"

/--
An Activity-only runtime owns no Workflow poll task. Unroutable Activity work
still settles its own lease, and a valid successor continues on the same
connection generation.
-/
private def testActivityOnlyTopologyAndTaskLocalContinuation : IO Unit := do
  let expectedNamespaceIdentity :=
    "00000000-0000-0000-0000-0000000000af"
  let generationRuns ← IO.mkRef (0 : Nat)
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let handlerCalls ← IO.mkRef (0 : Nat)
  let failedSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let completedSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let activityRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let failedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest)
  let completedRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let bad := {
    registryTask "UnknownActivity" (some (echoInput "bad")) with
    task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
    activity_id := "bad-activity"
  }
  let good := {
    registryTask "EchoActivity" (some (echoInput "good")) with
    task_token := ByteArray.mk #[0xa3, 0x00, 0xff, 0xa4]
    activity_id := "good-activity"
  }
  let base := baseService
    (fun cancellation _ => do
      workflowPolls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    (fun cancellation _ => do
      let call ← activityPolls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        pure (.ok (some bad))
      else if call == 1 then
        -- The successor is not even delivered until the bad task's terminal
        -- response has succeeded.
        awaitSignal failedSettled
        pure (.ok (some good))
      else
        activityRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    namespaceIdentity := fun _ => pure (.ok expectedNamespaceIdentity)
    failActivityTask := fun request => do
      failedRequests.modify (·.push request)
      failedSettled.resolve (some ())
      pure (.ok ())
    completeActivityTask := fun request => do
      completedRequests.modify (·.push request)
      completedSettled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register?
      "EchoActivity" echoDecode echoEncode
      (fun value _ _ => do
        handlerCalls.modify (· + 1)
        pure (.ok value))
    | fail "echo registration was rejected"
  let assembled :=
    Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry
  let configured :=
    Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "queue-1" "worker-1" assembled {}
      (namespaceIdentity := expectedNamespaceIdentity)
      (runWorkerGenerationForTest := some fun action => do
        generationRuns.modify (· + 1)
        pure (.ok (← action service)))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"Activity-only worker start failed: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      fail s!"Activity-only poll readiness failed: {repr error}"
  awaitSignal completedSettled
  awaitSignal activityRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"Activity-only worker did not close cleanly: {repr error}"
  expectEq (← workflowPolls.get) 0
    "an Activity-only worker invoked the Workflow poll RPC"
  expectEq (← activityPolls.get) 3
    "the Activity-only worker did not continue to its successor repoll"
  expectEq (← generationRuns.get) 1
    "task-local Activity failure rebuilt the connection generation"
  expectEq (← handlerCalls.get) 1
    "bad Activity work reached the handler or the valid successor did not"
  let failures ← failedRequests.get
  expectEq failures.size 1
    "bad Activity work was not failed exactly once"
  expect (failures[0]!.task_token == bad.task_token)
    "bad Activity settlement changed its opaque task token"
  expect (((((failures[0]!.failure.map (·.«message»)).getD "").splitOn
      "unsupported Temporal activity type")).length > 1)
    "bad Activity settlement lost its routing diagnostic"
  let completions ← completedRequests.get
  expectEq completions.size 1
    "the valid Activity successor was not completed exactly once"
  expect (completions[0]!.task_token == good.task_token)
    "the valid Activity successor changed its opaque task token"

/-- Standalone Activities intentionally carry no Workflow execution or type. -/
private def testStandaloneActivityTaskUsesOrdinaryWorker : IO Unit := do
  let delivered ← IO.mkRef false
  let handlerCalls ← IO.mkRef (0 : Nat)
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let completions ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest)
  let standalone := {
    activityTask with
    task_token := ByteArray.mk #[0xb1, 0x00, 0xff, 0xb2]
    workflow_namespace := "default"
    workflow_execution := none
    workflow_type := none
    activity_type := some { name := "EchoActivity" }
    activity_id := "standalone-activity"
    activity_run_id := "standalone-run"
    input := some (echoInput "standalone")
  }
  let base := baseService
    (fun cancellation _ => do
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    (fun cancellation _ => do
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some standalone))
      else
        repolled.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      completions.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
  }
  let registry := Temporal.Worker.Runtime.Registry.empty
    (livenessEffects := fastLiveness)
  let some registry := registry.register? "EchoActivity" echoDecode echoEncode
      (fun value context _ => do
        handlerCalls.modify (· + 1)
        expect (context.task.workflow_execution.isNone &&
            context.task.workflow_type.isNone &&
            context.task.activity_run_id == "standalone-run")
          "standalone Activity handler observed fabricated Workflow identity"
        pure (.ok (value ++ "-done")))
    | fail "standalone Activity registration was rejected"
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1"
    (Temporal.Worker.Runtime.Handlers.ofActivityRegistry registry)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"standalone Activity worker failed: {repr error}"
  awaitSignal settled
  awaitSignal repolled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"standalone Activity worker close failed: {repr error}"
  expectEq (← handlerCalls.get) 1
    "standalone Activity did not execute exactly once"
  let requests ← completions.get
  expectEq requests.size 1
    "standalone Activity did not settle exactly once"
  expect (requests[0]!.task_token == standalone.task_token &&
      requests[0]!.resource_id == "standalone-activity" &&
      requests[0]!.«namespace» == "default")
    "standalone Activity settlement lost token or Activity resource routing"

/-- A Workflow-only runtime owns no Activity poll task and advertises exactly
the SDK metadata supported by its completion path. -/
private def testWorkflowOnlyTopologyAndCompletionMetadata : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completionRequests ← IO.mkRef
    (#[] : Array
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest)
  let workflowWarnings ← IO.mkRef (#[] : Array String)
  let reservations ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.ReservationContext)
  let used ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.SlotInfo)
  let releases ← IO.mkRef
    (#[] : Array (Option Temporal.Worker.SlotSupplier.SlotInfo))
  let nextPermit ← IO.mkRef (0 : Nat)
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "WorkflowCustom" {
    reserve := fun context _ => do
      reservations.modify (·.push context)
      let permit ← nextPermit.modifyGet fun value =>
        ({ token := (toString value).toUTF8 }, value + 1)
      pure (some permit)
    tryReserve := fun _ => pure none
    markUsed := fun _ info => used.modify (·.push info)
    release := fun _ info => releases.modify (·.push info)
  }
  let base := baseService
    (fun cancellation _ => do
      workflowPolls.modify (· + 1)
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some workflowTask))
      else
        workflowRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled))
    (fun cancellation _ => do
      activityPolls.modify (· + 1)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      completionRequests.modify (·.push request)
      completed.resolve (some ())
      pure (.ok {})
  }
  let immediateCommands : Array
      _root_.temporal.api.command.v1.Command := #[
    {
      command_type := Temporal.Proto.commandRecordMarker
      attributes := some (.record_marker_command_attributes {
        marker_name := "checkpoint"
      })
    },
    {
      command_type := Temporal.Proto.commandUpsertWorkflowSearchAttributes
      attributes := some
        (.upsert_workflow_search_attributes_command_attributes {})
    },
    {
      command_type := Temporal.Proto.commandModifyWorkflowProperties
      attributes := some (.modify_workflow_properties_command_attributes {})
    },
    {
      command_type := Temporal.Proto.commandScheduleNexusOperation
      attributes := some (.schedule_nexus_operation_command_attributes {
        endpoint := "billing"
        service := "payments"
        operation := "charge"
      })
    },
    {
      command_type := Temporal.Proto.commandRequestCancelNexusOperation
      attributes := some (.request_cancel_nexus_operation_command_attributes {
        scheduled_event_id := 5
      })
    }
  ]
  let workflowHandler :=
    Temporal.Worker.Runtime.WorkflowTaskHandler.ofCallback fun _ =>
      pure (.ok {
        commands := immediateCommands
        warnings := #["unfinished Update handler update-1"]
      })
  let assembled := Temporal.Worker.Runtime.Handlers.ofWorkflowHandler
    workflowHandler (some #[exampleWorkflowType])
  let owner ← match ← (runtime service assembled {
      reportWorkflowWarning := fun detail => workflowWarnings.modify (·.push detail)
    } (workflowSlotSupplier := some supplier)).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"Workflow-only worker start failed: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      fail s!"Workflow-only poll readiness failed: {repr error}"
  awaitSignal completed
  awaitSignal workflowRepoll
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"Workflow-only worker did not close cleanly: {repr error}"
  expectEq (← activityPolls.get) 0
    "a Workflow-only worker invoked the Activity poll RPC"
  expectEq (← workflowPolls.get) 2
    "the Workflow-only worker did not continue to its successor poll"
  expectEq (← workflowWarnings.get) #["unfinished Update handler update-1"]
    "the live Worker did not report the exact Workflow warning"
  let requests ← completionRequests.get
  expectEq requests.size 1
    "the Workflow-only task was not completed exactly once"
  let some metadata := requests[0]!.sdk_metadata
    | fail "Workflow completion omitted SDK metadata"
  expectEq metadata.sdk_name Temporal.Worker.Capabilities.sdkName
    "Workflow completion changed the SDK name"
  expectEq metadata.sdk_version Temporal.Worker.Capabilities.sdkVersion
    "Workflow completion changed the SDK version"
  expect metadata.core_used_flags.isEmpty
    "Workflow completion advertised unsupported Core flags"
  expect metadata.lang_used_flags.isEmpty
    "Workflow completion advertised unsupported language flags"
  expectEq requests[0]!.commands.size 5
    "the live Worker rejected a supported immediate command family"
  let reservationContexts ← reservations.get
  expect (reservationContexts.size == 2 && reservationContexts.all fun context =>
      context.kind == .workflow && !context.isSticky &&
        context.taskQueue == "queue-1" && context.workerIdentity == "worker-1")
    "custom Workflow supplier observed incorrect reservation ownership"
  let usedSlots ← used.get
  expect (usedSlots.map (·.typeName) == #[exampleWorkflowType] &&
      usedSlots.map (·.workflowId) == #["workflow-1"] &&
      usedSlots.map (·.runId) == #["run-1"])
    "custom Workflow supplier observed incorrect task metadata"
  let releasedSlots ← releases.get
  expect (releasedSlots.size == 2 &&
      (releasedSlots.filter Option.isSome).size == 1)
    "custom Workflow supplier changed exact release provenance"
  let some scheduledCommand := requests[0]!.commands[3]?
    | fail "the live Worker omitted the Nexus schedule command"
  let some canceledCommand := requests[0]!.commands[4]?
    | fail "the live Worker omitted the Nexus cancellation command"
  match scheduledCommand.attributes with
  | some (.schedule_nexus_operation_command_attributes scheduled) =>
      match canceledCommand.attributes with
      | some (.request_cancel_nexus_operation_command_attributes canceled) =>
          expect (scheduled.endpoint == "billing" &&
              scheduled.service == "payments" &&
              scheduled.operation == "charge" &&
              canceled.scheduled_event_id == 5)
            "the live Worker changed canonical Nexus command attributes"
      | _ => fail "the live Worker changed the Nexus cancellation variant"
  | _ => fail "the live Worker changed the Nexus schedule variant"

private def testServerAdvisedWorkflowPollerScaling : IO Unit := do
  let pollCalls ← IO.mkRef (0 : Nat)
  let blockedPolls ← IO.mkRef (0 : Nat)
  let postScaleDownPolls ← IO.mkRef (0 : Nat)
  let completionCount ← IO.mkRef (0 : Nat)
  let scaled : IO.Promise (Option Unit) ← IO.Promise.new
  let firstCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let secondCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseScaleDown : IO.Promise (Option Unit) ← IO.Promise.new
  let releasePeers : IO.Promise (Option Unit) ← IO.Promise.new
  let gated : IO.Promise (Option Unit) ← IO.Promise.new
  let first := { workflowTask with
    poller_scaling_decision := some { poll_request_delta_suggestion := 2 }
  }
  let second := {
    workflowTask with
    task_token := ByteArray.mk #[0x51, 0x00, 0x52]
    poller_scaling_decision := some { poll_request_delta_suggestion := -2 }
  }
  let pollWorkflow := fun cancellation _ => do
    let call ← pollCalls.modifyGet fun current => (current, current + 1)
    if call == 0 then
      pure (.ok (some first))
    else if call == 1 then
      awaitSignal releaseScaleDown
      pure (.ok (some second))
    else if call <= 3 then
      let active ← blockedPolls.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 2 then scaled.resolve (some ())
      awaitSignal releasePeers
      blockedPolls.modify (· - 1)
      pure (.ok none)
    else
      let active ← postScaleDownPolls.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 1 then gated.resolve (some ())
      Grpc.Cancellation.wait cancellation
      postScaleDownPolls.modify (· - 1)
      pure (.error cancelled)
  let base := baseService pollWorkflow
    (fun _ _ => fail "Workflow poller scaling unexpectedly polled Activities")
  let service : Service := {
    base with
    completeWorkflowTask := fun _ => do
      let count ← completionCount.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if count == 1 then firstCompleted.resolve (some ())
      if count == 2 then secondCompleted.resolve (some ())
      pure (.ok {})
  }
  let workflowOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .workflowOnly
  }
  let configured := {
    runtime service workflowOnly {} 512 3 with
    workflowPollerScalingMinimum := some 1
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Workflow poller scaling start failed: {repr error}"
  awaitSignal firstCompleted
  awaitSignal scaled
  expectEq (← blockedPolls.get) 2
    "server advice did not activate the surplus Workflow pollers"
  releaseScaleDown.resolve (some ())
  awaitSignal secondCompleted
  releasePeers.resolve (some ())
  awaitSignal gated
  IO.sleep 50
  expectEq (← postScaleDownPolls.get) 1
    "negative server advice did not gate surplus Workflow pollers"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Workflow poller scaling close failed: {repr error}"
  expectEq (← blockedPolls.get) 0
    "scaled Workflow pollers were not joined on shutdown"

private def testCapabilityGatedWorkerHeartbeats : IO Unit := do
  let heartbeats ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.RecordWorkerHeartbeatRequest)
  let published : IO.Promise (Option Unit) ← IO.Promise.new
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityPolls ← IO.mkRef (0 : Nat)
  let activityHandlers ← IO.mkRef (0 : Nat)
  let workflowPolls ← IO.mkRef (0 : Nat)
  let workflowHandlers ← IO.mkRef (0 : Nat)
  let cpuReads ← IO.mkRef (0 : Nat)
  let reports ← IO.mkRef (#[] : Array String)
  let shutdownRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.ShutdownWorkerRequest)
  let pluginEvents ← IO.mkRef (#[] : Array String)
  let service : Service := {
    baseService
      (fun cancellation _ => do
        let poll ← workflowPolls.modifyGet fun count => (count, count + 1)
        if poll == 0 then
          pure (.ok (some workflowTask))
        else if poll == 1 then
          pure (.ok (some { workflowTask with
            task_token := ByteArray.mk #[1, 0, 3]
          }))
        else
          Grpc.Cancellation.wait cancellation
          pure (.error cancelled))
      (fun cancellation _ => do
        let poll ← activityPolls.modifyGet fun count => (count, count + 1)
        if poll == 0 then
          pure (.ok (some activityTask))
        else if poll == 1 then
          pure (.ok (some { activityTask with
            task_token := ByteArray.mk #[3, 0, 5]
            activity_id := "activity-2"
          }))
        else
          activityEntered.resolve (some ())
          Grpc.Cancellation.wait cancellation
          pure (.error cancelled)) with
    recordWorkerHeartbeat := fun _ request => do
      heartbeats.modify (·.push request)
      let count := (← heartbeats.get).size
      if count >= 2 && request.worker_heartbeat.any fun heartbeat =>
          heartbeat.activity_poller_info.any
            (·.last_successful_poll_time.isSome) &&
          heartbeat.host_info.any (·.current_host_cpu_usage == 0.7) &&
          heartbeat.activity_task_slots_info.any fun slots =>
            slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1 &&
          heartbeat.workflow_task_slots_info.any fun slots =>
            slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1 then
        published.resolve (some ())
      if count == 1 then pure (.error unavailable)
      else pure (.ok ())
    shutdownWorker := fun request => do
      shutdownRequest.set (some request)
      pure (.ok ())
  }
  let workerHandlers : Temporal.Worker.Runtime.Handlers := {
    handlers with
      activity := fun _ => do
        let call ← activityHandlers.modifyGet fun count => (count, count + 1)
        if call == 0 then pure (.ok (.completed none))
        else pure (.ok (.failed { «message» := "expected failure" }))
      workflow := fun _ => do
        let call ← workflowHandlers.modifyGet fun count => (count, count + 1)
        if call == 0 then pure (.ok { commands := #[completeCommand] })
        else pure (.error (.message "expected failure"))
  }
  let storageConfig ← match Temporal.ExternalStorage.Config.create #[{
      name := "acme:heartbeat-memory"
      type := "MemoryDriver"
      store := fun _ _ => pure (.ok #[])
      retrieve := fun _ => pure (.ok #[])
    }] with
    | .ok config => pure config
    | .error error => fail s!"heartbeat storage configuration failed: {repr error}"
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" workerHandlers
    {
      workerHostName := pure "host-1"
      workerProcessId := pure 42
      workerSystemInfo := pure {
        name := "Linux"
        release := "6.1-test"
        version := "test-kernel"
        machine := "x86_64"
      }
      workerDockerEnvironment := pure true
      workerHostMemoryUsage := pure 0.375
      workerCPUInfo := do
        let read ← cpuReads.modifyGet fun count => (count, count + 1)
        if read == 0 then return #[]
        let sample := read - 1
        let user := 60 + 70 * sample
        let idle := 40 + 30 * sample
        pure #[{
          model := "test-cpu"
          speed := 1000
          times := {
            userTime := Std.Time.Millisecond.Offset.ofNat user
            niceTime := 0
            systemTime := 0
            idleTime := Std.Time.Millisecond.Offset.ofNat idle
            interruptTime := 0
          }
        }]
      workerEnvironmentVariable := fun name => pure <| match name with
        | "KUBERNETES_SERVICE_HOST" => some "10.0.0.1"
        | "AWS_LAMBDA_FUNCTION_NAME" => some "worker-function"
        | "AWS_LAMBDA_FUNCTION_VERSION" => some "17"
        | _ => none
      reportWorkerHeartbeatFailure := fun detail => reports.modify (·.push detail)
    }
    (workerHeartbeatsSupported := true)
    (workerHeartbeatIntervalMilliseconds := 1)
    (workerInstanceKey := "instance-1")
    (plugins := #[lifecyclePlugin "heartbeat-plugin" pluginEvents
      (version := "1.2.3")])
    (externalStorage := some storageConfig)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Worker heartbeat runtime failed to start: {repr error}"
  awaitSignal activityEntered
  awaitSignal published
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Worker heartbeat runtime failed to close: {repr error}"
  let requests ← heartbeats.get
  expect (requests.size >= 2)
    "Worker heartbeat owner did not publish periodically"
  expectEq (← reports.get).size 1
    "Worker heartbeat rejection was not reported exactly once"
  let request := requests[0]!
  expect (request.«namespace» == "default" && request.identity == "worker-1" &&
      request.resource_id == "worker-1" && request.worker_heartbeat.size == 1)
    "Worker heartbeat changed its canonical request ownership"
  let some heartbeat := requests.findSome? fun request =>
      request.worker_heartbeat.find? fun heartbeat =>
        heartbeat.activity_poller_info.any
          (·.last_successful_poll_time.isSome) &&
        heartbeat.host_info.any (·.current_host_cpu_usage == 0.7) &&
        heartbeat.activity_task_slots_info.any fun slots =>
          slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1 &&
        heartbeat.workflow_task_slots_info.any fun slots =>
          slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1
    | fail "Worker heartbeat never published Activity poll success"
  expect (heartbeat.worker_instance_key == "instance-1" &&
      heartbeat.worker_identity == "worker-1" &&
      heartbeat.host_info.any (fun host =>
          host.host_name == "host-1" && host.process_id == "42" &&
          host.worker_grouping_key == "worker-1" &&
          host.current_host_cpu_usage == 0.7 &&
          host.current_host_mem_usage == 0.375) &&
      heartbeat.task_queue == "queue-1" &&
      heartbeat.sdk_name == Temporal.Worker.Capabilities.sdkName &&
      heartbeat.sdk_version == Temporal.Worker.Capabilities.sdkVersion &&
      heartbeat.status == .WORKER_STATUS_RUNNING &&
      heartbeat.start_time.isSome && heartbeat.heartbeat_time.isSome &&
      heartbeat.total_sticky_cache_hit == 0 &&
      heartbeat.total_sticky_cache_miss == 0 &&
      heartbeat.current_sticky_cache_size == 0 &&
      heartbeat.plugins.size == 1 &&
      heartbeat.plugins[0]!.name == "heartbeat-plugin" &&
      heartbeat.plugins[0]!.version == "1.2.3" &&
      heartbeat.drivers.size == 1 &&
      heartbeat.drivers[0]!.type == "MemoryDriver" &&
      heartbeat.environment.any fun environment =>
        environment.runtimes.size == 1 &&
          environment.runtimes[0]!.type == .RUNTIME_TYPE_NATIVE &&
          environment.runtimes[0]!.version == Lean.versionString &&
          match environment.platform.bind (·.variant) with
          | some (.linux linux) =>
              linux.version == "6.1-test" &&
                linux.architecture == .ARCHITECTURE_AMD64 &&
                environment.hosting_environments.map (·.type) == #[
                  .HOSTING_ENVIRONMENT_TYPE_DOCKER,
                  .HOSTING_ENVIRONMENT_TYPE_K8S,
                  .HOSTING_ENVIRONMENT_TYPE_AWS_LAMBDA
                ] && environment.hosting_environments[2]!.version == "17"
          | _ => false)
    "Worker heartbeat changed its identity or SDK envelope"
  expect requests[0]!.worker_heartbeat[0]!.elapsed_since_last_heartbeat.isNone
    "initial Worker heartbeat unexpectedly reported a prior interval"
  expect (requests[0]!.worker_heartbeat[0]!.host_info.any
      (·.current_host_cpu_usage == 0.0))
    "initial Worker heartbeat fabricated CPU utilization without a baseline"
  expect (requests[1]!.worker_heartbeat[0]!.elapsed_since_last_heartbeat.isSome)
    "successive Worker heartbeat omitted elapsed time"
  expect (heartbeat.activity_task_slots_info.any fun slots =>
      slots.current_available_slots + slots.current_used_slots == 512 &&
        slots.current_used_slots >= 0 &&
        slots.slot_supplier_kind == "Fixed" &&
        slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1)
    "Worker heartbeat omitted Activity slot ownership"
  let activityIntervals := requests.flatMap fun request =>
    request.worker_heartbeat.filterMap (·.activity_task_slots_info)
  expect (activityIntervals.foldl (init := 0)
        (fun total slots => total + slots.last_interval_processed_tasks) == 2 &&
      activityIntervals.foldl (init := 0)
        (fun total slots => total + slots.last_interval_failure_tasks) == 1)
    "Worker heartbeat omitted Activity interval throughput"
  expect (heartbeat.workflow_task_slots_info.any fun slots =>
      slots.total_processed_tasks == 2 && slots.total_failed_tasks == 1)
    "Worker heartbeat omitted Workflow task throughput"
  let workflowIntervals := requests.flatMap fun request =>
    request.worker_heartbeat.filterMap (·.workflow_task_slots_info)
  expect (workflowIntervals.foldl (init := 0)
        (fun total slots => total + slots.last_interval_processed_tasks) == 2 &&
      workflowIntervals.foldl (init := 0)
        (fun total slots => total + slots.last_interval_failure_tasks) == 1)
    "Worker heartbeat omitted Workflow interval throughput"
  expect (heartbeat.local_activity_slots_info.any fun slots =>
      slots.current_available_slots == 100 && slots.current_used_slots == 0)
    "Worker heartbeat omitted Local Activity slot ownership"
  expect (heartbeat.activity_poller_info.any fun pollers =>
      pollers.current_pollers == 1 && !pollers.is_autoscaling &&
        pollers.last_successful_poll_time.isSome)
    "Worker heartbeat omitted Activity poller ownership"
  let some shutdown := ← shutdownRequest.get
    | fail "Worker heartbeat runtime omitted its shutdown notification"
  let sameStartTime := match heartbeat.start_time,
      shutdown.worker_heartbeat.bind (·.start_time) with
    | some started, some finalStarted =>
        started.seconds == finalStarted.seconds &&
          started.nanos == finalStarted.nanos
    | _, _ => false
  expect (shutdown.worker_instance_key == "instance-1" &&
      shutdown.worker_heartbeat.any fun finalHeartbeat =>
        finalHeartbeat.worker_instance_key == "instance-1" &&
          finalHeartbeat.status == .WORKER_STATUS_SHUTTING_DOWN &&
          finalHeartbeat.plugins.size == 1 &&
          finalHeartbeat.plugins[0]!.name == "heartbeat-plugin" &&
          finalHeartbeat.plugins[0]!.version == "1.2.3" &&
          finalHeartbeat.drivers.size == 1 &&
          finalHeartbeat.drivers[0]!.type == "MemoryDriver" &&
          sameStartTime &&
          finalHeartbeat.heartbeat_time.isSome)
    "Worker shutdown omitted its final canonical heartbeat"
  expectEq (← pluginEvents.get)
    #["start:heartbeat-plugin", "stop:heartbeat-plugin"]
    "heartbeat-visible plugin did not retain lifecycle ownership"

private def testUnsupportedWorkerHeartbeatsStaySilent : IO Unit := do
  let calls ← IO.mkRef (0 : Nat)
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let service : Service := {
    baseService
      (fun _ _ => fail "heartbeat capability test polled Workflow Tasks")
      (fun cancellation _ => do
        entered.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)) with
    recordWorkerHeartbeat := fun _ _ => do
      calls.modify (· + 1)
      pure (.ok ())
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let owner ← match ← (runtime service activityOnly).start with
    | .ok owner => pure owner
    | .error error => fail s!"heartbeat capability test failed: {repr error}"
  awaitSignal entered
  IO.sleep 5
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"heartbeat capability close failed: {repr error}"
  expectEq (← calls.get) 0
    "Worker published heartbeats without namespace capability"

private def testServerCompletesOutstandingPollsOnShutdown : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let serverCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let shutdownCalls ← IO.mkRef (0 : Nat)
  let pollCancellationObserved ← IO.mkRef false
  let service : Service := {
    baseService
      (fun _ _ => fail "graceful Activity-only Worker polled Workflow Tasks")
      (fun cancellation _ => do
        entered.resolve (some ())
        awaitSignal serverCompleted
        pollCancellationObserved.set (← cancellation.isCancelled)
        pure (.error cancelled)) with
    shutdownWorker := fun _ => do
      shutdownCalls.modify (· + 1)
      serverCompleted.resolve (some ())
      pure (.ok ())
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" activityOnly
    (workerPollCompleteOnShutdownSupported := true)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"graceful poll Worker failed to start: {repr error}"
  awaitSignal entered
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"graceful poll Worker failed to close: {repr error}"
  expectEq (← shutdownCalls.get) 1
    "graceful poll shutdown notification was not exactly once"
  expect (!(← pollCancellationObserved.get))
    "graceful poll shutdown canceled the in-flight poll locally"

private def testRejectedGracefulPollShutdownCancelsLocally : IO Unit := do
  let entered : IO.Promise (Option Unit) ← IO.Promise.new
  let pollCancellationObserved ← IO.mkRef false
  let service : Service := {
    baseService
      (fun _ _ => fail "graceful fallback Worker polled Workflow Tasks")
      (fun cancellation _ => do
        entered.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pollCancellationObserved.set true
        pure (.error cancelled)) with
    shutdownWorker := fun _ => pure (.error unavailable)
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" activityOnly
    (workerPollCompleteOnShutdownSupported := true)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"graceful fallback Worker failed to start: {repr error}"
  awaitSignal entered
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"graceful fallback Worker failed to close: {repr error}"
  expect (← pollCancellationObserved.get)
    "rejected graceful shutdown left the in-flight poll uncanceled"

private def testWorkerInstanceKeyIsSdkOwnedAndStable : IO Unit := do
  let observed : IO.Promise (Option
    _root_.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest) ←
      IO.Promise.new
  let shutdownRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.ShutdownWorkerRequest)
  let service : Service := {
    baseService
      (fun _ _ => fail "instance-key Activity-only Worker polled Workflow Tasks")
      (fun cancellation request => do
        observed.resolve (some request)
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)) with
    shutdownWorker := fun request => do
      shutdownRequest.set (some request)
      pure (.ok ())
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "shared-worker-identity" activityOnly
    (workerInstanceKey := "")
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"instance-key Worker failed to start: {repr error}"
  let some (some pollRequest) ← IO.wait observed.result?
    | fail "instance-key Worker did not publish its first poll"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"instance-key Worker failed to close: {repr error}"
  let key := pollRequest.worker_instance_key
  expect (pollRequest.identity == "shared-worker-identity" &&
      key != pollRequest.identity && key.length == 36)
    "Worker instance key was not SDK-owned UUID identity"
  let some shutdown := ← shutdownRequest.get
    | fail "instance-key Worker omitted shutdown notification"
  expectEq shutdown.worker_instance_key key
    "Worker instance key changed between polling and shutdown"

private def testActivityTaskQueueRateReachesPollMetadata : IO Unit := do
  let observed : IO.Promise (Option Float) ← IO.Promise.new
  let pollActivity := fun cancellation request => do
    observed.resolve <| request.task_queue_metadata >>= (·.max_tasks_per_second) |>.map (·.value)
    Grpc.Cancellation.wait cancellation
    pure (.error cancelled)
  let service := baseService
    (fun _ _ => fail "Activity rate test unexpectedly polled Workflows")
    pollActivity
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := {
    runtime service activityOnly with
    taskQueueActivitiesPerSecond := some 2.5
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Activity rate test failed to start: {repr error}"
  let some (some rate) ← IO.wait observed.result?
    | fail "Activity poll omitted task-queue rate metadata"
  expectEq rate 2.5
    "Activity poll changed the configured task-queue dispatch rate"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Activity rate test failed to close: {repr error}"

private def testInvalidActivityTaskQueueRatesFailBeforePolling : IO Unit := do
  for rate in #[0.0, -1.0, (1.0 / 0.0 : Float), (0.0 / 0.0 : Float)] do
    let polls ← IO.mkRef (0 : Nat)
    let service := baseService
      (fun _ _ => fail "invalid Activity rate unexpectedly polled Workflows")
      (fun _ _ => do
        polls.modify (· + 1)
        pure (.ok none))
    let activityOnly : Temporal.Worker.Runtime.Handlers := {
      handlers with pollerMode := .activityOnly
    }
    let configured := {
      runtime service activityOnly with
      taskQueueActivitiesPerSecond := some rate
    }
    match ← configured.start with
    | .ok owner =>
        discard <| owner.close
        fail s!"invalid Activity task-queue rate was accepted: {repr rate}"
    | .error error =>
        expectEq error.phase .configuration
          "invalid Activity rate changed its failure phase"
    expectEq (← polls.get) 0
      "invalid Activity task-queue rate reached the service"

/-- Use the limiter created by Runtime.start. A single slot makes the next
poll proof that the previous owner settled and released its registration. -/
private def testWorkerRateWithPausedLivenessClock : IO Unit := do
  let tokens := #["clock-failure", "live", "also-live"].map String.toUTF8
  let registry ← Temporal.Worker.WorkerCommands.Registry.create
  let polls ← IO.mkRef 0
  let drained : IO.Promise (Option Unit) ← IO.Promise.new
  let base := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun cancellation _ => do
      let index ← polls.modifyGet fun n => (n, n + 1)
      if let some token := tokens[index]? then
        return .ok (some { activityTask with
          task_token := token
          start_to_close_timeout := some { seconds := 1 } })
      drained.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
  let completed ← IO.mkRef (#[] : Array ByteArray)
  let failed ← IO.mkRef (#[] : Array (ByteArray × String))
  let service : Service := { base with
    completeActivityTask := fun request => do
      completed.modify (·.push request.task_token)
      pure (.ok ())
    failActivityTask := fun request => do
      failed.modify (·.push (request.task_token, request.failureD.«message»))
      pure (.ok ())
  }
  let reads ← IO.mkRef 0
  let ran ← IO.mkRef (#[] : Array ByteArray)
  let activityOnly := { handlers with
    pollerMode := .activityOnly
    activityLivenessEffects := { nowMilliseconds := do
      -- Receipt and both retrieval checks succeed. Fail inside rate admission
      -- once, then leave the liveness clock at zero for two timed starts.
      let read ← reads.modifyGet fun n => (n + 1, n + 1)
      if read == 4 then fail "liveness clock failed during rate admission"
      pure 0 }
    activity := fun context => do
      ran.modify (·.push context.task.task_token)
      pure (.ok (.completed none))
  }
  let configured := { runtime service activityOnly (maxConcurrentActivities := 1) with
    workerCommands := some registry
    workerActivitiesPerSecond := some 20.0 }
  let .ok owner ← configured.start | fail "rate-limited Worker failed to start"
  awaitSignal drained
  let .ok () ← owner.close | fail "rate admission clock failure stopped the Worker"
  let #[(token, detail)] ← failed.get | fail "expected exactly one clock failure"
  expect (token == tokens[0]! && detail.contains "rate admission")
    "the throwing liveness clock lost its rate admission failure"
  expect ((← ran.get) == tokens.extract 1 && (← completed.get) == tokens.extract 1)
    "a live Activity expired on the limiter's clock or failed to complete"
  expectEq (← registry.size) 0 "rate admission leaked a registration"
  expectEq (← owner.activitySupervisorSnapshot).owned 0 "rate admission leaked a slot"

private def testWorkerActivityRateSpacesHandlerStarts : IO Unit := do
  let polls ← IO.mkRef (0 : Nat)
  let starts ← IO.mkRef (#[] : Array Nat)
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let completions ← IO.mkRef (0 : Nat)
  let pollActivity := fun cancellation _ => do
    let call ← polls.modifyGet fun current => (current, current + 1)
    if call < 2 then
      pure (.ok (some {
        activityTask with
        task_token := ByteArray.mk #[0xb0 + call.toUInt8, 0x00, 0xc0]
        activity_id := s!"rate-{call}"
      }))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let base := baseService
    (fun _ _ => fail "worker Activity rate test unexpectedly polled Workflows")
    pollActivity
  let service : Service := {
    base with
    completeActivityTask := fun _ => do
      let count ← completions.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if count == 2 then settled.resolve (some ())
      pure (.ok ())
  }
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    supportedWorkflowTypes := none
    pollerMode := .activityOnly
    workflow := fun _ => pure (.error "unexpected Workflow handler")
    activity := fun _ => do
      starts.modify (·.push (← IO.monoNanosNow))
      pure (.ok (.completed none))
  }
  let configured := {
    runtime service activityOnly with
    workerActivitiesPerSecond := some 20.0
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"worker Activity rate test failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"worker Activity rate test failed to close: {repr error}"
  let observed ← starts.get
  expectEq observed.size 2
    "worker Activity rate test did not execute both handlers"
  expect (observed[1]! - observed[0]! >= 40000000)
    "worker-local Activity rate did not space handler starts"

/-- A second waiter can use the 10 s turn while the first is still asleep. -/
private def testActivityRateOverlappingWaits : IO Unit := do
  let now ← IO.mkRef 0
  let ready : IO.Promise (Option Unit) ← IO.Promise.new
  let resume : IO.Promise (Option Unit) ← IO.Promise.new
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do pure ((← now.get) * 1000000)
      sleepMilliseconds := fun ms => do
        now.modify (· + ms)
        if (← now.get) == 10000 then
          ready.resolve (some ())
          awaitSignal resume
    } | fail "could not construct an Activity rate limiter"
  expect (← limiter.waitUntil (pure false)) "initial admission failed"
  let deadline := some (10001 * 1000000)
  let late ← IO.asTask (limiter.waitUntil (pure false) deadline) Task.Priority.dedicated
  awaitSignal ready
  let admitted ← limiter.waitUntil (pure false) deadline
  let start ← now.get
  now.set 10002
  resume.resolve (some ())
  let .ok false ← IO.wait late | fail "an oversleeping waiter was admitted after its deadline"
  expect (admitted && start == 10000) "a sleeping waiter reserved the 10 s turn"

private inductive ClaimScenario where
  | command
  | shutdown
  | body
  | deadline (attempts : Nat)
  | pacingClock (withDeadline : Bool)
  | spacing
deriving BEq

/-- Gate each dispatch sample until the mutex is held, then wait for the
failed try-lock before advancing time. The real clock only bounds failure. -/
private def testContendedActivityClaim (source : ClaimScenario) : IO Unit := do
  let command ← Grpc.Cancellation.create
  let now ← IO.mkRef 0
  let reads ← IO.mkRef 0
  let held ← IO.mkRef 0
  let contended ← IO.mkRef 0
  let awaitCount (count : IO.Ref Nat) (target : Nat) : IO Unit := do
    let cutoff := (← IO.monoMsNow) + 5000
    while (← count.get) < target do
      if (← IO.monoMsNow) >= cutoff then fail s!"claim did not reach attempt {target}"
      IO.sleep 1
  let attempts := match source with
    | .deadline n => n
    | .pacingClock false => 0
    | _ => 1
  let deadline := if source matches .deadline _ | .pacingClock true then some 1000 else none
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do
        let sample ← now.get
        let read ← reads.modifyGet fun n => (n + 1, n + 1)
        -- The reservation takes read one, then each claim attempt reads once.
        if read > 1 && read ≤ attempts + 1 then awaitCount held (read - 1)
        if let .pacingClock _ := source then
          if read == attempts + 2 then command.cancel
        return if source == .spacing then sample * 1000000 else 0
      sleepMilliseconds := fun ms => do
        unless source == .spacing do fail "a rejected claim consumed capacity"
        now.modify (· + ms)
      waitForRelease := fun _ _ => fail "a rejected claim left a pending turn"
    } | fail "invalid limiter"
  let limiter := { limiter with onClaimContention := contended.modify (· + 1) }
  let start : Temporal.Worker.Runtime.ActivityStart := {
    limiter := some limiter, deadline, effects := { nowMilliseconds := now.get }
    pending := ← IO.mkRef none
    observedExpiry := ← IO.mkRef false
    dispatched := ← IO.mkRef false
  }
  let context : Temporal.Worker.Runtime.ActivityContext := {
    task := activityTask
    shutdown := ← Grpc.Cancellation.create
    cancellation := ← Grpc.Cancellation.create
    cancellationInfo := pure none
    heartbeat := fun _ => fail "unexpected heartbeat"
  }
  let starts ← IO.mkRef (#[] : Array Nat)
  let handler (ctx : Temporal.Worker.Runtime.ActivityContext) := do
    starts.modify (·.push (← now.get))
    handlers.activity ctx
  start.reserve #[command, context.shutdown]
  let some turn ← start.pending.get | fail "missing provisional start"
  let task ← IO.asTask (start.dispatch command context handler) Task.Priority.dedicated
  for attempt in [1:attempts + 1] do
    awaitCount reads (attempt + 1)
    limiter.state.atomically do
      held.set attempt
      awaitCount contended attempt
      if attempt == attempts then
        match source with
        | .command => command.cancel
        | .shutdown => context.shutdown.cancel
        | .body => context.cancellation.cancel
        | .deadline _ => now.set 1001
        | .spacing => now.set 9999
        | .pacingClock _ => pure ()
  let next := { context with
    task := { activityTask with task_token := "next".toUTF8 }
    shutdown := ← Grpc.Cancellation.create
    cancellation := ← Grpc.Cancellation.create }
  let fresh ← Grpc.Cancellation.create
  if source == .spacing then
    let .ok (.ok (.ok (.completed none))) ← IO.wait task | fail "A did not dispatch"
    expectEq (← starts.get) #[9999] "A did not start at release"
    let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
    expectEq nextStart (19999 * 1000000) "the limiter committed A's stale dispatch time"
    now.set 10000
    start.reserve #[fresh, next.shutdown]
    let .ok (.ok (.completed none)) ← start.dispatch fresh next handler
      | fail "B did not dispatch"
    expectEq (← starts.get) #[9999, 19999] "B did not wait a full interval after A"
    return
  let .ok (.error early) ← IO.wait task | fail "the interrupted claim dispatched"
  expectEq (← starts.get).size 0 "a rejected claim reached the Activity handler"
  expect (← turn.released.isCancelled) "the rejected claim did not wake waiters"
  match source, early.reply with
  | .command, .canceled none | .pacingClock _, .canceled none => pure ()
  | .deadline _, .failed failure =>
      -- The retry observes expiry before taking another pacing sample.
      expectEq (← reads.get) (attempts + 1) "claim read the pacing clock after expiry"
      expect early.suppressSettlement "expiry did not leave settlement to the server"
      expectEq failure.«message» "Activity start-to-close deadline expired before dispatch"
        "claim lost the deadline expiry"
  | .shutdown, .failed failure => expectWorkerShutdownFailure failure "during claim"
  | .body, .failed failure =>
      expect (failure.«message».contains "canceled before dispatch") "lost body cancellation"
  | _, _ => fail "claim lost the interruption source"
  let start := { start with deadline := none, observedExpiry := ← IO.mkRef false }
  start.reserve #[fresh, next.shutdown]
  let .ok (.ok (.completed none)) ← start.dispatch fresh next handlers.activity
    | fail "the next eligible Activity did not dispatch immediately"

private inductive ClaimOrder where
  | superseded
  | delayed
  | expiresOnRetry
deriving BEq

/-- A reserves at zero. Read five precedes Liveness, six checks dispatch
and seven is the sole deadline read in claim, before the pacing sample. -/
private def testActivityClaimOrder (order : ClaimOrder) (gatedRead : Nat := 5)
    (pausedDeadline : Bool := false) (failAfterExpiry : Bool := false) : IO Unit := do
  let now ← IO.mkRef 0
  let reads ← IO.mkRef 0
  let expiryReads ← IO.mkRef 0
  let paused : IO.Promise (Option Unit) ← IO.Promise.new
  let resume : IO.Promise (Option Unit) ← IO.Promise.new
  let starts ← IO.mkRef (#[] : Array (String × Nat))
  let bodies ← IO.mkRef 0
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 0.1 {
      nowNanos := do pure ((← now.get) * 1000000)
      sleepMilliseconds := fun ms => now.modify (· + ms)
    } | fail "could not construct an Activity rate limiter"
  let activityOnly := {
    handlers with
    pollerMode := .activityOnly
    activityLivenessEffects := {
      nowMilliseconds := do
        if (← reads.modifyGet fun n => (n + 1, n + 1)) == gatedRead then
          paused.resolve (some ())
          awaitSignal resume
        -- A's replacement reservation observes its original 20 s deadline.
        -- Fail the following check inside the same body.
        if failAfterExpiry && (← now.get) == 20000 then
          if (← expiryReads.modifyGet fun n => (n, n + 1)) == 1 then
            fail "deadline clock failed after reacquisition expired"
        if pausedDeadline then pure 0 else now.get
      observeBody := fun _ waitFinished => do
        bodies.modify (· + 1)
        waitFinished
    }
    activity := fun context => do
      if order == .delayed && context.task.activity_id == "A" then
        expectEq (← reads.get) 7 "unexpected deadline read count at dispatch"
      let start ← now.get
      starts.modify (·.push (context.task.activity_id, start))
      pure (.ok (.completed none))
  }
  let replies ← IO.mkRef (#[] : Array (ByteArray × String))
  let record (token : ByteArray) (kind : String) := do
    replies.modify (·.push (token, kind))
    pure (.ok () : Except Temporal.WorkerClient.Error Unit)
  let service := {
    baseService (fun _ _ => fail "unexpected Workflow poll")
      (fun _ _ => fail "unexpected Activity poll") with
    completeActivityTask := fun request => record request.task_token "completed"
    failActivityTask := fun request => record request.task_token "failed"
    cancelActivityTask := fun request => record request.task_token "canceled"
  }
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnActivity := fun action => do pure (Task.pure (.ok (← action)))
  }
  let configured := {
    runtime service activityOnly effects
      (maxConcurrentActivities := 2)
      (activitySlotSupplier := ← Temporal.Worker.SlotSupplier.fixed 2) with
    workerCommands := some (← Temporal.Worker.WorkerCommands.Registry.create)
    activityRateLimiter := some limiter
  }
  let .ok supervisor ← Temporal.Worker.Runtime.ActivitySupervisor.create configured signals
    | fail "could not create the Activity supervisor"
  let submit (name : String) : IO Unit := do
    let task := { activityTask with
      activity_id := name
      task_token := name.toUTF8
      start_to_close_timeout := some {
        seconds := if name == "A" && order == .expiresOnRetry then 20 else 30 } }
    let .ok () ← supervisor.submitReserved task (← supervisor.reserve)
      | fail s!"could not submit {name}"
  let first ← IO.asTask (submit "A") Task.Priority.dedicated
  let some (some ()) ← IO.waitAny [paused.result?, first.map fun _ => none]
    | fail s!"A finished before deadline read {gatedRead}"
  if order == .delayed then
    now.set 9999
  else
    now.set 10000
    submit "B"
  resume.resolve (some ())
  let .ok () ← IO.wait first | fail "the delayed Activity owner failed"
  if order == .delayed then
    expectEq (← starts.get) #[("A", 9999)] "A did not dispatch when the clock resumed"
    let nextStart ← limiter.state.atomically do pure (← get).nextStartNanos
    expectEq nextStart (19999 * 1000000) "A committed a stale pacing sample"
    now.set 10000
    submit "B"
  supervisor.requestClose
  let .ok () ← supervisor.reap | fail "the Activity supervisor failed to drain"
  let expected := match order with
    | .superseded => #[("B", 10000), ("A", 20000)]
    | .delayed => #[("A", 9999), ("B", 19999)]
    | .expiresOnRetry => #[("B", 10000)]
  expectEq (← starts.get) expected "Activity dispatch ignored spacing or the original deadline"
  expect ((← replies.get) == expected.map fun (name, _) => (name.toUTF8, "completed"))
    "unexpected Activity settlement"
  expectEq (← bodies.get) 2 "reacquiring a turn started a new Liveness body"
  if failAfterExpiry then
    expect ((← expiryReads.get) >= 2) "the retry did not reach the throwing clock"
    expect (← limiter.waitUntil) "the expired retry blocked the next admission"
    expectEq (← now.get) 20000 "the expired retry consumed the next turn"

/-- Cancel from the first sleep of a second reservation, before any body starts. -/
private def testWorkerActivityRateCancellation (byServer : Bool) : IO Unit := do
  let commands ← Temporal.Worker.WorkerCommands.Registry.create
  let signals : Temporal.Worker.Runtime.StopSignals := {
    shutdown := ← Grpc.Cancellation.create
    workflowPoll := ← Grpc.Cancellation.create
    activityPoll := ← Grpc.Cancellation.create
    nexusPoll := ← Grpc.Cancellation.create
  }
  let now ← IO.mkRef (0 : Nat)
  let sleeps ← IO.mkRef (0 : Nat)
  let some limiter ← Temporal.Worker.ActivityRateLimiter.Limiter.create 1.0 {
      nowNanos := now.get
      sleepMilliseconds := fun ms => do
        now.modify (· + ms * 1000000)
        sleeps.modify (· + 1)
        if byServer then
          expect (← commands.cancel activityTask.task_token)
            "the rate-limited task token was not registered"
        else
          signals.stopBodies
    } | fail "could not construct an Activity rate limiter"
  expect (← limiter.wait signals.shutdown) "the first reservation failed"
  let calls ← IO.mkRef (0 : Nat)
  let replies ← IO.mkRef (#[] : Array (ByteArray × Temporal.Worker.Runtime.ActivityReply))
  let base := baseService (fun _ _ => fail "unexpected Workflow poll")
    (fun _ _ => fail "unexpected Activity poll")
  let service : Service := {
    base with
    completeActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .completed request.result))
      pure (.ok ())
    failActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .failed request.failureD))
      pure (.ok ())
    cancelActivityTask := fun request => do
      replies.modify (·.push (request.task_token, .canceled request.details))
      pure (.ok ())
  }
  let activityOnly := {
    handlers with
    pollerMode := .activityOnly
    activity := fun _ => do
      calls.modify (· + 1)
      pure (.ok (.completed none))
  }
  -- Inline the owner so close cannot race the simulated cancellation.
  let effects : Temporal.Worker.Runtime.Effects := {
    spawnActivity := fun action => do pure (Task.pure (.ok (← action)))
  }
  let configured := {
    runtime service activityOnly effects (maxConcurrentActivities := 1)
      (activitySlotSupplier := ← Temporal.Worker.SlotSupplier.fixed 1) with
    workerCommands := some commands
    activityRateLimiter := some limiter
  }
  let .ok supervisor ← Temporal.Worker.Runtime.ActivitySupervisor.create configured signals
    | fail "could not create the rate-limited Activity supervisor"
  let .ok () ← supervisor.submitReserved activityTask (← supervisor.reserve)
    | fail "rate-limited Activity submission failed"
  supervisor.requestClose
  let .ok () ← supervisor.reap
    | fail "rate cancellation failed the Activity supervisor"
  expectEq (← supervisor.snapshot).owned 0 "rate cancellation leaked an Activity slot"
  expectEq (← commands.size) 0 "rate cancellation leaked the registered token"
  expectEq (← sleeps.get) 1 "rate limiting kept sleeping after cancellation"
  expectEq (← calls.get) 0 "a canceled rate wait dispatched the Activity"
  let #[(token, reply)] ← replies.get
    | fail "rate cancellation did not settle exactly once"
  expect (token == activityTask.task_token) "rate cancellation changed the task token"
  match byServer, reply with
  | true, .canceled none => pure ()
  | false, .failed failure =>
      expectWorkerShutdownFailure failure "rate-limited Activity shutdown"
  | _, _ => fail "rate cancellation lost its source during settlement"

private def testInvalidWorkerActivityRatesFailBeforePolling : IO Unit := do
  for rate in #[0.0, -1.0, (1.0 / 0.0 : Float), (0.0 / 0.0 : Float)] do
    let polls ← IO.mkRef (0 : Nat)
    let service := baseService
      (fun _ _ => fail "invalid worker Activity rate polled Workflows")
      (fun _ _ => do polls.modify (· + 1); pure (.ok none))
    let activityOnly : Temporal.Worker.Runtime.Handlers := {
      handlers with pollerMode := .activityOnly
    }
    let configured := {
      runtime service activityOnly with workerActivitiesPerSecond := some rate
    }
    match ← configured.start with
    | .ok owner =>
        discard <| owner.close
        fail s!"invalid worker Activity rate was accepted: {repr rate}"
    | .error error =>
      expectEq error.phase .configuration
        "invalid worker Activity rate changed its failure phase"
    expectEq (← polls.get) 0
      "invalid worker Activity rate reached the service"

private def testInvalidWorkerLocalActivityRatesFailBeforePolling : IO Unit := do
  for rate in #[0.0, -1.0, (1.0 / 0.0 : Float), (0.0 / 0.0 : Float)] do
    let polls ← IO.mkRef (0 : Nat)
    let service := baseService
      (fun _ _ => fail "invalid Local Activity rate polled Workflows")
      (fun _ _ => do polls.modify (· + 1); pure (.ok none))
    let activityOnly : Temporal.Worker.Runtime.Handlers := {
      handlers with pollerMode := .activityOnly
    }
    let configured := {
      runtime service activityOnly with
      workerLocalActivitiesPerSecond := some rate
    }
    match ← configured.start with
    | .ok owner =>
        discard <| owner.close
        fail s!"invalid worker Local Activity rate was accepted: {repr rate}"
    | .error error =>
      expectEq error.phase .configuration
        "invalid worker Local Activity rate changed its failure phase"
    expectEq (← polls.get) 0
      "invalid worker Local Activity rate reached the service"

private def testServerAdvisedActivityPollerScaling : IO Unit := do
  let pollCalls ← IO.mkRef (0 : Nat)
  let blockedPolls ← IO.mkRef (0 : Nat)
  let scaled : IO.Promise (Option Unit) ← IO.Promise.new
  let first : Temporal.WorkerClient.PollActivityResponse := {
    poller_scaling_decision := some { poll_request_delta_suggestion := 2 }
  }
  let pollActivity := fun cancellation _ => do
    let call ← pollCalls.modifyGet fun current => (current, current + 1)
    if call == 0 then
      pure (.ok (some first))
    else
      let active ← blockedPolls.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 3 then scaled.resolve (some ())
      Grpc.Cancellation.wait cancellation
      blockedPolls.modify (· - 1)
      pure (.error cancelled)
  let base := baseService
    (fun _ _ => fail "Activity poller scaling unexpectedly polled Workflows")
    pollActivity
  let service : Service := base
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := {
    runtime service activityOnly {} 512 1 with
    maxConcurrentActivityPollers := 3
    activityPollerScalingMinimum := some 1
  }
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Activity poller scaling start failed: {repr error}"
  awaitSignal scaled
  expectEq (← blockedPolls.get) 3
    "server advice did not activate all bounded Activity pollers"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Activity poller scaling close failed: {repr error}"
  expectEq (← blockedPolls.get) 0
    "scaled Activity pollers were not joined on shutdown"

private def testNamespaceAutoEnrollsActivityPollers : IO Unit := do
  let pollCalls ← IO.mkRef (0 : Nat)
  let blockedPolls ← IO.mkRef (0 : Nat)
  let scaled : IO.Promise (Option Unit) ← IO.Promise.new
  let first : Temporal.WorkerClient.PollActivityResponse := {
    poller_scaling_decision := some { poll_request_delta_suggestion := 3 }
  }
  let pollActivity := fun cancellation _ => do
    let call ← pollCalls.modifyGet fun current => (current, current + 1)
    if call == 0 then
      pure (.ok (some first))
    else
      let active ← blockedPolls.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 8 then scaled.resolve (some ())
      Grpc.Cancellation.wait cancellation
      blockedPolls.modify (· - 1)
      pure (.error cancelled)
  let service := baseService
    (fun _ _ => fail "auto-enrolled Activity Worker polled Workflows")
    pollActivity
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" activityOnly
    (maxConcurrentActivityPollers := 8)
    (pollerAutoscalingAutoEnrollSupported := true)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"auto-enrolled Activity Worker failed: {repr error}"
  awaitSignal scaled
  expectEq (← blockedPolls.get) 8
    "namespace auto-enrollment did not start at five and apply server advice"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"auto-enrolled Activity Worker close failed: {repr error}"
  expectEq (← blockedPolls.get) 0
    "auto-enrolled Activity pollers were not joined"

private def testExplicitPollerScalingOverridesAutoEnrollment : IO Unit := do
  let blockedPolls ← IO.mkRef (0 : Nat)
  let ready : IO.Promise (Option Unit) ← IO.Promise.new
  let pollActivity := fun cancellation _ => do
    let active ← blockedPolls.modifyGet fun current =>
      let next := current + 1
      (next, next)
    if active == 2 then ready.resolve (some ())
    Grpc.Cancellation.wait cancellation
    blockedPolls.modify (· - 1)
    pure (.error cancelled)
  let service := baseService
    (fun _ _ => fail "explicit-scaling Activity Worker polled Workflows")
    pollActivity
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" activityOnly
    (maxConcurrentActivityPollers := 8)
    (activityPollerScalingMinimum := some 2)
    (pollerAutoscalingAutoEnrollSupported := true)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"explicit-scaling Activity Worker failed: {repr error}"
  awaitSignal ready
  IO.sleep 10
  expectEq (← blockedPolls.get) 2
    "namespace auto-enrollment replaced explicit poller scaling"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"explicit-scaling Activity Worker close failed: {repr error}"

private def testAutoscalingCapabilityReclaimsEmptyPollers : IO Unit := do
  let initialCalls ← IO.mkRef (0 : Nat)
  let initialBarrier : IO.Promise (Option Unit) ← IO.Promise.new
  let blockedPolls ← IO.mkRef (0 : Nat)
  let reclaimed : IO.Promise (Option Unit) ← IO.Promise.new
  let pollActivity := fun cancellation _ => do
    let call ← initialCalls.modifyGet fun current => (current, current + 1)
    if call < 5 then
      if call == 4 then initialBarrier.resolve (some ())
      awaitSignal initialBarrier
      pure (.ok none)
    else if call < 100 then
      pure (.ok none)
    else
      let active ← blockedPolls.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 1 then reclaimed.resolve (some ())
      Grpc.Cancellation.wait cancellation
      blockedPolls.modify (· - 1)
      pure (.error cancelled)
  let service := baseService
    (fun _ _ => fail "empty-poll autoscaling Worker polled Workflows")
    pollActivity
  let activityOnly : Temporal.Worker.Runtime.Handlers := {
    handlers with pollerMode := .activityOnly
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" activityOnly
    (maxConcurrentActivityPollers := 8)
    (pollerAutoscalingAutoEnrollSupported := true)
    (pollerAutoscalingSupported := true)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"empty-poll autoscaling Worker failed: {repr error}"
  awaitSignal reclaimed
  IO.sleep 10
  expectEq (← blockedPolls.get) 1
    "autoscaling capability did not reclaim empty pollers to the minimum"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"empty-poll autoscaling Worker close failed: {repr error}"

private def runWorkerCommandCapabilityCase (supported : Bool) : IO Unit := do
  let workflowEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowExited : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCalls ← IO.mkRef (0 : Nat)
  let workflowCompleted : IO.Promise (Option Unit) ← IO.Promise.new
  let workflowCompletion ← IO.mkRef
    (none : Option Temporal.WorkerClient.CompleteWorkflowRequest)
  let activityEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let activityExited : IO.Promise (Option Unit) ← IO.Promise.new
  let activityCalls ← IO.mkRef (0 : Nat)
  let nexusEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let nexusExited : IO.Promise (Option Unit) ← IO.Promise.new
  let nexusCalls ← IO.mkRef (0 : Nat)
  let nexusRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.PollNexusRequest)
  let activityRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.PollActivityRequest)
  let workflowRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.PollWorkflowRequest)
  let base := baseService
    (fun cancellation request => do
      workflowRequest.set (some request)
      let call ← workflowCalls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        pure (.ok (some workflowTask))
      else
        workflowEntered.resolve (some ())
        Grpc.Cancellation.wait cancellation
        workflowExited.resolve (some ())
        pure (.error cancelled))
    (fun cancellation request => do
      activityRequest.set (some request)
      (blockingActivityPoll activityEntered activityExited activityCalls)
        cancellation request)
  let service : Service := {
    base with
    completeWorkflowTask := fun request => do
      workflowCompletion.set (some request)
      workflowCompleted.resolve (some ())
      pure (.ok {})
    pollNexusTask := fun cancellation request => do
      nexusCalls.modify (· + 1)
      nexusRequest.set (some request)
      nexusEntered.resolve (some ())
      cancellation.wait
      nexusExited.resolve (some ())
      pure (.error cancelled)
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "queue-1" "worker-1" handlers
    (workerCommandsSupported := supported)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"Worker Command capability case failed to start: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error =>
      fail s!"Worker Command capability poller failed readiness: {repr error}"
  awaitSignal workflowEntered
  awaitSignal activityEntered
  awaitSignal workflowCompleted
  let some workflowPoll := ← workflowRequest.get
    | fail "the main Workflow poll request was not captured"
  let some mainPoll := ← activityRequest.get
    | fail "the main Activity poll request was not captured"
  let expectedControlQueue :=
    if supported then
      Temporal.Worker.WorkerCommandPoller.taskQueue "default" "worker-1"
    else
      ""
  expectEq workflowPoll.worker_control_task_queue expectedControlQueue
    "the Worker Command capability changed Workflow control routing"
  expectEq mainPoll.worker_control_task_queue expectedControlQueue
    "the Worker Command capability changed Activity control routing"
  let some completion := ← workflowCompletion.get
    | fail "the Workflow completion request was not captured"
  expectEq completion.worker_control_task_queue expectedControlQueue
    "the Worker Command capability changed Workflow completion control routing"
  if supported then
    awaitSignal nexusEntered
    let some request := ← nexusRequest.get
      | fail "the Worker Command poll request was not captured"
    let some queue := request.task_queue
      | fail "the Worker Command poll omitted its task queue"
    expectEq queue.name
      (Temporal.Worker.WorkerCommandPoller.taskQueue "default" "worker-1")
      "the runtime changed the Worker Command system queue"
    expect (queue.kind == .TASK_QUEUE_KIND_WORKER_COMMANDS)
      "the runtime changed the Worker Command task queue kind"
  else
    IO.sleep 10
    expectEq (← nexusCalls.get) 0
      "the runtime polled Worker Commands without namespace capability"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"Worker Command capability case failed to close: {repr error}"
  awaitSignal workflowExited
  awaitSignal activityExited
  if supported then awaitSignal nexusExited
  expectEq (← nexusCalls.get) (if supported then 1 else 0)
    "the Worker Command capability changed poll ownership"

private def testWorkerCommandCapabilityGatesSharedPoller : IO Unit := do
  runWorkerCommandCapabilityCase false
  runWorkerCommandCapabilityCase true

def main : IO Unit := do
  testWorkerPluginLifecycle
  testWorkerPluginPartialStartUnwinds
  testWorkerPluginStopFailureStillUnwinds
  testWorkerPluginValidationPrecedesPolling
  testActivitySupervisorSnapshotRejectsInvalidOwnership
  testWorkflowContextCallbackPreferenceAndPropagation
  testMalformedEagerStart
  testTransferredEagerWorkflowTaskUsesWorkerRuntime
  testEagerFallbackGeneration false
  testEagerFallbackGeneration true
  testEagerPluginFailureAfterSettlement
  testEagerStickyRetirementAfterSettlement
  testEagerWorkflowPolling
  testZeroWorkflowTaskCapacityFailsBeforePolling
  testWorkerStartupLogging
  testRequiredRetentionConfigurationFailsBeforePolling
  testPartialWorkflowPollerAllocationDoesNotPoll
  testAllWorkflowPollersReachReadinessAndJoin
  testServerAdvisedWorkflowPollerScaling
  testCapabilityGatedWorkerHeartbeats
  testUnsupportedWorkerHeartbeatsStaySilent
  testServerCompletesOutstandingPollsOnShutdown
  testRejectedGracefulPollShutdownCancelsLocally
  testWorkerInstanceKeyIsSdkOwnedAndStable
  testServerAdvisedActivityPollerScaling
  testNamespaceAutoEnrollsActivityPollers
  testExplicitPollerScalingOverridesAutoEnrollment
  testAutoscalingCapabilityReclaimsEmptyPollers
  testWorkerCommandCapabilityGatesSharedPoller
  testActivityTaskQueueRateReachesPollMetadata
  testInvalidActivityTaskQueueRatesFailBeforePolling
  testWorkerRateWithPausedLivenessClock
  testWorkerActivityRateSpacesHandlerStarts
  testActivityRateOverlappingWaits
  testContendedActivityClaim .command
  testContendedActivityClaim .shutdown
  testContendedActivityClaim .body
  testContendedActivityClaim (.deadline 1)
  testContendedActivityClaim (.deadline 2)
  testContendedActivityClaim (.deadline 3)
  testContendedActivityClaim .spacing
  testContendedActivityClaim (.pacingClock false)
  testContendedActivityClaim (.pacingClock true)
  testActivityClaimOrder .superseded
  for gatedRead in #[5, 7] do
    testActivityClaimOrder .delayed gatedRead
    testActivityClaimOrder .delayed gatedRead (pausedDeadline := true)
  testActivityClaimOrder .expiresOnRetry
  testActivityClaimOrder .expiresOnRetry (failAfterExpiry := true)
  testWorkerActivityRateCancellation false
  testWorkerActivityRateCancellation true
  testInvalidWorkerActivityRatesFailBeforePolling
  testInvalidWorkerLocalActivityRatesFailBeforePolling
  testSupplierStartupFailure
  testLongEmptyWorkflowPollLoop
  testWorkflowPollerStartFailureResolvesReadiness
  testConcurrentWorkflowCapacityAllowsPeerProgress
  testWorkflowCapacityOneBackpressuresPolling
  testWorkflowCloseDrainsAllAcceptedTasks
  testWorkflowPollerFailureContainsAndJoinsPeer
  testWorkflowWorkerRequiresSdkMetadataCapability
  testWorkflowTaskCompletionConfigHasDeterministicDefaults
  testGenerationScopesSdkMetadataCapabilityProbe
  testAdditionalWorkflowTypeDispatch
  testWorkflowExternalStorageBoundaries
  testWorkflowExternalStorageFailureClassification
  testWorkflowExternalReferenceWithoutDriver
  testActivityExternalStorageBoundaries
  testActivityReceiptClock false
  testActivityReceiptClock true
  testActivityReceiptClock true (throws := true)
  testActivityBeforeDispatch .cancelBeforeOwner
  testActivityBeforeDispatch .cancelDuringMark
  testActivityBeforeDispatch .cancelDuringDispatchClock
  testActivityBeforeDispatch .heartbeatTimeoutDuringDispatchClock
  testActivityBeforeDispatch (.cancelDuringRateClock 4)
  testActivityBeforeDispatch (.cancelDuringRateClock 5)
  testActivityBeforeDispatch (.cancelDuringRateClock 6)
  testActivityBeforeDispatch (.expiredDuringReservation false)
  testActivityBeforeDispatch (.expiredDuringReservation true)
  testActivityBeforeDispatch (.expiredAfterAdmission 5)
  testActivityBeforeDispatch (.expiredAfterAdmission 6)
  testActivityBeforeDispatch (.expiredAfterAdmission 6) (failLivenessClock := true)
  testActivityBeforeDispatch (.cancelDuringRateClock 6) (failLivenessClock := true)
  testActivityBeforeDispatch .storageRejected
  testActivityBeforeDispatch (.expiredDuringRateWait false)
  testActivityBeforeDispatch (.expiredDuringRateWait true)
  testActivityBeforeDispatch .expiredDuringRetrieval
  testActivityBeforeDispatch .expiredDuringFailedRetrieval
  testActivityBeforeDispatch .expiredOnReceipt
  -- Throw at receipt, before retrieval, after retrieval or after rate admission.
  testActivityBeforeDispatch (.deadlineClockFailure 1)
  testActivityBeforeDispatch (.deadlineClockFailure 2)
  testActivityBeforeDispatch (.deadlineClockFailure 3)
  testActivityBeforeDispatch (.deadlineClockFailure 4)
  testActivityBeforeDispatch (.deadlineClockFailure 5)
  testActivityBeforeDispatch (.deadlineClockFailure 6)
  testActivityBeforeDispatch .rateClockFailure
  testActivityBeforeDispatch .cancelDuringRetrieval
  testActivityBeforeDispatch .shutdownDuringRetrieval
  testActivityBeforeDispatch .missingDriver
  testNexusExternalStorageBoundaries
  testKeyedQueriesReachWorkflowCompletion
  testProtocolMessagesReachWorkflowCompletion
  testStickyUpdateAcrossDeltas
  testDurableUpdateProtocolShapesReachWorkflowCompletion
  testAdditionalActivityTypeDispatch
  testUnsupportedWorkflowTypesSettleExactTokens
  testActivityOnlyWorkerDispatchesUngatedActivities
  testInvalidWorkflowTypeAdmissionsFailBeforePolling
  testCloseCancelsAndJoinsBothExactPolls
  testRejectedClaimDrainsPublishedOwner
  testHistoryAndImmutableReplyRetry
  testPaginatedCompletionRestartsFrozenPages
  testExhaustedBufferLossSettlesOriginalLease
  testPaginationRetainsEagerReservationAcrossRestart
  testCompletionPlanningFailureFailsExactLeaseAndContinues
  testEagerSettlementRequiresOriginalToken
  testIntermediateCompletionResponseContainsTransferredTokens
  testIntermediateCompletionResponseDefersOriginalTokenAlias
  testLegacyQuerySettlesThroughDirectRpc
  testWorkflowTaskLocalValidationFailuresContinue
  testHandlerFailureFailsLeaseAndContinues
  testWorkflowFailureSettlementFailureStaysFatal
  testMissingWorkflowResourceSettlesExactTokens
  testMalformedWorkflowTaskSettlesAndContinues
  testMalformedActivityTaskSettlesExactToken
  testMissingActivityResourceSettlesExactToken
  testRejectedActivitySettlementIsAbandonedNonfatally
  testLocalCancellationUsesFailedSettlement
  testHistoryFailureSettlesAndContinues
  testCompletionResponseSettlesEveryTransferredToken
  testEligibleEagerActivitiesExecuteAndReleaseUnusedReservation
  testEagerActivityBatchRegistration .normal
  testEagerActivityBatchRegistration .released
  testEagerActivityBatchRegistration .throws
  testEagerActivityBatchRegistration .duplicateOwner
  testEagerActivityBatchRegistration .malformed
  testEagerActivitySettlesBeforeRetainedPublishFailureSurfaces
  testEagerSelectionClearsIneligibleRequests
  testEagerReservationAuditFailureSettlesWorkflowToken
  testEagerReservationsReleaseOnWorkflowCompletionFailure
  testDuplicateEagerTokenIsContainedOnceAndFailsClosed
  testUnexpectedEagerTasksFailWithoutWaitingForCapacity
  testUnexpectedMalformedEagerDoesNotAbandonLaterToken
  testOrdinaryAbsentActivityInputIsCanonicalized
  testActivityCompletionReleasesCapacityOutOfOrder
  testOrdinaryActivityRepollsWhileBodyBlocksAndCloseJoins
  testCapacityBackpressureWaitsBeforeSecondPoll
  testShutdownWhileCapacityWaitingJoinsCleanly
  testActivitySpawnFailureSettlesExactToken
  testActivityOwnerSetupFailureUnregistersToken
  testExactGenerationOwnsConcurrentTaskLifecycle
  testExactGenerationRetriesLocalPollDeadline
  testLocalPollDeadlineSuccessResetsStreak
  testConsecutiveLocalPollDeadlinesFail
  testCloseWinsDuringLocalPollDeadlineDelay
  testLocalPollDeadlineStreaksAreIndependent
  testRetirementClassPollFailureSelectsFreshGeneration
  testTransportPollFailureRebuildsGenerationAndContinuesPolling
  testTaskLocalWorkflowFailureContinuesWithoutRebuild
  testRebuiltGenerationNamespaceMismatchStaysFatal
  testNamespaceIdentityIsResolvedInternallyAndPinned
  testCloseDuringReconnectDelayStopsRebuilding
  testStartupGenerationFailureFailsStartSynchronously
  testConnectionAuthorityRebindsQueueAndIdentity
  testActivityContextHeartbeatDetails
  testRegistryRegistrationIsUnambiguous
  testRegistrySharedDefinitionUsesExactContract
  testRegistryAsyncDefinitionTransfersExactToken
  testRegistryRoutesByActivityTypeWithDecodedInputs
  testRegistryTaskLocalFailureShapes
  testRegistryPlainStringFailureStaysMessageOnly
  testRegistryStructuredFailureReachesWire
  testAsyncActivityHandoffSuppressesWorkerSettlement
  testRegistrySendsNoUnsolicitedHeartbeat
  testRegistryManagedHeartbeatCancellationEvidence
  testWorkerCommandCancelsExactActivity
  testRegistryCanceledFlushesLatestPendingHeartbeat
  testRegistryHeartbeatNotFoundSuppressesSettlement
  testClosingHeartbeatAfterTimerFailure
  testCancellationDuringSupervisorFailure
  testRegistryCancellationPreservesBodyCompletion
  testRegistryFailureRetainsLatestHeartbeatDetails
  testRegistryUnknownTypeSettlesExactTokenThroughRuntime
  testActivityOnlyTopologyAndTaskLocalContinuation
  testStandaloneActivityTaskUsesOrdinaryWorker
  testWorkflowOnlyTopologyAndCompletionMetadata
  IO.println "Temporal worker supervisor tests passed"

end Temporal.Test.Runtime

public def main : IO Unit :=
  Temporal.Test.Runtime.main
