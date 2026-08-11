import Temporal.Worker.Runtime

namespace Temporal.Test.WorkerDeploymentRuntime

private abbrev Service := Temporal.WorkerClient.Service
private abbrev Handlers := Temporal.Worker.Runtime.Handlers
private abbrev WorkflowReply := Temporal.Worker.Runtime.WorkflowReply
private abbrev WorkflowHandlerError :=
  Temporal.Worker.Runtime.WorkflowHandlerError
private abbrev ActivityReply := Temporal.Worker.Runtime.ActivityReply
private abbrev DeploymentConfig :=
  Temporal.Worker.Runtime.WorkerDeploymentConfig
private abbrev DeploymentOptions :=
  Temporal.Worker.Runtime.WorkerDeploymentOptions
private abbrev PollWorkflowRequest :=
  Temporal.WorkerClient.PollWorkflowRequest
private abbrev CompleteWorkflowRequest :=
  Temporal.WorkerClient.CompleteWorkflowRequest
private abbrev FailWorkflowRequest :=
  Temporal.WorkerClient.FailWorkflowRequest
private abbrev CompleteQueryRequest :=
  Temporal.WorkerClient.CompleteQueryRequest
private abbrev PollActivityRequest :=
  Temporal.WorkerClient.PollActivityRequest
private abbrev CompleteActivityRequest :=
  Temporal.WorkerClient.CompleteActivityRequest
private abbrev FailActivityRequest :=
  Temporal.WorkerClient.FailActivityRequest
private abbrev CancelActivityRequest :=
  Temporal.WorkerClient.CancelActivityRequest

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectSame [BEq α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do fail detail

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private def cancelled : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def workflowTask : Temporal.WorkerClient.PollWorkflowResponse := {
  task_token := ByteArray.mk #[1, 2, 3]
  workflow_execution := some {
    workflow_id := "deployment-workflow"
    run_id := "run-1"
  }
  workflow_type := some { name := "DeploymentWorkflow" }
  history := some { events := #[{
    event_id := 1
    event_type := Temporal.Proto.eventWorkflowExecutionStarted
  }] }
}

private def activityTask : Temporal.WorkerClient.PollActivityResponse := {
  task_token := ByteArray.mk #[4, 5, 6]
  workflow_namespace := "default"
  workflow_type := some { name := "DeploymentWorkflow" }
  workflow_execution := some {
    workflow_id := "deployment-workflow"
    run_id := "run-1"
  }
  activity_type := some { name := "DeploymentActivity" }
  activity_id := "activity-1"
  input := some { payloads := #[] }
}

private def versionedOptions : DeploymentOptions := {
  deployment_name := "payments"
  build_id := "2026.08.10"
  worker_versioning_mode := .WORKER_VERSIONING_MODE_VERSIONED
}

private def versionedConfig
    (defaultBehavior : Temporal.Worker.Runtime.WorkflowVersioningBehavior :=
      .VERSIONING_BEHAVIOR_PINNED) : DeploymentConfig := {
  options := versionedOptions
  defaultVersioningBehavior := defaultBehavior
}

private def unversionedBuildOnlyOptions : DeploymentOptions := {
  build_id := "build-only"
  worker_versioning_mode := .WORKER_VERSIONING_MODE_UNVERSIONED
}

private def expectOptions
    (actual : Option DeploymentOptions)
    (expected : DeploymentOptions)
    (detail : String) : IO Unit := do
  let some actual := actual
    | fail s!"{detail}: deployment options were absent"
  expectEq actual.deployment_name expected.deployment_name
    s!"{detail}: deployment name changed"
  expectEq actual.build_id expected.build_id
    s!"{detail}: build ID changed"
  expectSame actual.worker_versioning_mode expected.worker_versioning_mode
    s!"{detail}: Worker versioning mode changed"

private structure WorkflowCapture where
  polls : Array PollWorkflowRequest
  completions : Array CompleteWorkflowRequest
  failures : Array FailWorkflowRequest
  queries : Array CompleteQueryRequest
  observedBuildIds : Array String

private def runWorkflow
    (deployment : Option DeploymentConfig)
    (outcome : Except WorkflowHandlerError WorkflowReply)
    (task : Temporal.WorkerClient.PollWorkflowResponse := workflowTask) :
    IO WorkflowCapture := do
  let delivered ← IO.mkRef false
  let polls ← IO.mkRef (#[] : Array PollWorkflowRequest)
  let completions ← IO.mkRef (#[] : Array CompleteWorkflowRequest)
  let failures ← IO.mkRef (#[] : Array FailWorkflowRequest)
  let queries ← IO.mkRef (#[] : Array CompleteQueryRequest)
  let observedBuildIds ← IO.mkRef (#[] : Array String)
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let service : Service := {
    pollWorkflowTask := fun cancellation request => do
      polls.modify (·.push request)
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some task))
      else
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    pollActivityTask := fun _ _ =>
      fail "a Workflow-only deployment test polled Activities"
    completeWorkflowTask := fun request => do
      completions.modify (·.push request)
      settled.resolve (some ())
      pure (.ok {})
    failWorkflowTask := fun request => do
      failures.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    respondQueryTaskCompleted := fun request => do
      queries.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    shutdownWorker := fun _ => pure (.ok ())
    completeActivityTask := fun _ => pure (.ok ())
    failActivityTask := fun _ => pure (.ok ())
    cancelActivityTask := fun _ => pure (.ok ())
    heartbeatActivityTask := fun _ => pure (.ok {})
    getHistoryPage := fun _ _ => pure (.ok {})
  }
  let handlers : Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["DeploymentWorkflow"]
    workflow := fun _ => pure outcome
    workflowWithContext? := some fun context => do
      observedBuildIds.modify (·.push context.workerBuildId)
      pure outcome
    activity := fun _ =>
      pure (.error "a Workflow-only deployment test handled an Activity")
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "deployment-queue" "worker-1" handlers
    (deployment := deployment)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"deployment Workflow worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"deployment Workflow worker failed to close: {repr error}"
  pure {
    polls := ← polls.get
    completions := ← completions.get
    failures := ← failures.get
    queries := ← queries.get
    observedBuildIds := ← observedBuildIds.get
  }

private structure ActivityCapture where
  polls : Array PollActivityRequest
  completions : Array CompleteActivityRequest
  failures : Array FailActivityRequest
  cancellations : Array CancelActivityRequest

private def runActivity
    (deployment : Option DeploymentConfig)
    (reply : ActivityReply)
    (serverCancellation : Bool := false) : IO ActivityCapture := do
  let delivered ← IO.mkRef false
  let polls ← IO.mkRef (#[] : Array PollActivityRequest)
  let completions ← IO.mkRef (#[] : Array CompleteActivityRequest)
  let failures ← IO.mkRef (#[] : Array FailActivityRequest)
  let cancellations ← IO.mkRef (#[] : Array CancelActivityRequest)
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let service : Service := {
    pollWorkflowTask := fun _ _ =>
      fail "an Activity-only deployment test polled Workflow Tasks"
    pollActivityTask := fun cancellation request => do
      polls.modify (·.push request)
      if !(← delivered.get) then
        delivered.set true
        pure (.ok (some activityTask))
      else
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    completeWorkflowTask := fun _ => pure (.ok {})
    failWorkflowTask := fun _ => pure (.ok ())
    completeActivityTask := fun request => do
      completions.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    failActivityTask := fun request => do
      failures.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    cancelActivityTask := fun request => do
      cancellations.modify (·.push request)
      settled.resolve (some ())
      pure (.ok ())
    heartbeatActivityTask := fun _ => pure (.ok {
      cancel_requested := serverCancellation
    })
    shutdownWorker := fun _ => pure (.ok ())
    getHistoryPage := fun _ _ => pure (.ok {})
  }
  let handlers : Handlers := {
    pollerMode := .activityOnly
    workflow := fun _ =>
      pure (.error (.message
        "an Activity-only deployment test handled a Workflow Task"))
    activity := fun context => do
      if serverCancellation then
        match ← context.heartbeat none with
        | .error error =>
            return .error s!"could not request test heartbeat: {repr error}"
        | .ok () => pure ()
        Temporal.Cancellation.wait context.cancellation
      pure (.ok reply)
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "deployment-queue" "worker-1" handlers
    (deployment := deployment)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"deployment Activity worker failed to start: {repr error}"
  awaitSignal settled
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"deployment Activity worker failed to close: {repr error}"
  pure {
    polls := ← polls.get
    completions := ← completions.get
    failures := ← failures.get
    cancellations := ← cancellations.get
  }

private def expectVersionedWorkflowPolls
    (requests : Array PollWorkflowRequest) : IO Unit := do
  expect (!requests.isEmpty) "versioned worker never polled Workflow Tasks"
  for request in requests do
    expectOptions request.deployment_options versionedOptions
      "Workflow poll"
    expect request.binary_checksum.isEmpty
      "Workflow poll populated deprecated binary checksum"
    expect request.worker_version_capabilities.isNone
      "Workflow poll populated deprecated Worker version capabilities"

private def expectVersionedActivityPolls
    (requests : Array PollActivityRequest) : IO Unit := do
  expect (!requests.isEmpty) "versioned worker never polled Activities"
  for request in requests do
    expectOptions request.deployment_options versionedOptions
      "Activity poll"
    expect request.worker_version_capabilities.isNone
      "Activity poll populated deprecated Worker version capabilities"

private def expectModernWorkflowCompletion
    (request : CompleteWorkflowRequest) : IO Unit := do
  expectOptions request.deployment_options versionedOptions
    "Workflow Task completion"
  expect request.binary_checksum.isEmpty
    "Workflow Task completion populated deprecated binary checksum"
  expect request.worker_version_stamp.isNone
    "Workflow Task completion populated deprecated Worker version stamp"
  expect request.deployment.isNone
    "Workflow Task completion populated deprecated deployment"

private def expectModernWorkflowFailure
    (request : FailWorkflowRequest) : IO Unit := do
  expectOptions request.deployment_options versionedOptions
    "Workflow Task failure"
  expect request.binary_checksum.isEmpty
    "Workflow Task failure populated deprecated binary checksum"
  expect request.worker_version.isNone
    "Workflow Task failure populated deprecated Worker version stamp"
  expect request.deployment.isNone
    "Workflow Task failure populated deprecated deployment"

private def testVersionedWorkflowSettlementsAndBehavior : IO Unit := do
  let inherited ← runWorkflow (some versionedConfig) (.ok {
    commands := #[]
  })
  expectVersionedWorkflowPolls inherited.polls
  expectEq inherited.observedBuildIds #[versionedOptions.build_id]
    "versioned Workflow handler did not receive its configured build ID"
  expectEq inherited.completions.size 1
    "defaulted versioned Workflow was not completed exactly once"
  expect inherited.failures.isEmpty
    "defaulted versioned Workflow unexpectedly failed"
  let inheritedRequest := inherited.completions[0]!
  expectModernWorkflowCompletion inheritedRequest
  expectSame inheritedRequest.versioning_behavior
    .VERSIONING_BEHAVIOR_PINNED
    "worker default Workflow versioning behavior was not resolved"

  let overridden ← runWorkflow (some versionedConfig) (.ok {
    commands := #[]
    versioningBehavior := .VERSIONING_BEHAVIOR_AUTO_UPGRADE
  })
  expectVersionedWorkflowPolls overridden.polls
  expectEq overridden.completions.size 1
    "overridden versioned Workflow was not completed exactly once"
  expect overridden.failures.isEmpty
    "overridden versioned Workflow unexpectedly failed"
  let overriddenRequest := overridden.completions[0]!
  expectModernWorkflowCompletion overriddenRequest
  expectSame overriddenRequest.versioning_behavior
    .VERSIONING_BEHAVIOR_AUTO_UPGRADE
    "Workflow reply did not override the worker versioning behavior"

  let failed ← runWorkflow (some versionedConfig)
    (.error (.message "expected Workflow failure"))
  expectVersionedWorkflowPolls failed.polls
  expect failed.completions.isEmpty
    "failed versioned Workflow was unexpectedly completed"
  expectEq failed.failures.size 1
    "failed versioned Workflow was not settled exactly once"
  expectModernWorkflowFailure failed.failures[0]!

private def testWorkflowBehaviorCompatibility : IO Unit := do
  let noDefault := versionedConfig .VERSIONING_BEHAVIOR_UNSPECIFIED
  let explicit ← runWorkflow (some noDefault) (.ok {
    commands := #[]
    versioningBehavior := .VERSIONING_BEHAVIOR_PINNED
  })
  expectEq explicit.completions.size 1
    "versioned Workflow with an explicit behavior was not completed"
  expect explicit.failures.isEmpty
    "versioned Workflow with an explicit behavior was failed"
  expectSame explicit.completions[0]!.versioning_behavior
    .VERSIONING_BEHAVIOR_PINNED
    "versioned Workflow changed its explicit behavior"

  let omitted ← runWorkflow (some noDefault) (.ok { commands := #[] })
  expect omitted.completions.isEmpty
    "versioned Workflow without any behavior was completed"
  expectEq omitted.failures.size 1
    "versioned Workflow without any behavior was not failed"
  expectOptions omitted.failures[0]!.deployment_options versionedOptions
    "missing-behavior Workflow failure"

  let unversioned : DeploymentConfig := {
    options := unversionedBuildOnlyOptions
  }
  let unversionedOverride ← runWorkflow (some unversioned) (.ok {
    commands := #[]
    versioningBehavior := .VERSIONING_BEHAVIOR_AUTO_UPGRADE
  })
  expect unversionedOverride.completions.isEmpty
    "UNVERSIONED worker accepted an auto-upgrade Workflow"
  expectEq unversionedOverride.failures.size 1
    "UNVERSIONED worker did not fail an auto-upgrade Workflow"
  expectOptions unversionedOverride.failures[0]!.deployment_options
    unversionedBuildOnlyOptions "UNVERSIONED behavior failure"

  let unconfiguredOverride ← runWorkflow none (.ok {
    commands := #[]
    versioningBehavior := .VERSIONING_BEHAVIOR_PINNED
  })
  expect unconfiguredOverride.completions.isEmpty
    "unconfigured worker accepted a pinned Workflow"
  expectEq unconfiguredOverride.failures.size 1
    "unconfigured worker did not fail a pinned Workflow"
  expect unconfiguredOverride.failures[0]!.deployment_options.isNone
    "unconfigured behavior failure fabricated deployment options"

  let unknown ← runWorkflow (some versionedConfig) (.ok {
    commands := #[]
    versioningBehavior := .«Unknown.Value» 99
  })
  expect unknown.completions.isEmpty
    "versioned worker accepted an unknown Workflow behavior"
  expectEq unknown.failures.size 1
    "unknown Workflow behavior was not failed"

private def testVersionedLegacyQueryBypassesWorkflowCompletionBehavior :
    IO Unit := do
  let queryTask := {
    workflowTask with
    query := some { query_type := "deployment-status" }
  }
  let capture ← runWorkflow
    (some (versionedConfig .VERSIONING_BEHAVIOR_UNSPECIFIED))
    (.ok {
      commands := #[]
      legacyQueryResult := some {
        result_type := .QUERY_RESULT_TYPE_ANSWERED
        answer := some { payloads := #[] }
      }
    }) queryTask
  expectVersionedWorkflowPolls capture.polls
  expect capture.completions.isEmpty
    "legacy query used Workflow Task completion"
  expect capture.failures.isEmpty
    "legacy query was failed for an omitted Workflow completion behavior"
  expectEq capture.queries.size 1
    "versioned legacy query was not settled through its direct RPC"

private def testVersionedActivitySettlements : IO Unit := do
  let completed ← runActivity (some versionedConfig) (.completed none)
  expectVersionedActivityPolls completed.polls
  expectEq completed.completions.size 1
    "completed versioned Activity was not settled exactly once"
  expect completed.failures.isEmpty
    "completed versioned Activity was failed"
  expect completed.cancellations.isEmpty
    "completed versioned Activity was canceled"
  let completedRequest := completed.completions[0]!
  expectOptions completedRequest.deployment_options versionedOptions
    "Activity completion"
  expect completedRequest.worker_version.isNone
    "Activity completion populated deprecated Worker version stamp"
  expect completedRequest.deployment.isNone
    "Activity completion populated deprecated deployment"

  let failed ← runActivity (some versionedConfig)
    (.failed { «message» := "expected Activity failure" })
  expectVersionedActivityPolls failed.polls
  expect failed.completions.isEmpty
    "failed versioned Activity was completed"
  expectEq failed.failures.size 1
    "failed versioned Activity was not settled exactly once"
  expect failed.cancellations.isEmpty
    "failed versioned Activity was canceled"
  let failedRequest := failed.failures[0]!
  expectOptions failedRequest.deployment_options versionedOptions
    "Activity failure"
  expect failedRequest.worker_version.isNone
    "Activity failure populated deprecated Worker version stamp"
  expect failedRequest.deployment.isNone
    "Activity failure populated deprecated deployment"

  let canceled ← runActivity (some versionedConfig) (.canceled none) true
  expectVersionedActivityPolls canceled.polls
  expect canceled.completions.isEmpty
    "canceled versioned Activity was completed"
  expect canceled.failures.isEmpty
    "canceled versioned Activity was failed"
  expectEq canceled.cancellations.size 1
    "canceled versioned Activity was not settled exactly once"
  let canceledRequest := canceled.cancellations[0]!
  expectOptions canceledRequest.deployment_options versionedOptions
    "Activity cancellation"
  expect canceledRequest.worker_version.isNone
    "Activity cancellation populated deprecated Worker version stamp"
  expect canceledRequest.deployment.isNone
    "Activity cancellation populated deprecated deployment"

private def testUnconfiguredWorkerOmitsDeploymentMetadata : IO Unit := do
  let workflow ← runWorkflow none (.ok { commands := #[] })
  expect (!workflow.polls.isEmpty)
    "unconfigured worker never polled Workflow Tasks"
  for request in workflow.polls do
    expect request.deployment_options.isNone
      "unconfigured Workflow poll fabricated deployment options"
  expectEq workflow.completions.size 1
    "unconfigured Workflow was not completed exactly once"
  let workflowCompletion := workflow.completions[0]!
  expect workflowCompletion.deployment_options.isNone
    "unconfigured Workflow completion fabricated deployment options"
  expectSame workflowCompletion.versioning_behavior
    .VERSIONING_BEHAVIOR_UNSPECIFIED
    "unconfigured Workflow completion fabricated versioning behavior"

  let activity ← runActivity none (.completed none)
  expect (!activity.polls.isEmpty)
    "unconfigured worker never polled Activities"
  for request in activity.polls do
    expect request.deployment_options.isNone
      "unconfigured Activity poll fabricated deployment options"
  expectEq activity.completions.size 1
    "unconfigured Activity was not completed exactly once"
  expect activity.completions[0]!.deployment_options.isNone
    "unconfigured Activity completion fabricated deployment options"

private def testUnversionedBuildOnlyConfiguration : IO Unit := do
  let config : DeploymentConfig := {
    options := unversionedBuildOnlyOptions
  }
  let capture ← runWorkflow (some config) (.ok { commands := #[] })
  expect (!capture.polls.isEmpty)
    "UNVERSIONED build-only worker never polled"
  for request in capture.polls do
    expectOptions request.deployment_options unversionedBuildOnlyOptions
      "UNVERSIONED Workflow poll"
  expectEq capture.completions.size 1
    "UNVERSIONED build-only Workflow was not completed"
  let completion := capture.completions[0]!
  expectOptions completion.deployment_options unversionedBuildOnlyOptions
    "UNVERSIONED Workflow completion"
  expectSame completion.versioning_behavior
    .VERSIONING_BEHAVIOR_UNSPECIFIED
    "UNVERSIONED worker fabricated a Workflow versioning behavior"

private def testMalformedConfigurationFailsBeforePolling : IO Unit := do
  let workflowPolls ← IO.mkRef (0 : Nat)
  let activityPolls ← IO.mkRef (0 : Nat)
  let service : Service := {
    pollWorkflowTask := fun _ _ => do
      workflowPolls.modify (· + 1)
      pure (.ok none)
    pollActivityTask := fun _ _ => do
      activityPolls.modify (· + 1)
      pure (.ok none)
    completeWorkflowTask := fun _ => pure (.ok {})
    failWorkflowTask := fun _ => pure (.ok ())
    completeActivityTask := fun _ => pure (.ok ())
    failActivityTask := fun _ => pure (.ok ())
    cancelActivityTask := fun _ => pure (.ok ())
    heartbeatActivityTask := fun _ => pure (.ok {})
    shutdownWorker := fun _ => pure (.ok ())
    getHistoryPage := fun _ _ => pure (.ok {})
  }
  let handlers : Handlers := {
    supportedWorkflowTypes := some #["DeploymentWorkflow"]
    workflow := fun _ => pure (.ok { commands := #[] })
    activity := fun _ => pure (.ok (.completed none))
  }
  let malformed : Array (String × DeploymentConfig) := #[
    ("unspecified mode", { options := {} }),
    ("unknown mode", { options := {
      worker_versioning_mode := .«Unknown.Value» 99
    } }),
    ("missing versioned build ID", {
      options := {
        deployment_name := "payments"
        worker_versioning_mode := .WORKER_VERSIONING_MODE_VERSIONED
      }
      defaultVersioningBehavior := .VERSIONING_BEHAVIOR_PINNED
    }),
    ("blank versioned deployment name", {
      options := {
        deployment_name := "   "
        build_id := "2026.08.10"
        worker_versioning_mode := .WORKER_VERSIONING_MODE_VERSIONED
      }
      defaultVersioningBehavior := .VERSIONING_BEHAVIOR_PINNED
    }),
    ("unversioned pinned default", {
      options := unversionedBuildOnlyOptions
      defaultVersioningBehavior := .VERSIONING_BEHAVIOR_PINNED
    }),
    ("unknown default behavior", {
      options := versionedOptions
      defaultVersioningBehavior := .«Unknown.Value» 99
    })
  ]
  for (label, malformed) in malformed do
    let configured := Temporal.Worker.Runtime.Runtime.createForTest service
      "default" "deployment-queue" "worker-1" handlers
      (deployment := some malformed)
    match ← configured.start with
    | .ok owner =>
        owner.requestClose
        discard <| owner.close
        fail s!"malformed Worker Deployment '{label}' was accepted"
    | .error error =>
        expectEq error.phase .configuration
          s!"malformed Worker Deployment '{label}' changed its failure phase"
  expectEq (← workflowPolls.get) 0
    "malformed Worker Deployment was rejected after Workflow polling"
  expectEq (← activityPolls.get) 0
    "malformed Worker Deployment was rejected after Activity polling"

def main : IO Unit := do
  testVersionedWorkflowSettlementsAndBehavior
  testWorkflowBehaviorCompatibility
  testVersionedLegacyQueryBypassesWorkflowCompletionBehavior
  testVersionedActivitySettlements
  testUnconfiguredWorkerOmitsDeploymentMetadata
  testUnversionedBuildOnlyConfiguration
  testMalformedConfigurationFailsBeforePolling
  IO.println "Temporal Worker Deployment runtime tests passed"

end Temporal.Test.WorkerDeploymentRuntime

def main : IO Unit :=
  Temporal.Test.WorkerDeploymentRuntime.main
