import Temporal.Worker.Runtime

namespace Temporal.Test.PollerGroupRuntime

private abbrev ClientError := Temporal.WorkerClient.Error
private abbrev Service := Temporal.WorkerClient.Service
private abbrev WorkflowRequest := Temporal.WorkerClient.PollWorkflowRequest
private abbrev WorkflowResponse := Temporal.WorkerClient.PollWorkflowResponse
private abbrev FailWorkflowRequest :=
  Temporal.WorkerClient.FailWorkflowRequest
private abbrev ActivityRequest := Temporal.WorkerClient.PollActivityRequest
private abbrev ActivityResponse := Temporal.WorkerClient.PollActivityResponse
private abbrev FailActivityRequest :=
  Temporal.WorkerClient.FailActivityRequest

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def cancelled : ClientError :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def unavailable : ClientError :=
  .transport (.rpc (Grpc.Status.error .unavailable "generation unavailable"))

private partial def awaitAtLeast
    (counter : IO.Ref Nat) (minimum attemptsRemaining : Nat) : IO Bool := do
  let count ← counter.get
  if count >= minimum then
    pure true
  else if attemptsRemaining == 0 then
    pure false
  else
    IO.sleep 1
    awaitAtLeast counter minimum (attemptsRemaining - 1)

private def service
    (pollWorkflow : Temporal.Cancellation → WorkflowRequest →
      IO (Except ClientError (Option WorkflowResponse)))
    (pollActivity : Temporal.Cancellation → ActivityRequest →
      IO (Except ClientError (Option ActivityResponse))) : Service := {
  pollWorkflowTask := pollWorkflow
  pollActivityTask := pollActivity
  completeWorkflowTask := fun _ => pure (.ok {})
  shutdownWorker := fun _ => pure (.ok ())
  failWorkflowTask := fun _ => pure (.ok ())
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  getHistoryPage := fun _ _ => pure (.ok {})
}

private def controlOnlyWorkflowResponse (groupId : String) : WorkflowResponse := {
  poller_groups_info := some {
    version := 1
    poller_groups := #[{ id := groupId, weight := 1.0 }]
  }
}

private def controlOnlyActivityResponse (groupId : String) : ActivityResponse := {
  poller_groups_info := some {
    version := 1
    poller_groups := #[{ id := groupId, weight := 1.0 }]
  }
}

private def overCapacityWorkflowTask : WorkflowResponse := {
  task_token := ByteArray.mk #[0x01, 0x02, 0x03]
  workflow_execution := some {
    workflow_id := "workflow-over-capacity"
    run_id := "run-1"
  }
  workflow_type := some { name := "RoutingWorkflow" }
  history := some { events := #[{
    event_id := 1
    event_type := Temporal.Proto.eventWorkflowExecutionStarted
  }] }
  poller_groups_info := some {
    version := 1
    poller_groups := #[
      { id := "group-a", weight := 1.0 },
      { id := "group-b", weight := 1.0 }
    ]
  }
}

private def overCapacityActivityTask : ActivityResponse := {
  task_token := ByteArray.mk #[0x04, 0x05, 0x06]
  workflow_execution := some {
    workflow_id := "activity-over-capacity"
    run_id := "run-2"
  }
  workflow_type := some { name := "RoutingWorkflow" }
  activity_type := some { name := "RoutingActivity" }
  activity_id := "activity-1"
  input := some {}
  poller_groups_info := some {
    version := 1
    poller_groups := #[
      { id := "group-a", weight := 1.0 },
      { id := "group-b", weight := 1.0 }
    ]
  }
}

private def testWorkflowControlUpdateRoutesNextPoll : IO Unit := do
  let calls ← IO.mkRef 0
  let requestedGroups ← IO.mkRef (#[] : Array String)
  let pollWorkflow := fun cancellation request => do
    requestedGroups.modify (·.push request.poller_group_id)
    let call ← calls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some (controlOnlyWorkflowResponse "workflow-group")))
    else
      Temporal.Cancellation.wait cancellation
      pure (.error cancelled)
  let workerService := service pollWorkflow
    (fun _ _ => fail "a Workflow-only worker polled Activities")
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["RoutingWorkflow"]
    workflow := fun _ => fail "control-only Workflow response reached the handler"
    activity := fun _ => fail "a Workflow-only worker ran an Activity"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "queue-1" "worker-1" handlers
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Workflow routing worker failed to start: {repr error}"
  unless ← awaitAtLeast calls 2 1000 do
    discard <| owner.close
    fail "Workflow control response did not cause a second poll"
  expectEq (← requestedGroups.get) #["", "workflow-group"]
    "Workflow control response did not route the next poll"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Workflow routing worker failed to close: {repr error}"
  expectEq (← calls.get) 2
    "Workflow routing worker polled again after cancellation"

private def testActivityControlUpdateRoutesNextPoll : IO Unit := do
  let calls ← IO.mkRef 0
  let requestedGroups ← IO.mkRef (#[] : Array String)
  let pollActivity := fun cancellation request => do
    requestedGroups.modify (·.push request.poller_group_id)
    let call ← calls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some (controlOnlyActivityResponse "activity-group")))
    else
      Temporal.Cancellation.wait cancellation
      pure (.error cancelled)
  let workerService := service
    (fun _ _ => fail "an Activity-only worker polled Workflows") pollActivity
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .activityOnly
    workflow := fun _ => fail "an Activity-only worker ran a Workflow"
    activity := fun _ => fail "control-only Activity response reached the handler"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "queue-1" "worker-1" handlers
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"Activity routing worker failed to start: {repr error}"
  unless ← awaitAtLeast calls 2 1000 do
    discard <| owner.close
    fail "Activity control response did not cause a second poll"
  expectEq (← requestedGroups.get) #["", "activity-group"]
    "Activity control response did not route the next poll"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Activity routing worker failed to close: {repr error}"
  expectEq (← calls.get) 2
    "Activity routing worker polled again after cancellation"

private def testNormalAndStickyRoutingAreIndependent : IO Unit := do
  let normalCalls ← IO.mkRef 0
  let stickyCalls ← IO.mkRef 0
  let normalGroups ← IO.mkRef (#[] : Array String)
  let stickyGroups ← IO.mkRef (#[] : Array String)
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | fail "sticky routing poll omitted its task queue"
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      normalGroups.modify (·.push request.poller_group_id)
      let call ← normalCalls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        pure (.ok (some (controlOnlyWorkflowResponse "normal-group")))
      else
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    else if queue.kind == Temporal.Proto.taskQueueKindSticky then
      stickyGroups.modify (·.push request.poller_group_id)
      let call ← stickyCalls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        pure (.ok (some (controlOnlyWorkflowResponse "sticky-group")))
      else
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      fail "sticky routing poll used an unknown task-queue kind"
  let workerService := service pollWorkflow
    (fun _ _ => fail "a Workflow-only sticky worker polled Activities")
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["RoutingWorkflow"]
    workflow := fun _ => fail "sticky routing control response reached a handler"
    startRetained? := some fun _ =>
      fail "sticky routing control response started a retained Workflow"
    activity := fun _ => fail "a Workflow-only sticky worker ran an Activity"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "normal-queue" "worker-1" handlers
    (maxConcurrentWorkflowTasks := 2)
    (sticky := some {
      taskQueue := "sticky-queue"
      maxCachedWorkflows := 2
      scheduleToStartTimeoutSeconds := 5
      pollerCount := 1
    })
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"sticky routing worker failed to start: {repr error}"
  unless ← awaitAtLeast normalCalls 2 1000 do
    discard <| owner.close
    fail "normal Workflow stream did not apply its routing update"
  unless ← awaitAtLeast stickyCalls 2 1000 do
    discard <| owner.close
    fail "sticky Workflow stream did not apply its routing update"
  expectEq (← normalGroups.get) #["", "normal-group"]
    "normal Workflow routing was contaminated by the sticky stream"
  expectEq (← stickyGroups.get) #["", "sticky-group"]
    "sticky Workflow routing was contaminated by the normal stream"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"sticky routing worker failed to close: {repr error}"

private def testGenerationDescriptionSeedsFirstWorkflowPoll : IO Unit := do
  let descriptions ← IO.mkRef 0
  let calls ← IO.mkRef 0
  let requestedGroups ← IO.mkRef (#[] : Array String)
  let pollWorkflow := fun cancellation request => do
    requestedGroups.modify (·.push request.poller_group_id)
    calls.modify (· + 1)
    Temporal.Cancellation.wait cancellation
    pure (.error cancelled)
  let base := service pollWorkflow
    (fun _ _ => fail "a Workflow-only generation polled Activities")
  let generationService : Service := {
    base with
    namespaceDescription? := some fun temporalNamespace => do
      descriptions.modify (· + 1)
      expectEq temporalNamespace "default"
        "generation DescribeNamespace changed the configured namespace"
      pure (.ok {
        identity := "00000000-0000-0000-0000-000000000001"
        pollerGroupsInfo := some {
          version := 7
          poller_groups := #[{
            id := "seeded-workflow-group"
            weight := 1.0
          }]
        }
      })
  }
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["RoutingWorkflow"]
    workflow := fun _ => fail "seeded Workflow poll reached the handler"
    activity := fun _ => fail "a Workflow-only generation ran an Activity"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest
    generationService "default" "queue-1" "worker-1" handlers
    (runWorkerGenerationForTest := some fun action => do
      pure (.ok (← action generationService)))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"seeded Workflow generation failed to start: {repr error}"
  unless ← awaitAtLeast calls 1 1000 do
    discard <| owner.close
    fail "seeded Workflow generation did not reach its first poll"
  expectEq (← requestedGroups.get) #["seeded-workflow-group"]
    "generation namespace description did not seed the first Workflow poll"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"seeded Workflow generation failed to close: {repr error}"
  expectEq (← descriptions.get) 1
    "Workflow generation did not describe its namespace exactly once"
  expectEq (← calls.get) 1
    "seeded Workflow generation polled again after cancellation"

private def testSeededActivityGroupsOwnSeparatePollers : IO Unit := do
  let descriptions ← IO.mkRef 0
  let calls ← IO.mkRef 0
  let requestedGroups ← IO.mkRef (#[] : Array String)
  let pollActivity := fun cancellation request => do
    requestedGroups.modify (·.push request.poller_group_id)
    calls.modify (· + 1)
    Temporal.Cancellation.wait cancellation
    pure (.error cancelled)
  let base := service
    (fun _ _ => fail "an Activity-only generation polled Workflows")
    pollActivity
  let generationService : Service := {
    base with
    namespaceDescription? := some fun _ => do
      descriptions.modify (· + 1)
      pure (.ok {
        identity := "00000000-0000-0000-0000-000000000002"
        pollerGroupsInfo := some {
          version := 8
          poller_groups := #[
            { id := "activity-group-a", weight := 1.0 },
            { id := "activity-group-b", weight := 1.0 }
          ]
        }
      })
  }
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .activityOnly
    workflow := fun _ => fail "an Activity-only generation ran a Workflow"
    activity := fun _ => fail "a blocked Activity poll reached the handler"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest
    generationService "default" "queue-1" "worker-1" handlers
    (maxConcurrentActivities := 2)
    (runWorkerGenerationForTest := some fun action => do
      pure (.ok (← action generationService)))
    (maxConcurrentActivityPollers := 2)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"seeded Activity generation failed to start: {repr error}"
  unless ← awaitAtLeast calls 2 1000 do
    discard <| owner.close
    fail "seeded Activity generation did not start both pollers"
  let groups ← requestedGroups.get
  expect (groups.size == 2 && groups.contains "activity-group-a" &&
      groups.contains "activity-group-b")
    "seeded Activity groups did not receive separate vacant pollers"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"seeded Activity generation failed to close: {repr error}"
  expectEq (← descriptions.get) 1
    "Activity generation did not describe its namespace exactly once"
  expectEq (← calls.get) 2
    "seeded Activity generation polled again after cancellation"

private def testHighestRoutingVersionSurvivesReconnect : IO Unit := do
  let generationRuns ← IO.mkRef 0
  let descriptionGenerations ← IO.mkRef (#[] : Array Nat)
  let firstCalls ← IO.mkRef 0
  let secondCalls ← IO.mkRef 0
  let firstGroups ← IO.mkRef (#[] : Array String)
  let secondGroups ← IO.mkRef (#[] : Array String)
  let generationService := fun (generation : Nat) =>
    let pollWorkflow := fun cancellation request => do
      if generation == 0 then
        firstGroups.modify (·.push request.poller_group_id)
        let call ← firstCalls.modifyGet fun count => (count, count + 1)
        if call == 0 then
          pure (.ok (some (controlOnlyWorkflowResponse "persistent-group")))
        else
          pure (.error unavailable)
      else
        secondGroups.modify (·.push request.poller_group_id)
        secondCalls.modify (· + 1)
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    let base := service pollWorkflow
      (fun _ _ => fail "a Workflow-only reconnect generation polled Activities")
    ({
      base with
      namespaceDescription? := some fun _ => do
        descriptionGenerations.modify (·.push generation)
        pure (.ok {
          identity := "00000000-0000-0000-0000-000000000003"
          workflowTaskCompletionPaginationSupported := generation != 0
          workflowTaskCompletionSizeLimitError :=
            if generation == 0 then 1024 else 2048
          pollerGroupsInfo := some {
            version := 0
            poller_groups := #[{
              id := if generation == 0 then "initial-group" else "stale-group"
              weight := 1.0
            }]
          }
        })
    } : Service)
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["RoutingWorkflow"]
    workflow := fun _ => fail "reconnect routing response reached the handler"
    activity := fun _ => fail "a Workflow-only reconnect worker ran an Activity"
  }
  let runGeneration : Temporal.Worker.Runtime.GenerationRunner := fun action => do
    let generation ← generationRuns.modifyGet fun count => (count, count + 1)
    if generation > 1 then
      fail "routing persistence created an unexpected third generation"
    pure (.ok (← action (generationService generation)))
  let effects : Temporal.Worker.Runtime.Effects := {
    sleepMs := fun _ => pure ()
    reportWorkerReconnect := fun _ => pure ()
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest
    (generationService 0) "default" "queue-1" "worker-1" handlers effects
    (runWorkerGenerationForTest := some runGeneration)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"routing reconnect worker failed to start: {repr error}"
  unless ← awaitAtLeast secondCalls 1 1000 do
    discard <| owner.close
    fail "routing reconnect worker did not reach its second generation"
  expectEq (← generationRuns.get) 2
    "routing failure did not rebuild exactly one generation"
  expectEq (← descriptionGenerations.get) #[0, 1]
    "reconnect did not recompute generation-local namespace settings"
  expectEq (← firstGroups.get) #["initial-group", "persistent-group"]
    "first generation did not advance to its response routing version"
  expectEq (← secondGroups.get) #["persistent-group"]
    "stale reconnect seed replaced the highest observed routing version"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"routing reconnect worker failed to close: {repr error}"

private def testOverCapacityTaskFailsLeaseBeforeConfigurationError : IO Unit := do
  let polls ← IO.mkRef 0
  let handlerCalls ← IO.mkRef 0
  let failures ← IO.mkRef (#[] : Array FailWorkflowRequest)
  let pollWorkflow := fun _ request => do
    expectEq request.poller_group_id ""
      "unseeded over-capacity poll unexpectedly carried a group"
    let call ← polls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some overCapacityWorkflowTask))
    else
      fail "over-capacity routing failure allowed another Workflow poll"
  let base := service pollWorkflow
    (fun _ _ => fail "an over-capacity Workflow worker polled Activities")
  let workerService : Service := {
    base with
    failWorkflowTask := fun request => do
      failures.modify (·.push request)
      pure (.ok ())
    completeWorkflowTask := fun _ =>
      fail "over-capacity Workflow task was completed"
  }
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .workflowOnly
    supportedWorkflowTypes := some #["RoutingWorkflow"]
    workflow := fun _ => do
      handlerCalls.modify (· + 1)
      fail "over-capacity Workflow task reached the handler"
    activity := fun _ => fail "an over-capacity Workflow worker ran an Activity"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "queue-1" "worker-1" handlers
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"over-capacity Workflow worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "over-capacity routing update stopped without an error"
  | .error error => do
      expectEq error.phase .configuration
        "over-capacity routing update changed its error phase"
      expect (error.detail.contains "tooManyGroups")
        "over-capacity routing update lost its exact diagnostic"
  let failed ← failures.get
  expectEq failed.size 1
    "over-capacity Workflow task was not failed exactly once"
  let request := failed[0]!
  expect (request.task_token == overCapacityWorkflowTask.task_token)
    "over-capacity Workflow failure changed the task token"
  expectEq request.resource_id "workflow-over-capacity"
    "over-capacity Workflow failure changed the resource ID"
  expect request.failure.isSome
    "over-capacity Workflow failure omitted its failure payload"
  expectEq (← polls.get) 1
    "over-capacity routing failure did not stop Workflow polling"
  expectEq (← handlerCalls.get) 0
    "over-capacity Workflow task reached user code"

private def testOverCapacityActivitySettlesBeforeConfigurationError : IO Unit := do
  let polls ← IO.mkRef 0
  let handlerCalls ← IO.mkRef 0
  let failures ← IO.mkRef (#[] : Array FailActivityRequest)
  let pollActivity := fun _ request => do
    expectEq request.poller_group_id ""
      "unseeded over-capacity Activity poll unexpectedly carried a group"
    let call ← polls.modifyGet fun count => (count, count + 1)
    if call == 0 then
      pure (.ok (some overCapacityActivityTask))
    else
      fail "over-capacity routing failure allowed another Activity poll"
  let base := service
    (fun _ _ => fail "an over-capacity Activity worker polled Workflows")
    pollActivity
  let workerService : Service := {
    base with
    failActivityTask := fun request => do
      failures.modify (·.push request)
      pure (.ok ())
    completeActivityTask := fun _ =>
      fail "over-capacity Activity task was completed"
  }
  let handlers : Temporal.Worker.Runtime.Handlers := {
    pollerMode := .activityOnly
    workflow := fun _ => fail "an Activity-only worker ran a Workflow"
    activity := fun _ => do
      handlerCalls.modify (· + 1)
      fail "over-capacity Activity task reached the handler"
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "queue-1" "worker-1" handlers
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"over-capacity Activity worker failed to start: {repr error}"
  match ← owner.await with
  | .ok () => fail "over-capacity Activity update stopped without an error"
  | .error error => do
      expectEq error.phase .configuration
        "over-capacity Activity update changed its error phase"
      expect (error.detail.contains "tooManyGroups")
        "over-capacity Activity update lost its exact diagnostic"
  let failed ← failures.get
  expectEq failed.size 1
    "over-capacity Activity task was not failed exactly once"
  let request := failed[0]!
  expect (request.task_token == overCapacityActivityTask.task_token)
    "over-capacity Activity failure changed the task token"
  expectEq request.resource_id "activity-over-capacity"
    "over-capacity Activity failure changed the resource ID"
  expect request.failure.isSome
    "over-capacity Activity failure omitted its failure payload"
  expectEq (← polls.get) 1
    "over-capacity routing failure did not stop Activity polling"
  expectEq (← handlerCalls.get) 0
    "over-capacity Activity task reached user code"
  let snapshot ← owner.activitySupervisorSnapshot
  expect (snapshot.valid && snapshot.owned == 0)
    "over-capacity Activity task leaked its reserved capacity"

def run : IO Unit := do
  testWorkflowControlUpdateRoutesNextPoll
  testActivityControlUpdateRoutesNextPoll
  testNormalAndStickyRoutingAreIndependent
  testGenerationDescriptionSeedsFirstWorkflowPoll
  testSeededActivityGroupsOwnSeparatePollers
  testHighestRoutingVersionSurvivesReconnect
  testOverCapacityTaskFailsLeaseBeforeConfigurationError
  testOverCapacityActivitySettlesBeforeConfigurationError
  IO.println "Temporal poller-group runtime routing tests passed"

end Temporal.Test.PollerGroupRuntime

def main : IO Unit :=
  Temporal.Test.PollerGroupRuntime.run
