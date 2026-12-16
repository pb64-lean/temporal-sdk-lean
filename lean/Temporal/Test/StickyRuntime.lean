import Temporal.Worker.Runtime

namespace Temporal.Test.StickyRuntime

private abbrev Service := Temporal.WorkerClient.Service
private abbrev WorkflowTask := Temporal.WorkerClient.PollWorkflowResponse
private abbrev CompletionRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest
private abbrev FailureRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test synchronization promise was dropped"

private partial def waitForCancellationWaiter
    (cancellation : Grpc.Cancellation)
    (remaining : Nat := 500) : IO Unit := do
  if 0 < (← Grpc.Cancellation.TestSupport.registeredWaiters cancellation) then
    pure ()
  else if remaining == 0 then
    fail "Runtime cache acquisition did not register its shutdown waiter"
  else
    IO.sleep 1
    waitForCancellationWaiter cancellation (remaining - 1)

private def cancelled : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def workflowTask
    (token : Array UInt8) (events : Array Int64)
    (previousStartedEventId startedEventId : Int64) : WorkflowTask := {
  task_token := ByteArray.mk token
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "StickyWorkflow" }
  previous_started_event_id := previousStartedEventId
  started_event_id := startedEventId
  history := some { events := events.map fun eventId => {
    event_id := eventId
    event_type := if eventId == 1 then
      Temporal.Proto.eventWorkflowExecutionStarted
    else
      Temporal.Proto.eventWorkflowTaskCompleted
  } }
}

private def blockingActivityPoll
    (cancellation : Grpc.Cancellation)
    (_ : Temporal.WorkerClient.PollActivityRequest) :
    IO (Except Temporal.WorkerClient.Error
      (Option Temporal.WorkerClient.PollActivityResponse)) := do
  Grpc.Cancellation.wait cancellation
  pure (.error cancelled)

private def service
    (pollWorkflow : Grpc.Cancellation →
      Temporal.WorkerClient.PollWorkflowRequest →
      IO (Except Temporal.WorkerClient.Error (Option WorkflowTask)))
    (complete : CompletionRequest → IO (Except Temporal.WorkerClient.Error
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse))
    (getHistory : Grpc.Cancellation →
      Temporal.WorkerClient.HistoryRequest →
      IO (Except Temporal.WorkerClient.Error Temporal.WorkerClient.HistoryResponse) :=
        fun _ _ => pure (.ok {}))
    (reset : Temporal.WorkerClient.ResetStickyTaskQueueRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (respondQuery : Temporal.WorkerClient.CompleteQueryRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (failWorkflow : FailureRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (shutdown : Temporal.WorkerClient.ShutdownWorkerRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (recordWorkerHeartbeat : Grpc.Cancellation →
      Temporal.WorkerClient.RecordWorkerHeartbeatRequest →
      IO (Except Temporal.WorkerClient.Error Unit) :=
        fun _ _ => pure (.ok ())) :
    Service := {
  pollWorkflowTask := pollWorkflow
  pollActivityTask := blockingActivityPoll
  completeWorkflowTask := complete
  resetStickyTaskQueue := reset
  respondQueryTaskCompleted := respondQuery
  shutdownWorker := shutdown
  recordWorkerHeartbeat
  failWorkflowTask := failWorkflow
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  getHistoryPage := getHistory
}

private def runtime
    (service : Service)
    (handler : Temporal.Worker.Runtime.WorkflowTaskHandler)
    (workerHeartbeatsSupported : Bool := false)
    (workerHeartbeatIntervalMilliseconds : Nat := 30000)
    (externalStorage : Option Temporal.ExternalStorage.Config := none) :=
  Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "normal-queue" "worker-1"
    (Temporal.Worker.Runtime.Handlers.ofWorkflowHandler handler
      (some #["StickyWorkflow"]))
    (maxConcurrentWorkflowTasks := 2)
    (externalStorage := externalStorage)
    (workerHeartbeatsSupported := workerHeartbeatsSupported)
    (workerHeartbeatIntervalMilliseconds :=
      workerHeartbeatIntervalMilliseconds)
    (sticky := some {
      taskQueue := "sticky-worker-1"
      maxCachedWorkflows := 2
      scheduleToStartTimeoutSeconds := 7
      pollerCount := 1
    })

private def runRetainedWaiterShutdownCase
    (legacyQuery : Bool) : IO Unit := do
  let name := if legacyQuery then "legacy Query" else "Workflow Task"
  let active := workflowTask #[0xe1, 0x00, 0x01] #[1] 0 1
  let contenderBase := workflowTask
    (if legacyQuery then #[0xe3, 0x00, 0x03] else #[0xe2, 0x00, 0x02])
    #[2] 1 2
  let contender := if legacyQuery then
      { contenderBase with
        history := none
        query := some { query_type := "shutdown-status" }
        poller_group_id := "shutdown-query-group"
      }
    else
      contenderBase
  let activeEntered : IO.Promise (Option Unit) ← IO.Promise.new
  let releaseActive : IO.Promise (Option Unit) ← IO.Promise.new
  let contenderPolled : IO.Promise (Option Unit) ← IO.Promise.new
  let contenderSettled : IO.Promise (Option Unit) ← IO.Promise.new
  let observedShutdown ← IO.mkRef
    (none : Option Grpc.Cancellation)
  let normalPolls ← IO.mkRef (0 : Nat)
  let stickyPolls ← IO.mkRef (0 : Nat)
  let rawCalls ← IO.mkRef (0 : Nat)
  let startCalls ← IO.mkRef (0 : Nat)
  let advanceCalls ← IO.mkRef (0 : Nat)
  let queryCalls ← IO.mkRef (0 : Nat)
  let publishCalls ← IO.mkRef (0 : Nat)
  let disposeCalls ← IO.mkRef (0 : Nat)
  let completions ← IO.mkRef (#[] : Array CompletionRequest)
  let failures ← IO.mkRef (#[] : Array FailureRequest)
  let queryResponses ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.CompleteQueryRequest)
  let resets ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.ResetStickyTaskQueueRequest)
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ => do
      advanceCalls.modify (· + 1)
      pure (.error "shutdown contender reached retained advance")
    query := fun _ => do
      queryCalls.modify (· + 1)
      pure (.error "shutdown contender reached retained Query")
    dispose := disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => do
      rawCalls.modify (· + 1)
      pure (.error "shutdown contender reached raw replay")
    startRetainedWithContext? := some fun context => do
      startCalls.modify (· + 1)
      if context.task.task_token == active.task_token then
        expect (context.temporalNamespace == "default" &&
            context.taskQueue == "normal-queue" &&
            context.workerIdentity == "worker-1")
          "sticky retained context lost its normal Worker routing identity"
        observedShutdown.set (some context.shutdown)
        activeEntered.resolve (some ())
        awaitSignal releaseActive
        pure (.ok {
          reply := { commands := #[] }
          publish := publishCalls.modify (· + 1)
          retained
        })
      else
        pure (.error "shutdown contender reached retained start")
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      let call ← normalPolls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        pure (.ok (some active))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else if queue.kind == Temporal.Proto.taskQueueKindSticky then
      let call ← stickyPolls.modifyGet fun count => (count, count + 1)
      if call == 0 then
        awaitSignal activeEntered
        contenderPolled.resolve (some ())
        pure (.ok (some contender))
      else
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      pure (.error (.transport .actionFailed))
  let workerService := service pollWorkflow
    (fun request => do
      completions.modify (·.push request)
      if request.task_token == contender.task_token then
        contenderSettled.resolve (some ())
      pure (.ok {}))
    (reset := fun request => do
      resets.modify (·.push request)
      pure (.ok ()))
    (respondQuery := fun request => do
      queryResponses.modify (·.push request)
      if request.task_token == contender.task_token then
        contenderSettled.resolve (some ())
      pure (.ok ()))
    (failWorkflow := fun request => do
      failures.modify (·.push request)
      if request.task_token == contender.task_token then
        contenderSettled.resolve (some ())
      pure (.ok ()))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"same-run {name} shutdown worker failed to start: {repr error}"
  awaitSignal activeEntered
  awaitSignal contenderPolled
  let some shutdown ← observedShutdown.get
    | fail s!"same-run {name} shutdown lost the worker signal"
  waitForCancellationWaiter shutdown
  expect (!(← shutdown.isCancelled))
    s!"same-run {name} waiter observed premature shutdown"
  owner.requestClose
  awaitSignal contenderSettled
  expect (← shutdown.isCancelled)
    s!"same-run {name} close did not cancel the worker signal"
  expectEq
    (← Grpc.Cancellation.TestSupport.registeredWaiters shutdown) 0
    s!"same-run {name} waiter remained registered after shutdown"
  expectEq (← completions.get).size 0
    s!"same-run {name} shutdown settled the active owner before release"
  expectEq (← publishCalls.get) 0
    s!"same-run {name} shutdown published the active owner before release"
  releaseActive.resolve (some ())
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"same-run {name} shutdown became worker-fatal: {repr error}"
  let completed := ← completions.get
  expectEq completed.size 1
    s!"same-run {name} shutdown did not preserve the active completion"
  expect (completed[0]!.task_token == active.task_token)
    s!"same-run {name} shutdown changed the active task token"
  expectEq (← publishCalls.get) 1
    s!"same-run {name} shutdown did not publish the accepted active owner"
  expectEq (← disposeCalls.get) 1
    s!"same-run {name} shutdown did not dispose the published session once"
  let resetRequests ← resets.get
  expectEq resetRequests.size 1
    s!"same-run {name} shutdown reset the active execution more than once"
  expectEq (resetRequests[0]!.execution.map
      fun execution => (execution.workflow_id, execution.run_id))
    (some ("workflow-1", "run-1"))
    s!"same-run {name} shutdown reset the wrong execution"
  expectEq (← normalPolls.get) 1
    s!"same-run {name} shutdown repolled the normal queue"
  expectEq (← stickyPolls.get) 1
    s!"same-run {name} shutdown repolled the sticky queue"
  expectEq (← rawCalls.get) 0
    s!"same-run {name} shutdown invoked raw replay"
  expectEq (← startCalls.get) 1
    s!"same-run {name} shutdown invoked retained start for the contender"
  expectEq (← advanceCalls.get) 0
    s!"same-run {name} shutdown invoked retained advance for the contender"
  expectEq (← queryCalls.get) 0
    s!"same-run {name} shutdown invoked the retained Query handler"
  let shutdownDetail :=
    "Temporal workflow worker stopped before execution"
  if legacyQuery then
    expectEq (← failures.get).size 0
      "legacy Query shutdown used RespondWorkflowTaskFailed"
    let responses ← queryResponses.get
    expectEq responses.size 1
      "legacy Query shutdown was not settled exactly once"
    let response := responses[0]!
    expect (response.task_token == contender.task_token)
      "legacy Query shutdown changed its opaque task token"
    expectEq response.poller_group_id contender.poller_group_id
      "legacy Query shutdown changed its poller group"
    expectEq response.completed_type.toInt32
      Temporal.Proto.queryResultTypeFailed.toInt32
      "legacy Query shutdown did not return a failed result"
    expectEq response.error_message shutdownDetail
      "legacy Query shutdown changed its stable diagnostic"
    expectEq (response.failure.map (·.«message»)) (some shutdownDetail)
      "legacy Query shutdown omitted its structured failure"
    expectEq response.cause.toInt32
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
      "legacy Query shutdown changed its failure cause"
  else
    expectEq (← queryResponses.get).size 0
      "Workflow Task shutdown used RespondQueryTaskCompleted"
    let failed := ← failures.get
    expectEq failed.size 1
      "Workflow Task shutdown was not failed exactly once"
    let request := failed[0]!
    expect (request.task_token == contender.task_token)
      "Workflow Task shutdown changed its opaque task token"
    expectEq request.resource_id "workflow-1"
      "Workflow Task shutdown changed its workflow resource ID"
    expectEq (request.failure.map (·.«message»))
      (some shutdownDetail)
      "Workflow Task shutdown changed its stable diagnostic"
    expectEq request.cause.toInt32
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure.toInt32
      "Workflow Task shutdown changed its failure cause"

private def testRetainedWaiterShutdownSettlesBlockedTasks : IO Unit := do
  runRetainedWaiterShutdownCase false
  runRetainedWaiterShutdownCase true

private def testTransactionalStickyAdvance : IO Unit := do
  let initial := workflowTask #[0x01] #[1] 0 1
  let delta := workflowTask #[0x02] #[2] 1 2
  let queryTask := {
    workflowTask #[0x03] #[] 1 0 with
    history := none
    query := some { query_type := "status" }
    poller_group_id := "sticky-query-group"
  }
  let generation ← IO.mkRef (0 : Nat)
  let rawCalls ← IO.mkRef (0 : Nat)
  let startCalls ← IO.mkRef (0 : Nat)
  let advanceCalls ← IO.mkRef (0 : Nat)
  let legacyAdvanceCalls ← IO.mkRef (0 : Nat)
  let queryCalls ← IO.mkRef (0 : Nat)
  let disposeCalls ← IO.mkRef (0 : Nat)
  let observedShutdown ← IO.mkRef
    (none : Option Grpc.Cancellation)
  let observedAdmission ← IO.mkRef
    (none : Option Temporal.Worker.LocalActivityAdmission.Admission)
  let normalCalls ← IO.mkRef (0 : Nat)
  let stickyCalls ← IO.mkRef (0 : Nat)
  let completions ← IO.mkRef (#[] : Array CompletionRequest)
  let queryResponses ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.CompleteQueryRequest)
  let resets ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.ResetStickyTaskQueueRequest)
  let firstResponded : IO.Promise (Option Unit) ← IO.Promise.new
  let allowFirstResponse : IO.Promise (Option Unit) ← IO.Promise.new
  let normalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let deliverSticky : IO.Promise (Option Unit) ← IO.Promise.new
  let queryResponded : IO.Promise (Option Unit) ← IO.Promise.new
  let queryRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let deliverDelta : IO.Promise (Option Unit) ← IO.Promise.new
  let secondResponded : IO.Promise (Option Unit) ← IO.Promise.new
  let allowSecondResponse : IO.Promise (Option Unit) ← IO.Promise.new
  let stickyRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ => do
      legacyAdvanceCalls.modify (· + 1)
      pure (.error "contextual advance fell back to the legacy callback")
    advanceWithContext? := some fun context => do
      advanceCalls.modify (· + 1)
      expect (!(← context.shutdown.isCancelled))
        "retained advance received an already-canceled shutdown signal"
      let some startShutdown ← observedShutdown.get
        | fail "retained start did not record its shutdown signal"
      expect (← Grpc.Cancellation.same startShutdown context.shutdown)
        "retained start and advance received different shutdown signals"
      let some startAdmission ← observedAdmission.get
        | fail "retained start did not record Local Activity admission"
      let some advanceAdmission := context.localActivityAdmission
        | fail "retained advance omitted Local Activity admission"
      expect (← Temporal.Worker.LocalActivityAdmission.Admission.same
        startAdmission advanceAdmission)
        "normal and sticky Workflow pollers received different Local Activity admission"
      expect (context.task.task_token == delta.task_token)
        "sticky advance changed the task token"
      expectEq (← generation.get) 1
        "unacknowledged initial state reached sticky advance"
      pure (.ok {
        reply := { commands := #[] }
        publish := generation.set 2
      })
    query := fun task => do
      queryCalls.modify (· + 1)
      expectEq (← generation.get) 1
        "retained Query did not observe the committed session"
      expect (task.task_token == queryTask.task_token)
        "retained Query changed the task token"
      pure (.ok {
        commands := #[]
        legacyQueryResult := some {
          result_type := Temporal.Proto.queryResultTypeAnswered
          answer := some { payloads := #[{ data := ByteArray.mk #[0x41] }] }
        }
      })
    dispose := disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => do
      rawCalls.modify (· + 1)
      pure (.error "retained work crossed the non-sticky handler")
    startRetainedWithContext? := some fun context => do
      startCalls.modify (· + 1)
      expect (!(← context.shutdown.isCancelled))
        "retained start received an already-canceled shutdown signal"
      observedShutdown.set (some context.shutdown)
      let some admission := context.localActivityAdmission
        | fail "retained start omitted Local Activity admission"
      expectEq admission.capacity 100
        "retained start changed default Local Activity capacity"
      observedAdmission.set (some admission)
      expect (context.task.task_token == initial.task_token)
        "retained start changed the normal task token"
      pure (.ok {
        reply := {
          commands := #[]
          forceCreateNewWorkflowTask := true
        }
        publish := generation.set 1
        retained
      })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      expectEq queue.name "normal-queue" "normal poll changed its queue"
      expect queue.normal_name.isEmpty
        "normal poll fabricated a normal_name"
      let call ← normalCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        pure (.ok (some initial))
      else
        normalRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      expect (queue.kind == Temporal.Proto.taskQueueKindSticky)
        "sticky poll used an unknown queue kind"
      expectEq queue.name "sticky-worker-1" "sticky poll changed its queue"
      expectEq queue.normal_name "normal-queue"
        "sticky poll omitted its normal queue"
      let call ← stickyCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal deliverSticky
        pure (.ok (some queryTask))
      else if call == 1 then
        queryRepoll.resolve (some ())
        awaitSignal deliverDelta
        pure (.ok (some delta))
      else
        stickyRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
  let workerService := service pollWorkflow (fun request => do
    let index ← completions.modifyGet fun requests =>
      (requests.size, requests.push request)
    if index == 0 then
      expectEq (← generation.get) 0
        "candidate session was published before the first completion RPC"
      firstResponded.resolve (some ())
      awaitSignal allowFirstResponse
      pure (.ok {})
    else if index == 1 then
      expectEq (← generation.get) 1
        "advanced candidate was published before the second completion RPC"
      secondResponded.resolve (some ())
      awaitSignal allowSecondResponse
      pure (.ok {})
    else
      pure (.error (.transport .actionFailed)))
    (reset := fun request => do
      resets.modify (·.push request)
      pure (.ok ()))
    (respondQuery := fun request => do
      queryResponses.modify (·.push request)
      queryResponded.resolve (some ())
      pure (.ok ()))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error => fail s!"sticky worker start failed: {repr error}"
  awaitSignal firstResponded
  expectEq (← generation.get) 0
    "candidate session escaped while completion was blocked"
  allowFirstResponse.resolve (some ())
  awaitSignal normalRepoll
  expectEq (← generation.get) 1
    "accepted initial completion did not publish its session"
  deliverSticky.resolve (some ())
  awaitSignal queryResponded
  awaitSignal queryRepoll
  expectEq (← generation.get) 1
    "immutable retained Query changed the cached session"
  deliverDelta.resolve (some ())
  awaitSignal secondResponded
  expectEq (← generation.get) 1
    "advanced session escaped while completion was blocked"
  allowSecondResponse.resolve (some ())
  awaitSignal stickyRepoll
  expectEq (← generation.get) 2
    "accepted sticky completion did not publish its candidate"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"sticky worker close failed: {repr error}"
  expectEq (← rawCalls.get) 0
    "retained Workflow work reached the full-replay callback"
  expectEq (← startCalls.get) 1
    "initial Workflow state was retained more than once"
  expectEq (← advanceCalls.get) 1
    "sticky delta did not advance exactly once"
  expectEq (← legacyAdvanceCalls.get) 0
    "contextual sticky advance invoked its legacy fallback"
  expectEq (← queryCalls.get) 1
    "sticky legacy Query did not use the retained session exactly once"
  expectEq (← normalCalls.get) 2
    "normal poller did not retain its share of the concurrency budget"
  expectEq (← stickyCalls.get) 3
    "sticky poller did not retain its share of the concurrency budget"
  let queries ← queryResponses.get
  expectEq queries.size 1
    "sticky legacy Query was not settled through its direct RPC"
  expect (queries[0]!.task_token == queryTask.task_token)
    "sticky legacy Query settlement changed its task token"
  expectEq queries[0]!.poller_group_id "sticky-query-group"
    "sticky legacy Query settlement changed its poller group"
  let requests ← completions.get
  expectEq requests.size 2 "sticky Workflow Tasks were not completed exactly once"
  expect (requests[0]!.force_create_new_workflow_task &&
      !requests[1]!.force_create_new_workflow_task &&
      requests.all (fun request => !request.return_new_workflow_task))
    "forced retained checkpoint changed heartbeat or inline-return flags"
  for request in requests do
    let some attributes := request.sticky_attributes
      | fail "retained completion omitted sticky attributes"
    let some queue := attributes.worker_task_queue
      | fail "sticky attributes omitted their worker queue"
    expectEq queue.name "sticky-worker-1"
      "sticky completion changed its worker queue"
    expectEq queue.kind.toInt32 Temporal.Proto.taskQueueKindSticky.toInt32
      "sticky completion changed its queue kind"
    expectEq queue.normal_name "normal-queue"
      "sticky completion omitted its normal queue"
    expectEq (attributes.schedule_to_start_timeout.map (·.seconds)) (some 7)
      "sticky completion changed its schedule-to-start timeout"
  let resetRequests ← resets.get
  expectEq resetRequests.size 1
    "shutdown did not reset the one resident Workflow session"
  expectEq (resetRequests[0]!.execution.map (·.run_id)) (some "run-1")
    "cache shutdown reset the wrong Workflow run"
  let some shutdown ← observedShutdown.get
    | fail "contextual retained execution lost its shutdown signal"
  expect (← shutdown.isCancelled)
    "worker close did not cancel the retained Workflow context"
  let some admission ← observedAdmission.get
    | fail "retained execution lost its Local Activity admission"
  let admissionSnapshot ← admission.snapshot
  expect (admissionSnapshot.valid && admissionSnapshot.closing &&
      admissionSnapshot.activeLeaseIds.isEmpty &&
      admissionSnapshot.waiterTickets.isEmpty)
    "worker close did not close and drain Local Activity admission"
  expectEq (← disposeCalls.get) 1
    "cache shutdown did not dispose the exact retained Workflow session"

private def testCompleteHistoryReplacesRetainedOwner : IO Unit := do
  let initial := workflowTask #[0x21] #[1] 0 1
  let replacement := workflowTask #[0x22] #[1, 2] 1 2
  let starts ← IO.mkRef (0 : Nat)
  let disposals ← IO.mkRef (#[] : Array Nat)
  let normalCalls ← IO.mkRef (0 : Nat)
  let stickyCalls ← IO.mkRef (0 : Nat)
  let completionCalls ← IO.mkRef (0 : Nat)
  let deliverReplacement : IO.Promise (Option Unit) ← IO.Promise.new
  let normalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let stickyRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let retained := fun generation : Nat =>
    ({
      advance := fun _ =>
        pure (.error "complete History unexpectedly advanced cached state")
      query := fun _ =>
        pure (.error "replacement fixture unexpectedly received a Query")
      dispose := disposals.modify (·.push generation)
    } : Temporal.Worker.Runtime.RetainedWorkflow)
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ =>
      pure (.error "complete History replacement crossed the raw handler")
    startRetainedWithContext? := some fun context => do
      let generation ← starts.modifyGet fun count =>
        (count + 1, count + 1)
      if generation == 1 then
        expect (context.task.task_token == initial.task_token)
          "initial retained start changed its task token"
        expectEq (← disposals.get) #[]
          "initial retained start disposed an unrelated owner"
      else if generation == 2 then
        expect (context.task.task_token == replacement.task_token)
          "complete History replacement changed its task token"
        expectEq (← disposals.get) #[1]
          "complete History replacement did not first dispose the cached owner"
      else
        fail "complete History replacement started too many retained owners"
      pure (.ok {
        reply := { commands := #[] }
        retained := retained generation
      })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      let call ← normalCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        pure (.ok (some initial))
      else
        normalRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      let call ← stickyCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal deliverReplacement
        pure (.ok (some replacement))
      else
        stickyRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
  let workerService := service pollWorkflow (fun _ => do
    completionCalls.modify (· + 1)
    pure (.ok {}))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"replacement worker start failed: {repr error}"
  awaitSignal normalRepoll
  deliverReplacement.resolve (some ())
  awaitSignal stickyRepoll
  expectEq (← starts.get) 2
    "complete History did not restart retained execution exactly once"
  expectEq (← completionCalls.get) 2
    "complete History replacement did not settle both Workflow Tasks"
  expectEq (← disposals.get) #[1]
    "complete History replacement disposed the wrong retained owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"replacement worker close failed: {repr error}"
  expectEq (← disposals.get) #[1, 2]
    "cache shutdown did not dispose the replacement retained owner"

private def testCompletionFailureDisposesRetainedOwner : IO Unit := do
  let initial := workflowTask #[0x31] #[1] 0 1
  let disposeCalls ← IO.mkRef (0 : Nat)
  let publishCalls ← IO.mkRef (0 : Nat)
  let completionCalls ← IO.mkRef (0 : Nat)
  let resetCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ =>
      pure (.error "failed completion fixture unexpectedly advanced")
    query := fun _ =>
      pure (.error "failed completion fixture unexpectedly queried")
    dispose := disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ =>
      pure (.error "failed completion fixture crossed the raw handler")
    startRetained? := some fun task => do
      expect (task.task_token == initial.task_token)
        "failed completion fixture changed its task token"
      pure (.ok {
        reply := { commands := #[] }
        publish := publishCalls.modify (· + 1)
        retained
      })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal &&
        !(← delivered.get) then
      delivered.set true
      pure (.ok (some initial))
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let denied := Grpc.Status.error .permissionDenied
    "Workflow Task completion denied"
  let workerService := service pollWorkflow
    (fun _ => do
      completionCalls.modify (· + 1)
      pure (.error (.transport (.rpc denied))))
    (reset := fun _ => do
      resetCalls.modify (· + 1)
      pure (.ok ()))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"failed-completion worker start failed: {repr error}"
  match ← owner.await with
  | .ok () => fail "failed completion reported clean worker termination"
  | .error error =>
      expectEq error.phase .workflowResponse
        "failed completion changed its worker failure phase"
      expectEq error.peerStatus? (some denied)
        "failed completion lost its exact peer status"
  expectEq (← completionCalls.get) 1
    "nonretryable Workflow Task completion was attempted more than once"
  expectEq (← publishCalls.get) 0
    "failed Workflow Task completion published its candidate session"
  expectEq (← disposeCalls.get) 1
    "failed Workflow Task completion did not dispose its retained owner"
  expectEq (← resetCalls.get) 1
    "failed Workflow Task completion did not reset sticky routing"
  match ← owner.close with
  | .ok () => fail "repeated close lost the completion failure"
  | .error _ => pure ()
  expectEq (← disposeCalls.get) 1
    "repeated close disposed a failed retained owner twice"

private def testInvalidFreshReplyDisposesRetainedOwner : IO Unit := do
  let initial := workflowTask #[0x41] #[1] 0 1
  let disposeCalls ← IO.mkRef (0 : Nat)
  let publishCalls ← IO.mkRef (0 : Nat)
  let resetCalls ← IO.mkRef (0 : Nat)
  let delivered ← IO.mkRef false
  let failed : IO.Promise (Option Unit) ← IO.Promise.new
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let invalidCommand : _root_.temporal.api.command.v1.Command := {
    command_type := .«Unknown.Value» 999
  }
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ =>
      pure (.error "invalid-reply fixture unexpectedly advanced")
    query := fun _ =>
      pure (.error "invalid-reply fixture unexpectedly queried")
    dispose := disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ =>
      pure (.error "invalid-reply fixture crossed the raw handler")
    startRetained? := some fun _ => pure (.ok {
      reply := { commands := #[invalidCommand] }
      publish := publishCalls.modify (· + 1)
      retained
    })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal &&
        !(← delivered.get) then
      delivered.set true
      pure (.ok (some initial))
    else
      if queue.kind == Temporal.Proto.taskQueueKindNormal then
        repolled.resolve (some ())
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let workerService := service pollWorkflow
    (fun _ => fail "invalid retained reply reached the completion RPC")
    (reset := fun _ => do
      resetCalls.modify (· + 1)
      pure (.ok ()))
    (failWorkflow := fun request => do
      expect (request.task_token == initial.task_token)
        "invalid retained reply changed its failure task token"
      failed.resolve (some ())
      pure (.ok ()))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"invalid-reply worker start failed: {repr error}"
  awaitSignal failed
  awaitSignal repolled
  expectEq (← publishCalls.get) 0
    "invalid retained reply published its candidate session"
  expectEq (← disposeCalls.get) 1
    "invalid retained reply did not dispose its fresh candidate"
  expectEq (← resetCalls.get) 1
    "invalid retained reply did not reset sticky routing"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"invalid-reply worker close failed: {repr error}"
  expectEq (← disposeCalls.get) 1
    "invalid retained reply survived in the cache until shutdown"

private def testInvalidIncrementalReplyDropsRetainedOwner : IO Unit := do
  let initial := workflowTask #[0x51] #[1] 0 1
  let delta := workflowTask #[0x52] #[2] 1 2
  let generation ← IO.mkRef (0 : Nat)
  let disposed ← IO.mkRef false
  let disposeCalls ← IO.mkRef (0 : Nat)
  let deltaPublishCalls ← IO.mkRef (0 : Nat)
  let resetCalls ← IO.mkRef (0 : Nat)
  let normalCalls ← IO.mkRef (0 : Nat)
  let stickyCalls ← IO.mkRef (0 : Nat)
  let deliverDelta : IO.Promise (Option Unit) ← IO.Promise.new
  let normalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let failed : IO.Promise (Option Unit) ← IO.Promise.new
  let stickyRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let invalidCommand : _root_.temporal.api.command.v1.Command := {
    command_type := .«Unknown.Value» 999
  }
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ =>
      pure (.error "incremental fixture used its legacy advance")
    advanceWithContext? := some fun context => do
      expect (context.task.task_token == delta.task_token)
        "invalid incremental reply changed its task token"
      expectEq (← generation.get) 1
        "invalid incremental reply did not observe committed state"
      pure (.ok {
        reply := { commands := #[invalidCommand] }
        publish := deltaPublishCalls.modify (· + 1)
      })
    query := fun _ =>
      pure (.error "incremental fixture unexpectedly received a Query")
    dispose := do
      let first ← disposed.modifyGet fun already => (!already, true)
      if first then disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ =>
      pure (.error "incremental fixture crossed the raw handler")
    startRetained? := some fun task => do
      expect (task.task_token == initial.task_token)
        "incremental fixture changed its initial task token"
      pure (.ok {
        reply := { commands := #[] }
        publish := generation.set 1
        retained
      })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindNormal then
      let call ← normalCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        pure (.ok (some initial))
      else
        normalRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      let call ← stickyCalls.modifyGet fun value => (value, value + 1)
      if call == 0 then
        awaitSignal deliverDelta
        pure (.ok (some delta))
      else
        stickyRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
  let workerService := service pollWorkflow
    (fun request => do
      expect (request.task_token == initial.task_token)
        "invalid incremental fixture completed the wrong task"
      pure (.ok {}))
    (reset := fun _ => do
      resetCalls.modify (· + 1)
      pure (.ok ()))
    (failWorkflow := fun request => do
      expect (request.task_token == delta.task_token)
        "invalid incremental reply changed its failure token"
      failed.resolve (some ())
      pure (.ok ()))
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"invalid-incremental worker start failed: {repr error}"
  awaitSignal normalRepoll
  deliverDelta.resolve (some ())
  awaitSignal failed
  awaitSignal stickyRepoll
  expectEq (← deltaPublishCalls.get) 0
    "invalid incremental reply published its Engine candidate"
  expectEq (← disposeCalls.get) 1
    "invalid incremental reply restored its consumed retained owner"
  expectEq (← resetCalls.get) 1
    "invalid incremental reply did not reset sticky routing"
  match ← owner.close with
  | .ok () => pure ()
  | .error error =>
      fail s!"invalid-incremental worker close failed: {repr error}"
  expectEq (← disposeCalls.get) 1
    "invalid incremental owner survived in cache until shutdown"

private def testCacheMissFetchesFullHistoryAndHonorsServerReset
    (driverAvailable : Bool) : IO Unit := do
  let original := Temporal.Payloads.stringPayload "sticky input"
  let driver : Temporal.ExternalStorage.Driver := {
    name := "sticky:memory"
    type := "MemoryDriver"
    store := fun _ _ => pure (.error "unexpected store")
    retrieve := fun claims =>
      if claims.size == 1 && claims[0]!.get? "key" == some "input" then
        pure (.ok #[original])
      else pure (.error "unexpected claim")
  }
  let .ok storage := Temporal.ExternalStorage.Config.create #[driver]
    | fail "could not configure sticky storage"
  let .ok reference := Temporal.ExternalStorage.encodeReference {
      driver_name := driver.name
      claim_data := (Std.HashMap.emptyWithCapacity 1).insert "key" "input"
    } 64 | fail "could not encode sticky input reference"
  let failures ← IO.mkRef (#[] : Array FailureRequest)
  let partialTask := workflowTask #[0x11, 0x00, 0x12] #[2] 1 2
  let rawHistory ← match _root_.temporal.api.history.v1.History.encode {
      events := #[{
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
        attributes := some (.workflow_execution_started_event_attributes {
          input := some { payloads := #[reference] }
        })
      }]
    } with
    | .ok data => pure data
    | .error _ => fail "raw History fixture did not encode"
  let published ← IO.mkRef false
  let disposeCalls ← IO.mkRef (0 : Nat)
  let startCalls ← IO.mkRef (0 : Nat)
  let rawCalls ← IO.mkRef (0 : Nat)
  let historyRequests ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.HistoryRequest)
  let completionRequests ← IO.mkRef (#[] : Array CompletionRequest)
  let resetRequests ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.ResetStickyTaskQueueRequest)
  let stickyDelivered ← IO.mkRef false
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let allowCompletion : IO.Promise (Option Unit) ← IO.Promise.new
  let stickyRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ => pure (.error "cache miss fabricated an advance")
    query := fun _ => pure (.error "cache miss fabricated a Query")
    dispose := disposeCalls.modify (· + 1)
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => do
      rawCalls.modify (· + 1)
      pure (.error "cache miss crossed the raw replay callback")
    startRetained? := some fun task => do
      startCalls.modify (· + 1)
      expectEq (task.history.map (·.events.map (·.event_id)))
        (some #[1, 2])
        "cache miss did not merge full History with the sticky tail"
      let restored := task.historyD.events[0]?.bind fun event =>
        match event.attributes with
        | some (.workflow_execution_started_event_attributes attrs) =>
            attrs.inputD.payloads[0]?
        | _ => none
      expect (restored.any fun value =>
          value.data == original.data && value.metadata == original.metadata)
        "sticky replay received an unresolved storage claim"
      expect (task.task_token == partialTask.task_token)
        "cache-miss recovery changed the original task token"
      pure (.ok {
        reply := { commands := #[] }
        publish := published.set true
        retained
      })
  }
  let pollWorkflow := fun cancellation request => do
    let some queue := request.task_queue
      | return .error (.transport .actionFailed)
    if queue.kind == Temporal.Proto.taskQueueKindSticky then
      if !(← stickyDelivered.get) then
        stickyDelivered.set true
        pure (.ok (some partialTask))
      else
        stickyRepoll.resolve (some ())
        Grpc.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled)
  let workerService := service pollWorkflow (fun request => do
      completionRequests.modify (·.push request)
      expect (!(← published.get))
        "cache-miss candidate was published before completion"
      completed.resolve (some ())
      awaitSignal allowCompletion
      pure (.ok { reset_history_event_id := 1 }))
    (getHistory := fun _ request => do
      historyRequests.modify (·.push request)
      pure (.ok {
        raw_history := #[{
          encoding_type := Temporal.Proto.encodingTypeProto3
          data := rawHistory
        }]
      }))
    (reset := fun request => do
      resetRequests.modify (·.push request)
      pure (.ok ()))
    (failWorkflow := fun request => do
      failures.modify (·.push request)
      completed.resolve (some ())
      pure (.ok ()))
  let configured := runtime workerService handler
    (externalStorage := if driverAvailable then some storage else none)
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"cache-miss worker start failed: {repr error}"
  awaitSignal completed
  if !driverAvailable then
    allowCompletion.resolve (some ())
    awaitSignal stickyRepoll
    let .ok () ← owner.close | fail "driverless cache miss stopped worker"
    let #[failure] ← failures.get | fail "driverless cache miss did not fail exactly once"
    expect (failure.task_token == partialTask.task_token &&
        failure.cause == .WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE &&
        (← startCalls.get) == 0 && (← rawCalls.get) == 0 && (← completionRequests.get).isEmpty)
      "driverless cache miss reached application code or lost the failure cause"
    return
  expect (← failures.get).isEmpty "cached replay could not restore its input"
  expectEq (← resetRequests.get).size 0
    "routine cache miss reset stickiness instead of replaying the current task"
  allowCompletion.resolve (some ())
  awaitSignal stickyRepoll
  expect (!(← published.get))
    "server-discarded Workflow Task published its candidate session"
  expectEq (← startCalls.get) 1
    "cache miss did not start one retained full replay"
  expectEq (← rawCalls.get) 0
    "cache miss bypassed the retained replay seam"
  let fetched ← historyRequests.get
  expectEq fetched.size 1 "cache miss did not fetch History exactly once"
  expect fetched[0]!.next_page_token.isEmpty
    "cache miss did not begin History at the empty page token"
  expect (!fetched[0]!.skip_archival)
    "cache miss changed the canonical archival request default"
  expectEq (fetched[0]!.execution.map (·.run_id)) (some "run-1")
    "cache miss fetched a different Workflow run"
  let completions ← completionRequests.get
  expectEq completions.size 1
    "cache-miss task was not completed exactly once"
  expect (completions[0]!.task_token == partialTask.task_token)
    "cache-miss completion changed the original task token"
  expect completions[0]!.sticky_attributes.isSome
    "cache-miss recovery did not reserve retained capacity"
  expectEq (← resetRequests.get).size 1
    "server History reset did not clear the discarded cache reservation"
  expectEq (← disposeCalls.get) 1
    "server History reset did not dispose the discarded retained owner"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"cache-miss worker close failed: {repr error}"
  expectEq (← resetRequests.get).size 1
    "discarded cache reservation survived worker shutdown"
  expectEq (← disposeCalls.get) 1
    "worker shutdown disposed a server-discarded retained owner twice"

private def testNonStickyShutdownNotification : IO Unit := do
  let shutdowns ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.ShutdownWorkerRequest)
  let workerService := service
    (fun cancellation _ => do
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    (fun _ => pure (.ok {}))
    (shutdown := fun request => do
      shutdowns.modify (·.push request)
      pure (.ok ()))
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => pure (.error "shutdown fixture received Workflow work")
  }
  let configured := Temporal.Worker.Runtime.Runtime.createForTest workerService
    "default" "normal-queue" "worker-plain"
    (Temporal.Worker.Runtime.Handlers.ofWorkflowHandler handler
      (some #["StickyWorkflow"]))
  let owner ← match ← configured.start with
    | .ok owner => pure owner
    | .error error => fail s!"non-sticky worker start failed: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error => fail s!"non-sticky polling did not start: {repr error}"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"non-sticky worker close failed: {repr error}"
  let requests ← shutdowns.get
  expectEq requests.size 1
    "non-sticky worker did not send exactly one shutdown notification"
  let request := requests[0]!
  expect (request.sticky_task_queue.isEmpty &&
      request.«namespace» == "default" &&
      request.task_queue == "normal-queue" &&
      request.identity == "worker-plain" &&
      request.worker_instance_key == "worker-plain")
    "non-sticky shutdown notification changed its canonical identity"
  expectEq (request.task_queue_types.map (·.toInt32))
    #[Temporal.Proto.taskQueueTypeWorkflow.toInt32]
    "non-sticky shutdown notification changed its worker type"

private def testWorkerHeartbeatPublishesCacheOccupancy : IO Unit := do
  let initial := workflowTask #[0xf1, 0x00, 0x01] #[1] 0 1
  let incremental := workflowTask #[0xf2, 0x00, 0x02] #[2] 1 2
  let normalPolls ← IO.mkRef (0 : Nat)
  let stickyPolls ← IO.mkRef (0 : Nat)
  let normalRepoll : IO.Promise (Option Unit) ← IO.Promise.new
  let occupied : IO.Promise (Option Unit) ← IO.Promise.new
  let observed ← IO.mkRef (#[] : Array (Int32 × Int32 × Int32))
  let workerService := service
    (fun cancellation request => do
      let some queue := request.task_queue
        | return .error (.transport .actionFailed)
      -- Both queue kinds must complete a poll before their heartbeat metadata
      -- can be observed. A shared counter lets one poller consume both tasks.
      if queue.kind == Temporal.Proto.taskQueueKindNormal then
        let poll ← normalPolls.modifyGet fun count => (count, count + 1)
        if poll == 0 then
          return .ok (some initial)
        normalRepoll.resolve (some ())
      else if queue.kind == Temporal.Proto.taskQueueKindSticky then
        let poll ← stickyPolls.modifyGet fun count => (count, count + 1)
        if poll == 0 then
          -- The initial session must be committed before a delta may use it,
          -- including when the sticky poller starts first.
          awaitSignal normalRepoll
          return .ok (some incremental)
      else
        return .error (.transport .actionFailed)
      Grpc.Cancellation.wait cancellation
      pure (.error cancelled))
    (fun _ => pure (.ok {}))
    (recordWorkerHeartbeat := fun _ request => do
      for heartbeat in request.worker_heartbeat do
        observed.modify (·.push (heartbeat.current_sticky_cache_size,
          heartbeat.total_sticky_cache_hit, heartbeat.total_sticky_cache_miss))
        if heartbeat.current_sticky_cache_size == 1 &&
            heartbeat.total_sticky_cache_hit == 1 &&
            heartbeat.total_sticky_cache_miss == 1 &&
            heartbeat.workflow_poller_info.any
              (·.last_successful_poll_time.isSome) &&
            heartbeat.workflow_sticky_poller_info.any
              (·.last_successful_poll_time.isSome) then
          occupied.resolve (some ())
      pure (.ok ()))
  let retained : Temporal.Worker.Runtime.RetainedWorkflow := {
    advance := fun _ => pure (.ok { reply := { commands := #[] } })
    query := fun _ => pure (.error "cache heartbeat fixture queried")
    dispose := pure ()
  }
  let handler : Temporal.Worker.Runtime.WorkflowTaskHandler := {
    handle := fun _ => pure (.error "cache heartbeat fixture used raw replay")
    startRetainedWithContext? := some fun _ => pure (.ok {
      reply := { commands := #[] }
      publish := pure ()
      retained
    })
  }
  let owner ← match ← (runtime workerService handler true 1).start with
    | .ok owner => pure owner
    | .error error =>
        fail s!"cache heartbeat worker failed to start: {repr error}"
  awaitSignal occupied
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"cache heartbeat worker failed to close: {repr error}"
  expect ((← observed.get).contains (1, 1, 1))
    "Worker heartbeat omitted its retained Workflow cache accounting"

def run : IO Unit := do
  testRetainedWaiterShutdownSettlesBlockedTasks
  testTransactionalStickyAdvance
  testCompleteHistoryReplacesRetainedOwner
  testCompletionFailureDisposesRetainedOwner
  testInvalidFreshReplyDisposesRetainedOwner
  testInvalidIncrementalReplyDropsRetainedOwner
  testCacheMissFetchesFullHistoryAndHonorsServerReset true
  testCacheMissFetchesFullHistoryAndHonorsServerReset false
  testNonStickyShutdownNotification
  testWorkerHeartbeatPublishesCacheOccupancy
  IO.println "Temporal sticky Workflow runtime tests passed"

end Temporal.Test.StickyRuntime

def main : IO Unit :=
  Temporal.Test.StickyRuntime.run
