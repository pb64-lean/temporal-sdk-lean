import Temporal.Worker.Runtime

namespace Temporal.Test.StickyRuntime

private abbrev Service := Temporal.WorkerClient.Service
private abbrev WorkflowTask := Temporal.WorkerClient.PollWorkflowResponse
private abbrev CompletionRequest :=
  _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest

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
    (cancellation : Temporal.Cancellation)
    (_ : Temporal.WorkerClient.PollActivityRequest) :
    IO (Except Temporal.WorkerClient.Error
      (Option Temporal.WorkerClient.PollActivityResponse)) := do
  Temporal.Cancellation.wait cancellation
  pure (.error cancelled)

private def service
    (pollWorkflow : Temporal.Cancellation →
      Temporal.WorkerClient.PollWorkflowRequest →
      IO (Except Temporal.WorkerClient.Error (Option WorkflowTask)))
    (complete : CompletionRequest → IO (Except Temporal.WorkerClient.Error
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse))
    (getHistory : Temporal.Cancellation →
      Temporal.WorkerClient.HistoryRequest →
      IO (Except Temporal.WorkerClient.Error Temporal.WorkerClient.HistoryResponse) :=
        fun _ _ => pure (.ok {}))
    (reset : Temporal.WorkerClient.ResetStickyTaskQueueRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (respondQuery : Temporal.WorkerClient.CompleteQueryRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ()))
    (shutdown : Temporal.WorkerClient.ShutdownWorkerRequest →
      IO (Except Temporal.WorkerClient.Error Unit) := fun _ => pure (.ok ())) :
    Service := {
  pollWorkflowTask := pollWorkflow
  pollActivityTask := blockingActivityPoll
  completeWorkflowTask := complete
  resetStickyTaskQueue := reset
  respondQueryTaskCompleted := respondQuery
  shutdownWorker := shutdown
  failWorkflowTask := fun _ => pure (.ok ())
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  getHistoryPage := getHistory
}

private def runtime
    (service : Service)
    (handler : Temporal.Worker.Runtime.WorkflowTaskHandler) :=
  Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "normal-queue" "worker-1"
    (Temporal.Worker.Runtime.Handlers.ofWorkflowHandler handler
      (some #["StickyWorkflow"]))
    (maxConcurrentWorkflowTasks := 2)
    (sticky := some {
      taskQueue := "sticky-worker-1"
      maxCachedWorkflows := 2
      scheduleToStartTimeoutSeconds := 7
      pollerCount := 1
    })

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
  let observedShutdown ← IO.mkRef
    (none : Option Temporal.Cancellation)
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
      expect (← Temporal.Cancellation.same startShutdown context.shutdown)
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
        reply := { commands := #[] }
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
        Temporal.Cancellation.wait cancellation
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
        Temporal.Cancellation.wait cancellation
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

private def testCacheMissFetchesFullHistoryAndHonorsServerReset : IO Unit := do
  let partialTask := workflowTask #[0x11, 0x00, 0x12] #[2] 1 2
  let rawHistory ← match _root_.temporal.api.history.v1.History.encode {
      events := #[{
        event_id := 1
        event_type := Temporal.Proto.eventWorkflowExecutionStarted
      }]
    } with
    | .ok data => pure data
    | .error _ => fail "raw History fixture did not encode"
  let published ← IO.mkRef false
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
        Temporal.Cancellation.wait cancellation
        pure (.error cancelled)
    else
      Temporal.Cancellation.wait cancellation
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
  let owner ← match ← (runtime workerService handler).start with
    | .ok owner => pure owner
    | .error error => fail s!"cache-miss worker start failed: {repr error}"
  awaitSignal completed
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
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"cache-miss worker close failed: {repr error}"
  expectEq (← resetRequests.get).size 1
    "discarded cache reservation survived worker shutdown"

private def testNonStickyShutdownNotification : IO Unit := do
  let shutdowns ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.ShutdownWorkerRequest)
  let workerService := service
    (fun cancellation _ => do
      Temporal.Cancellation.wait cancellation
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

def run : IO Unit := do
  testTransactionalStickyAdvance
  testCacheMissFetchesFullHistoryAndHonorsServerReset
  testNonStickyShutdownNotification
  IO.println "Temporal sticky Workflow runtime tests passed"

end Temporal.Test.StickyRuntime

def main : IO Unit :=
  Temporal.Test.StickyRuntime.run
