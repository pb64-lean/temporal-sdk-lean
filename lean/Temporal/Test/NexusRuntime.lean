import Temporal.Worker.Runtime

namespace Temporal.Test.NexusRuntime

private def fail (detail : String) : IO α := throw (IO.userError detail)
private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def cancelled : Temporal.WorkerClient.Error :=
  .transport (.rpc (Grpc.Status.error .cancelled "poll cancelled"))

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "Nexus runtime signal was dropped"

private def baseService
    (pollNexus : Temporal.Cancellation →
      Temporal.WorkerClient.PollNexusRequest →
      IO (Except Temporal.WorkerClient.Error
        (Option Temporal.WorkerClient.PollNexusResponse))) :
    Temporal.WorkerClient.Service := {
  pollWorkflowTask := fun _ _ => pure (.ok none)
  pollActivityTask := fun _ _ => pure (.ok none)
  pollNexusTask := pollNexus
  completeWorkflowTask := fun _ => pure (.ok {})
  failWorkflowTask := fun _ => pure (.ok ())
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  getHistoryPage := fun _ _ => pure (.ok {})
  shutdownWorker := fun _ => pure (.ok ())
}

private def testRuntimeDispatchAndSettlement : IO Unit := do
  let starts ← IO.mkRef (0 : Nat)
  let cancels ← IO.mkRef (0 : Nat)
  let some registry := Temporal.Worker.Nexus.Registry.empty.register?
      "payments" "charge" {
        start := fun context => do
          starts.modify (· + 1)
          expect (context.request.request_id == "request-1")
            "Nexus runtime changed the start request"
          expect context.shutdown.isSome
            "Nexus runtime omitted its shutdown capability"
          pure (.ok { variant := some (.async_success {
            operation_token := "operation-token"
          }) })
        cancel? := some fun context => do
          cancels.modify (· + 1)
          expect (context.request.operation_token == "operation-token")
            "Nexus runtime changed the cancellation token"
          pure (.ok {})
      }
    | fail "Nexus runtime handler registration failed"
  let polls ← IO.mkRef (0 : Nat)
  let pollRequests ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.PollNexusRequest)
  let completed ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.CompleteNexusRequest)
  let failed ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.FailNexusRequest)
  let heartbeats ← IO.mkRef
    (#[] : Array Temporal.WorkerClient.RecordWorkerHeartbeatRequest)
  let shutdownRequest ← IO.mkRef
    (none : Option Temporal.WorkerClient.ShutdownWorkerRequest)
  let reservations ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.ReservationContext)
  let used ← IO.mkRef
    (#[] : Array Temporal.Worker.SlotSupplier.SlotInfo)
  let releases ← IO.mkRef
    (#[] : Array (Option Temporal.Worker.SlotSupplier.SlotInfo))
  let nextPermit ← IO.mkRef (0 : Nat)
  let supplier := Temporal.Worker.SlotSupplier.Supplier.custom "NexusCustom" {
    reserve := fun context _ => do
      reservations.modify (·.push context)
      let permit ← nextPermit.modifyGet fun value =>
        ({ token := (toString value).toUTF8 }, value + 1)
      pure (some permit)
    tryReserve := fun _ => pure none
    markUsed := fun _ info => used.modify (·.push info)
    release := fun _ info => releases.modify (·.push info)
  }
  let settled : IO.Promise (Option Unit) ← IO.Promise.new
  let repolled : IO.Promise (Option Unit) ← IO.Promise.new
  let poll := fun cancellation request => do
    pollRequests.modify (·.push request)
    let index ← polls.get
    polls.set (index + 1)
    if index == 0 then
      pure (.ok (some {
        task_token := ByteArray.mk #[1, 0, 2]
        poller_group_id := "nexus-group"
        request := some {
          endpoint := "endpoint-a"
          variant := some (.start_operation {
            service := "payments"
            operation := "charge"
            request_id := "request-1"
          })
        }
      }))
    else if index == 1 then
      pure (.ok (some {
        task_token := ByteArray.mk #[3, 0, 4]
        poller_group_id := "nexus-group"
        request := some { variant := some (.cancel_operation {
          service := "payments"
          operation := "charge"
          operation_token := "operation-token"
        }) }
      }))
    else if index == 2 then
      pure (.ok (some {
        task_token := ByteArray.mk #[5, 0, 6]
        poller_group_id := "nexus-group"
        request := some { variant := some (.start_operation {
          service := "missing"
          operation := "operation"
        }) }
      }))
    else
      repolled.resolve (some ())
      Temporal.Cancellation.wait cancellation
      pure (.error cancelled)
  let service := {
    baseService poll with
    completeNexusTask := fun request => do
      completed.modify (·.push request)
      if (← completed.get).size + (← failed.get).size == 3 then
        settled.resolve (some ())
      pure (.ok ())
    failNexusTask := fun request => do
      failed.modify (·.push request)
      if (← completed.get).size + (← failed.get).size == 3 then
        settled.resolve (some ())
      pure (.ok ())
    recordWorkerHeartbeat := fun _ request => do
      heartbeats.modify (·.push request)
      pure (.ok ())
    shutdownWorker := fun request => do
      shutdownRequest.set (some request)
      pure (.ok ())
  }
  let runtime := Temporal.Worker.Runtime.Runtime.createForTest service
    "default" "nexus-queue" "worker-1"
    (Temporal.Worker.Runtime.Handlers.ofNexusRegistry registry)
    (nexusSlotSupplier := some supplier)
    (workerHeartbeatsSupported := true)
    (workerHeartbeatIntervalMilliseconds := 1)
    (workerInstanceKey := "worker-1")
  let owner ← match ← runtime.start with
    | .ok owner => pure owner
    | .error error => fail s!"Nexus runtime failed to start: {repr error}"
  match ← owner.awaitPollingStarted with
  | .ok () => pure ()
  | .error error => fail s!"Nexus poller did not publish readiness: {repr error}"
  let some (some ()) ← IO.wait settled.result?
    | fail "Nexus settlements were dropped"
  let some (some ()) ← IO.wait repolled.result?
    | fail "Nexus repoll notification was dropped"
  owner.requestClose
  match ← owner.await with
  | .ok () => pure ()
  | .error error => fail s!"Nexus runtime did not close cleanly: {repr error}"
  expect ((← starts.get) == 1 && (← cancels.get) == 1)
    "Nexus runtime dispatched an incorrect number of handlers"
  let completedRequests ← completed.get
  let failedRequests ← failed.get
  expect (completedRequests.size == 2 && failedRequests.size == 1)
    "Nexus runtime chose incorrect terminal RPCs"
  let some shutdown := ← shutdownRequest.get
    | fail "Nexus runtime omitted its final Worker heartbeat"
  let some finalHeartbeat := shutdown.worker_heartbeat
    | fail "Nexus shutdown omitted Worker heartbeat state"
  expect (finalHeartbeat.nexus_task_slots_info.any fun slots =>
      slots.total_processed_tasks == 3 && slots.total_failed_tasks == 1)
    "Nexus heartbeat omitted cumulative task throughput"
  let periodicSlots := (← heartbeats.get).flatMap fun request =>
    request.worker_heartbeat.filterMap (·.nexus_task_slots_info)
  let intervalSlots := periodicSlots.push
    (finalHeartbeat.nexus_task_slots_info.getD {})
  expect (intervalSlots.foldl (init := 0)
        (fun total slots => total + slots.last_interval_processed_tasks) == 3 &&
      intervalSlots.foldl (init := 0)
        (fun total slots => total + slots.last_interval_failure_tasks) == 1)
    "Nexus heartbeat interval throughput was lost or duplicated"
  for request in completedRequests do
    expect (request.poller_group_id == "nexus-group" &&
        request.«namespace» == "default" && request.identity == "worker-1")
      "Nexus completion changed its settlement fence"
  let failureRequest := failedRequests[0]!
  expect (failureRequest.task_token == ByteArray.mk #[5, 0, 6] &&
      failureRequest.poller_group_id == "nexus-group")
      "Nexus failure changed its task ownership fence"
  let some failure := failureRequest.failure
    | fail "Nexus failure omitted canonical Failure"
  match failure.failure_info with
  | some (.nexus_handler_failure_info info) =>
      expect (info.type == "not_found" && info.retry_behavior ==
          .NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE)
        "Nexus routing failure has incorrect handler metadata"
  | _ => fail "Nexus routing failure omitted NexusHandlerFailureInfo"
  let requests ← pollRequests.get
  expect (requests.size >= 4) "Nexus runtime did not repoll after settlement"
  expect (requests.all fun request =>
      request.«namespace» == "default" &&
      request.task_queue.map (·.name) == some "nexus-queue" &&
      request.identity == "worker-1" &&
      request.worker_instance_key == "worker-1")
    "Nexus runtime poll envelope changed"
  let reservationContexts ← reservations.get
  expect (reservationContexts.size >= 4 && reservationContexts.all fun context =>
      context.kind == .nexus && context.taskQueue == "nexus-queue" &&
        context.workerIdentity == "worker-1")
    "custom Nexus supplier observed incorrect reservation ownership"
  let usedSlots ← used.get
  expect (usedSlots.map (·.typeName) ==
      #["payments/charge", "payments/charge", "missing/operation"])
    "custom Nexus supplier observed incorrect task metadata"
  let releasedSlots ← releases.get
  expect (releasedSlots.size == reservationContexts.size &&
      (releasedSlots.filter Option.isSome).size == 3)
    "custom Nexus supplier did not release exact permit provenance"

private def testServerAdvisedNexusPollerScaling : IO Unit := do
  let blocked ← IO.mkRef (0 : Nat)
  let scaled : IO.Promise (Option Unit) ← IO.Promise.new
  let calls ← IO.mkRef (0 : Nat)
  let poll := fun cancellation _ => do
    let call ← calls.modifyGet fun current => (current, current + 1)
    if call == 0 then
      pure (.ok (some {
        poller_scaling_decision := some {
          poll_request_delta_suggestion := 2
        }
      }))
    else
      let active ← blocked.modifyGet fun current =>
        let next := current + 1
        (next, next)
      if active == 3 then scaled.resolve (some ())
      Temporal.Cancellation.wait cancellation
      blocked.modify (· - 1)
      pure (.error cancelled)
  let runtime := Temporal.Worker.Runtime.Runtime.createForTest
    (baseService poll) "default" "nexus-queue" "worker-1"
    (Temporal.Worker.Runtime.Handlers.ofNexusRegistry
      Temporal.Worker.Nexus.Registry.empty)
    (maxConcurrentNexusPollers := 3)
    (nexusPollerScalingMinimum := some 1)
  let owner ← match ← runtime.start with
    | .ok owner => pure owner
    | .error error => fail s!"Nexus scaling runtime failed to start: {repr error}"
  awaitSignal scaled
  expect ((← blocked.get) == 3)
    "server advice did not activate all bounded Nexus pollers"
  match ← owner.close with
  | .ok () => pure ()
  | .error error => fail s!"Nexus scaling runtime failed to close: {repr error}"
  expect ((← blocked.get) == 0)
    "scaled Nexus pollers were not joined on shutdown"

def main : IO Unit := do
  testRuntimeDispatchAndSettlement
  testServerAdvisedNexusPollerScaling
  IO.println "nexus runtime tests passed"

end Temporal.Test.NexusRuntime

def main : IO Unit := Temporal.Test.NexusRuntime.main
