import Temporal.Worker.WorkerCommands
import Temporal.Worker.WorkerCommandPoller

namespace Temporal.Test.WorkerCommands

open Temporal.Worker.WorkerCommands

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def token (value : String) : ByteArray := value.toUTF8

private def awaitSignal (signal : IO.Promise (Option Unit)) : IO Unit := do
  let some (some ()) ← IO.wait signal.result?
    | fail "test signal was dropped"

private def pollerService
    (pollNexusTask : Temporal.Cancellation →
      Temporal.WorkerClient.PollNexusRequest →
      IO (Except Temporal.WorkerClient.Error
        (Option Temporal.WorkerClient.PollNexusResponse)))
    (completeNexusTask : Temporal.WorkerClient.CompleteNexusRequest →
      IO (Except Temporal.WorkerClient.Error Unit)) :
    Temporal.WorkerClient.Service := {
  pollWorkflowTask := fun _ _ => pure (.ok none)
  pollActivityTask := fun _ _ => pure (.ok none)
  pollNexusTask
  completeWorkflowTask := fun _ => pure (.ok {})
  failWorkflowTask := fun _ => pure (.ok ())
  completeActivityTask := fun _ => pure (.ok ())
  failActivityTask := fun _ => pure (.ok ())
  cancelActivityTask := fun _ => pure (.ok ())
  heartbeatActivityTask := fun _ => pure (.ok {})
  completeNexusTask
  getHistoryPage := fun _ _ => pure (.ok {})
}

private def testRegisterCancelAndUnregister : IO Unit := do
  let registry ← Registry.create
  let cancellation ← Temporal.Cancellation.create
  let registration ← match ← registry.register (token "task-1") cancellation with
    | .ok registration => pure registration
    | .error error => fail s!"registration failed: {repr error}"
  expect ((← registry.size) == 1) "registration was not retained"
  expect (← registry.cancel (token "task-1"))
    "a registered task token was not claimed"
  expect (← cancellation.isCancelled)
    "a claimed task token did not publish cancellation"
  registration.unregister
  expect ((← registry.size) == 0) "unregister retained the task token"
  expect (!(← registry.cancel (token "task-1")))
    "a completed task token was not a successful no-op"
  registration.unregister
  expect ((← registry.size) == 0) "repeated unregister changed state"

private def testRejectsInvalidRegistrations : IO Unit := do
  let registry ← Registry.create
  let first ← Temporal.Cancellation.create
  let duplicate ← Temporal.Cancellation.create
  match ← registry.register ByteArray.empty first with
  | .error .emptyTaskToken => pure ()
  | .error error => fail s!"empty task token changed error: {repr error}"
  | .ok _ => fail "empty task token was accepted"
  let registration ← match ← registry.register (token "same") first with
    | .ok registration => pure registration
    | .error error => fail s!"first registration failed: {repr error}"
  match ← registry.register (token "same") duplicate with
  | .error .duplicateTaskToken => pure ()
  | .error error => fail s!"duplicate task token changed error: {repr error}"
  | .ok _ => fail "duplicate task token was accepted"
  expect (!(← duplicate.isCancelled))
    "duplicate rejection canceled the rejected capability"
  registration.unregister
  match ← registry.register (token "same") duplicate with
  | .ok replacement => replacement.unregister
  | .error error => fail s!"completed task token could not be reused: {repr error}"

private def testCanonicalBatchExecutionPreservesOrder : IO Unit := do
  let registry ← Registry.create
  let first ← Temporal.Cancellation.create
  let untouched ← Temporal.Cancellation.create
  let firstRegistration ← match ← registry.register (token "first") first with
    | .ok registration => pure registration
    | .error error => fail s!"batch registration failed: {repr error}"
  let untouchedRegistration ←
    match ← registry.register (token "untouched") untouched with
    | .ok registration => pure registration
    | .error error => fail s!"batch peer registration failed: {repr error}"
  let request : ExecuteRequest := { commands := #[
    { type := some (.cancel_activity { task_token := token "first" }) },
    {},
    { type := some (.cancel_activity { task_token := token "missing" }) }
  ] }
  let response ← registry.execute request
  expect (response.results.size == request.commands.size)
    "the canonical command response was not one-for-one"
  match response.results[0]!.type, response.results[1]!.type,
      response.results[2]!.type with
  | some (.cancel_activity _), none, some (.cancel_activity _) => pure ()
  | _, _, _ => fail "the canonical command result order changed"
  expect (← first.isCancelled)
    "the canonical cancel command did not reach its task token"
  expect (!(← untouched.isCancelled))
    "the canonical cancel command reached a different task token"
  firstRegistration.unregister
  untouchedRegistration.unregister

private def testSharedPollerExecutesCanonicalNexusTask : IO Unit := do
  let registry ← Registry.create
  let activityCancellation ← Temporal.Cancellation.create
  let registration ←
    match ← registry.register (token "activity-token") activityCancellation with
    | .ok registration => pure registration
    | .error error => fail s!"poller registration failed: {repr error}"
  let commandRequest : ExecuteRequest := { commands := #[{
    type := some (.cancel_activity { task_token := token "activity-token" })
  }] }
  let encodedRequest ← match
      _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsRequest.encode
        commandRequest with
    | .ok encoded => pure encoded
    | .error error => fail s!"could not encode command request: {repr error}"
  let pollCalls ← IO.mkRef (0 : Nat)
  let blockedPoll : IO.Promise (Option Unit) ← IO.Promise.new
  let completed : IO.Promise (Option Unit) ← IO.Promise.new
  let completedResponse ← IO.mkRef
    (none : Option Temporal.Worker.WorkerCommands.ExecuteResponse)
  let service := pollerService
    (fun cancellation request => do
      expect (request.«namespace» == "default")
        "the system poll used a different namespace"
      let some queue := request.task_queue
        | fail "the system poll omitted its task queue"
      expect (queue.name ==
          Temporal.Worker.WorkerCommandPoller.taskQueue "default" "group-1")
        "the system poll used a different task queue"
      expect (queue.kind == .TASK_QUEUE_KIND_WORKER_COMMANDS)
        "the system poll did not select the Worker Commands queue kind"
      let call ← pollCalls.modifyGet fun current => (current, current + 1)
      if call == 0 then
        pure (.ok (some {
          task_token := token "nexus-token"
          poller_group_id := "poller-group"
          request := some {
            variant := some (.start_operation {
              service :=
                "temporal.api.nexusservices.workerservice.v1.WorkerService"
              operation := "ExecuteCommands"
              payload := some { data := encodedRequest }
            })
          }
        }))
      else
        blockedPoll.resolve (some ())
        cancellation.wait
        pure (.error (.transport .channelClosed)))
    (fun request => do
      expect (request.task_token == token "nexus-token")
        "the command completion changed the Nexus task token"
      expect (request.poller_group_id == "poller-group")
        "the command completion changed the poller group"
      let some response := request.response
        | fail "the command completion omitted its Nexus response"
      let some (.start_operation start) := response.variant
        | fail "the command completion used a different response variant"
      let some (.sync_success success) := start.variant
        | fail "the command completion was not synchronous success"
      let some payload := success.payload
        | fail "the command completion omitted its payload"
      let decoded :=
        _root_.temporal.api.nexusservices.workerservice.v1.ExecuteCommandsResponse.decode
          payload.data
      let .ok decoded := decoded
        | fail "the command completion payload was invalid"
      completedResponse.set (some decoded)
      completed.resolve (some ())
      pure (.ok ()))
  let manager ← Temporal.Worker.WorkerCommandPoller.Manager.create service
    "default" "group-1" "identity-1" registry
  let some firstLease ← manager.acquire
    | fail "the first shared-poller lease was rejected"
  firstLease.awaitPollingStarted
  let some secondLease ← manager.acquire
    | fail "the second shared-poller lease was rejected"
  awaitSignal completed
  awaitSignal blockedPoll
  expect ((← manager.leaseCount) == 2)
    "the shared poller did not retain both Worker leases"
  expect (← activityCancellation.isCancelled)
    "the system Nexus task did not cancel its Activity"
  let some response := ← completedResponse.get
    | fail "the system Nexus completion was not captured"
  expect (response.results.size == 1)
    "the system Nexus completion changed the command count"
  match response.results[0]!.type with
  | some (.cancel_activity _) => pure ()
  | none => fail "the system Nexus completion omitted its command result"
  firstLease.release
  expect ((← manager.leaseCount) == 1)
    "releasing one Worker stopped the shared poller"
  secondLease.release
  expect ((← manager.leaseCount) == 0)
    "the final Worker lease did not retire the shared poller"
  registration.unregister

def run : IO Unit := do
  testRegisterCancelAndUnregister
  testRejectsInvalidRegistrations
  testCanonicalBatchExecutionPreservesOrder
  testSharedPollerExecutesCanonicalNexusTask
  IO.println "Temporal Worker Command registry tests passed"

end Temporal.Test.WorkerCommands

def main : IO Unit :=
  Temporal.Test.WorkerCommands.run
