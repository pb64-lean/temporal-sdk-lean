import Temporal.Client.Client

namespace Temporal.Test.Visibility

open Temporal
open Temporal.Client

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private abbrev ListRequest := Temporal.WorkflowClient.ListRequest
private abbrev ListResponse := Temporal.WorkflowClient.ListResponse
private abbrev CountRequest := Temporal.WorkflowClient.CountRequest
private abbrev CountResponse := Temporal.WorkflowClient.CountResponse
private abbrev ClientError := Temporal.WorkflowClient.Error

private structure Captured where
  lists : Array ListRequest := #[]
  listCancellations : Array Temporal.Cancellation := #[]
  counts : Array CountRequest := #[]
  countCancellations : Array Temporal.Cancellation := #[]

private structure Harness where
  captured : IO.Ref Captured
  listResults : IO.Ref (List (Except ClientError ListResponse))
  countResults : IO.Ref (List (Except ClientError CountResponse))

private def Harness.service (harness : Harness) : Service := {
  start := fun _ => fail "unexpected Start RPC"
  describe := fun _ => fail "unexpected Describe RPC"
  requestCancel := fun _ => fail "unexpected Cancel RPC"
  listWorkflowExecutions := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      lists := captured.lists.push request
      listCancellations := captured.listCancellations.push cancellation
    }
    match ← harness.listResults.get with
    | [] => fail "fake service ran out of List results"
    | result :: rest =>
        harness.listResults.set rest
        pure result
  countWorkflowExecutions := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      counts := captured.counts.push request
      countCancellations := captured.countCancellations.push cancellation
    }
    match ← harness.countResults.get with
    | [] => fail "fake service ran out of Count results"
    | result :: rest =>
        harness.countResults.set rest
        pure result
  getClosePage := fun _ _ => fail "unexpected History RPC"
}

private def harness
    (listResults : List (Except ClientError ListResponse) := [])
    (countResults : List (Except ClientError CountResponse) := []) :
    IO Harness := do
  pure {
    captured := ← IO.mkRef {}
    listResults := ← IO.mkRef listResults
    countResults := ← IO.mkRef countResults
  }

private def config : Config := {
  temporalNamespace := "payments"
  defaultTaskQueue := "payments-default"
  identity := "lean-client@test"
}

private def makeClient (harness : Harness) : IO Client :=
  match Client.ofService harness.service config {
      next := fail "visibility invoked the request-ID generator"
    } with
  | .ok client => pure client
  | .error error => fail s!"valid visibility Client failed: {repr error}"

private def executionInfo
    (workflowId runId taskQueue : String)
    (historyLength : Int64) : WorkflowExecutionInfo := {
  execution := some { workflow_id := workflowId, run_id := runId }
  type := some { name := "PaymentWorkflow" }
  status := Temporal.Proto.workflowExecutionStatusRunning
  history_length := historyLength
  task_queue := taskQueue
  first_run_id := runId
}

private def page
    (executions : Array WorkflowExecutionInfo)
    (nextPageToken : ByteArray) : ListResponse := {
  executions
  next_page_token := nextPageToken
}

private def testPageAndBoundedCollection : IO Unit := do
  let repeatedToken := ByteArray.mk #[7, 8, 9]
  let firstInfo := executionInfo "workflow-1" "run-1" "queue-a" 11
  let secondInfo := executionInfo "workflow-2" "run-2" "queue-b" 29
  let h ← harness [
    .ok (page #[firstInfo] repeatedToken),
    .ok (page #[] repeatedToken),
    .ok (page #[secondInfo] ByteArray.empty)
  ]
  let client ← makeClient h
  let cancellation ← Temporal.Cancellation.create
  let executions ← match ← client.listWorkflowExecutions cancellation {
      query := "WorkflowType = 'PaymentWorkflow'"
      pageSize := 2
      maximumPages := 3
    } with
  | .ok executions => pure executions
  | .error error => fail s!"bounded visibility listing failed: {repr error}"
  expect (executions.size == 2)
    "visibility collection changed the execution count"
  let some first := executions[0]?
    | fail "visibility collection lost its first execution"
  let some second := executions[1]?
    | fail "visibility collection lost its second execution"
  expect (first.execution.map (·.workflow_id) == some "workflow-1" &&
      first.execution.map (·.run_id) == some "run-1" &&
      first.task_queue == "queue-a" && first.history_length == 11 &&
      second.execution.map (·.workflow_id) == some "workflow-2" &&
      second.execution.map (·.run_id) == some "run-2" &&
      second.task_queue == "queue-b" && second.history_length == 29)
    "visibility collection did not preserve canonical execution records"

  let captured ← h.captured.get
  expect (captured.lists.size == 3)
    "visibility collection issued the wrong page count"
  expect (captured.lists.map (·.next_page_token) ==
      #[ByteArray.empty, repeatedToken, repeatedToken])
    "visibility collection changed an opaque continuation token"
  expect (captured.lists.all fun request =>
      request.«namespace» == "payments" && request.page_size == 2 &&
        request.query == "WorkflowType = 'PaymentWorkflow'")
    "visibility collection changed its configured namespace or query"
  expect (captured.listCancellations.size == 3)
    "visibility collection omitted a page cancellation owner"
  for observed in captured.listCancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "visibility collection substituted its caller cancellation capability"

private def testPublicPageAndCount : IO Unit := do
  let providedToken := ByteArray.mk #[1, 3, 5, 7]
  let groupValue : _root_.temporal.api.common.v1.Payload := {
    data := "Terminated".toUTF8
  }
  let h ← harness
    [.ok (page #[executionInfo "workflow-9" "run-9" "queue-z" 73]
      ByteArray.empty)]
    [.ok {
      count := 9
      groups := #[{ group_values := #[groupValue], count := 4 }]
    }]
  let client ← makeClient h
  let pageCancellation ← Temporal.Cancellation.create
  let listed ← match ← client.listWorkflowExecutionsPage pageCancellation {
      query := "ExecutionStatus = 'Terminated'"
      pageSize := 17
    } providedToken with
  | .ok response => pure response
  | .error error => fail s!"one-page visibility listing failed: {repr error}"
  expect (listed.executions.size == 1 &&
      listed.executions[0]!.first_run_id == "run-9" &&
      listed.executions[0]!.history_length == 73)
    "one-page listing did not return the canonical response intact"

  let countCancellation ← Temporal.Cancellation.create
  let counted ← match ← client.countWorkflowExecutions countCancellation
      "GROUP BY ExecutionStatus" with
  | .ok response => pure response
  | .error error => fail s!"visibility Count failed: {repr error}"
  expect (counted.count == 9 && counted.groups.size == 1 &&
      counted.groups[0]!.count == 4 &&
      counted.groups[0]!.group_values.size == 1 &&
      counted.groups[0]!.group_values[0]!.data == "Terminated".toUTF8)
    "visibility Count changed canonical grouped-count payloads"

  let captured ← h.captured.get
  let some listRequest := captured.lists[0]?
    | fail "one-page listing did not issue its RPC"
  expect (listRequest.«namespace» == "payments" &&
      listRequest.query == "ExecutionStatus = 'Terminated'" &&
      listRequest.page_size == 17 &&
      listRequest.next_page_token == providedToken)
    "one-page listing changed its canonical request"
  let some countRequest := captured.counts[0]?
    | fail "Count did not issue its RPC"
  expect (countRequest.«namespace» == "payments" &&
      countRequest.query == "GROUP BY ExecutionStatus")
    "Count changed its configured namespace or opaque query"
  let some observedPageCancellation := captured.listCancellations[0]?
    | fail "one-page listing omitted cancellation ownership"
  let some observedCountCancellation := captured.countCancellations[0]?
    | fail "Count omitted cancellation ownership"
  expect (← Temporal.Cancellation.same observedPageCancellation pageCancellation)
    "one-page listing substituted its cancellation capability"
  expect (← Temporal.Cancellation.same observedCountCancellation countCancellation)
    "Count substituted its cancellation capability"

private def testBoundsBeforeEffects : IO Unit := do
  let h ← harness
  let client ← makeClient h
  let cancellation ← Temporal.Cancellation.create
  match ← client.listWorkflowExecutionsPage cancellation {
      pageSize := maximumWorkflowListPageSize + 1
    } with
  | .error (.invalidVisibilityPageSize _) => pure ()
  | .error error =>
      fail s!"unrepresentable visibility page size returned {repr error}"
  | .ok _ => fail "unrepresentable visibility page size reached the service"
  match ← client.listWorkflowExecutions cancellation {
      maximumPages := 0
    } with
  | .error (.invalidVisibilityPageLimit 0) => pure ()
  | .error error => fail s!"zero visibility page limit returned {repr error}"
  | .ok _ => fail "zero visibility page limit reached the service"
  expect ((← h.captured.get).lists.isEmpty)
    "invalid visibility bounds reached the service"

private def testDefaults : IO Unit := do
  let h ← harness [.ok (page #[] ByteArray.empty)] [.ok {}]
  let client ← makeClient h
  let cancellation ← Temporal.Cancellation.create
  match ← client.listWorkflowExecutionsPage cancellation with
  | .ok _ => pure ()
  | .error error => fail s!"default visibility page failed: {repr error}"
  match ← client.countWorkflowExecutions cancellation with
  | .ok _ => pure ()
  | .error error => fail s!"default visibility Count failed: {repr error}"
  let captured ← h.captured.get
  let some listed := captured.lists[0]?
    | fail "default visibility page omitted its request"
  expect (listed.«namespace» == "payments" && listed.page_size == 0 &&
      listed.query.isEmpty && listed.next_page_token.isEmpty)
    "default visibility page options changed"
  let some counted := captured.counts[0]?
    | fail "default visibility Count omitted its request"
  expect (counted.«namespace» == "payments" && counted.query.isEmpty)
    "default visibility Count options changed"

private def testPageLimitAndTransportError : IO Unit := do
  let token := ByteArray.mk #[4, 2]
  let bounded ← harness [
    .ok (page #[] token),
    .ok (page #[] token)
  ]
  let boundedClient ← makeClient bounded
  match ← boundedClient.listWorkflowExecutions
      (← Temporal.Cancellation.create) {
        pageSize := 1
        maximumPages := 2
      } with
  | .error (.visibilityPageLimitExceeded 2) => pure ()
  | .error error => fail s!"visibility page exhaustion returned {repr error}"
  | .ok _ => fail "visibility page exhaustion returned partial results"
  expect ((← bounded.captured.get).lists.size == 2)
    "visibility page bound issued an extra RPC"

  let status := Grpc.Status.error .unavailable "visibility unavailable"
  let failed ← harness [.error (.transport (.rpc status))]
  let failedClient ← makeClient failed
  match ← failedClient.listWorkflowExecutionsPage
      (← Temporal.Cancellation.create) with
  | .error (.visibility error) =>
      expect (error.peerStatus? == some status)
        "visibility listing lost the exact peer status"
  | .error error => fail s!"visibility transport failure returned {repr error}"
  | .ok _ => fail "visibility transport failure was accepted"

def run : IO Unit := do
  testPageAndBoundedCollection
  testPublicPageAndCount
  testBoundsBeforeEffects
  testDefaults
  testPageLimitAndTransportError
  IO.println "Temporal high-level visibility Client tests passed"

end Temporal.Test.Visibility

def main : IO Unit :=
  Temporal.Test.Visibility.run
