import Temporal.Client.WorkflowHandle

namespace Temporal.Test.WorkflowHandle

open Temporal
open Temporal.WorkflowHandle

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def identity
    (runId : String := "run-1") : IO Identity :=
  match Identity.create "default" "workflow-1" runId with
  | .ok identity => pure identity
  | .error error => fail s!"valid handle identity failed: {repr error}"

private def expectHandle
    (result : Except Error (Handle String)) (detail : String) :
    IO (Handle String) :=
  match result with
  | .ok handle => pure handle
  | .error error => fail s!"{detail}: {repr error}"

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => {
    payloads := #[Temporal.Payloads.stringPayload value]
  }
  decode := fun payloads => do
    let value ← Temporal.Payloads.singleDocumentValue
      payloads "Workflow result"
    match value with
    | .string text => pure text
    | _ => throw (.invalidResult "Workflow result")
}

private def unitCodec : Temporal.Payloads.Codec Unit := {
  encode := fun _ => {}
  decode := fun payloads =>
    if payloads.payloads.isEmpty then
      .ok ()
    else
      .error (.invalidResult "Workflow Unit result")
}

private def envelopeStage : Temporal.PayloadCodec.Stage := {
  name := "handle-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "H".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "H".toUTF8 do
      throw "handle envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def envelopeChain : Temporal.PayloadCodec.Chain :=
  match Temporal.PayloadCodec.Chain.create #[envelopeStage] with
  | .ok chain => chain
  | .error _ => .empty

private def completedPage (value : String) :
    Temporal.WorkflowClient.ClosePage := {
  event := some (.completed {
    result := stringCodec.encode value
    workflowTaskCompletedEventId := 0
    newExecutionRunId := ""
  })
  nextPageToken := ByteArray.empty
}

private structure Captured where
  requests : Array Temporal.WorkflowClient.HistoryRequest := #[]
  cancellations : Array Temporal.Cancellation := #[]
  reverseRequests : Array Temporal.WorkflowClient.ReverseHistoryRequest := #[]
  reverseCancellations : Array Temporal.Cancellation := #[]
  signals : Array Temporal.WorkflowClient.SignalRequest := #[]
  cancelRequests : Array Temporal.WorkflowClient.CancelRequest := #[]
  terminations : Array Temporal.WorkflowClient.TerminateRequest := #[]
  resets : Array Temporal.WorkflowClient.ResetRequest := #[]
  deletes : Array Temporal.WorkflowClient.DeleteRequest := #[]
  pauses : Array Temporal.WorkflowClient.PauseRequest := #[]
  unpauses : Array Temporal.WorkflowClient.UnpauseRequest := #[]
  optionUpdates : Array Temporal.WorkflowClient.UpdateOptionsRequest := #[]
  descriptions : Array Temporal.WorkflowClient.DescribeRequest := #[]
  queries : Array Temporal.WorkflowClient.QueryRequest := #[]
  queryCancellations : Array Temporal.Cancellation := #[]

private structure Harness where
  captured : IO.Ref Captured
  pages : IO.Ref (List Temporal.WorkflowClient.ClosePage)
  queryOutcomes : IO.Ref
    (List (Except Temporal.WorkflowClient.Error
      Temporal.WorkflowClient.QueryOutcome))
  historyPages : IO.Ref
    (List (Except Temporal.WorkflowClient.Error
      Temporal.WorkflowClient.HistoryPage))
  reverseHistoryPages : IO.Ref
    (List (Except Temporal.WorkflowClient.Error
      Temporal.WorkflowClient.ReverseHistoryPage))

private def Harness.service (harness : Harness) :
    Temporal.WorkflowClient.Service := {
  start := fun _ => fail "unexpected Start RPC"
  describe := fun _ => fail "unexpected Describe RPC"
  describeDetailed := fun request => do
    harness.captured.modify fun captured =>
      { captured with descriptions := captured.descriptions.push request }
    pure (.ok {
      execution := {
        workflowId := "workflow-1"
        runId := "run-1"
      }
      firstRunId := "run-first"
      status := Temporal.Proto.workflowExecutionStatusRunning.toInt32
    })
  signal := fun request => do
    harness.captured.modify fun captured =>
      { captured with signals := captured.signals.push request }
    pure (.ok ())
  requestCancel := fun request => do
    harness.captured.modify fun captured =>
      { captured with cancelRequests := captured.cancelRequests.push request }
    pure (.ok ())
  terminate := fun request => do
    harness.captured.modify fun captured =>
      { captured with terminations := captured.terminations.push request }
    pure (.ok ())
  reset := fun request => do
    harness.captured.modify fun captured =>
      { captured with resets := captured.resets.push request }
    pure (.ok "run-reset")
  delete := fun request => do
    harness.captured.modify fun captured =>
      { captured with deletes := captured.deletes.push request }
    pure (.ok ())
  pause := fun request => do
    harness.captured.modify fun captured =>
      { captured with pauses := captured.pauses.push request }
    pure (.ok ())
  unpause := fun request => do
    harness.captured.modify fun captured =>
      { captured with unpauses := captured.unpauses.push request }
    pure (.ok ())
  updateOptions := fun request => do
    harness.captured.modify fun captured =>
      { captured with optionUpdates := captured.optionUpdates.push request }
    pure (.ok {
      workflow_execution_options := request.workflow_execution_options
      update_time := some { seconds := 123 }
    })
  query := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      queries := captured.queries.push request
      queryCancellations := captured.queryCancellations.push cancellation
    }
    match ← harness.queryOutcomes.get with
    | [] => fail "fake Query service ran out of outcomes"
    | outcome :: rest =>
        harness.queryOutcomes.set rest
        pure outcome
  getClosePage := fun cancellation request => do
    harness.captured.modify fun captured => {
      requests := captured.requests.push request
      cancellations := captured.cancellations.push cancellation
    }
    match ← harness.pages.get with
    | [] => fail "fake close-history service ran out of pages"
    | page :: rest =>
        harness.pages.set rest
        pure (.ok page)
  getHistoryPage := fun cancellation request => do
    harness.captured.modify fun captured => {
      requests := captured.requests.push request
      cancellations := captured.cancellations.push cancellation
    }
    match ← harness.historyPages.get with
    | [] => fail "fake full-history service ran out of pages"
    | page :: rest =>
        harness.historyPages.set rest
        pure page
  getReverseHistoryPage := fun cancellation request => do
    harness.captured.modify fun captured => {
      captured with
      reverseRequests := captured.reverseRequests.push request
      reverseCancellations := captured.reverseCancellations.push cancellation
    }
    match ← harness.reverseHistoryPages.get with
    | [] => fail "fake reverse-history service ran out of pages"
    | page :: rest =>
        harness.reverseHistoryPages.set rest
        pure page
}

private def harness
    (pages : List Temporal.WorkflowClient.ClosePage)
    (queryOutcomes :
      List (Except Temporal.WorkflowClient.Error
        Temporal.WorkflowClient.QueryOutcome) := [])
    (historyPages :
      List (Except Temporal.WorkflowClient.Error
        Temporal.WorkflowClient.HistoryPage) := [])
    (reverseHistoryPages :
      List (Except Temporal.WorkflowClient.Error
        Temporal.WorkflowClient.ReverseHistoryPage) := []) : IO Harness := do
  pure {
    captured := ← IO.mkRef {}
    pages := ← IO.mkRef pages
    queryOutcomes := ← IO.mkRef queryOutcomes
    historyPages := ← IO.mkRef historyPages
    reverseHistoryPages := ← IO.mkRef reverseHistoryPages
  }

private def expectCompleted
    (result : Except Error (Outcome String))
    (expected detail : String) : IO Unit :=
  match result with
  | .ok (.completed actual) =>
      expect (actual == expected) s!"{detail}: wrong decoded result"
  | .ok _ => fail s!"{detail}: wrong terminal outcome"
  | .error error => fail s!"{detail}: {repr error}"

private def testIdentityRefinement : IO Unit := do
  let cases : Array (String × String × String × IdentityField) := #[
    ("", "workflow-1", "run-1", .temporalNamespace),
    ("default", " ", "run-1", .workflowId),
    ("default", "workflow-1", "run\u0000unsafe", .runId)
  ]
  for (temporalNamespace, workflowId, runId, field) in cases do
    match Identity.create temporalNamespace workflowId runId with
    | .error (.invalidIdentity actual _) =>
        expect (actual == field) "identity validation blamed the wrong field"
    | .error error => fail s!"identity validation returned {repr error}"
    | .ok _ => fail "unsafe Workflow handle identity was accepted"

  let fromStart ← match Identity.ofStartOutcome "default" {
      workflowId := "workflow-1"
      runId := "run-start"
    } with
    | .ok value => pure value
    | .error error => fail s!"Start outcome identity failed: {repr error}"
  expect (fromStart.runId == "run-start")
    "Start outcome lost the exact run identity"

private def testPaginationAndCancellation : IO Unit := do
  let firstToken := ByteArray.mk #[1]
  let secondToken := ByteArray.mk #[2]
  let h ← harness [
    { event := none, nextPageToken := firstToken },
    { event := none, nextPageToken := secondToken },
    completedPage "terminal-value"
  ]
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  expectCompleted (← handle.result cancellation) "terminal-value"
    "paginated result"

  let captured ← h.captured.get
  expect (captured.requests.size == 3)
    "pagination did not issue exactly one request per page"
  expect (captured.requests.map (·.next_page_token) ==
      #[ByteArray.empty, firstToken, secondToken])
    "pagination did not feed each returned token into the next request"
  for request in captured.requests do
    expect (request.«namespace» == "default" &&
        request.maximum_page_size == 1 && request.wait_new_event &&
        request.history_event_filter_type ==
          Temporal.Proto.historyCloseEventFilter && request.skip_archival)
      "close-result polling changed its History selector"
    match request.execution with
    | some execution =>
        expect (execution.workflow_id == "workflow-1" &&
            execution.run_id == "run-1")
          "close-result polling changed handle identity"
    | none => fail "close-result request omitted Workflow execution"
  expect (captured.cancellations.size == 3)
    "pagination changed the cancellation count"
  for observed in captured.cancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "pagination substituted the caller's cancellation capability"

private def testFullHistoryPagination : IO Unit := do
  let token := ByteArray.mk #[7, 8, 9]
  let first : Temporal.WorkflowClient.HistoryEvent := { event_id := 1 }
  let second : Temporal.WorkflowClient.HistoryEvent := { event_id := 2 }
  let h ← harness [] [] [
    .ok { events := #[first], nextPageToken := token },
    .ok { events := #[second], nextPageToken := ByteArray.empty },
  ]
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  let events ← match ← handle.fetchHistory cancellation {
      pageSize := 17
      maximumPages := 2
      skipArchival := true
    } with
    | .ok events => pure events
    | .error error => fail s!"full History collection failed: {repr error}"
  expect (events.map (·.event_id) == #[1, 2])
    "full History collection changed page or event order"
  let captured ← h.captured.get
  expect (captured.requests.size == 2 &&
      captured.requests.map (·.next_page_token) == #[ByteArray.empty, token])
    "full History collection changed continuation-token flow"
  for request in captured.requests do
    let exact := request.execution.any fun execution =>
      execution.workflow_id == "workflow-1" && execution.run_id == "run-1"
    expect (request.maximum_page_size == 17 && !request.wait_new_event &&
        request.history_event_filter_type == Temporal.Proto.historyAllEventFilter &&
        request.skip_archival && exact)
      "full History collection changed its exact canonical selector"
  for observed in captured.cancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "full History collection substituted its cancellation capability"

  let bounded ← harness [] [] [
    .ok { events := #[first], nextPageToken := token },
  ]
  let boundedHandle : Handle String :=
    Handle.ofService bounded.service (← identity) stringCodec
  match ← boundedHandle.fetchHistory (← Temporal.Cancellation.create) {
      maximumPages := 1 } with
  | .error (.historyPageLimitExceeded 1) => pure ()
  | .error error => fail s!"History page bound returned {repr error}"
  | .ok _ => fail "History page bound accepted an unfinished token"

  let invalid ← harness []
  let invalidHandle : Handle String :=
    Handle.ofService invalid.service (← identity) stringCodec
  match ← invalidHandle.fetchHistory (← Temporal.Cancellation.create) {
      pageSize := 0 } with
  | .error (.invalidHistoryPageSize 0) => pure ()
  | .error error => fail s!"zero History page size returned {repr error}"
  | .ok _ => fail "zero History page size was accepted"
  match ← invalidHandle.fetchHistory (← Temporal.Cancellation.create) {
      maximumPages := 0 } with
  | .error (.invalidHistoryPageLimit 0) => pure ()
  | .error error => fail s!"zero History page bound returned {repr error}"
  | .ok _ => fail "zero History page bound was accepted"
  expect ((← invalid.captured.get).requests.isEmpty)
    "invalid History collection issued a service call"

private def testReverseHistoryPagination : IO Unit := do
  let token := ByteArray.mk #[9, 8, 7]
  let newest : Temporal.WorkflowClient.HistoryEvent := { event_id := 20 }
  let older : Temporal.WorkflowClient.HistoryEvent := { event_id := 19 }
  let h ← harness [] [] [] [
    .ok { events := #[newest], nextPageToken := token },
    .ok { events := #[older], nextPageToken := ByteArray.empty },
  ]
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  let events ← match ← handle.fetchReverseHistory cancellation {
      pageSize := 11
      maximumPages := 2
    } with
    | .ok events => pure events
    | .error error => fail s!"reverse History collection failed: {repr error}"
  expect (events.map (·.event_id) == #[20, 19])
    "reverse History collection changed newest-to-oldest order"
  let captured ← h.captured.get
  expect (captured.reverseRequests.size == 2 &&
      captured.reverseRequests.map (·.next_page_token) ==
        #[ByteArray.empty, token])
    "reverse History changed continuation-token flow"
  for request in captured.reverseRequests do
    expect (request.maximum_page_size == 11 &&
        request.execution.any fun execution =>
          execution.workflow_id == "workflow-1" &&
            execution.run_id == "run-1")
      "reverse History changed its exact canonical selector"
  for observed in captured.reverseCancellations do
    expect (← Temporal.Cancellation.same observed cancellation)
      "reverse History substituted the caller cancellation"

  let bounded ← harness [] [] [] [
    .ok { events := #[newest], nextPageToken := token },
  ]
  let boundedHandle : Handle String :=
    Handle.ofService bounded.service (← identity) stringCodec
  match ← boundedHandle.fetchReverseHistory (← Temporal.Cancellation.create) {
      maximumPages := 1 } with
  | .error (.historyPageLimitExceeded 1) => pure ()
  | .error error => fail s!"reverse History page bound returned {repr error}"
  | .ok _ => fail "reverse History accepted an unfinished page token"

  let invalid ← harness []
  let invalidHandle : Handle String :=
    Handle.ofService invalid.service (← identity) stringCodec
  match ← invalidHandle.fetchReverseHistory (← Temporal.Cancellation.create) {
      pageSize := 0 } with
  | .error (.invalidHistoryPageSize 0) => pure ()
  | .error error => fail s!"zero reverse History page size returned {repr error}"
  | .ok _ => fail "zero reverse History page size was accepted"
  match ← invalidHandle.fetchReverseHistory (← Temporal.Cancellation.create) {
      maximumPages := 0 } with
  | .error (.invalidHistoryPageLimit 0) => pure ()
  | .error error => fail s!"zero reverse History bound returned {repr error}"
  | .ok _ => fail "zero reverse History page bound was accepted"
  expect ((← invalid.captured.get).reverseRequests.isEmpty)
    "invalid reverse History collection issued a service call"

private def continuedPage (runId : String) :
    Temporal.WorkflowClient.ClosePage := {
  event := some (.continuedAsNew runId)
  nextPageToken := ByteArray.mk #[99]
}

private def testContinueAsNew : IO Unit := do
  let followed ← harness [continuedPage "run-2", completedPage "followed"]
  let followedHandle : Handle String :=
    Handle.ofService followed.service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  expectCompleted (← followedHandle.result cancellation) "followed"
    "Continue-As-New following"
  let followedRequests := (← followed.captured.get).requests
  expect (followedRequests.size == 2)
    "Continue-As-New following issued the wrong request count"
  expect (followedRequests.map
      (fun request => request.execution.map (·.run_id)) ==
      #[some "run-1", some "run-2"])
    "Continue-As-New following did not move to the returned run"
  expect (followedRequests[1]!.next_page_token.isEmpty)
    "Continue-As-New carried an old run's page token into the new run"

  let exposed ← harness [continuedPage "run-3", completedPage "later"]
  let exposedHandle : Handle String :=
    Handle.ofService exposed.service (← identity) stringCodec
  let next ← match ← exposedHandle.result cancellation {
      followRunChain := false
    } with
    | .ok (.continuedAsNew next) => pure next
    | .ok _ => fail "disabled following hid Continue-As-New"
    | .error error => fail s!"disabled following failed: {repr error}"
  expect (next.identity.runId == "run-3")
    "returned Continue-As-New handle had the wrong run"
  match ← next.signal "after-continue" "request-after-continue"
      "payload" stringCodec with
  | .ok () => pure ()
  | .error error =>
      fail s!"returned Continue-As-New handle could not Signal: {repr error}"
  let continuedSignals := (← exposed.captured.get).signals
  let some continuedSignal := continuedSignals[0]?
    | fail "returned Continue-As-New handle did not issue its Signal"
  expect (continuedSignal.workflow_execution.map (·.run_id) == some "run-3")
    "returned exact Continue-As-New handle retained the prior operation run"
  expectCompleted (← next.result cancellation) "later"
    "returned Continue-As-New handle"

private def testLinkedRunsAndCycles : IO Unit := do
  let linked ← harness [
    {
      event := some (.completed {
        result := stringCodec.encode "cron-result"
        workflowTaskCompletedEventId := 0
        newExecutionRunId := "run-2"
      })
      nextPageToken := ByteArray.mk #[1]
    },
    {
      event := some (.failed {
        failure := { «message» := "retryable" }
        retryState :=
          _root_.temporal.api.enums.v1.RetryState.RETRY_STATE_UNSPECIFIED.toInt32
        workflowTaskCompletedEventId := 0
        newExecutionRunId := "run-3"
      })
      nextPageToken := ByteArray.mk #[2]
    },
    {
      event := some (.timedOut {
        retryState :=
          _root_.temporal.api.enums.v1.RetryState.RETRY_STATE_UNSPECIFIED.toInt32
        newExecutionRunId := "run-4"
      })
      nextPageToken := ByteArray.mk #[3]
    },
    completedPage "final-result"
  ]
  let linkedHandle : Handle String :=
    Handle.ofService linked.service (← identity) stringCodec
  expectCompleted
    (← linkedHandle.result (← Temporal.Cancellation.create))
    "final-result" "linked retry/cron result"
  let linkedRequests := (← linked.captured.get).requests
  expect (linkedRequests.map
      (fun request => request.execution.map (·.run_id)) ==
      #[some "run-1", some "run-2", some "run-3", some "run-4"])
    "result polling did not follow every linked run exactly"
  for request in linkedRequests.toList.drop 1 do
    expect request.next_page_token.isEmpty
      "linked run inherited the previous run's page token"

  let currentOnly ← harness [{
    event := some (.completed {
      result := stringCodec.encode "current"
      workflowTaskCompletedEventId := 0
      newExecutionRunId := "run-2"
    })
    nextPageToken := ByteArray.empty
  }]
  let currentOnlyHandle : Handle String :=
    Handle.ofService currentOnly.service (← identity) stringCodec
  expectCompleted
    (← currentOnlyHandle.result (← Temporal.Cancellation.create) {
      followRunChain := false
    }) "current" "disabled linked-run following"

  let sameRun ← harness [continuedPage "run-1"]
  let sameRunHandle : Handle String :=
    Handle.ofService sameRun.service (← identity) stringCodec
  match ← sameRunHandle.result (← Temporal.Cancellation.create) with
  | .error (.runChainCycle "run-1") => pure ()
  | .error error => fail s!"same-run chain cycle returned {repr error}"
  | .ok _ => fail "same-run chain cycle was accepted"

  let cyclic ← harness [
    continuedPage "run-2",
    {
      event := some (.timedOut {
        retryState :=
          _root_.temporal.api.enums.v1.RetryState.RETRY_STATE_UNSPECIFIED.toInt32
        newExecutionRunId := "run-1"
      })
      nextPageToken := ByteArray.empty
    }
  ]
  let cyclicHandle : Handle String :=
    Handle.ofService cyclic.service (← identity) stringCodec
  match ← cyclicHandle.result (← Temporal.Cancellation.create) with
  | .error (.runChainCycle "run-1") => pure ()
  | .error error => fail s!"A-to-B-to-A run cycle returned {repr error}"
  | .ok _ => fail "A-to-B-to-A run cycle was accepted"

private def testEmptyCompletedResult : IO Unit := do
  let h ← harness [{
    event := some (.completed {
      result := {}
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let handle : Handle Unit :=
    Handle.ofService h.service (← identity) unitCodec
  match ← handle.result (← Temporal.Cancellation.create) with
  | .ok (.completed ()) => pure ()
  | .ok _ => fail "empty Workflow result mapped to the wrong outcome"
  | .error error => fail s!"empty Workflow result failed: {repr error}"

private def testStructuredFailure : IO Unit := do
  let cause : _root_.temporal.api.failure.v1.Failure := {
    «message» := "application cause"
    source := "lean-worker"
    stack_trace := "cause-stack"
    failure_info := some (.application_failure_info {
      «type» := "ExampleFailure"
      non_retryable := true
      category := .APPLICATION_ERROR_CATEGORY_BENIGN
    })
  }
  let failure : _root_.temporal.api.failure.v1.Failure := {
    «message» := "workflow failed"
    source := "temporal-server"
    stack_trace := "root-stack"
    cause := some cause
    failure_info := some (.server_failure_info { non_retryable := false })
  }
  let h ← harness [{
    event := some (.failed {
      failure
      retryState :=
        _root_.temporal.api.enums.v1.RetryState.RETRY_STATE_UNSPECIFIED.toInt32
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec
  match ← handle.result (← Temporal.Cancellation.create) with
  | .ok (.failed view) =>
      expect (view.«message» == "workflow failed" &&
          view.source == "temporal-server" &&
          view.stackTrace == "root-stack")
        "structured failure lost root fields"
      match view.info with
      | .server server =>
          expect (!server.nonRetryable)
            "structured failure changed root server metadata"
      | _ => fail "structured failure lost root info family"
      match view.cause with
      | some nested =>
          expect (nested.«message» == "application cause" &&
              nested.stackTrace == "cause-stack")
            "structured failure lost its recursive cause"
          match nested.info with
          | .application application =>
              expect (application.typeName == "ExampleFailure" &&
                  application.nonRetryable && application.category ==
                    .APPLICATION_ERROR_CATEGORY_BENIGN)
                "structured failure lost application metadata"
          | _ => fail "structured failure lost cause info family"
      | none => fail "structured failure collapsed its cause tree"
  | .ok _ => fail "Workflow failure mapped to the wrong outcome"
  | .error error => fail s!"structured Workflow failure failed: {repr error}"

private def testTypedErrors : IO Unit := do
  let defaultOptions : ResultOptions := {}
  expect (defaultOptions.maxEmptyPages == 1024)
    "result polling changed its default empty-page bound"

  let repeatedToken := ByteArray.mk #[7]
  let repeated ← harness [
    { event := none, nextPageToken := repeatedToken },
    { event := none, nextPageToken := repeatedToken },
    completedPage "after-repeated-token"
  ]
  let repeatedHandle : Handle String :=
    Handle.ofService repeated.service (← identity) stringCodec
  expectCompleted
    (← repeatedHandle.result (← Temporal.Cancellation.create))
    "after-repeated-token" "repeated opaque page token"
  expect ((← repeated.captured.get).requests.map (·.next_page_token) ==
      #[ByteArray.empty, repeatedToken, repeatedToken])
    "repeated opaque page token was not fed back exactly"

  let bounded ← harness [
    { event := none, nextPageToken := ByteArray.empty },
    { event := none, nextPageToken := ByteArray.empty }
  ]
  let boundedHandle : Handle String :=
    Handle.ofService bounded.service (← identity) stringCodec
  match ← boundedHandle.result (← Temporal.Cancellation.create) {
      maxEmptyPages := 2
    } with
  | .error (.paginationLimitExceeded 2) => pure ()
  | .error error => fail s!"empty-page limit returned {repr error}"
  | .ok _ => fail "empty-page limit was not enforced"
  expect ((← bounded.captured.get).requests.size == 2)
    "empty-page limit issued the wrong number of long polls"

  let malformed ← harness [{
    event := some (.failed {
      failure := {
        «message» := "invalid activity failure"
        failure_info := some (.activity_failure_info {
          scheduled_event_id := 1
          started_event_id := 2
          activity_type := some { name := "Activity" }
        })
      }
      retryState :=
        _root_.temporal.api.enums.v1.RetryState.RETRY_STATE_UNSPECIFIED.toInt32
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let malformedHandle : Handle String :=
    Handle.ofService malformed.service (← identity) stringCodec
  match ← malformedHandle.result (← Temporal.Cancellation.create) with
  | .error (.failureDecoding (.missingIdentity .activityId)) => pure ()
  | .error error => fail s!"malformed failure returned {repr error}"
  | .ok _ => fail "malformed failure tree was accepted"

  let undecodable ← harness [{
    event := some (.completed {
      result := {}
      workflowTaskCompletedEventId := 0
      newExecutionRunId := ""
    })
    nextPageToken := ByteArray.empty
  }]
  let undecodableHandle : Handle String :=
    Handle.ofService undecodable.service (← identity) stringCodec
  match ← undecodableHandle.result (← Temporal.Cancellation.create) with
  | .error (.resultDecoding (.payloadCount "Workflow result" 1 0)) => pure ()
  | .error error => fail s!"result decoding returned {repr error}"
  | .ok _ => fail "empty result bypassed its typed codec"

private def exactExecution
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Bool :=
  match execution with
  | some execution =>
      execution.workflow_id == "workflow-1" && execution.run_id == "run-1"
  | none => false

private def currentExecution
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Bool :=
  match execution with
  | some execution =>
      execution.workflow_id == "workflow-1" && execution.run_id.isEmpty
  | none => false

private def testTypedQuery : IO Unit := do
  let answered ← harness [] [
    .ok (.answered (stringCodec.encode "available"))
  ]
  let handle : Handle String :=
    Handle.ofService answered.service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  match ← handle.query cancellation "state" "query-input"
      stringCodec stringCodec { rejectCondition := .notOpen } with
  | .ok value =>
      expect (value == "available") "typed Query decoded the wrong answer"
  | .error error => fail s!"typed Query failed: {repr error}"

  let captured ← answered.captured.get
  expect (captured.queries.size == 1 &&
      captured.queryCancellations.size == 1)
    "typed Query issued the wrong fake-service call count"
  let some observedCancellation := captured.queryCancellations[0]?
    | fail "typed Query lost the captured cancellation capability"
  expect (← Temporal.Cancellation.same
      observedCancellation cancellation)
    "typed Query substituted the caller's cancellation capability"
  let request := captured.queries[0]!
  expect (request.«namespace» == "default" &&
      exactExecution request.execution &&
      request.query_reject_condition ==
        Temporal.Proto.queryRejectConditionNotOpen)
    "typed Query changed exact identity or rejection policy"
  let some query := request.query
    | fail "typed Query omitted the WorkflowQuery message"
  expect (query.query_type == "state")
    "typed Query changed the handler name"
  let some arguments := query.query_args
    | fail "typed Query omitted codec-produced arguments"
  match stringCodec.decode arguments with
  | .ok value =>
      expect (value == "query-input")
        "typed Query changed its codec-produced input"
  | .error error => fail s!"Query input did not decode: {repr error}"

  let rejected ← harness [] [
    .ok (.rejected
      Temporal.Proto.workflowExecutionStatusTerminated.toInt32)
  ]
  let rejectedHandle : Handle String :=
    Handle.ofService rejected.service (← identity) stringCodec
  match ← rejectedHandle.query (← Temporal.Cancellation.create)
      "state" "input" stringCodec stringCodec with
  | .error (.queryRejected status) =>
      expect (status ==
        Temporal.Proto.workflowExecutionStatusTerminated.toInt32)
        "typed Query rejection changed Workflow status"
  | .error error => fail s!"typed Query rejection returned {repr error}"
  | .ok _ => fail "typed Query rejection was accepted as an answer"
  let rejectedRequests := (← rejected.captured.get).queries
  expect (rejectedRequests.size == 1 &&
      rejectedRequests[0]!.query_reject_condition ==
        Temporal.Proto.queryRejectConditionNone)
    "default Query rejection policy was not NONE"

  let undecodable ← harness [] [.ok (.answered {})]
  let undecodableHandle : Handle String :=
    Handle.ofService undecodable.service (← identity) stringCodec
  match ← undecodableHandle.query (← Temporal.Cancellation.create)
      "state" "input" stringCodec stringCodec with
  | .error (.queryDecoding
      (.payloadCount "Workflow result" 1 0)) => pure ()
  | .error error => fail s!"Query decoding returned {repr error}"
  | .ok _ => fail "undecodable Query answer bypassed its result codec"

private def testPayloadCodecContracts : IO Unit := do
  let encodedAnswer ← match
      ({ payloadConverter := stringCodec, payloadCodecs := envelopeChain } :
        Temporal.PayloadCodec.DataConverter String).encode "available" with
    | .ok payloads => pure payloads
    | .error error => fail s!"could not prepare encoded Query answer: {repr error}"
  let h ← harness [] [.ok (.answered encodedAnswer)]
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec
  let signal : SignalDefinition String := {
    name := "ready"
    inputCodec := stringCodec
    payloadCodecs := envelopeChain
  }
  match ← handle.signalTyped signal "signal-request" "signal-input" with
  | .ok () => pure ()
  | .error error => fail s!"codec-aware Signal failed: {repr error}"
  let query : QueryDefinition String String := {
    name := "state"
    inputCodec := stringCodec
    outputCodec := stringCodec
    payloadCodecs := envelopeChain
  }
  match ← handle.queryTyped (← Temporal.Cancellation.create)
      query "query-input" with
  | .ok "available" => pure ()
  | .ok value => fail s!"codec-aware Query returned {value}"
  | .error error => fail s!"codec-aware Query failed: {repr error}"
  let captured ← h.captured.get
  let some signalPayloads := captured.signals[0]!.input
    | fail "codec-aware Signal omitted input"
  let some signalPayload := signalPayloads.payloads[0]?
    | fail "codec-aware Signal omitted its payload"
  expect (signalPayload.data.extract 0 1 == "H".toUTF8)
    "codec-aware Signal did not apply its codec chain"
  let some wireQuery := captured.queries[0]!.query
    | fail "codec-aware Query omitted its request"
  let some queryPayloads := wireQuery.query_args
    | fail "codec-aware Query omitted input"
  let some queryPayload := queryPayloads.payloads[0]?
    | fail "codec-aware Query omitted its payload"
  expect (queryPayload.data.extract 0 1 == "H".toUTF8)
    "codec-aware Query did not apply its codec chain"

private def testQueryValidationAndClientError : IO Unit := do
  let invalid ← harness []
  let invalidHandle : Handle String :=
    Handle.ofService invalid.service (← identity) stringCodec
  match ← invalidHandle.query (← Temporal.Cancellation.create)
      " " "input" stringCodec stringCodec with
  | .error (.invalidRequest .queryName _) => pure ()
  | .error error => fail s!"invalid Query name returned {repr error}"
  | .ok _ => fail "blank Query name was accepted"
  expect ((← invalid.captured.get).queries.isEmpty)
    "invalid Query name reached the service"

  let rejecting ← harness [] [.error .invalidQueryResponse]
  let rejectingHandle : Handle String :=
    Handle.ofService rejecting.service (← identity) stringCodec
  match ← rejectingHandle.query (← Temporal.Cancellation.create)
      "state" "input" stringCodec stringCodec with
  | .error (.client .invalidQueryResponse) => pure ()
  | .error error => fail s!"Query client error changed: {repr error}"
  | .ok _ => fail "Query client error was accepted"

private def testLifecycleRequests : IO Unit := do
  let h ← harness []
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec "lean-client@test"
  match ← handle.signal "ready" "signal-request" "signal-input" stringCodec with
  | .ok () => pure ()
  | .error error => fail s!"typed Signal failed: {repr error}"
  match ← handle.requestCancel "cancel-request" "operator requested" with
  | .ok () => pure ()
  | .error error => fail s!"request cancellation failed: {repr error}"
  match ← handle.terminate "operator terminated" with
  | .ok () => pure ()
  | .error error => fail s!"termination failed: {repr error}"
  match ← handle.terminateWithDetails
      "operator terminated with details" "termination-detail" stringCodec with
  | .ok () => pure ()
  | .error error => fail s!"typed termination failed: {repr error}"
  let resetHandle ← match ← handle.reset {
      reason := "operator requested reset"
      workflowTaskFinishEventId := 42
      requestId := "reset-request"
      reapplyExcludeTypes := #[.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL]
      postResetOperations := #[{}]
    } with
    | .ok handle => pure handle
    | .error error => fail s!"reset failed: {repr error}"
  match ← handle.delete with
  | .ok () => pure ()
  | .error error => fail s!"deletion failed: {repr error}"
  match ← handle.pause "pause-request" "maintenance" with
  | .ok () => pure ()
  | .error error => fail s!"pause failed: {repr error}"
  match ← handle.unpause "unpause-request" "maintenance complete" with
  | .ok () => pure ()
  | .error error => fail s!"unpause failed: {repr error}"
  let updatedOptions ← match ← handle.updateExecutionOptions {
      options := { priority := some { priority_key := 7 } }
      fields := #[.priority, .versioningOverride]
    } with
    | .ok response => pure response
    | .error error => fail s!"options update failed: {repr error}"
  expect (updatedOptions.update_time.any (·.seconds == 123))
    "options update response lost canonical update time"
  let description ← match ← handle.describe with
    | .ok description => pure description
    | .error error => fail s!"exact Describe failed: {repr error}"
  expect (description.execution.workflowId == "workflow-1" &&
      description.execution.runId == "run-1" &&
      description.firstRunId == "run-first")
    "Describe changed the exact execution response"

  let captured ← h.captured.get
  expect (captured.signals.size == 1 && captured.cancelRequests.size == 1 &&
      captured.terminations.size == 2 && captured.resets.size == 1 &&
      captured.deletes.size == 1 &&
      captured.pauses.size == 1 && captured.unpauses.size == 1 &&
      captured.optionUpdates.size == 1 &&
      captured.descriptions.size == 1)
    "lifecycle conveniences issued the wrong RPC counts"
  let signal := captured.signals[0]!
  expect (signal.«namespace» == "default" &&
      exactExecution signal.workflow_execution && signal.signal_name == "ready" &&
      signal.identity == "lean-client@test" &&
      signal.request_id == "signal-request")
    "Signal request changed exact identity or idempotency fields"
  match signal.input with
  | some input =>
      match stringCodec.decode input with
      | .ok value =>
          expect (value == "signal-input") "Signal codec changed its input"
      | .error error => fail s!"Signal input did not decode: {repr error}"
  | none => fail "Signal request omitted typed input"

  let cancellation := captured.cancelRequests[0]!
  expect (cancellation.«namespace» == "default" &&
      exactExecution cancellation.workflow_execution &&
      cancellation.identity == "lean-client@test" &&
      cancellation.request_id == "cancel-request" &&
      cancellation.reason == "operator requested" &&
      cancellation.first_execution_run_id.isEmpty)
    "cancellation request changed exact identity or request ID"

  let plainTermination := captured.terminations[0]!
  expect (plainTermination.«namespace» == "default" &&
      exactExecution plainTermination.workflow_execution &&
      plainTermination.identity == "lean-client@test" &&
      plainTermination.reason == "operator terminated" &&
      plainTermination.details.isNone &&
      plainTermination.first_execution_run_id.isEmpty)
    "plain termination request changed exact fields"
  let detailedTermination := captured.terminations[1]!
  match detailedTermination.details with
  | some details =>
      match stringCodec.decode details with
      | .ok value =>
          expect (value == "termination-detail")
            "termination details changed across the codec"
      | .error error =>
          fail s!"termination details did not decode: {repr error}"
  | none => fail "typed termination omitted details"
  expect (exactExecution captured.descriptions[0]!.execution)
    "Describe request did not target the exact handle run"
  let reset := captured.resets[0]!
  expect (reset.«namespace» == "default" &&
      exactExecution reset.workflow_execution &&
      reset.reason == "operator requested reset" &&
      reset.workflow_task_finish_event_id == 42 &&
      reset.request_id == "reset-request" &&
      reset.reset_reapply_exclude_types ==
        #[.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL] &&
      reset.post_reset_operations.size == 1 &&
      reset.identity == "lean-client@test")
    "Reset changed canonical request fields"
  match ← resetHandle.describe with
  | .ok _ => pure ()
  | .error error => fail s!"reset handle was unusable: {repr error}"
  let resetDescribe := (← h.captured.get).descriptions[1]!
  expect (resetDescribe.execution.any fun execution =>
      execution.workflow_id == "workflow-1" &&
        execution.run_id == "run-reset")
    "Reset result handle did not pin lifecycle operations to the new run"
  let deletion := captured.deletes[0]!
  expect (deletion.«namespace» == "default" &&
      exactExecution deletion.workflow_execution)
    "Delete changed the handle's exact result-run identity"
  expect (captured.pauses[0]!.«namespace» == "default" &&
      captured.pauses[0]!.workflow_id == "workflow-1" &&
      captured.pauses[0]!.run_id == "run-1" &&
      captured.pauses[0]!.identity == "lean-client@test" &&
      captured.pauses[0]!.request_id == "pause-request" &&
      captured.pauses[0]!.reason == "maintenance")
    "Pause changed exact routing or idempotency fields"
  expect (captured.unpauses[0]!.run_id == "run-1" &&
      captured.unpauses[0]!.request_id == "unpause-request" &&
      captured.unpauses[0]!.reason == "maintenance complete")
    "Unpause changed exact routing or idempotency fields"
  let optionsUpdate := captured.optionUpdates[0]!
  expect (optionsUpdate.workflow_execution.any fun execution =>
      execution.workflow_id == "workflow-1" && execution.run_id == "run-1")
    "options update changed exact handle routing"
  expect (optionsUpdate.update_mask.any fun mask =>
      mask.paths == #["priority", "versioning_override"])
    "typed options fields changed canonical FieldMask paths"
  expect (optionsUpdate.workflow_execution_options.any fun options =>
      options.priority.any (·.priority_key == 7) &&
        options.versioning_override.isNone)
    "options update changed generated values or explicit unset"

private def testCurrentChainLifecycleRequests : IO Unit := do
  let h ← harness [completedPage "chain-result"] [
    .ok (.answered (stringCodec.encode "chain-query"))
  ]
  let handle ← match Handle.ofServiceForChain h.service
      (← identity "run-result") "run-first" stringCodec "lean-client@test" with
    | .ok handle => pure handle
    | .error error => fail s!"current-chain handle failed: {repr error}"

  expectCompleted (← handle.result (← Temporal.Cancellation.create))
    "chain-result" "current-chain result anchor"
  match ← handle.signal "ready" "chain-signal" "signal-input" stringCodec with
  | .ok () => pure ()
  | .error error => fail s!"current-chain Signal failed: {repr error}"
  match ← handle.query (← Temporal.Cancellation.create) "state" "query-input"
      stringCodec stringCodec with
  | .ok "chain-query" => pure ()
  | .ok value => fail s!"current-chain Query returned {value}"
  | .error error => fail s!"current-chain Query failed: {repr error}"
  match ← handle.requestCancel "chain-cancel" "cancel current chain" with
  | .ok () => pure ()
  | .error error => fail s!"current-chain cancellation failed: {repr error}"
  match ← handle.terminate "terminate current chain" with
  | .ok () => pure ()
  | .error error => fail s!"current-chain termination failed: {repr error}"
  match ← handle.delete with
  | .ok () => pure ()
  | .error error => fail s!"current-chain exact deletion failed: {repr error}"
  match ← handle.pause "pause-current" with
  | .ok () => pure ()
  | .error error => fail s!"current-chain pause failed: {repr error}"
  match ← handle.unpause "unpause-current" with
  | .ok () => pure ()
  | .error error => fail s!"current-chain unpause failed: {repr error}"
  match ← handle.updateExecutionOptions {
      options := { time_skipping_config := some {} }
      fields := #[.timeSkippingConfig]
    } with
  | .ok _ => pure ()
  | .error error => fail s!"current-chain options update failed: {repr error}"
  match ← handle.describe with
  | .ok _ => pure ()
  | .error error => fail s!"current-chain Describe failed: {repr error}"

  let captured ← h.captured.get
  let some resultExecution := captured.requests[0]!.execution
    | fail "current-chain result omitted its exact execution"
  expect (resultExecution.workflow_id == "workflow-1" &&
      resultExecution.run_id == "run-result")
    "current-chain result did not retain its exact origin run"
  expect (currentExecution captured.signals[0]!.workflow_execution &&
      currentExecution captured.queries[0]!.execution &&
      currentExecution captured.cancelRequests[0]!.workflow_execution &&
      currentExecution captured.terminations[0]!.workflow_execution &&
      currentExecution captured.descriptions[0]!.execution)
    "current-chain lifecycle requests did not use the current-run selector"
  expect (captured.cancelRequests[0]!.first_execution_run_id == "run-first" &&
      captured.terminations[0]!.first_execution_run_id == "run-first")
    "current-chain mutations lost the immutable first-run fence"
  expect (captured.deletes[0]!.workflow_execution.any fun execution =>
      execution.workflow_id == "workflow-1" &&
        execution.run_id == "run-result")
    "chain-aware Delete used a mutable current-run selector"
  expect (captured.pauses[0]!.workflow_id == "workflow-1" &&
      captured.pauses[0]!.run_id.isEmpty &&
      captured.unpauses[0]!.run_id.isEmpty)
    "chain-aware pause/unpause lost current-run routing"
  expect (captured.optionUpdates[0]!.workflow_execution.any
      (·.run_id.isEmpty))
    "chain-aware options update lost current-run routing"

private def expectInvalidLifecycle
    (actual : IO (Except Error Unit))
    (expected : RequestField)
    (detail : String) : IO Unit := do
  match ← actual with
  | .error (.invalidRequest field _) =>
      expect (field == expected) s!"{detail}: wrong validation field"
  | .error error => fail s!"{detail}: {repr error}"
  | .ok () => fail s!"{detail}: invalid request was accepted"

private def testLifecycleValidationAndErrors : IO Unit := do
  let h ← harness []
  let handle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec "lean-client@test"
  expectInvalidLifecycle
    (handle.signal " " "request" "input" stringCodec)
    .signalName "blank Signal name"
  expectInvalidLifecycle
    (handle.signal "ready" "bad\u0000request" "input" stringCodec)
    .requestId "unsafe Signal request ID"
  expectInvalidLifecycle
    (handle.requestCancel "" "")
    .requestId "blank cancellation request ID"
  expectInvalidLifecycle
    (handle.requestCancel "request" "bad\u0000reason")
    .cancellationReason "unsafe cancellation reason"
  expectInvalidLifecycle
    (handle.terminate " ")
    .terminationReason "blank termination reason"
  expectInvalidLifecycle
    (handle.pause "" "maintenance")
    .requestId "blank Pause request ID"
  expectInvalidLifecycle
    (handle.pause "pause" "bad\u0000reason")
    .pauseReason "unsafe Pause reason"
  expectInvalidLifecycle
    (handle.unpause "unpause" "bad\u0000reason")
    .unpauseReason "unsafe Unpause reason"
  match ← handle.updateExecutionOptions { options := {}, fields := #[] } with
  | .error .emptyExecutionOptionsUpdate => pure ()
  | .error error => fail s!"empty options update returned {repr error}"
  | .ok _ => fail "empty options update was accepted"
  match ← handle.updateExecutionOptions {
      options := {}
      fields := #[.priority, .priority]
    } with
  | .error (.duplicateExecutionOptionsField .priority) => pure ()
  | .error error => fail s!"duplicate options field returned {repr error}"
  | .ok _ => fail "duplicate options field was accepted"
  match ← handle.reset {
      reason := "reset"
      workflowTaskFinishEventId := 0
      requestId := "request"
    } with
  | .error (.invalidResetEventId 0) => pure ()
  | .error error => fail s!"invalid Reset event ID returned {repr error}"
  | .ok _ => fail "invalid Reset event ID was accepted"
  match ← handle.reset {
      reason := " "
      workflowTaskFinishEventId := 2
      requestId := "request"
    } with
  | .error (.invalidRequest .resetReason _) => pure ()
  | .error error => fail s!"invalid Reset reason returned {repr error}"
  | .ok _ => fail "invalid Reset reason was accepted"

  let unsafeHandle : Handle String :=
    Handle.ofService h.service (← identity) stringCodec "bad\u0000identity"
  match ← unsafeHandle.signal "ready" "request" "input" stringCodec with
  | .error (.invalidIdentity .clientIdentity _) => pure ()
  | .error error => fail s!"unsafe client identity: {repr error}"
  | .ok () => fail "unsafe client identity was accepted"
  let captured ← h.captured.get
  expect (captured.signals.isEmpty && captured.cancelRequests.isEmpty &&
      captured.terminations.isEmpty && captured.resets.isEmpty &&
      captured.deletes.isEmpty && captured.pauses.isEmpty &&
      captured.unpauses.isEmpty && captured.optionUpdates.isEmpty)
    "lifecycle validation issued an RPC"

  let rejectingService := {
    h.service with
    signal := fun _ => pure (.error .invalidHistoryResponse)
  }
  let rejectingHandle : Handle String :=
    Handle.ofService rejectingService (← identity) stringCodec
  match ← rejectingHandle.signal
      "ready" "request" "input" stringCodec with
  | .error (.client .invalidHistoryResponse) => pure ()
  | .error error => fail s!"Signal client error changed: {repr error}"
  | .ok () => fail "Signal client error was accepted"

  let rejectingDeleteHandle : Handle String :=
    Handle.ofService {
      h.service with
      delete := fun _ => pure (.error .invalidHistoryResponse)
    } (← identity) stringCodec
  match ← rejectingDeleteHandle.delete with
  | .error (.client .invalidHistoryResponse) => pure ()
  | .error error => fail s!"Delete client error changed: {repr error}"
  | .ok () => fail "Delete client error was accepted"

  let rejectingPauseHandle : Handle String :=
    Handle.ofService {
      h.service with
      pause := fun _ => pure (.error .invalidHistoryResponse)
    } (← identity) stringCodec
  match ← rejectingPauseHandle.pause "pause-request" with
  | .error (.client .invalidHistoryResponse) => pure ()
  | .error error => fail s!"Pause client error changed: {repr error}"
  | .ok () => fail "Pause client error was accepted"

private def testTimeSkippingPoll : IO Unit := do
  let h ← harness []
  let requests ← IO.mkRef
    (#[] : Array Temporal.WorkflowClient.PollWorkflowExecutionTimeSkippingRequest)
  let service : Temporal.WorkflowClient.Service := {
    h.service with
    pollWorkflowExecutionTimeSkipping := fun _ request => do
      requests.modify (·.push request)
      pure (.ok {
        fast_forward_polling_result :=
          .FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED
        fast_forward_info := some {
          fast_forward_id := request.fast_forward_id, has_completed := true }
      })
  }
  let handle : Handle String :=
    Handle.ofService service (← identity) stringCodec
  let cancellation ← Temporal.Cancellation.create
  match ← handle.pollTimeSkipping cancellation "fast-forward-1" with
  | .ok response => do
      expect (response.fast_forward_info.any (fun info =>
        info.fast_forward_id == "fast-forward-1" && info.has_completed))
        "time-skipping Poll changed its outcome"
  | .error error => fail s!"time-skipping Poll failed: {repr error}"
  expect ((← requests.get)[0]?.any fun request =>
      request.«namespace» == "default" && request.fast_forward_id == "fast-forward-1" &&
        request.workflow_execution.any (fun execution =>
          execution.workflow_id == "workflow-1" && execution.run_id == "run-1"))
    "time-skipping Poll did not target the handle's exact result run"
  match ← handle.pollTimeSkipping cancellation " " with
  | .error (.invalidRequest .fastForwardId _) => pure ()
  | .error error => fail s!"invalid fast-forward ID returned {repr error}"
  | .ok _ => fail "invalid fast-forward ID reached transport"
  expect ((← requests.get).size == 1)
    "invalid time-skipping Poll reached transport"

def run : IO Unit := do
  testIdentityRefinement
  testPaginationAndCancellation
  testFullHistoryPagination
  testReverseHistoryPagination
  testContinueAsNew
  testLinkedRunsAndCycles
  testEmptyCompletedResult
  testStructuredFailure
  testTypedErrors
  testTypedQuery
  testPayloadCodecContracts
  testQueryValidationAndClientError
  testLifecycleRequests
  testCurrentChainLifecycleRequests
  testLifecycleValidationAndErrors
  testTimeSkippingPoll
  IO.println "Temporal Workflow handle tests passed"

end Temporal.Test.WorkflowHandle

def main : IO Unit :=
  Temporal.Test.WorkflowHandle.run
