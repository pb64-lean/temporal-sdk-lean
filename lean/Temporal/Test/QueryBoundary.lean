import Temporal.Workflow.QueryBoundary

namespace Temporal.Test.QueryBoundary

open Temporal.Workflow
open Temporal.Workflow.QueryBoundary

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
  | .ok _ => fail s!"{detail}: invalid query boundary was accepted"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def payloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := bytes #[value] }]
}

private def wireQuery
    (name : String) (argument : Option UInt8 := none)
    (header : Option UInt8 := none) : WireQuery := {
  query_type := name
  query_args := argument.map payloads
  header := header.map fun value => {
    fields := Std.HashMap.ofList [("trace", { data := bytes #[value] })]
  }
}

private def queryAt
    (delivery : Delivery) (index : Nat) : IO Activation.WorkflowQuery := do
  let some job := delivery.jobs[index]?
    | fail s!"query job {index} was missing"
  expect job.sourceEventId.isNone
    s!"query job {index} claimed a History source event"
  match job.variant with
  | .queryWorkflow query => pure query
  | _ => fail s!"job {index} was not a query"

private def firstPayloadData
    (value : Option Activation.Payloads) : Option ByteArray :=
  value.bind fun payloads => payloads.payloads[0]?.map (·.data)

private def queryHeaderData
    (query : Activation.WorkflowQuery) (key : String) : Option ByteArray :=
  query.headers.bind fun header => header.fields.get? key |>.map (·.data)

private def testLegacyExtractionAndCompletion : IO Unit := do
  let delivery ← getOk "legacy query extraction failed" <| extract {
    query := some (wireQuery "current-state" (some 0x11) (some 0x12))
  }
  expect delivery.legacy "legacy query was not marked legacy"
  expect (delivery.jobs.size == 1 &&
      delivery.queryIds == #[.legacy])
    "legacy query did not produce exactly one legacy activation job"
  let query ← queryAt delivery 0
  expect (query.id == .legacy && query.name == "current-state")
    "legacy query identity changed"
  expect (firstPayloadData query.arguments == some (bytes #[0x11]))
    "legacy query arguments changed"
  expect (queryHeaderData query "trace" == some (bytes #[0x12]))
    "legacy query headers changed"

  let completion : Activation.SuccessfulCompletion Unit := {
    queryResults := #[{
      id := .legacy
      outcome := .answered (payloads 0x21)
    }]
  }
  let encoded ← getOk "legacy query completion failed"
    (encodeCompletion delivery completion)
  expect encoded.queryResults.isEmpty
    "legacy query leaked into the Workflow Task query-result map"
  let some result := encoded.legacyResult
    | fail "legacy query result was not retained for its response RPC"
  expect (result.result_type == Temporal.Proto.queryResultTypeAnswered &&
      result.failure.isNone)
    "legacy success used the wrong wire result variant"
  expect (firstPayloadData result.answer == some (bytes #[0x21]))
    "legacy result payload changed"

private def unorderedQueries : Std.HashMap String WireQuery :=
  (((Std.HashMap.emptyWithCapacity 3).insert "z-request"
      (wireQuery "zeta"))
    |>.insert "a-request" (wireQuery "alpha" (some 0x31) (some 0x32)))
    |>.insert "m-request" (wireQuery "middle")

private def testKeyedExtractionOrder : IO Unit := do
  let delivery ← getOk "keyed query extraction failed" <| extract {
    queries := unorderedQueries
  }
  expect (!delivery.legacy) "keyed queries were marked legacy"
  expect (delivery.queryIds == #[
      .request "a-request",
      .request "m-request",
      .request "z-request"
    ]) "query map did not become lexicographically ordered jobs"
  expect (delivery.jobs.size == 3)
    "keyed query extraction changed the query count"
  let first ← queryAt delivery 0
  let second ← queryAt delivery 1
  let third ← queryAt delivery 2
  expect (first.id == .request "a-request" && first.name == "alpha")
    "first keyed query was not the lexicographic minimum"
  expect (second.id == .request "m-request" && second.name == "middle")
    "middle keyed query was reordered"
  expect (third.id == .request "z-request" && third.name == "zeta")
    "last keyed query was not the lexicographic maximum"
  expect (firstPayloadData first.arguments == some (bytes #[0x31]) &&
      queryHeaderData first "trace" == some (bytes #[0x32]))
    "keyed query arguments or headers changed"

private def testMalformedPollFields : IO Unit := do
  expectError
    (extract { query := some (wireQuery "   ") })
    (.invalidQueryType .legacy "   ")
    "blank legacy query type"
  expectError
    (extract {
      queries := Std.HashMap.ofList [
        ("request-1", wireQuery "\t")
      ]
    })
    (.invalidQueryType (.request "request-1") "\t")
    "blank keyed query type"
  expectError
    (extract {
      queries := Std.HashMap.ofList [("", wireQuery "state")]
    })
    (.invalidRequestId "")
    "blank query request ID"
  expectError
    (extract {
      query := some (wireQuery "legacy")
      queries := Std.HashMap.ofList [
        ("request-1", wireQuery "keyed")
      ]
    })
    .conflictingQueryForms
    "legacy and keyed query forms together"
  let protocolOnly ← getOk "protocol-only query extraction failed" <| extract {
    messages := #[{ id := "update-1" }, { id := "update-2" }]
  }
  expect (protocolOnly.jobs.isEmpty && protocolOnly.queryIds.isEmpty)
    "query boundary consumed protocol messages owned by the Update boundary"

private def failure : Activation.Failure := {
  «message» := "query failed"
  source := "lean-sdk"
  stack_trace := "handler:42"
  cause := some { «message» := "inner failure" }
  failure_info := some (.application_failure_info {
    «type» := "QueryHandlerError"
    non_retryable := true
    details := some (payloads 0x41)
  })
}

private def keyedDelivery : IO Delivery :=
  getOk "two-query extraction failed" <| extract {
    queries := Std.HashMap.ofList [
      ("b-request", wireQuery "beta"),
      ("a-request", wireQuery "alpha")
    ]
  }

private def testLosslessKeyedResults : IO Unit := do
  let delivery ← keyedDelivery
  let completion : Activation.SuccessfulCompletion Nat := {
    commands := #[7]
    queryResults := #[
      {
        id := .request "b-request"
        outcome := .answered (payloads 0x51)
      },
      {
        id := .request "a-request"
        outcome := .failed failure
      }
    ]
  }
  let encoded ← getOk "valid keyed query completion failed"
    (encodeCompletion delivery completion)
  expect encoded.legacyResult.isNone
    "keyed results produced a legacy response"
  expect (encoded.queryResults.size == 2)
    "keyed result map changed size"

  let some answered := encoded.queryResults.get? "b-request"
    | fail "answered keyed query was absent"
  expect (answered.result_type == Temporal.Proto.queryResultTypeAnswered &&
      answered.failure.isNone)
    "answered keyed query used the wrong wire result variant"
  expect (firstPayloadData answered.answer == some (bytes #[0x51]))
    "answered keyed query payload changed"

  let some failed := encoded.queryResults.get? "a-request"
    | fail "failed keyed query was absent"
  expect (failed.result_type == Temporal.Proto.queryResultTypeFailed &&
      failed.answer.isNone &&
      failed.error_message == "query failed")
    "failed keyed query populated incompatible wire fields"
  let some returnedFailure := failed.failure
    | fail "failed keyed query discarded its structured Failure"
  expect (returnedFailure.«message» == "query failed" &&
      returnedFailure.source == "lean-sdk" &&
      returnedFailure.stack_trace == "handler:42")
    "failed keyed query changed top-level Failure fields"
  expect (returnedFailure.cause.map (·.«message») == some "inner failure")
    "failed keyed query discarded its Failure cause"
  let some (.application_failure_info info) := returnedFailure.failure_info
    | fail "failed keyed query discarded ApplicationFailureInfo"
  expect (info.«type» == "QueryHandlerError" && info.non_retryable)
    "failed keyed query changed ApplicationFailureInfo"
  expect (firstPayloadData info.details == some (bytes #[0x41]))
    "failed keyed query discarded structured failure details"

private def testFailureCompatibilityMessage : IO Unit := do
  let delivery ← getOk "legacy query extraction for failure bound failed" <|
    extract { query := some (wireQuery "state") }
  let oversized := String.ofList (List.replicate
    (Temporal.Payloads.maximumFailureBytes + 128) 'x')
  let structured : Activation.Failure := {
    «message» := oversized
    failure_info := some (.application_failure_info {
      «type» := "OversizedQueryFailure"
      non_retryable := true
    })
  }
  let encoded ← getOk "oversized query failure encoding failed" <|
    encodeCompletion delivery ({
      queryResults := #[{
        id := .legacy
        outcome := .failed structured
      }]
    } : Activation.SuccessfulCompletion Unit)
  let some result := encoded.legacyResult
    | fail "oversized legacy query failure result was omitted"
  expect (!result.error_message.isEmpty &&
      result.error_message.toUTF8.size <=
        Temporal.Payloads.maximumFailureBytes)
    "query failure compatibility message escaped its bound"
  expect (result.error_message.endsWith "… [failure detail truncated]")
    "query failure compatibility message lost its truncation marker"
  let some retained := result.failure
    | fail "bounded query failure dropped its structured Failure"
  expect (retained.«message» == oversized)
    "bounding the compatibility message rewrote the Failure message"
  let some (.application_failure_info retainedInfo) := retained.failure_info
    | fail "bounded query failure dropped its ApplicationFailureInfo"
  expect (retainedInfo.«type» == "OversizedQueryFailure" &&
      retainedInfo.non_retryable)
    "bounding the compatibility message rewrote the structured Failure"

  let encoded ← getOk "empty query failure encoding failed" <|
    encodeCompletion delivery ({
      queryResults := #[{
        id := .legacy
        outcome := .failed {}
      }]
    } : Activation.SuccessfulCompletion Unit)
  let some result := encoded.legacyResult
    | fail "empty legacy query failure result was omitted"
  expect (!result.error_message.isEmpty)
    "empty structured query failure produced an empty compatibility message"

private def completion
    (results : Array Activation.QueryResult) :
    Activation.SuccessfulCompletion Unit := {
  queryResults := results
}

private def answered
    (id : Activation.QueryId) : Activation.QueryResult := {
  id
  outcome := .answered {}
}

private def testExactCompletionCorrelation : IO Unit := do
  let delivery ← keyedDelivery
  expectError
    (encodeCompletion delivery <| completion #[
      answered (.request "a-request")
    ])
    (.missingResult (.request "b-request"))
    "missing query result"
  expectError
    (encodeCompletion delivery <| completion #[
      answered (.request "a-request"),
      answered (.request "a-request")
    ])
    (.duplicateResult (.request "a-request"))
    "duplicate query result"
  expectError
    (encodeCompletion delivery <| completion #[
      answered (.request "a-request"),
      answered (.request "b-request"),
      answered (.request "other-request")
    ])
    (.unsolicitedResult (.request "other-request"))
    "unsolicited query result"
  expectError
    (encodeCompletion delivery <| completion #[
      answered .legacy,
      answered (.request "a-request")
    ])
    (.unsolicitedResult .legacy)
    "legacy result on a keyed delivery"

  let legacy ← getOk "legacy extraction for correlation failed" <| extract {
    query := some (wireQuery "state")
  }
  expectError
    (encodeCompletion legacy (completion #[]))
    (.missingResult .legacy)
    "missing legacy result"
  expectError
    (encodeCompletion legacy <| completion #[
      answered .legacy,
      answered .legacy
    ])
    (.duplicateResult .legacy)
    "duplicate legacy result"
  expectError
    (encodeCompletion legacy <| completion #[
      answered (.request "request-1")
    ])
    (.unsolicitedResult (.request "request-1"))
    "keyed result on a legacy delivery"

  let empty ← getOk "empty query extraction failed" (extract {})
  let encoded ← getOk "empty query completion failed"
    (encodeCompletion empty (completion #[]))
  expect (encoded.queryResults.isEmpty && encoded.legacyResult.isNone)
    "empty query boundary invented a result"
  expectError
    (encodeCompletion empty <| completion #[
      answered (.request "request-1")
    ])
    (.unsolicitedResult (.request "request-1"))
    "query result on an empty delivery"

def main : IO Unit := do
  testLegacyExtractionAndCompletion
  testKeyedExtractionOrder
  testMalformedPollFields
  testLosslessKeyedResults
  testFailureCompatibilityMessage
  testExactCompletionCorrelation
  IO.println "Temporal Workflow query boundary tests passed"

end Temporal.Test.QueryBoundary

def main : IO Unit :=
  Temporal.Test.QueryBoundary.main
