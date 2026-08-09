import Temporal.Identifiers
import Temporal.Payloads
import Temporal.Proto.WorkerWire
import Temporal.Workflow.Activation

/-!
# Workflow query activation and completion boundary

Queries are ancillary work carried by a polled Workflow Task rather than
History Events.  This module converts only those poll fields into activation
jobs and validates their successful frontend completion.  History-derived
jobs, including signals, remain the responsibility of `EventJobs`; callers
append the query jobs returned here after constructing those event jobs.

Legacy queries use a separate response RPC and have no server request ID.
Consequently their encoded result is kept separate from the keyed result map
used by `RespondWorkflowTaskCompleted`.  A poll containing both query forms is
rejected because the legacy result cannot be safely correlated in that map.
-/

namespace Temporal.Workflow.QueryBoundary

abbrev PollResponse :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse
abbrev WireQuery := _root_.temporal.api.query.v1.WorkflowQuery
abbrev WireQueryResult := _root_.temporal.api.query.v1.WorkflowQueryResult
abbrev WireQueryResultMap := Std.HashMap String WireQueryResult

/-- The ancillary query work delivered with one poll response. -/
structure Delivery where
  private mk ::
  jobs : Array Activation.Job
  queryIds : Array Activation.QueryId
  /-- True exactly when `queryIds` contains the sole legacy query. -/
  legacy : Bool

/--
Validated wire results.  Exactly one of `legacyResult` and a nonempty
`queryResults` map can be present.  The former is for the legacy response RPC;
the latter can be copied directly into Workflow Task completion.
-/
structure EncodedResults where
  private mk ::
  queryResults : WireQueryResultMap
  legacyResult : Option WireQueryResult

inductive Error where
  | unsupportedProtocolMessages (count : Nat)
  | conflictingQueryForms
  | invalidRequestId (requestId : String)
  | invalidQueryType (id : Activation.QueryId) (queryType : String)
  | duplicateResult (id : Activation.QueryId)
  | unsolicitedResult (id : Activation.QueryId)
  | missingResult (id : Activation.QueryId)
deriving BEq, DecidableEq, Repr

private def sortedQueries
    (queries : Std.HashMap String WireQuery) : Array (String × WireQuery) :=
  (queries.toArray.toList.mergeSort fun left right =>
    compare left.1 right.1 == Ordering.lt).toArray

private def queryJob
    (id : Activation.QueryId) (query : WireQuery) : Except Error Activation.Job := do
  unless Temporal.Identifiers.isSafeNonBlank query.query_type do
    throw (.invalidQueryType id query.query_type)
  pure {
    sourceEventId := none
    variant := .queryWorkflow {
      id
      name := query.query_type
      arguments := query.query_args
      headers := query.header
    }
  }

/--
Extract query work from one poll response.  Keyed queries are sorted by their
opaque request ID before jobs are produced, independent of `HashMap` layout.
Nonempty protocol messages are rejected explicitly until Update handling is
implemented.
-/
def extract (task : PollResponse) : Except Error Delivery := do
  unless task.messages.isEmpty do
    throw (.unsupportedProtocolMessages task.messages.size)
  match task.query with
  | some legacyQuery =>
      unless task.queries.isEmpty do
        throw .conflictingQueryForms
      let job ← queryJob .legacy legacyQuery
      pure {
        jobs := #[job]
        queryIds := #[.legacy]
        legacy := true
      }
  | none =>
      let mut jobs : Array Activation.Job := #[]
      let mut queryIds : Array Activation.QueryId := #[]
      for (requestId, query) in sortedQueries task.queries do
        unless Temporal.Identifiers.isSafeNonBlank requestId do
          throw (.invalidRequestId requestId)
        let id := Activation.QueryId.request requestId
        let job ← queryJob id query
        jobs := jobs.push job
        queryIds := queryIds.push id
      pure { jobs, queryIds, legacy := false }

private def containsId
    (ids : Array Activation.QueryId) (id : Activation.QueryId) : Bool :=
  ids.any (· == id)

private def queryResultTypeAnswered : Int32 := 1

private def queryResultTypeFailed : Int32 := 2

private def failedQueryMessage (failure : Activation.Failure) : String :=
  let detail := Temporal.Payloads.boundedFailureDetail failure.«message»
  if detail.isEmpty then "Workflow query failed" else detail

private def encodeOutcome : Activation.QueryOutcome → WireQueryResult
  | .answered result => {
      result_type := queryResultTypeAnswered
      answer := result
    }
  | .failed failure => {
      result_type := queryResultTypeFailed
      -- Temporal still validates this compatibility field even when the
      -- structured Failure arm is present. Keep the complete Failure while
      -- bounding the duplicated plain-text diagnostic.
      error_message := failedQueryMessage failure
      failure := some failure
    }

/--
Validate and encode the query portion of a successful frontend completion.
Every delivered query must have exactly one result, and every returned result
must name a query from this exact delivery.
-/
def encodeCompletion
    (delivery : Delivery)
    (completion : Activation.SuccessfulCompletion Command) :
    Except Error EncodedResults := do
  let mut seen : Array Activation.QueryId := #[]
  let mut queryResults : WireQueryResultMap := {}
  let mut legacyResult : Option WireQueryResult := none
  for result in completion.queryResults do
    if containsId seen result.id then
      throw (.duplicateResult result.id)
    unless containsId delivery.queryIds result.id do
      throw (.unsolicitedResult result.id)
    let encoded := encodeOutcome result.outcome
    match result.id with
    | .legacy => legacyResult := some encoded
    | .request requestId =>
        queryResults := queryResults.insert requestId encoded
    seen := seen.push result.id
  for id in delivery.queryIds do
    unless containsId seen id do
      throw (.missingResult id)
  pure { queryResults, legacyResult }

end Temporal.Workflow.QueryBoundary
