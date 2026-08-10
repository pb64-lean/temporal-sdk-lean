import Temporal.Workflow.LocalActivity

namespace Temporal.Test.LocalActivity

open Temporal.Workflow

abbrev Event := Workflow.LocalActivity.Event
abbrev Error := Workflow.LocalActivity.Error
abbrev Request := Workflow.LocalActivity.Request
abbrev Completion := Workflow.LocalActivity.Completion
abbrev ExecutionResult := Workflow.LocalActivity.ActivityExecutionResult
abbrev Resolution := Workflow.LocalActivity.ActivityResolution
abbrev Payload := Workflow.LocalActivity.Payload
abbrev Payloads := Workflow.LocalActivity.Payloads
abbrev Failure := Workflow.LocalActivity.Failure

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
  | .ok _ => fail s!"{detail}: invalid completion was accepted"

private def timestamp (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Timestamp := {
  seconds
  nanos
}

private def duration (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Duration := {
  seconds
  nanos
}

private def resultPayload (value : String) : Payload :=
  Temporal.Payloads.stringPayload value

private def completed (result : Option Payload) : ExecutionResult := {
  status := some (.completed { result })
}

private def failed (failure : Option Failure) : ExecutionResult := {
  status := some (.failed { failure })
}

private def cancelled (failure : Option Failure) : ExecutionResult := {
  status := some (.cancelled { failure })
}

private def willCompleteAsync : ExecutionResult := {
  status := some (.will_complete_async {})
}

private def applicationFailure : Failure := {
  «message» := "retry"
  failure_info := some (.application_failure_info {
    «type» := "Retryable"
  })
}

private def timeoutFailure : Failure := {
  «message» := "timed out"
  failure_info := some (.timeout_failure_info {})
}

private def canceledFailure : Failure := {
  «message» := "canceled"
  failure_info := some (.canceled_failure_info {})
}

private def request : Request := {
  seq := 9
  activity_id := "activity-9"
  activity_type := "example.Type"
  attempt := 1
  original_schedule_time := some (timestamp 1_699_999_990 42)
  headers := (Std.HashMap.emptyWithCapacity 1).insert
    "trace" (resultPayload "header")
  arguments := #[resultPayload "input"]
  schedule_to_close_timeout := some (duration 30)
  start_to_close_timeout := some (duration 10)
  cancellation_type := .WAIT_CANCELLATION_COMPLETED
}

private def expectLocalActivityWrapper
    (failure : Failure) (detail rawDetail : String) : IO Unit := do
  expect (failure.«message» == detail)
    "Local Activity wrapper message changed"
  let some cause := failure.cause
    | fail "Local Activity wrapper omitted its raw cause"
  expect (cause.«message» == rawDetail)
    "Local Activity wrapper did not retain the raw failure"
  match failure.failure_info with
  | some (.activity_failure_info info) =>
      expect (info.scheduled_event_id == 0 && info.started_event_id == 0 &&
          info.activity_type.map (·.name) == some request.activity_type &&
          info.activity_id == request.activity_id &&
          info.retry_state == .RETRY_STATE_CANCEL_REQUESTED)
        "Local ActivityFailureInfo identity/retry fields changed"
  | _ => fail "Local Activity wrapper omitted ActivityFailureInfo"

private def markerData
    (attempt : UInt32 := 3)
    (completeTime : Option Workflow.LocalActivity.Timestamp :=
      some (timestamp 1_700_000_000 123_456_789))
    (backoff : Option Workflow.LocalActivity.Duration := none) :
    Workflow.LocalActivity.MarkerData := {
  seq := request.seq
  attempt
  activity_id := request.activity_id
  activity_type := request.activity_type
  complete_time := completeTime
  backoff
  original_schedule_time := request.original_schedule_time
}

private def completion
    (result : ExecutionResult)
    (data : Workflow.LocalActivity.MarkerData := markerData) : Completion := {
  data
  result
}

private def event
    (eventId : Int64) (eventType : History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def markerEvent
    (eventId workflowTaskCompletedEventId : Int64)
    (attributes : Workflow.LocalActivity.RecordMarkerAttributes) : Event := {
  event eventId Temporal.Proto.eventMarkerRecorded with
  attributes := some (.marker_recorded_event_attributes {
    marker_name := attributes.marker_name
    details := attributes.details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    header := attributes.header
    failure := attributes.failure
  })
}

private def rawMarkerPayload
    (eventId workflowTaskCompletedEventId : Int64)
    (dataPayload : Payload)
    (results : Option (Array Payload) := none)
    (failure : Option Failure := none)
    (header : Option _root_.temporal.api.common.v1.Header := none) : Event :=
  let data : Payloads := { payloads := #[dataPayload] }
  let details := (Std.HashMap.emptyWithCapacity 2).insert
    Workflow.LocalActivity.dataKey data
  let details := match results with
    | none => details
    | some values => details.insert Workflow.LocalActivity.resultKey {
        payloads := values
      }
  markerEvent eventId workflowTaskCompletedEventId {
    marker_name := Workflow.LocalActivity.markerName
    details
    failure
    header
  }

private def rawMarker
    (eventId workflowTaskCompletedEventId : Int64)
    (document : String)
    (results : Option (Array Payload) := none)
    (failure : Option Failure := none) : Event :=
  rawMarkerPayload eventId workflowTaskCompletedEventId
    (Temporal.Payloads.jsonPayload document) results failure

private def dataDocument
    (attributes : Workflow.LocalActivity.RecordMarkerAttributes) : IO String := do
  let some payloads := attributes.details.get? Workflow.LocalActivity.dataKey
    | fail "canonical marker omitted data detail"
  let some payload := payloads.payloads[0]?
    | fail "canonical marker data detail was empty"
  expect (Temporal.Payloads.pinnedMetadata payload
      Temporal.Payloads.jsonPlainEncoding)
    "canonical marker data encoding metadata changed"
  let some document := String.fromUTF8? payload.data
    | fail "canonical marker data was not UTF-8"
  pure document

private def durableGolden : String :=
  "{\"seq\":9,\"attempt\":3,\"activity_id\":\"activity-9\"," ++
    "\"activity_type\":\"example.Type\",\"complete_time\":{" ++
    "\"seconds\":1700000000,\"nanos\":123456789},\"backoff\":{" ++
    "\"seconds\":2,\"nanos\":345000000}," ++
    "\"original_schedule_time\":{" ++
    "\"seconds\":1699999990,\"nanos\":42}}"

private def defaultGolden : String :=
  "{\"seq\":0,\"attempt\":0,\"activity_id\":\"\"," ++
    "\"activity_type\":\"\",\"complete_time\":null,\"backoff\":null," ++
    "\"original_schedule_time\":null}"

private def canonicalSuccess : IO
    Workflow.LocalActivity.RecordMarkerAttributes :=
  getOk "canonical success marker" <|
    Workflow.LocalActivity.markerAttributes request
      (completion (completed (some (resultPayload "done"))))

private def testCanonicalEmission : IO Unit := do
  let success ← canonicalSuccess
  expect (success.marker_name == Workflow.LocalActivity.markerName)
    "success marker name changed"
  expect (success.header.isNone && success.failure.isNone)
    "success marker populated header or failure"
  expect (success.details.size == 2)
    "success marker did not contain exactly data and result"
  let some result := success.details.get? Workflow.LocalActivity.resultKey
    | fail "success marker omitted its result"
  expect (result.payloads.size == 1 &&
      result.payloads[0]!.data == (resultPayload "done").data)
    "success marker did not emit exactly one preserved Payload"

  let backoffCompletion := completion (failed (some applicationFailure))
    (markerData (backoff := some (duration 2 345_000_000)))
  let backoffAttributes ← getOk "canonical backoff marker" <|
    Workflow.LocalActivity.markerAttributes request backoffCompletion
  expect (durableGolden.toUTF8.size == 237)
    "independent durable SDK Core golden length changed"
  expect ((← dataDocument backoffAttributes) == durableGolden)
    "canonical marker bytes differ from the independent SDK Core golden"
  expect (backoffAttributes.details.size == 1 &&
      backoffAttributes.failure.map (·.«message») == some "retry")
    "failure/backoff marker changed result or Failure placement"
  let resolution ← getOk "canonical backoff resolution" <|
    backoffCompletion.toResolution
  match resolution.status with
  | some (.backoff value) =>
      expect (value.attempt == 4 &&
          value.backoff_duration.map (·.seconds) == some 2 &&
          value.original_schedule_time.map (·.seconds) == some 1_699_999_990)
        "DoBackoff did not advance attempt or retain duration/origin"
  | _ => fail "failed completion with backoff did not produce DoBackoff"

  let cancelCompletion := completion (cancelled (some canceledFailure))
  let cancelAttributes ← getOk "canonical cancellation marker" <|
    Workflow.LocalActivity.markerAttributes request cancelCompletion
  expect (cancelAttributes.failure.map (·.«message») == some "canceled" &&
      !cancelAttributes.details.contains Workflow.LocalActivity.resultKey)
    "cancellation marker changed Failure/result placement"
  let cancelResolution ← getOk "canonical cancellation resolution" <|
    cancelCompletion.toResolution
  match cancelResolution.status with
  | some (.cancelled value) =>
      let some failure := value.failure
        | fail "cancellation resolution lost its Failure"
      expectLocalActivityWrapper failure
        "Local Activity cancelled" "canceled"
  | _ => fail "cancellation did not remain a cancellation resolution"

  let timeoutCompletion := completion (failed (some timeoutFailure))
  let timeoutAttributes ← getOk "canonical timeout marker" <|
    Workflow.LocalActivity.markerAttributes request timeoutCompletion
  expect (timeoutAttributes.failure.map (·.«message») == some "timed out")
    "marker attributes did not retain the raw timeout Failure"
  let timeoutResolution ← getOk "canonical timeout resolution" <|
    timeoutCompletion.toResolution
  match timeoutResolution.status with
  | some (.failed value) =>
      let some failure := value.failure
        | fail "timeout resolution lost its Failure"
      expectLocalActivityWrapper failure
        "Local Activity timed out" "timed out"
  | _ => fail "timeout did not remain a failed resolution"

private def testEscapedEmission : IO Unit := do
  let escapedId :=
    "quote\"\\line\n" ++ String.singleton (Char.ofNat 0) ++ "\t☃"
  let escapedRequest := { request with activity_id := escapedId }
  let escapedData := { markerData with activity_id := escapedId }
  let attributes ← getOk "escaped identity marker" <|
    Workflow.LocalActivity.markerAttributes escapedRequest
      (completion (completed (some {})) escapedData)
  let expected :=
    "{\"seq\":9,\"attempt\":3," ++
      "\"activity_id\":\"quote\\\"\\\\line\\n\\u0000\\t☃\"," ++
      "\"activity_type\":\"example.Type\",\"complete_time\":{" ++
      "\"seconds\":1700000000,\"nanos\":123456789}," ++
      "\"backoff\":null,\"original_schedule_time\":{" ++
      "\"seconds\":1699999990,\"nanos\":42}}"
  expect ((← dataDocument attributes) == expected)
    "Core-compatible string escaping or raw UTF-8 changed"

private def testReplayProjection : IO Unit := do
  let attributes ← canonicalSuccess
  let unrelated : Workflow.LocalActivity.RecordMarkerAttributes := {
    marker_name := "SideEffect"
  }
  let indexed ← getOk "index canonical success" <|
    Workflow.LocalActivity.index 4 #[
      event 4 Temporal.Proto.eventWorkflowTaskCompleted,
      markerEvent 5 4 unrelated,
      markerEvent 6 4 attributes
    ]
  expect (indexed.size == 1 && indexed[0]!.eventId == 6)
    "index did not isolate the Core marker family"
  let resolution ← getOk "match canonical success" <|
    indexed[0]!.completionFor request
  match resolution.status with
  | some (.completed value) =>
      expect (value.result.map (·.data) == some (resultPayload "done").data)
        "success result changed during replay"
  | _ => fail "success marker did not produce a completed resolution"

  let first := resultPayload "ignored-first"
  let last := resultPayload "selected-last"
  let lastWins ← getOk "last result projection" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4
      ((← dataDocument attributes)) (some #[first, last])]
  let lastResolution ← getOk "last result resolution" <|
    lastWins[0]!.completionFor request
  match lastResolution.status with
  | some (.completed value) =>
      expect (value.result.map (·.data) == some last.data)
        "Core projection did not pop the last result Payload"
  | _ => fail "last result projection was not successful"

  for results in #[none, some #[]] do
    let empty ← getOk "absent/empty success projection" <|
      Workflow.LocalActivity.index 4 #[rawMarker 5 4
        ((← dataDocument attributes)) results]
    let emptyResolution ← getOk "default Payload resolution" <|
      empty[0]!.completionFor request
    match emptyResolution.status with
    | some (.completed value) =>
        let some payload := value.result
          | fail "absent success did not materialize a Payload"
        expect (payload.data.isEmpty && payload.metadata.isEmpty)
          "absent success did not materialize the default empty Payload"
    | _ => fail "absent success did not produce a completed resolution"

private def testFailureProjection : IO Unit := do
  let document :=
    "{\"seq\":9,\"attempt\":3,\"activity_id\":\"activity-9\"," ++
      "\"activity_type\":\"example.Type\"}"
  let failureWins ← getOk "failure precedence" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4 document
      (some #[resultPayload "ignored"]) (some applicationFailure)]
  let failedResolution ← getOk "failed resolution" <|
    failureWins[0]!.completionFor request
  match failedResolution.status with
  | some (.failed value) =>
      expect (value.failure.map (·.«message») == some "retry")
        "failure precedence lost the top-level Failure"
  | _ => fail "top-level application Failure did not win over result"

  let timedOut ← getOk "timeout projection" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4 document
      none (some timeoutFailure)]
  let timeoutResolution ← getOk "timeout resolution" <|
    timedOut[0]!.completionFor request
  match timeoutResolution.status with
  | some (.failed value) =>
      let some failure := value.failure
        | fail "timeout resolution lost its Failure"
      expectLocalActivityWrapper failure
        "Local Activity timed out" "timed out"
  | _ => fail "timeout was not projected as failed"

  let wrappers := #[
    canceledFailure,
    ({
      «message» := "activity canceled"
      cause := some canceledFailure
    } : Failure)
  ]
  for wrapper in wrappers do
    let canceled ← getOk "cancellation projection" <|
      Workflow.LocalActivity.index 4 #[rawMarker 5 4 document
        none (some wrapper)]
    let canceledResolution ← getOk "cancellation resolution" <|
      canceled[0]!.completionFor request
    match canceledResolution.status with
    | some (.cancelled value) =>
        let some failure := value.failure
          | fail "cancellation resolution lost its Failure"
        match wrapper.failure_info with
        | some (.canceled_failure_info _) =>
            expectLocalActivityWrapper failure
              "Local Activity cancelled" "canceled"
        | _ =>
            expect (failure.«message» == wrapper.«message»)
              "direct-cause cancellation wrapper was not preserved"
    | _ => fail "top-level/direct-cause cancellation was not recognized"

  let alreadyWrappedCancellation : Failure := {
    «message» := "already canceled wrapper"
    cause := some canceledFailure
    failure_info := some (.activity_failure_info {
      scheduled_event_id := 11
      started_event_id := 12
      activity_type := some { name := request.activity_type }
      activity_id := request.activity_id
      retry_state := .RETRY_STATE_CANCEL_REQUESTED
    })
  }
  let wrappedCancellation ← getOk "already wrapped cancellation" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4 document
      none (some alreadyWrappedCancellation)]
  let wrappedCancellationResolution ← getOk
      "already wrapped cancellation resolution" <|
    wrappedCancellation[0]!.completionFor request
  match wrappedCancellationResolution.status with
  | some (.cancelled value) =>
      let some failure := value.failure
        | fail "already wrapped cancellation lost its Failure"
      expect (failure.«message» == "already canceled wrapper" &&
          failure.cause.map (·.«message») == some "canceled")
        "ActivityFailure cancellation was double-wrapped"
  | _ => fail "already wrapped cancellation changed resolution kind"

  let alreadyWrappedTimeout : Failure := {
    «message» := "already timeout wrapper"
    cause := some timeoutFailure
    failure_info := some (.activity_failure_info {
      scheduled_event_id := 21
      started_event_id := 22
      activity_type := some { name := request.activity_type }
      activity_id := request.activity_id
      retry_state := .RETRY_STATE_TIMEOUT
    })
  }
  let wrappedTimeout ← getOk "already wrapped timeout" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4 document
      none (some alreadyWrappedTimeout)]
  let wrappedTimeoutResolution ← getOk "already wrapped timeout resolution" <|
    wrappedTimeout[0]!.completionFor request
  match wrappedTimeoutResolution.status with
  | some (.failed value) =>
      let some failure := value.failure
        | fail "already wrapped timeout lost its Failure"
      expect (failure.«message» == "already timeout wrapper" &&
          failure.cause.map (·.«message») == some "timed out")
        "ActivityFailure timeout was double-wrapped"
  | _ => fail "already wrapped timeout changed resolution kind"

private def testTolerantCoreProjection : IO Unit := do
  expect (defaultGolden.toUTF8.size == 123)
    "independent default SDK Core golden length changed"
  let defaultRequest : Request := {
    seq := 0
    activity_id := ""
    activity_type := ""
  }
  let defaultIndexed ← getOk "default SDK Core golden" <|
    Workflow.LocalActivity.index 4 #[rawMarker 5 4 defaultGolden]
  let defaultResolution ← getOk "default SDK Core resolution" <|
    defaultIndexed[0]!.completionFor defaultRequest
  match defaultResolution.status with
  | some (.completed value) =>
      expect (value.result.map (·.data.isEmpty) == some true)
        "default golden did not materialize the empty Payload"
  | _ => fail "default golden was not successful"

  let extended :=
    "{\"seq\":9,\"attempt\":3,\"activity_id\":\"activity-9\"," ++
      "\"activity_type\":\"example.Type\",\"complete_time\":{" ++
      "\"seconds\":253402300800,\"nanos\":-1,\"future\":true}," ++
      "\"backoff\":{\"seconds\":-1,\"nanos\":1,\"future\":0}," ++
      "\"original_schedule_time\":{\"seconds\":253402300800," ++
      "\"nanos\":0}," ++
      "\"future_field\":{\"value\":1}}"
  let firstData := Temporal.Payloads.jsonPayload extended
  let compatibleAttributes : Workflow.LocalActivity.RecordMarkerAttributes := {
    marker_name := Workflow.LocalActivity.markerName
    details := (Std.HashMap.emptyWithCapacity 3)
      |>.insert Workflow.LocalActivity.dataKey {
        payloads := #[firstData, { data := "not-json".toUTF8 }]
      }
      |>.insert Workflow.LocalActivity.resultKey {
        payloads := #[resultPayload "selected"]
      }
      |>.insert "future-core-detail" { payloads := #[] }
    header := some {
      fields := (Std.HashMap.emptyWithCapacity 1).insert
        "future" (resultPayload "header")
    }
  }
  let compatible ← getOk "unknown and semantically loose Core data" <|
    Workflow.LocalActivity.index 4 #[markerEvent 5 4 compatibleAttributes]
  expect (compatible[0]!.data.complete_time.map (·.nanos) == some (-1) &&
      compatible[0]!.data.backoff.map (·.seconds) == some (-1) &&
      compatible[0]!.data.original_schedule_time.map (·.seconds) ==
        some 253_402_300_800)
    "replay imposed canonical timestamp/backoff validation"
  let compatibleResolution ← getOk "loose backoff projection" <|
    compatible[0]!.completionFor request
  match compatibleResolution.status with
  | some (.backoff value) =>
      expect (value.attempt == 4 &&
          value.original_schedule_time.isNone &&
          value.backoff_duration.map (·.seconds) == some (-1))
        "Core backoff projection changed attempt, origin, or duration"
  | _ => fail "historical backoff did not take projection precedence"

  let baseBody :=
    "{\"seq\":9,\"attempt\":3,\"activity_id\":\"activity-9\"," ++
      "\"activity_type\":\"example.Type\",\"future\":\""
  let largeBody := baseBody.toUTF8 ++
    ByteArray.mk (Array.replicate (5 * 1024 * 1024) (0x78 : UInt8)) ++
    "\"}".toUTF8
  let metadataVariants : Array (Std.HashMap String ByteArray) := #[
    {},
    (Std.HashMap.emptyWithCapacity 2)
      |>.insert "encoding" "binary/plain".toUTF8
      |>.insert "future-codec" "metadata".toUTF8
  ]
  for metadata in metadataVariants do
    let oversized ← getOk "metadata/size-independent Core projection" <|
      Workflow.LocalActivity.index 4 #[rawMarkerPayload 5 4 {
        metadata
        data := largeBody
      }]
    expect (oversized.size == 1 && oversized[0]!.data.seq == 9)
      "marker metadata or a five-MiB size gate affected Core replay"

private def testMalformedMarkers : IO Unit := do
  expectError
    (Workflow.LocalActivity.index 4 #[
      event 5 Temporal.Proto.eventMarkerRecorded
    ])
    (.missingAttributes 5)
    "missing marker attributes"

  let canonical ← canonicalSuccess
  expectError
    (Workflow.LocalActivity.index 9 #[markerEvent 5 4 canonical])
    (.wrongWorkflowTaskCompletion 5 9 4)
    "wrong Workflow Task completion"

  let noData : Workflow.LocalActivity.RecordMarkerAttributes := {
    marker_name := Workflow.LocalActivity.markerName
    details := (Std.HashMap.emptyWithCapacity 1).insert
      Workflow.LocalActivity.resultKey { payloads := #[resultPayload "x"] }
  }
  expectError
    (Workflow.LocalActivity.index 4 #[markerEvent 5 4 noData])
    (.malformedData 5)
    "missing data detail"

  let malformedDocuments := #[
    "not-json",
    "{}",
    "{\"seq\":4294967296,\"attempt\":1,\"activity_id\":\"x\"," ++
      "\"activity_type\":\"T\"}",
    "{\"seq\":9,\"attempt\":1.0,\"activity_id\":\"x\"," ++
      "\"activity_type\":\"T\"}",
    "{\"seq\":9,\"seq\":8,\"attempt\":1," ++
      "\"activity_id\":\"x\",\"activity_type\":\"T\"}",
    "{\"seq\":9,\"attempt\":1,\"activity_id\":\"x\"," ++
      "\"activity_type\":\"T\",\"complete_time\":{\"seconds\":0}}"
  ]
  for (document, caseIndex) in malformedDocuments.zipIdx do
    expectError
      (Workflow.LocalActivity.index 4 #[rawMarker 5 4 document])
      (.malformedData 5)
      s!"malformed metadata case {caseIndex}"

  let some canonicalData := canonical.details.get?
      Workflow.LocalActivity.dataKey
    | fail "malformed setup omitted data"
  let firstMalformed : Workflow.LocalActivity.RecordMarkerAttributes := {
    marker_name := Workflow.LocalActivity.markerName
    details := (Std.HashMap.emptyWithCapacity 1).insert
      Workflow.LocalActivity.dataKey {
        payloads := #[{ data := "bad".toUTF8 }, canonicalData.payloads[0]!]
      }
  }
  expectError
    (Workflow.LocalActivity.index 4 #[markerEvent 5 4 firstMalformed])
    (.malformedData 5)
    "data projection did not use the first payload"

private def testCompletionMismatches : IO Unit := do
  let attributes ← canonicalSuccess
  let indexed ← getOk "mismatch setup" <|
    Workflow.LocalActivity.index 4 #[markerEvent 5 4 attributes]
  let recorded := indexed[0]!
  expectError
    (recorded.completionFor { request with seq := 8 })
    (.sequenceMismatch 5 8 9)
    "sequence mismatch"
  expectError
    (recorded.completionFor { request with activity_id := "other" })
    (.activityIdMismatch 5 "other" "activity-9")
    "activity ID mismatch"
  expectError
    (recorded.completionFor { request with activity_type := "Other" })
    (.activityTypeMismatch 5 "Other" "example.Type")
    "activity type mismatch"
  let legacy ← getOk "legacy identity compatibility" <|
    recorded.completionFor {
      request with activity_id := "legacy-id", activity_type := "LegacyType"
    } false
  match legacy.status with
  | some (.completed _) => pure ()
  | _ => fail "sequence-only legacy marker compatibility changed resolution"

private def testEmissionStrictness : IO Unit := do
  let valid := completion (completed (some {}))
  expectError
    (Workflow.LocalActivity.markerAttributes { request with seq := 0 }
      { valid with data := { valid.data with seq := 0 } })
    .nonPositiveSequence
    "zero sequence"
  expectError
    (Workflow.LocalActivity.markerAttributes { request with attempt := 0 } valid)
    .nonPositiveRequestAttempt
    "zero request attempt"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with attempt := 0 } })
    .nonPositiveCompletionAttempt
    "zero completion attempt"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with seq := 10 } })
    (.emissionSequenceMismatch 9 10)
    "emission sequence identity"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with activity_id := "other" } })
    (.emissionActivityIdMismatch "activity-9" "other")
    "emission activity ID identity"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with activity_type := "Other" } })
    (.emissionActivityTypeMismatch "example.Type" "Other")
    "emission activity type identity"
  expectError
    (Workflow.LocalActivity.markerAttributes
      { request with original_schedule_time := none }
      { valid with data := { valid.data with original_schedule_time := none } })
    .missingOriginalScheduleTime
    "unassigned original schedule time"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with
        original_schedule_time := some (timestamp 1_699_999_991 42)
      } })
    .originalScheduleTimeMismatch
    "changed original schedule time"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with
        complete_time := some (timestamp 253_402_300_800)
      } })
    .invalidCompleteTime
    "invalid completion timestamp"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with
        original_schedule_time := some (timestamp 1_699_999_990 (-1))
      } })
    .originalScheduleTimeMismatch
    "mismatched invalid original timestamp"
  let invalidOriginRequest := { request with
    original_schedule_time := some (timestamp 1_699_999_990 (-1))
  }
  expectError
    (Workflow.LocalActivity.markerAttributes invalidOriginRequest
      { valid with data := { valid.data with
        original_schedule_time := invalidOriginRequest.original_schedule_time
      } })
    .invalidOriginalScheduleTime
    "invalid original timestamp"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      { valid with data := { valid.data with
        backoff := some (duration (-1) (-1))
      } })
    .invalidBackoff
    "invalid backoff duration"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (completed none)))
    .missingSuccessResult
    "success without Payload"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (failed none)))
    .missingFailure
    "failure without Failure"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (cancelled none)))
    .missingFailure
    "cancellation without Failure"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (cancelled (some applicationFailure))))
    .cancellationFailureMissingCanceledInfo
    "cancellation without canceled failure info"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion {}))
    .missingExecutionStatus
    "missing execution status"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion willCompleteAsync))
    .willCompleteAsync
    "will-complete-async Local Activity"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (completed (some {}))
        (markerData (backoff := some (duration 1)))))
    .backoffWithoutFailure
    "success with backoff"
  expectError
    (Workflow.LocalActivity.markerAttributes request
      (completion (cancelled (some canceledFailure))
        (markerData (backoff := some (duration 1)))))
    .backoffWithoutFailure
    "cancellation with backoff"

def main : IO Unit := do
  testCanonicalEmission
  testEscapedEmission
  testReplayProjection
  testFailureProjection
  testTolerantCoreProjection
  testMalformedMarkers
  testCompletionMismatches
  testEmissionStrictness
  IO.println "Local Activity marker tests passed"

end Temporal.Test.LocalActivity

def main : IO Unit := Temporal.Test.LocalActivity.main
