module

public import Coresdk.ActivityResult.activity_result
public import Coresdk.ExternalData.external_data
public import Coresdk.WorkflowCommands.workflow_commands
public import Temporal.Json
public import Temporal.Payloads
public import Temporal.Workflow.History

public section

/-!
# Core-compatible Local Activity markers

Local Activity requests and results use the canonical SDK Core bridge types.
This module only adds the durable `core_local_activity` marker projection and
the deterministic checks that join replayed markers to recreated requests.

SDK Core stores marker metadata as JSON even though the metadata has a protobuf
schema.  The compatibility codec below is intentionally isolated to that one
durable history representation; it is not a second Local Activity domain model.
-/

namespace Temporal.Workflow.LocalActivity

abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev Failure := _root_.temporal.api.failure.v1.Failure
abbrev Timestamp := _root_.google.protobuf.Timestamp
abbrev Duration := _root_.google.protobuf.Duration
abbrev MarkerData := _root_.coresdk.external_data.LocalActivityMarkerData
abbrev Request := _root_.coresdk.workflow_commands.ScheduleLocalActivity
abbrev CancellationType :=
  _root_.coresdk.workflow_commands.ActivityCancellationType
abbrev ActivityExecutionResult :=
  _root_.coresdk.activity_result.ActivityExecutionResult
abbrev ActivityResolution := _root_.coresdk.activity_result.ActivityResolution
abbrev RecordMarkerAttributes :=
  _root_.temporal.api.command.v1.RecordMarkerCommandAttributes
abbrev Event := History.Event

/--
One unit transferred from deterministic Workflow state to the Worker-owned
Local Activity executor. A cancellation before admission retains the exact
Core request, including its cancellation policy, so the execution boundary can
produce the canonical synthetic completion without running the Activity body.
Cancellation after admission addresses the already accepted execution by the
same deterministic sequence.
-/
inductive Work where
  | execute (request : Request)
  | cancelBeforeStart (request : Request)
  | cancelAfterStart (request : Request)
deriving Inhabited

namespace Work

def request : Work → Request
  | .execute request | .cancelBeforeStart request | .cancelAfterStart request =>
      request

end Work

def markerName : String :=
  "core_local_activity"

def dataKey : String :=
  "data"

def resultKey : String :=
  "result"

/-- A Worker result paired with the marker metadata needed for replay. -/
structure Completion where
  data : MarkerData
  result : ActivityExecutionResult
deriving Inhabited

/-- One indexed Local Activity marker and its command-envelope metadata. -/
structure Recorded where
  eventId : Int64
  completion : Completion
  userMetadata : Option _root_.temporal.api.sdk.v1.UserMetadata := none
deriving Inhabited

namespace Recorded

def data (recorded : Recorded) : MarkerData :=
  recorded.completion.data

def result (recorded : Recorded) : ActivityExecutionResult :=
  recorded.completion.result

end Recorded

inductive Error where
  | nonPositiveSequence
  | nonPositiveRequestAttempt
  | nonPositiveCompletionAttempt
  | emissionSequenceMismatch (expected actual : UInt32)
  | emissionActivityIdMismatch (expected actual : String)
  | emissionActivityTypeMismatch (expected actual : String)
  | missingOriginalScheduleTime
  | originalScheduleTimeMismatch
  | invalidCompleteTime
  | invalidOriginalScheduleTime
  | invalidBackoff
  | missingExecutionStatus
  | missingSuccessResult
  | missingFailure
  | cancellationFailureMissingCanceledInfo
  | willCompleteAsync
  | backoffWithoutFailure
  | missingAttributes (eventId : Int64)
  | wrongWorkflowTaskCompletion
      (eventId expected actual : Int64)
  | malformedData (eventId : Int64)
  | sequenceMismatch (eventId : Int64) (expected actual : UInt32)
  | activityIdMismatch (eventId : Int64) (expected actual : String)
  | activityTypeMismatch (eventId : Int64) (expected actual : String)
  | userMetadataMismatch (eventId : Int64)
deriving BEq, DecidableEq, Repr

private def validTimestamp (value : Timestamp) : Bool :=
  -62_135_596_800 <= value.seconds &&
    value.seconds <= 253_402_300_799 &&
    0 <= value.nanos && value.nanos < 1_000_000_000

private def validDuration (value : Duration) : Bool :=
  -315_576_000_000 <= value.seconds &&
    value.seconds <= 315_576_000_000 &&
    -999_999_999 <= value.nanos && value.nanos <= 999_999_999 &&
    !(value.seconds < 0 && value.nanos > 0) &&
    !(value.seconds > 0 && value.nanos < 0)

private def validBackoffDuration (value : Duration) : Bool :=
  validDuration value && value.seconds >= 0 && value.nanos >= 0

private def validOptionalTimestamp : Option Timestamp → Bool
  | none => true
  | some value => validTimestamp value

/-- Core drops malformed protobuf timestamps when projecting marker data. -/
def canonicalTimestamp? : Option Timestamp → Option Timestamp
  | some value => if validTimestamp value then some value else none
  | none => none

private def validOptionalBackoff : Option Duration → Bool
  | none => true
  | some value => validBackoffDuration value

private def sameTimestamp (left right : Timestamp) : Bool :=
  left.seconds == right.seconds && left.nanos == right.nanos

namespace CompatibilityCodec

private def timestampJson : Option Timestamp → String
  | none => "null"
  | some value =>
      "{\"seconds\":" ++ toString value.seconds ++
        ",\"nanos\":" ++ toString value.nanos ++ "}"

private def durationJson : Option Duration → String
  | none => "null"
  | some value =>
      "{\"seconds\":" ++ toString value.seconds ++
        ",\"nanos\":" ++ toString value.nanos ++ "}"

/-- The serde representation written by the pinned SDK Core dependency. -/
private def encodeMarkerData (data : MarkerData) : String :=
  "{\"seq\":" ++ toString data.seq ++
    ",\"attempt\":" ++ toString data.attempt ++
    ",\"activity_id\":" ++ Payloads.jsonString data.activity_id ++
    ",\"activity_type\":" ++ Payloads.jsonString data.activity_type ++
    ",\"complete_time\":" ++ timestampJson data.complete_time ++
    ",\"backoff\":" ++ durationJson data.backoff ++
    ",\"original_schedule_time\":" ++
      timestampJson data.original_schedule_time ++ "}"

private def signedInt64Minimum : Int :=
  -9_223_372_036_854_775_808

private def signedInt64Maximum : Int :=
  9_223_372_036_854_775_807

private def signedInt32Minimum : Int :=
  -2_147_483_648

private def signedInt32Maximum : Int :=
  2_147_483_647

private def unsignedInt32Maximum : Int :=
  4_294_967_295

private def integerField?
    (value : Temporal.Json.Value) (name : String) : Option Int :=
  Payloads.objectField? value name >>= Temporal.Json.Value.integer?

private def uint32Field?
    (value : Temporal.Json.Value) (name : String) : Option UInt32 := do
  let integer ← integerField? value name
  if integer < 0 || unsignedInt32Maximum < integer then
    none
  else
    some (UInt32.ofNat integer.toNat)

private def int64Field?
    (value : Temporal.Json.Value) (name : String) : Option Int64 := do
  let integer ← integerField? value name
  if integer < signedInt64Minimum || signedInt64Maximum < integer then
    none
  else
    some (Int64.ofInt integer)

private def int32Field?
    (value : Temporal.Json.Value) (name : String) : Option Int32 := do
  let integer ← integerField? value name
  if integer < signedInt32Minimum || signedInt32Maximum < integer then
    none
  else
    some (Int32.ofInt integer)

private def secondsNanos?
    (value : Temporal.Json.Value) : Option (Int64 × Int32) := do
  let seconds ← int64Field? value "seconds"
  let nanos ← int32Field? value "nanos"
  some (seconds, nanos)

private def optionalTimestampField?
    (value : Temporal.Json.Value) (name : String) :
    Option (Option Timestamp) :=
  match Payloads.objectField? value name with
  | none | some .null => some none
  | some object => do
      let (seconds, nanos) ← secondsNanos? object
      some (some { seconds, nanos })

private def optionalDurationField?
    (value : Temporal.Json.Value) (name : String) :
    Option (Option Duration) :=
  match Payloads.objectField? value name with
  | none | some .null => some none
  | some object => do
      let (seconds, nanos) ← secondsNanos? object
      some (some { seconds, nanos })

/--
Decode Core's projection: first data payload, raw body, no metadata or size
gate, and unknown JSON fields ignored by field selection.
-/
private def decodeMarkerData? (payloads : Payloads) : Option MarkerData := do
  let payload ← payloads.payloads[0]?
  let document ← String.fromUTF8? payload.data
  let value ← (Temporal.Json.parseValue document).toOption
  let seq ← uint32Field? value "seq"
  let attempt ← uint32Field? value "attempt"
  let activityId ← Payloads.objectString? value "activity_id"
  let activityType ← Payloads.objectString? value "activity_type"
  let completeTime ← optionalTimestampField? value "complete_time"
  let backoff ← optionalDurationField? value "backoff"
  let originalScheduleTime ←
    optionalTimestampField? value "original_schedule_time"
  some {
    seq
    attempt
    activity_id := activityId
    activity_type := activityType
    complete_time := completeTime
    backoff
    original_schedule_time := originalScheduleTime
  }

end CompatibilityCodec

private def validateIdentity
    (request : Request) (data : MarkerData) : Except Error Unit := do
  if request.seq == 0 then
    throw .nonPositiveSequence
  if request.attempt == 0 then
    throw .nonPositiveRequestAttempt
  if data.attempt == 0 then
    throw .nonPositiveCompletionAttempt
  unless data.seq == request.seq do
    throw (.emissionSequenceMismatch request.seq data.seq)
  unless data.activity_id == request.activity_id do
    throw (.emissionActivityIdMismatch request.activity_id data.activity_id)
  unless data.activity_type == request.activity_type do
    throw (.emissionActivityTypeMismatch request.activity_type data.activity_type)
  let some requestOrigin := request.original_schedule_time
    | throw .missingOriginalScheduleTime
  let some markerOrigin := data.original_schedule_time
    | throw .missingOriginalScheduleTime
  unless sameTimestamp requestOrigin markerOrigin do
    throw .originalScheduleTimeMismatch

private def hasCanceledInfo (failure : Failure) : Bool :=
  match failure.failure_info with
  | some (.canceled_failure_info _) => true
  | _ => false

/-- Core recognizes cancellation either at the top level or one cause deep. -/
private def isCanceledFailure (failure : Failure) : Bool :=
  hasCanceledInfo failure || (failure.cause.map hasCanceledInfo).getD false

private def validateCompletion
    (request : Request) (completion : Completion) : Except Error Unit := do
  validateIdentity request completion.data
  unless validOptionalTimestamp completion.data.complete_time do
    throw .invalidCompleteTime
  unless validOptionalTimestamp completion.data.original_schedule_time do
    throw .invalidOriginalScheduleTime
  unless validOptionalBackoff completion.data.backoff do
    throw .invalidBackoff
  match completion.result.status with
  | none => throw .missingExecutionStatus
  | some (.completed success) =>
      if success.result.isNone then
        throw .missingSuccessResult
      else if completion.data.backoff.isSome then
        throw .backoffWithoutFailure
  | some (.failed failure) =>
      if failure.failure.isNone then
        throw .missingFailure
  | some (.cancelled cancellation) =>
      let some failure := cancellation.failure
        | throw .missingFailure
      unless isCanceledFailure failure do
        throw .cancellationFailureMissingCanceledInfo
      if completion.data.backoff.isSome then
        throw .backoffWithoutFailure
  | some (.will_complete_async _) => throw .willCompleteAsync

/-- Build the canonical command attributes recorded by SDK Core. -/
def markerAttributes
    (request : Request) (completion : Completion) :
    Except Error RecordMarkerAttributes := do
  validateCompletion request completion
  let data : Payloads := {
    payloads := #[Payloads.jsonPayload
      (CompatibilityCodec.encodeMarkerData completion.data)]
  }
  let details := (Std.HashMap.emptyWithCapacity 2).insert dataKey data
  let (details, failure) := match completion.result.status with
    | some (.completed success) =>
        let details := match success.result with
          | some result => details.insert resultKey { payloads := #[result] }
          | none => details
        (details, none)
    | some (.failed failed) => (details, failed.failure)
    | some (.cancelled cancelled) => (details, cancelled.failure)
    | some (.will_complete_async _) | none => (details, none)
  pure {
    marker_name := markerName
    details
    header := none
    failure
  }

private def executionResultOf
    (details : Std.HashMap String Payloads)
    (failure : Option Failure) : ActivityExecutionResult :=
  -- Failure wins over a result. Core pops the last result payload and creates
  -- a concrete empty Payload when a successful marker has no result detail.
  match failure with
  | some failure =>
      if isCanceledFailure failure then
        { status := some (.cancelled { failure := some failure }) }
      else
        { status := some (.failed { failure := some failure }) }
  | none =>
      let result := (details.get? resultKey >>= (·.payloads.back?)).getD {}
      { status := some (.completed { result := some result }) }

private def localActivityFailure
    (data : MarkerData) (detail : String) (cause : Failure) : Failure := {
  «message» := detail
  cause := some cause
  failure_info := some (.activity_failure_info {
    scheduled_event_id := 0
    started_event_id := 0
    activity_type := some { name := data.activity_type }
    activity_id := data.activity_id
    retry_state := .RETRY_STATE_CANCEL_REQUESTED
  })
}

private def wrapRawCancellation
    (data : MarkerData)
    (value : _root_.coresdk.activity_result.Cancellation) :
    _root_.coresdk.activity_result.Cancellation :=
  match value.failure with
  | some failure =>
      match failure.failure_info with
      | some (.canceled_failure_info _) =>
          { value with failure := some (localActivityFailure data
              "Local Activity cancelled" failure) }
      | _ => value
  | none => value

private def wrapRawTimeout
    (data : MarkerData)
    (value : _root_.coresdk.activity_result.Failure) :
    _root_.coresdk.activity_result.Failure :=
  match value.failure with
  | some failure =>
      match failure.failure_info with
      | some (.timeout_failure_info _) =>
          { value with failure := some (localActivityFailure data
              "Local Activity timed out" failure) }
      | _ => value
  | none => value

private def indexEvent
    (workflowTaskCompletedEventId : Int64)
    (recorded : Array Recorded) (event : Event) :
    Except Error (Array Recorded) := do
  if event.event_type != Temporal.Proto.eventMarkerRecorded then
    pure recorded
  else
    let some (.marker_recorded_event_attributes attributes) := event.attributes
      | throw (.missingAttributes event.event_id)
    if attributes.marker_name != markerName then
      pure recorded
    else
      unless attributes.workflow_task_completed_event_id ==
          workflowTaskCompletedEventId do
        throw (.wrongWorkflowTaskCompletion event.event_id
          workflowTaskCompletedEventId
          attributes.workflow_task_completed_event_id)
      let some dataPayloads := attributes.details.get? dataKey
        | throw (.malformedData event.event_id)
      let some data := CompatibilityCodec.decodeMarkerData? dataPayloads
        | throw (.malformedData event.event_id)
      let result := executionResultOf attributes.details attributes.failure
      pure (recorded.push {
        eventId := event.event_id
        completion := { data, result }
        userMetadata := event.user_metadata
      })

/-- Index the Core Local Activity markers committed by one Workflow Task. -/
def index
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error (Array Recorded) :=
  events.foldlM (indexEvent workflowTaskCompletedEventId) #[]

/--
Project one Core execution result into the corresponding workflow resolution.
A durable backoff takes precedence and advances the recorded attempt exactly
as SDK Core does.
-/
def Completion.toResolution
    (completion : Completion) : Except Error ActivityResolution := do
  let some status := completion.result.status
    | throw .missingExecutionStatus
  match status with
  | .will_complete_async _ => throw .willCompleteAsync
  | _ =>
      match completion.data.backoff with
      | some backoff =>
          pure { status := some (.backoff {
            attempt := completion.data.attempt + 1
            backoff_duration := some backoff
            original_schedule_time :=
              canonicalTimestamp? completion.data.original_schedule_time
          }) }
      | none =>
          match status with
          | .completed success => pure { status := some (.completed success) }
          | .failed failure =>
              pure { status := some (.failed
                (wrapRawTimeout completion.data failure)) }
          | .cancelled cancellation =>
              pure { status := some (.cancelled
                (wrapRawCancellation completion.data cancellation)) }
          | .will_complete_async _ => throw .willCompleteAsync

/-- Validate replay identity and return the generated SDK Core resolution. -/
def Recorded.completionFor
    (recorded : Recorded) (request : Request)
    (checkIdentity : Bool := true)
    (expectedUserMetadata : Option _root_.temporal.api.sdk.v1.UserMetadata := none) :
    Except Error ActivityResolution := do
  let metadataMatches := match expectedUserMetadata, recorded.userMetadata with
    | none, none => true
    | some expected, some actual =>
        match _root_.temporal.api.sdk.v1.UserMetadata.encode expected,
            _root_.temporal.api.sdk.v1.UserMetadata.encode actual with
        | .ok expected, .ok actual => expected == actual
        | _, _ => false
    | _, _ => false
  unless metadataMatches do
    throw (.userMetadataMismatch recorded.eventId)
  unless recorded.data.seq == request.seq do
    throw (.sequenceMismatch recorded.eventId request.seq recorded.data.seq)
  if checkIdentity then
    unless recorded.data.activity_id == request.activity_id do
      throw (.activityIdMismatch recorded.eventId request.activity_id
        recorded.data.activity_id)
    unless recorded.data.activity_type == request.activity_type do
      throw (.activityTypeMismatch recorded.eventId request.activity_type
        recorded.data.activity_type)
  recorded.completion.toResolution

end Temporal.Workflow.LocalActivity
