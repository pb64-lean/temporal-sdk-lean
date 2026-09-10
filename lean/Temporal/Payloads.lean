module

public import Temporal.Json
public import Temporal.Proto.Wire

public section

/-!
# Temporal payload envelope and conversion helpers

Temporal transports workflow and activity arguments as `Payload` envelopes: an
opaque byte body plus a metadata map whose `encoding` entry selects the data
converter.  This module implements the two envelope shapes produced by
Temporal's default data-converter stack with a JSON payload converter:

* non-null JSON arguments use `json/plain` with a UTF-8 JSON document body; and
* absent (`null`) arguments are claimed first by the null payload converter
  and use `binary/null` with an empty body.

Application argument and result schemas stay out of the SDK.  Callers
implement a typed `Codec` over `Payloads` using the accessor toolkit below,
which enforces the envelope contract at the trust boundary: the pinned
one-entry metadata map, a bounded payload size, complete UTF-8, duplicate-key
last-wins JSON (matching Jackson's default tree behavior, so results produced
by JVM-based peers decode identically), integer token syntax, and the JVM
signed integer ranges.

Failure conversion is also owned here: activity failures sent to the server
carry a bounded, truncated message so an unbounded local diagnostic can never
be rejected for size at the settlement boundary.
-/

namespace Temporal.Payloads

abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev Failure := _root_.temporal.api.failure.v1.Failure

def maximumJsonPayloadBytes : Nat := 4 * 1024 * 1024

def jsonPlainEncoding : String := "json/plain"
def binaryNullEncoding : String := "binary/null"

/-- JVM `Long.MAX_VALUE`; Temporal's JSON integers are bounded by peers' signed ranges. -/
def signedInt64Maximum : Int := 9_223_372_036_854_775_807
def signedInt32Minimum : Int := -2_147_483_648
def signedInt32Maximum : Int := 2_147_483_647

inductive Error where
  | payloadCount (context : String) (expected actual : Nat)
  | missingEncoding (index : Nat)
  | unsupportedEncoding (index : Nat)
  | invalidMetadata (index : Nat)
  | tooLarge (index : Nat)
  | invalidUtf8 (index : Nat)
  | invalidJson (index : Nat)
  | invalidType (index : Nat) (field : String)
  | outOfRange (index : Nat) (field : String)
  | invalidResult (field : String)
deriving BEq, DecidableEq, Repr

/-!
## Encoding
-/

private def encodingMetadata (encoding : String) : Std.HashMap String ByteArray :=
  ({} : Std.HashMap String ByteArray).insert "encoding" encoding.toUTF8

/-- Wrap one complete JSON document in a `json/plain` envelope. -/
def jsonPayload (document : String) : Payload := {
  metadata := encodingMetadata jsonPlainEncoding
  data := document.toUTF8
}

/-- The exact null-argument envelope: `binary/null` with empty data. -/
def nullPayload : Payload := {
  metadata := encodingMetadata binaryNullEncoding
  data := ByteArray.empty
}

/-- RFC 8259 string quoting; re-exported so codecs build documents in place. -/
def jsonString (value : String) : String :=
  Temporal.Json.quote value

def stringPayload (value : String) : Payload :=
  jsonPayload (jsonString value)

/-- An absent optional argument becomes the `binary/null` envelope. -/
def optionalStringPayload : Option String → Payload
  | none => nullPayload
  | some value => stringPayload value

def integerPayload (value : Int) : Payload :=
  jsonPayload (toString value)

def booleanPayload (value : Bool) : Payload :=
  jsonPayload (if value then "true" else "false")

def stringArrayJson (values : Array String) : String :=
  "[" ++ String.intercalate "," (values.toList.map jsonString) ++ "]"

def stringArrayPayload (values : Array String) : Payload :=
  jsonPayload (stringArrayJson values)

/-!
## Pinned decoding

Untrusted task inputs are decoded strictly: the metadata map must be exactly
the one-entry `encoding` map the default converter writes, the body must be
bounded UTF-8, and JSON objects follow duplicate-key last-wins semantics.
-/

/-- Exactly the one-entry metadata map written by the default converter. -/
def pinnedMetadata (payload : Payload) (encoding : String) : Bool :=
  payload.metadata.size == 1 &&
    payload.metadata.get? "encoding" == some encoding.toUTF8

/-- A pinned `binary/null` envelope with an empty body. -/
def isNullPayload (payload : Payload) : Bool :=
  pinnedMetadata payload binaryNullEncoding && payload.data.isEmpty

/-- Decode one pinned `json/plain` payload into a strict JSON tree. -/
def valueOfPayload
    (payload : Payload) (index : Nat) :
    Except Error Temporal.Json.Value := do
  unless pinnedMetadata payload jsonPlainEncoding do
    throw (.invalidMetadata index)
  if payload.data.size > maximumJsonPayloadBytes then
    throw (.tooLarge index)
  let some document := String.fromUTF8? payload.data
    | throw (.invalidUtf8 index)
  match Temporal.Json.parseValueLastWins document with
  | .ok value => pure value
  | .error _ => throw (.invalidJson index)

def stringAt
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error String := do
  let some payload := payloads[index]?
    | throw (.invalidType index field)
  match ← valueOfPayload payload index with
  | .string value => pure value
  | _ => throw (.invalidType index field)

def optionalStringAt
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error (Option String) := do
  let some payload := payloads[index]?
    | throw (.invalidType index field)
  if isNullPayload payload then
    pure none
  else
    pure (some (← stringAt payloads index field))

/-- The raw integer token at one position; floating tokens are rejected. -/
def integerAt
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error Int := do
  let some payload := payloads[index]?
    | throw (.invalidType index field)
  let value ← valueOfPayload payload index
  let some integer := value.integer?
    | throw (.invalidType index field)
  pure integer

def positiveInt64At
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error UInt64 := do
  let integer ← integerAt payloads index field
  if integer <= 0 || signedInt64Maximum < integer then
    throw (.outOfRange index field)
  pure (UInt64.ofNat integer.toNat)

def nonnegativeInt64At
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error UInt64 := do
  let integer ← integerAt payloads index field
  if integer < 0 || signedInt64Maximum < integer then
    throw (.outOfRange index field)
  pure (UInt64.ofNat integer.toNat)

def stringArrayAt
    (payloads : Array Payload) (index : Nat) (field : String) :
    Except Error (Array String) := do
  let some payload := payloads[index]?
    | throw (.invalidType index field)
  match ← valueOfPayload payload index with
  | .array values =>
      values.mapM fun
        | .string value => pure value
        | _ => throw (.invalidType index field)
  | _ => throw (.invalidType index field)

/-!
## JSON object helpers

Field accessors over the strict JSON tree, for codecs that decode structured
arguments or results.  `exactFieldNames` supports closed tagged shapes whose
unknown properties must be rejected rather than ignored.
-/

def objectField?
    (value : Temporal.Json.Value) (name : String) :
    Option Temporal.Json.Value :=
  match value with
  | .object fields => fields.get? name
  | _ => none

def objectString?
    (value : Temporal.Json.Value) (name : String) : Option String :=
  match objectField? value name with
  | some (.string text) => some text
  | _ => none

def objectInteger?
    (value : Temporal.Json.Value) (name : String) : Option Int :=
  objectField? value name >>= Temporal.Json.Value.integer?

def exactFieldNames
    (value : Temporal.Json.Value) (expected : Array String) : Bool :=
  match value with
  | .object fields =>
      fields.size == expected.size &&
        expected.all fun name => fields.contains name
  | _ => false

/-!
## Result decoding
-/

/-- Require exactly one payload and decode it under the pinned contract. -/
def singleValue
    (payloads : Payloads) (context : String) :
    Except Error Temporal.Json.Value := do
  if payloads.payloads.size != 1 then
    throw (.payloadCount context 1 payloads.payloads.size)
  let some payload := payloads.payloads[0]?
    | throw (.payloadCount context 1 0)
  valueOfPayload payload 0

def requiredString
    (value : Temporal.Json.Value) (field : String) :
    Except Error String :=
  match objectString? value field with
  | some text => pure text
  | none => throw (.invalidResult field)

def requiredInteger
    (value : Temporal.Json.Value) (field : String) :
    Except Error Int := do
  let some fieldValue := objectField? value field
    | throw (.invalidResult field)
  let some integer := fieldValue.integer?
    | throw (.invalidResult field)
  pure integer

/-!
## Lenient document decoding

Results produced by remote workers may attach additional metadata entries, so
result decoding requires only that the `encoding` entry is present and is
`json/plain`, keeping the size, UTF-8, and strict-JSON bounds.
-/

/-- Extract the JSON document of one payload, ignoring extra metadata. -/
def documentOfPayload
    (payload : Payload) (index : Nat := 0) : Except Error String := do
  let encoding ← match payload.metadata.get? "encoding" with
    | some value => pure value
    | none => throw (.missingEncoding index)
  if encoding != jsonPlainEncoding.toUTF8 then
    throw (.unsupportedEncoding index)
  if payload.data.size > maximumJsonPayloadBytes then
    throw (.tooLarge index)
  match String.fromUTF8? payload.data with
  | some document => pure document
  | none => throw (.invalidUtf8 index)

/-- Require exactly one payload and parse it leniently into a JSON tree. -/
def singleDocumentValue
    (payloads : Payloads) (context : String) :
    Except Error Temporal.Json.Value := do
  if payloads.payloads.size != 1 then
    throw (.payloadCount context 1 payloads.payloads.size)
  let some payload := payloads.payloads[0]?
    | throw (.payloadCount context 1 0)
  let document ← documentOfPayload payload 0
  match Temporal.Json.parseValueLastWins document with
  | .ok value => pure value
  | .error _ => throw (.invalidJson 0)

/-!
## Typed codec seam

The minimal interface an application implements per activity or workflow
argument list: encode a typed value into the exact positional `Payloads`
envelope, and decode untrusted `Payloads` back with every envelope check
applied.  The SDK routes payloads through this seam and never interprets
application schemas itself.
-/

structure Codec (α : Type) where
  encode : α → Payloads
  decode : Payloads → Except Error α

/-!
## Failure conversion
-/

/-- Bound for one activity-failure message sent to the server. -/
def maximumFailureBytes : Nat := 4 * 1024

/-- Truncate an unbounded local diagnostic to the settlement bound. -/
def boundedFailureDetail (detail : String) : String :=
  let bytes := detail.toUTF8
  if bytes.size <= maximumFailureBytes then detail
  else
    let truncated := bytes.extract 0 (maximumFailureBytes - 32)
    let text := (String.fromUTF8? truncated).getD "activity failure"
    text ++ "… [failure detail truncated]"

/-- A bounded Temporal failure carrying one local diagnostic message. -/
def failureOf (detail : String) : Failure :=
  { «message» := boundedFailureDetail detail }

/--
Structured application failure for one activity body, mirroring
`temporal.api.failure.v1.ApplicationFailureInfo`: an application-defined
failure `type` (the value matched against a retry policy's
`non_retryable_error_types`), a human-readable message, the explicit
non-retryable flag, optional structured details payloads, and an optional
override for the next retry interval.
-/
structure ActivityFailure where
  «type» : String
  «message» : String := ""
  nonRetryable : Bool := false
  details : Option Payloads := none
  nextRetryDelay : Option _root_.google.protobuf.Duration := none

/--
Error channel of one activity body.  A plain `String` coerces to `.plain`
and settles as a message-only wire failure — exactly the previous `String`
error channel — while `.application` (a coerced `ActivityFailure`) settles
with the application failure-info oneof so the server can honor failure type,
non-retryability, and details. `.canceled` lets a cooperative body explicitly
confirm cancellation while preserving any encoded details.
-/
inductive ActivityError where
  | plain (detail : String)
  | application (failure : ActivityFailure)
  | canceled (details : Option Payloads := none)

instance : Coe String ActivityError := ⟨.plain⟩
instance : Coe ActivityFailure ActivityError := ⟨.application⟩

/-- The exact wire failure for one settled activity error. -/
def failureOfError : ActivityError → Failure
  | .plain detail => failureOf detail
  | .application failure => {
      «message» := boundedFailureDetail failure.«message»
      failure_info := some (.application_failure_info {
        «type» := failure.«type»
        non_retryable := failure.nonRetryable
        details := failure.details
        next_retry_delay := failure.nextRetryDelay
      })
    }
  | .canceled details => {
      «message» := "Activity cancelled"
      failure_info := some (.canceled_failure_info { details })
    }

end Temporal.Payloads
