module

public import Lean.Data.Json.Printer
public import Temporal.Payloads

public section

/-!
# Default Temporal payload codecs

This module supplies the small, explicit codec vocabulary needed by ordinary
Workflow and Activity definitions.  Values use Temporal's interoperable
default envelopes:

* JSON values are encoded as one `json/plain` Payload;
* JSON `null` is claimed by the default null converter and encoded as one
  empty `binary/null` Payload; and
* top-level `Unit` represents an empty argument/result list and therefore uses
  zero Payloads.

`ValueCodec` is deliberately simpler than automatic typeclass derivation.  It
describes one JSON value and can be composed into `Option`, `List`, `Array`,
and pair shapes before being lifted to the SDK's existing `Payloads.Codec`
boundary.  Decode failures retain the existing `Payloads.Error` vocabulary,
including the outer Payload index and a stable field path for nested values.

Only fixed-width integer types representable as signed 64-bit JSON integer
tokens are provided. Peer SDKs or application languages may impose a narrower
lossless numeric range; use a string-backed application codec when values must
cross such a boundary. In particular, arbitrary `Int`, `Nat`, and `UInt64`
codecs are intentionally absent: `Codec.encode` is pure, so those types cannot
reject an out-of-range value before emitting a payload.
-/

namespace Temporal.Payloads.Default

open Temporal.Payloads

abbrev JsonValue := Temporal.Json.Value

/--
A composable codec for one JSON value.

`index` is the outer Temporal Payload index. `field` is a diagnostic path
owned by the caller or by a collection combinator. Implementations must return
ordinary `Payloads.Error` values rather than inventing another error channel.
-/
structure ValueCodec (alpha : Type) where
  encode : alpha → JsonValue
  decode : (index : Nat) → (field : String) → JsonValue → Except Error alpha

namespace ValueCodec

private def integerValue (value : Int) : JsonValue :=
  .number (Lean.JsonNumber.fromInt value) .integer

private def decodeInteger
    (index : Nat) (field : String) (value : JsonValue) : Except Error Int := do
  let some integer := value.integer?
    | throw (.invalidType index field)
  pure integer

private def boundedInteger
    (minimum maximum : Int)
    (toInteger : alpha → Int)
    (ofInteger : Int → alpha) : ValueCodec alpha := {
  encode := fun value => integerValue (toInteger value)
  decode := fun index field value => do
    let integer ← decodeInteger index field value
    if integer < minimum || maximum < integer then
      throw (.outOfRange index field)
    pure (ofInteger integer)
}

private def indexedField (field : String) (index : Nat) : String :=
  field ++ "[" ++ toString index ++ "]"

/-- Preserve any decoded JSON value, rendering it canonically on encode. -/
def raw : ValueCodec JsonValue := {
  encode := id
  decode := fun _ _ value => pure value
}

/-- One JSON string. -/
def string : ValueCodec String := {
  encode := .string
  decode := fun index field value => match value with
    | .string text => pure text
    | _ => throw (.invalidType index field)
}

/-- One JSON boolean. -/
def bool : ValueCodec Bool := {
  encode := .boolean
  decode := fun index field value => match value with
    | .boolean boolean => pure boolean
    | _ => throw (.invalidType index field)
}

/-- A signed 8-bit integer encoded as an integer JSON token. -/
def int8 : ValueCodec Int8 :=
  boundedInteger (-128) 127 Int8.toInt Int8.ofInt

/-- A signed 16-bit integer encoded as an integer JSON token. -/
def int16 : ValueCodec Int16 :=
  boundedInteger (-32_768) 32_767 Int16.toInt Int16.ofInt

/-- A signed 32-bit integer encoded as an integer JSON token. -/
def int32 : ValueCodec Int32 :=
  boundedInteger signedInt32Minimum signedInt32Maximum
    Int32.toInt Int32.ofInt

/-- A signed 64-bit integer encoded as an integer JSON token. -/
def int64 : ValueCodec Int64 :=
  boundedInteger (-9_223_372_036_854_775_808) signedInt64Maximum
    Int64.toInt Int64.ofInt

/-- An unsigned 8-bit integer encoded within the signed JSON integer range. -/
def uint8 : ValueCodec UInt8 :=
  boundedInteger 0 255
    (fun value => Int.ofNat value.toNat)
    (fun value => UInt8.ofNat value.toNat)

/-- An unsigned 16-bit integer encoded within the signed JSON integer range. -/
def uint16 : ValueCodec UInt16 :=
  boundedInteger 0 65_535
    (fun value => Int.ofNat value.toNat)
    (fun value => UInt16.ofNat value.toNat)

/-- An unsigned 32-bit integer encoded within the signed JSON integer range. -/
def uint32 : ValueCodec UInt32 :=
  boundedInteger 0 4_294_967_295
    (fun value => Int.ofNat value.toNat)
    (fun value => UInt32.ofNat value.toNat)

/--
Represent an optional JSON value using `null` for `none`.

For an injective encoding, the element codec must not itself encode a value as
JSON `null`. Null-bearing application domains should use an explicit tagged
shape instead.
-/
def option (element : ValueCodec alpha) : ValueCodec (Option alpha) := {
  encode := fun value => match value with
    | none => .null
    | some value => element.encode value
  decode := fun index field value => match value with
    | .null => pure none
    | value => some <$> element.decode index field value
}

/-- A homogeneous JSON array decoded to a Lean `Array`. -/
def array (element : ValueCodec alpha) : ValueCodec (Array alpha) := {
  encode := fun values => .array (values.map element.encode)
  decode := fun index field value => match value with
    | .array values =>
        values.mapIdxM fun position value =>
          element.decode index (indexedField field position) value
    | _ => throw (.invalidType index field)
}

/-- A homogeneous JSON array decoded to a Lean `List`. -/
def list (element : ValueCodec alpha) : ValueCodec (List alpha) := {
  encode := fun values => .array (values.toArray.map element.encode)
  decode := fun index field value => match value with
    | .array values => do
        let decoded ← values.mapIdxM fun position value =>
          element.decode index (indexedField field position) value
        pure decoded.toList
    | _ => throw (.invalidType index field)
}

/-- A heterogeneous pair represented by a two-element JSON array. -/
def pair
    (first : ValueCodec alpha) (second : ValueCodec beta) :
    ValueCodec (alpha × beta) := {
  encode := fun value => .array #[
    first.encode value.1,
    second.encode value.2
  ]
  decode := fun index field value => match value with
    | .array values =>
        if values.size != 2 then
          throw (.invalidType index field)
        else do
          let some firstValue := values[0]?
            | throw (.invalidType index field)
          let some secondValue := values[1]?
            | throw (.invalidType index field)
          let decodedFirst ← first.decode index (field ++ ".1") firstValue
          let decodedSecond ← second.decode index (field ++ ".2") secondValue
          pure (decodedFirst, decodedSecond)
    | _ => throw (.invalidType index field)
}

/--
Lift one JSON-value codec to the SDK Payloads boundary.

The encoder applies the default null converter before `json/plain`. The
decoder requires exactly one Payload, accepts additional metadata alongside a
valid `json/plain` encoding as the existing result path does, and recognizes
the exact empty `binary/null` envelope as JSON `null`. An interoperable
`json/plain` document containing `null` reaches the same JSON-value decoder.
-/
def toCodec
    (valueCodec : ValueCodec alpha) (context : String) : Codec alpha := {
  encode := fun value =>
    let encoded := valueCodec.encode value
    { payloads := #[match encoded with
        | .null => nullPayload
        | value => jsonPayload (Lean.Json.compress value.toJson)] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount context 1 payloads.payloads.size)
    let some payload := payloads.payloads[0]?
      | throw (.payloadCount context 1 0)
    let value ← if isNullPayload payload then
        pure (.null : JsonValue)
      else
        singleDocumentValue payloads context
    valueCodec.decode 0 context value
}

end ValueCodec

/-!
## Public default codecs

The `...Value` definitions compose nested JSON shapes. The shorter definitions
are complete `Payloads.Codec` values suitable for Workflow, Activity, Signal,
Query, and Update definitions. Nexus definitions additionally require exactly
one successful output Payload, so the zero-Payload `unit` codec is not a Nexus
result codec.
-/

def jsonValueValue : ValueCodec JsonValue := ValueCodec.raw
def stringValue : ValueCodec String := ValueCodec.string
def boolValue : ValueCodec Bool := ValueCodec.bool
def int8Value : ValueCodec Int8 := ValueCodec.int8
def int16Value : ValueCodec Int16 := ValueCodec.int16
def int32Value : ValueCodec Int32 := ValueCodec.int32
def int64Value : ValueCodec Int64 := ValueCodec.int64
def uint8Value : ValueCodec UInt8 := ValueCodec.uint8
def uint16Value : ValueCodec UInt16 := ValueCodec.uint16
def uint32Value : ValueCodec UInt32 := ValueCodec.uint32

def optionValue (element : ValueCodec alpha) : ValueCodec (Option alpha) :=
  ValueCodec.option element

def listValue (element : ValueCodec alpha) : ValueCodec (List alpha) :=
  ValueCodec.list element

def arrayValue (element : ValueCodec alpha) : ValueCodec (Array alpha) :=
  ValueCodec.array element

def pairValue
    (first : ValueCodec alpha) (second : ValueCodec beta) :
    ValueCodec (alpha × beta) :=
  ValueCodec.pair first second

/-- Zero positional Payloads, the ordinary no-argument Temporal contract. -/
def unit (context : String := "Unit") : Codec Unit := {
  encode := fun _ => {}
  decode := fun payloads =>
    if payloads.payloads.isEmpty then pure ()
    else throw (.payloadCount context 0 payloads.payloads.size)
}

def jsonValue (context : String := "JSON value") : Codec JsonValue :=
  jsonValueValue.toCodec context

def string (context : String := "String") : Codec String :=
  stringValue.toCodec context

def bool (context : String := "Bool") : Codec Bool :=
  boolValue.toCodec context

def int8 (context : String := "Int8") : Codec Int8 :=
  int8Value.toCodec context

def int16 (context : String := "Int16") : Codec Int16 :=
  int16Value.toCodec context

def int32 (context : String := "Int32") : Codec Int32 :=
  int32Value.toCodec context

def int64 (context : String := "Int64") : Codec Int64 :=
  int64Value.toCodec context

def uint8 (context : String := "UInt8") : Codec UInt8 :=
  uint8Value.toCodec context

def uint16 (context : String := "UInt16") : Codec UInt16 :=
  uint16Value.toCodec context

def uint32 (context : String := "UInt32") : Codec UInt32 :=
  uint32Value.toCodec context

def option
    (element : ValueCodec alpha) (context : String := "Option") :
    Codec (Option alpha) :=
  (optionValue element).toCodec context

def list
    (element : ValueCodec alpha) (context : String := "List") :
    Codec (List alpha) :=
  (listValue element).toCodec context

def array
    (element : ValueCodec alpha) (context : String := "Array") :
    Codec (Array alpha) :=
  (arrayValue element).toCodec context

def pair
    (first : ValueCodec alpha) (second : ValueCodec beta)
    (context : String := "Pair") : Codec (alpha × beta) :=
  (pairValue first second).toCodec context

/-- Preserve one raw Payload exactly while still enforcing outer cardinality. -/
def rawPayload (context : String := "Payload") : Codec Payload := {
  encode := fun payload => { payloads := #[payload] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount context 1 payloads.payloads.size)
    let some payload := payloads.payloads[0]?
      | throw (.payloadCount context 1 0)
    pure payload
}

/-- Identity escape hatch for callers that deliberately own positional Payloads. -/
def rawPayloads : Codec Payloads := {
  encode := id
  decode := pure
}

end Temporal.Payloads.Default
