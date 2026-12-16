module

public import Std.Time.Format
public import Temporal.Identifiers
public import Temporal.Payloads

public section

/-!
# Typed Search Attributes

Temporal Search Attributes have a server-registered value type in addition to
their JSON payload. This module makes that pairing explicit and emits the
canonical generated `SearchAttributes` message consumed by every SDK surface.
It does not define a parallel wire schema.
-/

namespace Temporal.SearchAttributes

abbrev Wire := _root_.temporal.api.common.v1.SearchAttributes
abbrev Payload := _root_.temporal.api.common.v1.Payload

inductive Error where
  | invalidKey (name : String)
  | integerOutOfRange (name : String)
  | nonfiniteDouble (name : String)
  | invalidEnvelope (name : String)
  | invalidValue (name : String)
deriving BEq, DecidableEq, Repr

private def signedInt64Minimum : Int := -9_223_372_036_854_775_808

/-- A Search Attribute key whose Lean value type fixes its wire encoding. -/
structure Key (α : Type) where
  private mk ::
  name : String
  typeName : String
  encode : α → Except Error Payload
  decode : Payload → Except Error α

/-- One typed value suitable for Start-like requests. -/
structure Value where
  private mk ::
  name : String
  payload : Payload

/-- One typed set or unset operation suitable for a Workflow upsert command. -/
structure Update where
  private mk ::
  name : String
  payload : Payload

private def typedPayload (typeName document : String) : Payload :=
  let payload := Temporal.Payloads.jsonPayload document
  { payload with metadata := payload.metadata.insert "type" typeName.toUTF8 }

private def normalizeDatetimeFraction (value : String) : String :=
  let (beforeDot, suffix) := value.toList.span (· != '.')
  match suffix with
  | [] => value
  | '.' :: rest =>
      let (fraction, zone) := rest.span fun character =>
        '0' <= character && character <= '9'
      if fraction.isEmpty || 9 < fraction.length || zone.isEmpty then value
      else
        String.ofList beforeDot ++ "." ++ String.ofList
          (fraction ++ List.replicate (9 - fraction.length) '0') ++
            String.ofList zone
  | _ => value

private def decodedValue
    (name typeName : String) (payload : Payload) :
    Except Error Temporal.Json.Value := do
  unless payload.metadata.get? "encoding" ==
      some Temporal.Payloads.jsonPlainEncoding.toUTF8 &&
      payload.metadata.get? "type" == some typeName.toUTF8 do
    throw (.invalidEnvelope name)
  let document ← (Temporal.Payloads.documentOfPayload payload).mapError fun _ =>
    .invalidEnvelope name
  (Temporal.Json.parseValueLastWins document).mapError fun _ => .invalidValue name

private def key
    (name typeName : String)
    (encode : α → Except Error String)
    (decode : Temporal.Json.Value → Except Error α) :
    Except Error (Key α) := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    throw (.invalidKey name)
  pure {
    name
    typeName
    encode := fun value => typedPayload typeName <$> encode value
    decode := fun payload => do decode (← decodedValue name typeName payload)
  }

/-- A full-text Search Attribute key. -/
def textKey (name : String) : Except Error (Key String) :=
  key name "Text"
    (fun value => pure (Temporal.Payloads.jsonString value)) fun
    | .string value => pure value
    | _ => throw (.invalidValue name)

/-- An exact-match keyword Search Attribute key. -/
def keywordKey (name : String) : Except Error (Key String) :=
  key name "Keyword"
    (fun value => pure (Temporal.Payloads.jsonString value)) fun
    | .string value => pure value
    | _ => throw (.invalidValue name)

/-- A Boolean Search Attribute key. -/
def boolKey (name : String) : Except Error (Key Bool) :=
  key name "Bool"
    (fun value => pure (if value then "true" else "false")) fun
    | .boolean value => pure value
    | _ => throw (.invalidValue name)

/-- A signed 64-bit integer Search Attribute key. -/
def intKey (name : String) : Except Error (Key Int) :=
  key name "Int"
    (fun value => do
      if value < signedInt64Minimum ||
          Temporal.Payloads.signedInt64Maximum < value then
        throw (.integerOutOfRange name)
      pure (toString value)) fun value => do
        let some integer := value.integer?
          | throw (.invalidValue name)
        if integer < signedInt64Minimum ||
            Temporal.Payloads.signedInt64Maximum < integer then
          throw (.integerOutOfRange name)
        pure integer

/-- Expand the binary significand exactly using integer arithmetic. Seventeen
significant decimal digits suffice to round-trip every finite binary64 value.
Retain the six-place spelling for exact multiples below 2^52. -/
private def doubleDocument (value : Float) : String := Id.run do
  let bits := value.toBits.toNat
  let sign := if bits >= 2^63 then "-" else ""
  let exponent := bits / 2^52 % 2048
  let significand := bits % 2^52 + (if exponent == 0 then 0 else 2^52)
  -- The binary exponent is biased by 1023 and the fraction has 52 bits.
  -- Subnormals use exponent one with no implicit leading bit.
  let scale : Nat := 1075 - max 1 exponent
  let digits := significand * 2^(exponent - 1075) * 5^scale
  if exponent < 1075 && digits % 10^(scale - 6) == 0 then
    let micros := digits * 10^6 / 10^scale
    let fraction := (toString (1000000 + micros % 1000000)).drop 1
    return s!"{sign}{micros / 1000000}.{fraction}"
  let drop : Nat := (toString digits).length - 17
  let divisor := 10^drop
  let rounded := (digits + divisor / 2) / divisor
  return s!"{sign}{rounded}e{(drop : Int) - scale}"

/-- A finite IEEE-754 double Search Attribute key. -/
def doubleKey (name : String) : Except Error (Key Float) := do
  let base ← key name "Double"
    (fun value : Float => do
      unless value.isFinite do throw (.nonfiniteDouble name)
      pure (doubleDocument value)) fun
    | .number value _ =>
        let value := value.toFloat
        if value.isFinite then pure value else throw (.nonfiniteDouble name)
    | _ => throw (.invalidValue name)
  pure { base with decode := fun payload => do
    let value ← base.decode payload
    -- JsonNumber stores a signed integer mantissa, losing the sign of zero.
    if value == 0 && (String.fromUTF8? payload.data).any
        (fun text => text.trimAsciiStart.startsWith "-") then
      return -0.0
    pure value }

/-- An ISO-8601 Datetime Search Attribute key. -/
def datetimeKey (name : String) : Except Error (Key Std.Time.DateTime) :=
  key name "Datetime"
    (fun value => pure (Temporal.Payloads.jsonString
      value.toLeanDateTimeWithZoneString)) fun
    | .string value =>
        (Std.Time.DateTime.fromLeanDateTimeWithZoneString
          (normalizeDatetimeFraction value) <|>
          Std.Time.DateTime.fromISO8601String value).mapError fun _ =>
            .invalidValue name
    | _ => throw (.invalidValue name)

/-- A list-valued exact-match keyword Search Attribute key. -/
def keywordListKey (name : String) : Except Error (Key (Array String)) :=
  key name "KeywordList"
    (fun values => pure (Temporal.Payloads.stringArrayJson values)) fun
    | .array values => values.mapM fun
        | .string value => pure value
        | _ => throw (.invalidValue name)
    | _ => throw (.invalidValue name)

/-- Encode a value while retaining its key's registered Temporal type. -/
def Key.value (key : Key α) (value : α) : Except Error Value := do
  pure { name := key.name, payload := ← key.encode value }

/-- Turn a typed value into a set update. -/
def Value.update (value : Value) : Update :=
  { name := value.name, payload := value.payload }

/-- Remove this typed key during a Workflow Search Attribute upsert. -/
def Key.unset (key : Key α) : Update :=
  { name := key.name, payload := Temporal.Payloads.nullPayload }

/-- Decode this key from canonical Search Attributes; absent and unset are `none`. -/
def Key.get (key : Key α) (attributes : Wire) : Except Error (Option α) := do
  let some payload := attributes.indexed_fields.get? key.name
    | pure none
  if Temporal.Payloads.isNullPayload payload then pure none
  else pure (some (← key.decode payload))

/--
Build canonical initial Search Attributes. Later duplicate keys replace earlier
ones, matching Temporal SDK update construction while retaining the last key's
type metadata.
-/
def ofValues (values : Array Value) : Wire := {
  indexed_fields := values.foldl
    (fun fields value => fields.insert value.name value.payload) {}
}

/--
Build the canonical payload map for a Workflow upsert. Unsets use the default
data converter's `binary/null` envelope and deliberately carry no type metadata.
-/
def ofUpdates (updates : Array Update) : Wire := {
  indexed_fields := updates.foldl
    (fun fields update => fields.insert update.name update.payload) {}
}

end Temporal.SearchAttributes
