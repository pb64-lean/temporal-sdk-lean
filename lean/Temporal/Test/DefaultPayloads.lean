import Temporal.Payloads.Default

namespace Temporal.Test.DefaultPayloads

open Temporal.Payloads

namespace Default

export Temporal.Payloads.Default (
  array arrayValue bool boolValue int8 int16 int32 int32Value int64 jsonValue
  list option optionValue pair pairValue rawPayload rawPayloads string stringValue
  uint8 uint16 uint32 unit
)

end Default

private def fail (detail : String) : IO alpha :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit := do
  unless condition do fail detail

private def expectEq [BEq alpha] [Repr alpha]
    (actual expected : alpha) (detail : String) : IO Unit := do
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def expectOk [BEq alpha] [Repr alpha]
    (actual : Except Error alpha) (expected : alpha) (detail : String) : IO Unit :=
  match actual with
  | .ok value => expectEq value expected detail
  | .error error => fail s!"{detail}: valid value was rejected: {repr error}"

private def expectError
    (actual : Except Error alpha) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error => expectEq error expected detail
  | .ok _ => fail s!"{detail}: invalid payload was accepted"

private def expectRoundTrips [BEq alpha] [Repr alpha]
    (codec : Codec alpha) (values : Array alpha) (detail : String) : IO Unit := do
  for value in values do
    expectOk (codec.decode (codec.encode value)) value detail

private def onePayload
    (payloads : Payloads) (detail : String) : IO Payload := do
  let some payload := payloads.payloads[0]?
    | fail s!"{detail}: encoding omitted its payload"
  expectEq payloads.payloads.size 1 s!"{detail}: encoding changed cardinality"
  pure payload

private def jsonDocument
    (payloads : Payloads) (detail : String) : IO String := do
  let payload ← onePayload payloads detail
  expect (payload.metadata.get? "encoding" == some jsonPlainEncoding.toUTF8)
    s!"{detail}: encoding changed"
  let some document := String.fromUTF8? payload.data
    | fail s!"{detail}: JSON was not UTF-8"
  pure document

private def parseValue (document : String) : IO Temporal.Json.Value :=
  match Temporal.Json.parseValue document with
  | .ok value => pure value
  | .error error => fail s!"JSON fixture was invalid: {error}"

private def testUnitAndScalars : IO Unit := do
  let unitCodec := Default.unit "workflow input"
  expect (unitCodec.encode ()).payloads.isEmpty
    "Unit did not encode as the zero-argument contract"
  expectOk (unitCodec.decode {}) () "empty Unit input"
  expectError (unitCodec.decode { payloads := #[stringPayload "extra"] })
    (.payloadCount "workflow input" 0 1) "nonempty Unit input"

  expectRoundTrips (Default.string "name")
    #["", "hello", "quoted \"line\"\nwith\u0000nul"] "String round trip"
  expectEq (← jsonDocument ((Default.string "name").encode "a\nb") "String")
    "\"a\\nb\"" "String JSON shape"
  expectRoundTrips (Default.bool "flag") #[false, true] "Bool round trip"
  expectEq (← jsonDocument ((Default.bool "flag").encode true) "Bool")
    "true" "Bool JSON shape"

  expectRoundTrips (Default.int8 "number")
    #[(Int8.minValue), 0, Int8.maxValue] "Int8 round trip"
  expectRoundTrips (Default.int16 "number")
    #[(Int16.minValue), 0, Int16.maxValue] "Int16 round trip"
  expectRoundTrips (Default.int32 "number")
    #[(Int32.minValue), 0, Int32.maxValue] "Int32 round trip"
  expectRoundTrips (Default.int64 "number")
    #[(Int64.minValue), 0, Int64.maxValue] "Int64 round trip"
  expectRoundTrips (Default.uint8 "number")
    #[0, UInt8.ofNat 255] "UInt8 round trip"
  expectRoundTrips (Default.uint16 "number")
    #[0, UInt16.ofNat 65_535] "UInt16 round trip"
  expectRoundTrips (Default.uint32 "number")
    #[0, UInt32.ofNat 4_294_967_295] "UInt32 round trip"

private def testNullAndCombinators : IO Unit := do
  let optional := Default.option Default.stringValue "nickname"
  expectRoundTrips optional #[none, some "Ada"] "Option round trip"
  let nonePayload ← onePayload (optional.encode none) "Option none"
  expect (isNullPayload nonePayload)
    "Option.none did not use the canonical binary/null envelope"
  expectOk (optional.decode { payloads := #[jsonPayload "null"] }) none
    "json/plain null interoperability"
  expectEq (← jsonDocument (optional.encode (some "Ada")) "Option some")
    "\"Ada\"" "Option.some JSON shape"

  let strings := Default.list Default.stringValue "names"
  expectRoundTrips strings #[
    ([] : List String),
    ["one"],
    ["one", "two"]
  ] "List round trip"
  expectEq (← jsonDocument (strings.encode ["one", "two"]) "List")
    "[\"one\",\"two\"]" "List JSON shape"

  let flags := Default.array Default.boolValue "flags"
  expectRoundTrips flags #[#[], #[true], #[true, false]] "Array round trip"
  expectEq (← jsonDocument (flags.encode #[true, false]) "Array")
    "[true,false]" "Array JSON shape"

  let pair := Default.pair Default.stringValue Default.int32Value "entry"
  let expected : String × Int32 := ("line", 7)
  expectOk (pair.decode (pair.encode expected)) expected "Pair round trip"
  expectEq (← jsonDocument (pair.encode expected) "Pair")
    "[\"line\",7]" "Pair JSON shape"

  let nested := Default.array
    (Default.optionValue (Default.pairValue Default.stringValue Default.boolValue))
    "entries"
  let nestedExpected : Array (Option (String × Bool)) :=
    #[some ("first", true), none, some ("last", false)]
  expectOk (nested.decode (nested.encode nestedExpected)) nestedExpected
    "nested combinator round trip"

private def testRawValuesAndPayloads : IO Unit := do
  let value ← parseValue
    "{\"z\":[true,null,-7],\"a\":{\"text\":\"ok\"}}"
  let codec := Default.jsonValue "document"
  let decoded ← match codec.decode (codec.encode value) with
    | .ok decoded => pure decoded
    | .error error => fail s!"raw JSON value was rejected: {repr error}"
  expectEq (Lean.Json.compress decoded.toJson) (Lean.Json.compress value.toJson)
    "raw JSON value changed"

  let nullPayloadValue ← onePayload
    (codec.encode Temporal.Json.Value.null) "raw JSON null"
  expect (isNullPayload nullPayloadValue)
    "raw JSON null did not use binary/null"

  let raw : Payload := {
    metadata := ({} : Std.HashMap String ByteArray)
      |>.insert "encoding" "binary/custom".toUTF8
      |>.insert "key" "value".toUTF8
    data := ByteArray.mk #[0x00, 0xff, 0x31]
  }
  let rawCodec := Default.rawPayload "raw"
  let decodedRaw ← match rawCodec.decode (rawCodec.encode raw) with
    | .ok decoded => pure decoded
    | .error error => fail s!"raw Payload was rejected: {repr error}"
  expect (decodedRaw.metadata == raw.metadata && decodedRaw.data == raw.data)
    "raw Payload was not preserved exactly"
  expectError (rawCodec.decode {}) (.payloadCount "raw" 1 0)
    "raw Payload cardinality"

  let rawPayloads : Payloads := {
    payloads := #[raw, stringPayload "tail"]
  }
  let roundTripped ← match Default.rawPayloads.decode
      (Default.rawPayloads.encode rawPayloads) with
    | .ok decoded => pure decoded
    | .error error => fail s!"raw Payloads was rejected: {repr error}"
  expect (roundTripped.payloads.size == 2 &&
      roundTripped.payloads[0]!.data == raw.data)
    "raw Payloads identity codec changed content"

private def testDecodeFailures : IO Unit := do
  let stringCodec := Default.string "name"
  expectError (stringCodec.decode {}) (.payloadCount "name" 1 0)
    "empty scalar input"
  expectError (stringCodec.decode {
      payloads := #[stringPayload "one", stringPayload "two"]
    }) (.payloadCount "name" 1 2) "multiple scalar inputs"
  expectError (stringCodec.decode {
      payloads := #[{ metadata := {}, data := "\"name\"".toUTF8 }]
    }) (.missingEncoding 0) "missing encoding"
  expectError (stringCodec.decode {
      payloads := #[{
        metadata := ({} : Std.HashMap String ByteArray)
          |>.insert "encoding" "binary/plain".toUTF8
        data := "name".toUTF8
      }]
    }) (.unsupportedEncoding 0) "unsupported encoding"
  expectError (stringCodec.decode { payloads := #[booleanPayload true] })
    (.invalidType 0 "name") "wrong scalar JSON type"
  expectError ((Default.bool "flag").decode {
      payloads := #[jsonPayload "1"]
    }) (.invalidType 0 "flag") "wrong Bool JSON type"
  expectError ((Default.int8 "small").decode {
      payloads := #[jsonPayload "128"]
    }) (.outOfRange 0 "small") "Int8 overflow"
  expectError ((Default.int8 "small").decode {
      payloads := #[jsonPayload "-129"]
    }) (.outOfRange 0 "small") "Int8 underflow"
  expectError ((Default.uint32 "count").decode {
      payloads := #[jsonPayload "-1"]
    }) (.outOfRange 0 "count") "UInt32 negative input"
  expectError ((Default.uint32 "count").decode {
      payloads := #[jsonPayload "4294967296"]
    }) (.outOfRange 0 "count") "UInt32 overflow"
  expectError ((Default.int64 "number").decode {
      payloads := #[jsonPayload "1.0"]
    }) (.invalidType 0 "number") "floating integer token"

  let flags := Default.array Default.boolValue "flags"
  expectError (flags.decode { payloads := #[jsonPayload "[true,1]"] })
    (.invalidType 0 "flags[1]") "nested Array member type"
  expectError (flags.decode { payloads := #[jsonPayload "true"] })
    (.invalidType 0 "flags") "non-Array collection"
  let pair := Default.pair Default.stringValue Default.boolValue "entry"
  expectError (pair.decode { payloads := #[jsonPayload "[\"only\"]"] })
    (.invalidType 0 "entry") "Pair cardinality"
  expectError (pair.decode { payloads := #[jsonPayload "[\"ok\",7]"] })
    (.invalidType 0 "entry.2") "Pair member type"

  let malformedNull : Payload := {
    metadata := ({} : Std.HashMap String ByteArray)
      |>.insert "encoding" binaryNullEncoding.toUTF8
    data := ByteArray.mk #[0x00]
  }
  expectError ((Default.option Default.stringValue "optional").decode {
      payloads := #[malformedNull]
    }) (.unsupportedEncoding 0) "nonempty binary/null payload"

def run : IO Unit := do
  testUnitAndScalars
  testNullAndCombinators
  testRawValuesAndPayloads
  testDecodeFailures
  IO.println "Temporal default payload codec tests passed"

end Temporal.Test.DefaultPayloads

def main : IO Unit :=
  Temporal.Test.DefaultPayloads.run
