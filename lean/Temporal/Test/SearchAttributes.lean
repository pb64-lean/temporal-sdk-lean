import Temporal.SearchAttributes

namespace Temporal.Test.SearchAttributes

open Temporal.SearchAttributes

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def dataString (payload : Payload) : String :=
  (String.fromUTF8? payload.data).getD "<invalid UTF-8>"

private def expectType
    (wire : Wire) (name typeName document : String) : IO Unit := do
  let some payload := wire.indexed_fields.get? name
    | fail s!"typed Search Attribute '{name}' was omitted"
  expect (payload.metadata.get? "encoding" == some "json/plain".toUTF8 &&
      payload.metadata.get? "type" == some typeName.toUTF8 &&
      payload.metadata.size == 2 && dataString payload == document)
    s!"typed Search Attribute '{name}' changed its canonical envelope"

private def testCanonicalTypes : IO Unit := do
  let text ← getOk "Text key failed" <| textKey "Description"
  let keyword ← getOk "Keyword key failed" <| keywordKey "Tenant"
  let boolean ← getOk "Bool key failed" <| boolKey "Enabled"
  let integer ← getOk "Int key failed" <| intKey "Attempt"
  let double ← getOk "Double key failed" <| doubleKey "Score"
  let datetime ← getOk "Datetime key failed" <| datetimeKey "DueAt"
  let keywordList ← getOk "KeywordList key failed" <|
    keywordListKey "Regions"
  let dueAt ← match Std.Time.DateTime.fromISO8601String
      "2026-08-11T09:30:00Z" with
    | .ok value => pure value
    | .error error => fail s!"test Datetime failed to parse: {error}"
  let textValue ← getOk "Text value failed" <| text.value "invoice \"ready\""
  let keywordValue ← getOk "Keyword value failed" <| keyword.value "tenant-a"
  let boolValue ← getOk "Bool value failed" <| boolean.value true
  let intValue ← getOk "Int value failed" <| integer.value (-17)
  let doubleValue ← getOk "Double value failed" <| double.value 1.5
  let datetimeValue ← getOk "Datetime value failed" <| datetime.value dueAt
  let keywordListValue ← getOk "KeywordList value failed" <|
    keywordList.value #["us-east", "eu-west"]
  let values := #[textValue, keywordValue, boolValue, intValue,
    doubleValue, datetimeValue, keywordListValue]
  let wire := ofValues values
  expectType wire "Description" "Text" "\"invoice \\\"ready\\\"\""
  expectType wire "Tenant" "Keyword" "\"tenant-a\""
  expectType wire "Enabled" "Bool" "true"
  expectType wire "Attempt" "Int" "-17"
  expectType wire "Score" "Double" "1.500000"
  expectType wire "DueAt" "Datetime" "\"2026-08-11T09:30:00.000000000Z\""
  expectType wire "Regions" "KeywordList" "[\"us-east\",\"eu-west\"]"
  let readDueAt ← getOk "Datetime read failed" <| datetime.get wire
  expect ((← getOk "Text read failed" <| text.get wire) ==
      some "invoice \"ready\"" &&
      (← getOk "Keyword read failed" <| keyword.get wire) == some "tenant-a" &&
      (← getOk "Bool read failed" <| boolean.get wire) == some true &&
      (← getOk "Int read failed" <| integer.get wire) == some (-17) &&
      (← getOk "Double read failed" <| double.get wire) == some 1.5 &&
      readDueAt.any (·.toLeanDateTimeWithZoneString ==
        dueAt.toLeanDateTimeWithZoneString) &&
      (← getOk "KeywordList read failed" <| keywordList.get wire) ==
        some #["us-east", "eu-west"])
    "typed Search Attribute reads changed a canonical value"
  for value in #[0.0000001, -0.0000001, -0.0, 1.2345678901234567, 1.0e300,
      Float.ofBits 1, Float.ofBits 0x8000000000000001,
      Float.ofBits 0x000fffffffffffff, Float.ofBits 0x0010000000000000,
      Float.ofBits 0x7fefffffffffffff, Float.ofBits 0xffefffffffffffff] do
    let encoded ← getOk "precise Double encoding failed" <| double.value value
    let some decoded ← getOk "precise Double read failed" <| double.get (ofValues #[encoded])
      | fail "Double value was lost"
    expect (decoded.toBits == value.toBits)
      s!"Double bits {value.toBits} changed to {decoded.toBits} via {dataString encoded.payload}"
  let peerPayload := Temporal.Payloads.stringPayload "2026-08-11T09:30:00.123Z"
  let peerDatetime : Wire := {
    indexed_fields := ({} : Std.HashMap String Payload).insert "DueAt" {
      peerPayload with
      metadata := peerPayload.metadata.insert "type" "Datetime".toUTF8
    }
  }
  let peerDueAt ← getOk "peer Datetime read failed" <| datetime.get peerDatetime
  expect (peerDueAt.any (·.toLeanDateTimeWithZoneString ==
      "2026-08-11T09:30:00.123000000Z"))
    "typed Search Attribute read rejected a peer RFC3339 fractional Datetime"

private def testUpdatesAndReplacement : IO Unit := do
  let key ← getOk "Keyword key failed" <| keywordKey "Tenant"
  let first ← getOk "first Keyword failed" <| key.value "old"
  let second ← getOk "second Keyword failed" <| key.value "new"
  let values := ofValues #[first, second]
  expectType values "Tenant" "Keyword" "\"new\""
  let updates := ofUpdates #[second.update, key.unset]
  let some payload := updates.indexed_fields.get? "Tenant"
    | fail "typed Search Attribute unset was omitted"
  expect (Temporal.Payloads.isNullPayload payload && payload.metadata.size == 1 &&
      !payload.metadata.contains "type")
    "typed Search Attribute unset did not use the canonical null envelope"
  expect ((← getOk "unset read failed" <| key.get updates).isNone)
    "typed Search Attribute unset decoded as a present value"

private def testValidation : IO Unit := do
  match keywordKey " \t" with
  | .error (.invalidKey " \t") => pure ()
  | _ => fail "blank typed Search Attribute key was accepted"
  let integer ← getOk "Int key failed" <| intKey "Attempt"
  match integer.value 9_223_372_036_854_775_808 with
  | .error (.integerOutOfRange "Attempt") => pure ()
  | _ => fail "out-of-range typed Search Attribute Int was accepted"
  let double ← getOk "Double key failed" <| doubleKey "Score"
  match double.value (0.0 / 0.0) with
  | .error (.nonfiniteDouble "Score") => pure ()
  | _ => fail "non-finite typed Search Attribute Double was accepted"
  let keyword ← getOk "Keyword key failed" <| keywordKey "Tenant"
  let payload := Temporal.Payloads.stringPayload "tenant-a"
  let wrongType : Wire := {
    indexed_fields := ({} : Std.HashMap String Payload).insert "Tenant" {
      payload with metadata := payload.metadata.insert "type" "Text".toUTF8
    }
  }
  match keyword.get wrongType with
  | .error (.invalidEnvelope "Tenant") => pure ()
  | _ => fail "typed Search Attribute read accepted the wrong registered type"

def run : IO Unit := do
  testCanonicalTypes
  testUpdatesAndReplacement
  testValidation
  IO.println "Temporal typed Search Attribute tests passed"

end Temporal.Test.SearchAttributes

def main : IO Unit :=
  Temporal.Test.SearchAttributes.run
