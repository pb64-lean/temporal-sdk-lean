import Temporal.PayloadCodec

namespace Temporal.Test.PayloadCodec

open Temporal.PayloadCodec

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def prefixStage (name marker : String) : Stage := {
  name
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := marker.toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    let markerBytes := marker.toUTF8
    unless payload.data.extract 0 markerBytes.size == markerBytes do
      throw s!"missing {name} envelope"
    pure { payload with data := payload.data.extract markerBytes.size payload.data.size }
}

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "string" 1 payloads.payloads.size)
    Temporal.Payloads.stringAt payloads.payloads 0 "string"
}

private def testOrderingAndTypedRoundTrip : IO Unit := do
  let chain ← getOk "valid codec chain was rejected" <|
    Chain.create #[prefixStage "compress" "C", prefixStage "encrypt" "E"]
  let converter := DataConverter.withPayloadCodecs stringCodec chain
  let encoded ← getOk "typed codec-chain encode failed" <|
    converter.encode "payload"
  let some payload := encoded.payloads[0]?
    | fail "codec-chain encode omitted its payload"
  expect (payload.data.extract 0 2 == "EC".toUTF8)
    "payload codecs did not encode in declaration order"
  let decoded ← getOk "typed codec-chain decode failed" <|
    converter.decode encoded
  expect (decoded == "payload")
    "payload codecs did not decode in reverse order"

private def testCardinalityChangingStage : IO Unit := do
  let duplicate : Stage := {
    name := "duplicate"
    encode := fun payloads => pure (payloads ++ payloads)
    decode := fun payloads =>
      if payloads.size % 2 == 0 then
        pure (payloads.extract 0 (payloads.size / 2))
      else
        throw "odd encoded cardinality"
  }
  let chain ← getOk "cardinality-changing codec was rejected" <|
    Chain.create #[duplicate]
  let original : Payloads := {
    payloads := #[Temporal.Payloads.stringPayload "a",
      Temporal.Payloads.stringPayload "b"]
  }
  let encoded ← getOk "cardinality-changing encode failed" <|
    chain.encode original
  expect (encoded.payloads.size == 4)
    "payload codec cardinality change was discarded"
  let decoded ← getOk "cardinality-changing decode failed" <|
    chain.decode encoded
  expect (decoded.payloads.size == 2)
    "payload codec did not restore original cardinality"

private def testLimits : IO Unit := do
  let countLimited ← getOk "count-limited chain creation failed" <|
    Chain.create #[] { maximumPayloads := 1 }
  match countLimited.encode {
      payloads := #[Temporal.Payloads.nullPayload, Temporal.Payloads.nullPayload]
    } with
  | .error (.payloadCountExceeded .encode "input" 1 2) => pure ()
  | _ => fail "payload-count limit did not fail at chain input"

  let sizeLimited ← getOk "size-limited chain creation failed" <|
    Chain.create #[] {
      maximumPayloadBytes := 8
      maximumTotalBytes := 64
    }
  match sizeLimited.encode {
      payloads := #[Temporal.Payloads.stringPayload "oversized"]
    } with
  | .error (.payloadSizeExceeded .encode "input" 0 8 actual) =>
      expect (actual > 8) "payload-size error reported a nonoversized value"
  | _ => fail "payload-size limit was not enforced on protobuf bytes"

  let expanding : Stage := {
    name := "expand"
    encode := fun payloads => pure <| payloads.map fun payload =>
      { payload with data := payload.data ++ ByteArray.mk (Array.replicate 64 0) }
    decode := fun payloads => pure payloads
  }
  let outputLimited ← getOk "output-limited chain creation failed" <|
    Chain.create #[expanding] {
      maximumPayloadBytes := 48
      maximumTotalBytes := 96
    }
  match outputLimited.encode { payloads := #[Temporal.Payloads.nullPayload] } with
  | .error (.payloadSizeExceeded .encode "expand" 0 48 _) => pure ()
  | _ => fail "codec output bypassed post-stage size validation"

private def testFailuresAndIdentity : IO Unit := do
  match Chain.create #[prefixStage "" "X"] with
  | .error (.unsafeStageName "") => pure ()
  | _ => fail "unsafe payload-codec stage name was accepted"
  match Chain.create #[prefixStage "same" "A", prefixStage "same" "B"] with
  | .error (.duplicateStageName "same") => pure ()
  | _ => fail "duplicate payload-codec stage names were accepted"

  let broken : Stage := {
    name := "broken"
    encode := fun _ => throw "key unavailable"
    decode := fun payloads => pure payloads
  }
  let chain ← getOk "broken codec declaration was rejected" <|
    Chain.create #[broken]
  match chain.encode {} with
  | .error (.stageFailure .encode "broken" "key unavailable") => pure ()
  | _ => fail "payload-codec failure lost stage provenance"

  let identity := DataConverter.ofCodec stringCodec
  let encoded ← getOk "identity converter encode failed" <|
    identity.encode "unchanged"
  let decoded ← getOk "identity converter decode failed" <|
    identity.decode encoded
  expect (decoded == "unchanged")
    "lifting an existing typed codec changed its behavior"

  match identity.decode {} with
  | .error (.payloadConversion (.payloadCount "string" 1 0)) => pure ()
  | _ => fail "typed payload conversion error lost provenance"

def run : IO Unit := do
  testOrderingAndTypedRoundTrip
  testCardinalityChangingStage
  testLimits
  testFailuresAndIdentity
  IO.println "Temporal payload codec tests passed"

end Temporal.Test.PayloadCodec

def main : IO Unit :=
  Temporal.Test.PayloadCodec.run
