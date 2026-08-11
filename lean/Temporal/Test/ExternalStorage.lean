import Temporal.PayloadCodec

namespace Temporal.Test.ExternalStorage

private def fail (detail : String) : IO α := throw (IO.userError detail)
private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def samePayloads
    (left right : Array Temporal.ExternalStorage.Payload) : Bool :=
  left.size == right.size && (List.range left.size).all fun index =>
    match _root_.temporal.api.common.v1.Payload.encode left[index]!,
        _root_.temporal.api.common.v1.Payload.encode right[index]! with
    | .ok left, .ok right => left == right
    | _, _ => false

def run : IO Unit := do
  let reference : _root_.temporal.api.sdk.v1.ExternalStorageReference := {
    driver_name := "acme:s3"
    claim_data := ({} : Std.HashMap String String)
      |>.insert "bucket" "history"
      |>.insert "key" "payload-1"
  }
  let payload ← match Temporal.ExternalStorage.encodeReference reference 4096 with
    | .ok payload => pure payload
    | .error error => fail s!"reference encoding failed: {repr error}"
  expect (Temporal.ExternalStorage.isReference payload &&
      payload.external_payloads.size == 1 &&
      payload.external_payloads[0]!.size_bytes == 4096)
    "reference encoding omitted canonical metadata or stored size"
  let decoded ← match Temporal.ExternalStorage.decodeReference payload with
    | .ok decoded => pure decoded
    | .error error => fail s!"reference decoding failed: {repr error}"
  expect (decoded.driver_name == reference.driver_name &&
      decoded.claim_data == reference.claim_data)
    "external-storage reference did not round trip"
  match Temporal.ExternalStorage.decodeReference { payload with
      metadata := payload.metadata.insert "messageType" "other".toUTF8 } with
  | .error .notReference => pure ()
  | _ => fail "unrelated protobuf payload was accepted as a storage reference"
  let legacy := {
    payload with
    metadata := ({} : Std.HashMap String ByteArray).insert "encoding"
      "json/external-storage-reference".toUTF8
    data := "{\"driver_name\":\"acme:s3\",\"driver_claim\":{\"claim_data\":{\"key\":\"old\"}}}".toUTF8
    external_payloads := #[]
  }
  match Temporal.ExternalStorage.decodeReference legacy with
  | .ok decoded =>
      expect (decoded.driver_name == "acme:s3" &&
          decoded.claim_data.get? "key" == some "old")
        "legacy storage reference changed claim data"
  | .error error => fail s!"legacy reference decoding failed: {repr error}"
  let stored ← IO.mkRef ({} : Std.HashMap String Temporal.ExternalStorage.Payload)
  let next ← IO.mkRef (0 : Nat)
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:memory"
    type := "MemoryDriver"
    store := fun _ payloads => do
      let mut claims := #[]
      for payload in payloads do
        let id ← next.modifyGet fun value => (toString value, value + 1)
        stored.modify (·.insert id payload)
        claims := claims.push (({} : Std.HashMap String String).insert "id" id)
      pure (.ok claims)
    retrieve := fun claims => do
      let values ← stored.get
      let mut payloads := #[]
      for claim in claims do
        let some id := claim.get? "id"
          | return .error "claim omitted id"
        let some payload := values.get? id
          | return .error "claim was not found"
        payloads := payloads.push payload
      pure (.ok payloads)
  }
  let config ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 1) with
    | .ok config => pure config
    | .error error => fail s!"storage configuration failed: {repr error}"
  let originals : Temporal.Payloads.Payloads := { payloads := #[
    { data := ByteArray.mk #[1, 2, 3] },
    { data := ByteArray.mk #[4, 5] }
  ] }
  let references ← match ← Temporal.ExternalStorage.store config {
      temporalNamespace := "default"
      workflowId := "workflow-1"
    } originals with
    | .ok references => pure references
    | .error error => fail s!"external store failed: {repr error}"
  expect (references.payloads.size == 2 &&
      references.payloads.all Temporal.ExternalStorage.isReference &&
      Temporal.ExternalStorage.Config.driverTypes config == #["MemoryDriver"])
    "external store changed cardinality or omitted driver visibility"
  let restored ← match ← Temporal.ExternalStorage.retrieve config references with
    | .ok restored => pure restored
    | .error error => fail s!"external retrieval failed: {repr error}"
  expect (samePayloads restored.payloads originals.payloads)
    "external storage did not restore exact Payload order and content"
  let stringCodec : Temporal.Payloads.Codec String := {
    encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
    decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "value"
  }
  let converter : Temporal.PayloadCodec.StoredDataConverter String := {
    dataConverter := .ofCodec stringCodec
    externalStorage := config
  }
  let converted ← match ← converter.encode {
      temporalNamespace := "default"
      workflowId := "workflow-1"
    } "stored-value" with
    | .ok converted => pure converted
    | .error error => fail s!"stored converter encode failed: {repr error}"
  expect (converted.payloads.size == 1 &&
      converted.payloads.all Temporal.ExternalStorage.isReference)
    "stored converter bypassed external storage after payload conversion"
  match ← converter.decode converted with
  | .ok "stored-value" => pure ()
  | .ok value => fail s!"stored converter returned {value}"
  | .error error => fail s!"stored converter decode failed: {repr error}"
  match Temporal.ExternalStorage.Config.create #[driver, { driver with
      name := "acme:memory-2" }] with
  | .error .selectorRequired => pure ()
  | _ => fail "multiple storage drivers were accepted without a selector"
  match Temporal.ExternalStorage.Config.create #[{ driver with type := "\n" }] with
  | .error (.unsafeDriverType "acme:memory" "\n") => pure ()
  | _ => fail "unsafe storage driver type was accepted"
  let unregistered ← match Temporal.ExternalStorage.Config.create #[driver]
      (some fun _ _ => pure (some "missing")) (payloadSizeThreshold := 1) with
    | .ok config => pure config
    | .error error => fail s!"selector fixture was rejected: {repr error}"
  match ← Temporal.ExternalStorage.store unregistered {} originals with
  | .error (.unregisteredDriver "missing") => pure ()
  | _ => fail "selector returned an unregistered storage driver"
  let badDriver := { driver with
    name := "acme:bad"
    store := fun _ _ => pure (.ok #[])
  }
  let badConfig ← match Temporal.ExternalStorage.Config.create #[badDriver]
      (payloadSizeThreshold := 1) with
    | .ok config => pure config
    | .error error => fail s!"cardinality fixture was rejected: {repr error}"
  match ← Temporal.ExternalStorage.store badConfig {} originals with
  | .error (.driverCardinality "acme:bad" "store" 2 0) => pure ()
  | _ => fail "storage driver cardinality mismatch was accepted"
  IO.println "Temporal external-storage reference tests passed"

end Temporal.Test.ExternalStorage

def main : IO Unit := Temporal.Test.ExternalStorage.run
