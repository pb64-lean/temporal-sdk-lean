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
  let storeContexts ← IO.mkRef (#[] : Array Temporal.ExternalStorage.StoreContext)
  let next ← IO.mkRef (0 : Nat)
  let driver : Temporal.ExternalStorage.Driver := {
    name := "acme:memory"
    type := "MemoryDriver"
    store := fun context payloads => do
      storeContexts.modify (·.push context)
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
  let originals : Temporal.Payloads.Payloads := {
    payloads := #[
      { data := ByteArray.mk #[1, 2, 3] },
      { data := ByteArray.mk #[4, 5] }
    ]
    «Unknown.Fields» := (Std.HashMap.emptyWithCapacity 1).insert 99
      #[Protobuf.Encoding.ProtoVal.LEN (ByteSlice.ofByteArray "future-field".toUTF8)]
  }
  let references ← match ← Temporal.ExternalStorage.store config {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowId := "workflow-1"
      })
    } originals with
    | .ok references => pure references
    | .error error => fail s!"external store failed: {repr error}"
  expect (references.payloads.size == 2 &&
      references.payloads.all Temporal.ExternalStorage.isReference &&
      Temporal.ExternalStorage.Config.driverTypes config == #["MemoryDriver"])
    "external store changed cardinality or omitted driver visibility"
  expect ((← storeContexts.get)[0]? == some {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowId := "workflow-1"
      })
    })
    "external storage driver lost its typed Workflow target"
  let restored ← match ← Temporal.ExternalStorage.retrieve config references with
    | .ok restored => pure restored
    | .error error => fail s!"external retrieval failed: {repr error}"
  expect (samePayloads restored.payloads originals.payloads)
    "external storage did not restore exact Payload order and content"
  expect (restored.«Unknown.Fields».contains 99)
    "external storage dropped an unknown Payloads field"
  let stringCodec : Temporal.Payloads.Codec String := {
    encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
    decode := fun payloads => Temporal.Payloads.stringAt payloads.payloads 0 "value"
  }
  let converter : Temporal.PayloadCodec.StoredDataConverter String := {
    dataConverter := .ofCodec stringCodec
    externalStorage := config
  }
  let converted ← match ← converter.encode {
      target := some (.workflow {
        temporalNamespace := "default"
        workflowId := "workflow-1"
      })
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
  let storeConcurrency ← Std.Mutex.new ((0, 0) : Nat × Nat)
  let retrieveConcurrency ← Std.Mutex.new ((0, 0) : Nat × Nat)
  let concurrentDriver (name : String) : Temporal.ExternalStorage.Driver := {
    name
    type := "ConcurrentMemoryDriver"
    store := fun _ payloads => do
      storeConcurrency.atomically do
        let (active, maximum) ← get
        let active := active + 1
        set (active, max maximum active)
      IO.sleep 50
      storeConcurrency.atomically do modify fun (active, maximum) =>
        (active - 1, maximum)
      pure (.ok <| payloads.map fun payload =>
        ({} : Std.HashMap String String).insert "data"
          ((String.fromUTF8? payload.data).getD ""))
    retrieve := fun claims => do
      retrieveConcurrency.atomically do
        let (active, maximum) ← get
        let active := active + 1
        set (active, max maximum active)
      IO.sleep 50
      retrieveConcurrency.atomically do modify fun (active, maximum) =>
        (active - 1, maximum)
      pure (.ok <| claims.map fun claim => {
        data := (claim.get? "data").getD "" |>.toUTF8
      })
  }
  let firstConcurrent := concurrentDriver "acme:concurrent-1"
  let secondConcurrent := concurrentDriver "acme:concurrent-2"
  let visibilityConfig ← match Temporal.ExternalStorage.Config.create
      #[firstConcurrent, driver, secondConcurrent] (some fun _ _ => pure none) with
    | .ok config => pure config
    | .error error => fail s!"driver visibility fixture was rejected: {repr error}"
  expect (visibilityConfig.driverTypes == #["ConcurrentMemoryDriver", "MemoryDriver"])
    "driver visibility did not retain the first occurrence of each type in registration order"
  let concurrentConfig ← match Temporal.ExternalStorage.Config.create
      #[firstConcurrent, secondConcurrent]
      (some fun _ payload => pure <| some <|
        if payload.data == originals.payloads[0]!.data then
          firstConcurrent.name
        else secondConcurrent.name)
      (payloadSizeThreshold := 1) with
    | .ok config => pure config
    | .error error => fail s!"concurrent driver fixture was rejected: {repr error}"
  let concurrentReferences ← match ← Temporal.ExternalStorage.store
      concurrentConfig {} originals with
    | .ok references => pure references
    | .error error => fail s!"concurrent driver storage failed: {repr error}"
  let (_, storeMaximum) ← storeConcurrency.atomically do pure (← get)
  expect (storeMaximum == 2)
    s!"external storage serialized independent driver batches (maximum {storeMaximum})"
  let concurrentRestored ← match ← Temporal.ExternalStorage.retrieve
      concurrentConfig concurrentReferences with
    | .ok restored => pure restored
    | .error error => fail s!"concurrent driver retrieval failed: {repr error}"
  let (_, retrieveMaximum) ← retrieveConcurrency.atomically do pure (← get)
  expect (retrieveMaximum == 2)
    "external retrieval serialized independent driver batches"
  expect (samePayloads concurrentRestored.payloads originals.payloads)
    "concurrent driver traversal changed stable payload order"
  let emptyConfig ← match Temporal.ExternalStorage.Config.create #[]
      (payloadSizeThreshold := 1) with
    | .ok config => pure config
    | .error error => fail s!"empty external storage registry was rejected: {repr error}"
  match ← Temporal.ExternalStorage.store emptyConfig {} originals with
  | .ok unchanged =>
    expect (samePayloads unchanged.payloads originals.payloads)
      "empty external storage registry changed inline payloads"
  | .error error => fail s!"empty external storage registry failed: {repr error}"
  let defaultThreshold ← match Temporal.ExternalStorage.Config.create #[driver]
      (payloadSizeThreshold := 0) with
    | .ok config => pure config
    | .error error => fail s!"zero threshold default was rejected: {repr error}"
  expect (defaultThreshold.payloadSizeThreshold ==
      Temporal.ExternalStorage.defaultPayloadSizeThreshold)
    "zero threshold did not select the canonical default"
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
