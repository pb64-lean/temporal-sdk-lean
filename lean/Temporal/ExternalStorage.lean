module

public import Lean.Data.Json.Printer
public import Temporal.Identifiers
public import Temporal.Json
public import Temporal.Payloads
public import Temporal.Api.Sdk.V1.external_storage

public section

/-!
# Canonical external-storage payload references

This module owns the interoperable claim-check envelope used by Temporal SDKs.
The actual payload remains under a registered storage driver's custody; History
contains only the canonical upstream `ExternalStorageReference` JSON/protobuf
message and its original encoded size.
-/

namespace Temporal.ExternalStorage

abbrev Payload := Temporal.Payloads.Payload
abbrev Reference := _root_.temporal.api.sdk.v1.ExternalStorageReference

private def encodingKey := "encoding"
private def messageTypeKey := "messageType"
private def protobufJsonEncoding := "json/protobuf"
private def legacyEncoding := "json/external-storage-reference"
private def referenceMessageType :=
  "temporal.api.sdk.v1.ExternalStorageReference"

inductive Error where
  | unsafeDriverName (name : String)
  | unsafeDriverType (driver type : String)
  | notReference
  | malformedReference (detail : String)
  | invalidStoredSize (size : Nat)
  | duplicateDriverName (name : String)
  | selectorRequired
  | selectorFailure (detail : String)
  | unregisteredDriver (name : String)
  | driverFailure (driver operation detail : String)
  | driverCardinality (driver operation : String) (expected actual : Nat)
  | invalidPayload (index : Nat)
deriving BEq, Repr

/-- Workflow identity on whose behalf a payload is stored. -/
structure WorkflowTarget where
  temporalNamespace : String
  workflowType : String := ""
  workflowId : String := ""
  runId : String := ""
deriving BEq, Inhabited, Repr

/-- Standalone Activity identity on whose behalf a payload is stored. -/
structure ActivityTarget where
  temporalNamespace : String
  activityType : String := ""
  activityId : String := ""
  runId : String := ""
deriving BEq, Inhabited, Repr

inductive StoreTarget where
  | workflow (target : WorkflowTarget)
  | activity (target : ActivityTarget)
deriving BEq, Inhabited, Repr

/-- Typed execution identity available to storage placement policy and drivers. -/
structure StoreContext where
  target : Option StoreTarget := none
deriving BEq, Inhabited, Repr

abbrev Claim := Std.HashMap String String

/-- One externally owned claim-check backend. Batch cardinality is exact. -/
structure Driver where
  name : String
  /-- Stable implementation type published through Worker visibility. -/
  type : String
  /--
  Store one exact batch. Ordinary exact-Start reconciliation can submit the
  same logical payload more than once, so implementations must make such
  duplicate stores harmless. Durable prepared Starts reject external storage
  because their canonical request bytes cannot change between attempts.
  -/
  store : StoreContext → Array Payload → IO (Except String (Array Claim))
  retrieve : Array Claim → IO (Except String (Array Payload))

abbrev Selector := StoreContext → Payload → Except String (Option String)

structure Config where
  private drivers : Array Driver
  private selector : Selector
  payloadSizeThreshold : Nat := 256 * 1024

def defaultPayloadSizeThreshold : Nat := 256 * 1024

private def Config.driverIdentities (config : Config) : Array (String × String) :=
  config.drivers.map fun driver => (driver.name, driver.type)

@[no_expose] instance : BEq Config where
  beq left right :=
    left.payloadSizeThreshold == right.payloadSizeThreshold &&
      left.driverIdentities == right.driverIdentities

@[no_expose] instance : Repr Config where
  reprPrec config _ :=
    repr s!"ExternalStorage.Config(drivers := {repr config.driverIdentities}, payloadSizeThreshold := {config.payloadSizeThreshold})"

namespace Config

private def singleSelector (name : String) : Selector := fun _ _ => pure (some name)

def create
    (drivers : Array Driver) (selector : Option Selector := none)
    (payloadSizeThreshold : Nat := defaultPayloadSizeThreshold) :
    Except Error Config := do
  let mut names : Std.HashSet String := {}
  for driver in drivers do
    unless Temporal.Identifiers.isSafeNonBlank driver.name do
      throw (.unsafeDriverName driver.name)
    unless Temporal.Identifiers.isSafeNonBlank driver.type do
      throw (.unsafeDriverType driver.name driver.type)
    if names.contains driver.name then throw (.duplicateDriverName driver.name)
    names := names.insert driver.name
  let selector ← match selector, drivers with
    | some selector, _ => pure selector
    | none, #[driver] => pure (singleSelector driver.name)
    | none, #[] => pure (fun _ _ => pure none)
    | none, _ => throw .selectorRequired
  let payloadSizeThreshold := if payloadSizeThreshold == 0 then
      defaultPayloadSizeThreshold
    else payloadSizeThreshold
  pure { drivers, selector, payloadSizeThreshold }

def driverTypes (config : Config) : Array String :=
  config.drivers.foldl (init := Array.emptyWithCapacity config.drivers.size) fun types driver =>
    if types.contains driver.type then types else types.push driver.type

end Config

private def referenceJson (reference : Reference) : Lean.Json :=
  let claims := (reference.claim_data.toList.mergeSort fun left right =>
      left.1 < right.1).foldl
    (fun fields entry => fields.insert entry.1 (.str entry.2)) ∅
  .obj <| (∅ : Std.TreeMap.Raw String Lean.Json compare)
    |>.insert "driverName" (.str reference.driver_name)
    |>.insert "claimData" (.obj claims)

private def parseClaims
    (json : Lean.Json) : Except Error (Std.HashMap String String) := do
  let fields ← json.getObj?
    |>.mapError Error.malformedReference
  let some claims := fields.foldl (init := some {}) fun result key value => do
      let claims ← result
      let value ← value.getStr?.toOption
      some (claims.insert key value)
    | throw (.malformedReference "claimData values must be strings")
  pure claims

/-- Recognize the current interoperable reference envelope. -/
def isReference (payload : Payload) : Bool :=
  match payload.metadata.get? encodingKey with
  | some encoding =>
      encoding == legacyEncoding.toUTF8 ||
        (encoding == protobufJsonEncoding.toUTF8 &&
          payload.metadata.get? messageTypeKey == some referenceMessageType.toUTF8)
  | none => false

/-- Encode one upstream reference using Temporal's current JSON/protobuf form. -/
def encodeReference
    (reference : Reference) (storedSizeBytes : Nat) : Except Error Payload := do
  unless Temporal.Identifiers.isSafeNonBlank reference.driver_name do
    throw (.unsafeDriverName reference.driver_name)
  if storedSizeBytes > 9_223_372_036_854_775_807 then
    throw (.invalidStoredSize storedSizeBytes)
  let data := (Lean.Json.compress (referenceJson reference)).toUTF8
  pure {
    metadata := ({} : Std.HashMap String ByteArray)
      |>.insert encodingKey protobufJsonEncoding.toUTF8
      |>.insert messageTypeKey referenceMessageType.toUTF8
    data
    external_payloads := #[{ size_bytes := Int64.ofNat storedSizeBytes }]
  }

/-- Decode the current reference form, rejecting unrelated or malformed Payloads. -/
def decodeReference (payload : Payload) : Except Error Reference := do
  unless isReference payload do throw .notReference
  let some document := String.fromUTF8? payload.data
    | throw (.malformedReference "reference data is not UTF-8")
  let json ← Temporal.Json.parseLastWins document
    |>.mapError Error.malformedReference
  let legacy := payload.metadata.get? encodingKey == some legacyEncoding.toUTF8
  let driverField := if legacy then "driver_name" else "driverName"
  let driverName ← (json.getObjVal? driverField >>= Lean.Json.getStr?)
    |>.mapError Error.malformedReference
  unless Temporal.Identifiers.isSafeNonBlank driverName do
    throw (.unsafeDriverName driverName)
  let claimsResult : Except String Lean.Json := if legacy then do
      let claim ← json.getObjVal? "driver_claim"
      claim.getObjVal? "claim_data"
    else
      json.getObjVal? "claimData"
  let claimsJson ← claimsResult.mapError Error.malformedReference
  pure {
    driver_name := driverName
    claim_data := ← parseClaims claimsJson
  }

private def payloadSize (index : Nat) (payload : Payload) : Except Error Nat :=
  match _root_.temporal.api.common.v1.Payload.encode payload with
  | .ok encoded => pure encoded.size
  | .error _ => throw (.invalidPayload index)

private def driver? (config : Config) (name : String) : Option Driver :=
  config.drivers.find? (·.name == name)

private def callStore
    (driver : Driver) (context : StoreContext) (payloads : Array Payload) :
    IO (Except Error (Array Claim)) := do
  let result ← try driver.store context payloads
    catch _ => pure (.error "driver threw unexpectedly")
  pure <| result.mapError fun detail => .driverFailure driver.name "store" detail

private def callRetrieve
    (driver : Driver) (claims : Array Claim) :
    IO (Except Error (Array Payload)) := do
  let result ← try driver.retrieve claims
    catch _ => pure (.error "driver threw unexpectedly")
  pure <| result.mapError fun detail => .driverFailure driver.name "retrieve" detail

/--
Replace threshold-eligible Payloads selected for external custody with canonical
claim references. Drivers receive one stable-order batch each and must return
one claim per input; unrelated Payloads retain their exact positions.
-/
def store
    (config : Config) (context : StoreContext)
    (payloads : Temporal.Payloads.Payloads) :
    IO (Except Error Temporal.Payloads.Payloads) := do
  let mut selections : Array (Option String) := #[]
  for index in List.range payloads.payloads.size do
    let payload := payloads.payloads[index]!
    let size ← match payloadSize index payload with
      | .ok size => pure size
      | .error error => return .error error
    if isReference payload || size < config.payloadSizeThreshold then
      selections := selections.push none
    else
      let selected ← match config.selector context payload with
        | .ok selected => pure selected
        | .error detail => return .error (.selectorFailure detail)
      match selected with
      | none => selections := selections.push none
      | some name =>
          if (driver? config name).isNone then
            return .error (.unregisteredDriver name)
          selections := selections.push (some name)
  let mut result := payloads.payloads
  let mut pending : Array (Driver × Array Nat × Array Payload ×
      Task (Except IO.Error (Except Error (Array Claim)))) := #[]
  for driver in config.drivers do
    let indices := (List.range selections.size).filter fun index =>
      selections[index]? == some (some driver.name)
    if !indices.isEmpty then
      let batch := indices.toArray.map fun index => payloads.payloads[index]!
      let task ← IO.asTask (callStore driver context batch) Task.Priority.dedicated
      pending := pending.push (driver, indices.toArray, batch, task)
  let mut completed : Array (Driver × Array Nat × Array Payload ×
      Except Error (Array Claim)) := #[]
  for (driver, indices, batch, task) in pending do
    let outcome := match ← IO.wait task with
      | .ok outcome => outcome
      | .error error => .error (.driverFailure driver.name "store"
          (toString error))
    completed := completed.push (driver, indices, batch, outcome)
  for (driver, indices, batch, outcome) in completed do
    let claims ← match outcome with
      | .ok claims => pure claims
      | .error error => return .error error
    if claims.size != batch.size then
      return .error (.driverCardinality driver.name "store"
        batch.size claims.size)
    for offset in List.range indices.size do
      let index := indices[offset]!
      let storedSize ← match payloadSize index batch[offset]! with
        | .ok size => pure size
        | .error error => return .error error
      let reference : Reference := {
        driver_name := driver.name
        claim_data := claims[offset]!
      }
      let encoded ← match encodeReference reference storedSize with
        | .ok payload => pure payload
        | .error error => return .error error
      result := result.set! index encoded
  pure (.ok { payloads with payloads := result })

/-- Resolve every canonical or legacy claim reference in stable input order. -/
def retrieve
    (config : Config) (payloads : Temporal.Payloads.Payloads) :
    IO (Except Error Temporal.Payloads.Payloads) := do
  let mut references : Array (Option Reference) := #[]
  for payload in payloads.payloads do
    if isReference payload then
      match decodeReference payload with
      | .ok reference => references := references.push (some reference)
      | .error error => return .error error
    else
      references := references.push none
  for reference in references do
    if let some reference := reference then
      if (driver? config reference.driver_name).isNone then
        return .error (.unregisteredDriver reference.driver_name)
  let mut result := payloads.payloads
  let mut pending : Array (Driver × Array Nat × Array Claim ×
      Task (Except IO.Error (Except Error (Array Payload)))) := #[]
  for driver in config.drivers do
    let indices := (List.range references.size).filter fun index =>
      match references[index]? with
      | some (some reference) => reference.driver_name == driver.name
      | _ => false
    if !indices.isEmpty then
      let claims := indices.toArray.map fun index =>
        (references[index]!.getD {}).claim_data
      let task ← IO.asTask (callRetrieve driver claims) Task.Priority.dedicated
      pending := pending.push (driver, indices.toArray, claims, task)
  let mut completed : Array (Driver × Array Nat × Array Claim ×
      Except Error (Array Payload)) := #[]
  for (driver, indices, claims, task) in pending do
    let outcome := match ← IO.wait task with
      | .ok outcome => outcome
      | .error error => .error (.driverFailure driver.name "retrieve"
          (toString error))
    completed := completed.push (driver, indices, claims, outcome)
  for (driver, indices, claims, outcome) in completed do
    let restored ← match outcome with
      | .ok restored => pure restored
      | .error error => return .error error
    if restored.size != claims.size then
      return .error (.driverCardinality driver.name "retrieve"
        claims.size restored.size)
    for offset in List.range indices.size do
      result := result.set! indices[offset]! restored[offset]!
  pure (.ok { payloads with payloads := result })

end Temporal.ExternalStorage
