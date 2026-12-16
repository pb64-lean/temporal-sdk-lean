module

public import Temporal.Identifiers
public import Temporal.ExternalStorage
public import Temporal.Payloads

public section

/-!
# Payload codec pipelines

Payload converters map application values to canonical Payloads. Payload
codecs are a distinct, ordered byte-envelope layer used for compression,
encryption, or external codec compatibility. Unlike the historical
`Payloads.Codec.encode`, codec stages are fallible and may change payload
cardinality, so failures remain explicit in `DataConverter`.
-/

namespace Temporal.PayloadCodec

abbrev Payload := Temporal.Payloads.Payload
abbrev Payloads := Temporal.Payloads.Payloads

inductive Direction where
  | encode
  | decode
deriving BEq, DecidableEq, Repr

structure Limits where
  maximumPayloads : Nat := 1000
  maximumPayloadBytes : Nat := 4 * 1024 * 1024
  maximumTotalBytes : Nat := 4 * 1024 * 1024
deriving BEq, Repr

inductive Error where
  | unsafeStageName (name : String)
  | duplicateStageName (name : String)
  | stageFailure (direction : Direction) (stage : String) (detail : String)
  | payloadCountExceeded
      (direction : Direction) (stage : String) (limit actual : Nat)
  | payloadSizeExceeded
      (direction : Direction) (stage : String) (index limit actual : Nat)
  | totalSizeExceeded
      (direction : Direction) (stage : String) (limit actual : Nat)
  | invalidPayload (direction : Direction) (stage : String) (index : Nat)
  | payloadConversion (error : Temporal.Payloads.Error)
  | externalStorage (error : Temporal.ExternalStorage.Error)
deriving BEq, Repr

/-- One named, cardinality-preserving or cardinality-changing codec stage. -/
structure Stage where
  name : String
  encode : Array Payload → Except String (Array Payload)
  decode : Array Payload → Except String (Array Payload)

private def encodedSize?
    (payload : Payload) : Option Nat :=
  match _root_.temporal.api.common.v1.Payload.encode payload with
  | .ok bytes => some bytes.size
  | .error _ => none

private def validate
    (limits : Limits) (direction : Direction) (stage : String)
    (payloads : Array Payload) : Except Error Unit := do
  if payloads.size > limits.maximumPayloads then
    throw (.payloadCountExceeded direction stage limits.maximumPayloads
      payloads.size)
  let mut total := 0
  for index in List.range payloads.size do
    let some payload := payloads[index]?
      | throw (.invalidPayload direction stage index)
    let some size := encodedSize? payload
      | throw (.invalidPayload direction stage index)
    if size > limits.maximumPayloadBytes then
      throw (.payloadSizeExceeded direction stage index
        limits.maximumPayloadBytes size)
    total := total + size
    if total > limits.maximumTotalBytes then
      throw (.totalSizeExceeded direction stage limits.maximumTotalBytes total)

private def validateStage (stage : Stage) : Except Error Unit :=
  unless Temporal.Identifiers.isSafeNonBlank stage.name do
    throw (.unsafeStageName stage.name)

structure Chain where
  stages : Array Stage := #[]
  limits : Limits := {}

namespace Chain

def create
    (stages : Array Stage) (limits : Limits := {}) : Except Error Chain := do
  let mut names : Std.HashSet String := {}
  for stage in stages do
    validateStage stage
    if names.contains stage.name then throw (.duplicateStageName stage.name)
    names := names.insert stage.name
  pure { stages, limits }

def empty : Chain := {}

private def applyStage
    (chain : Chain) (direction : Direction) (stage : Stage)
    (payloads : Array Payload) : Except Error (Array Payload) := do
  validate chain.limits direction s!"before:{stage.name}" payloads
  let transformed ← (match direction with
      | .encode => stage.encode payloads
      | .decode => stage.decode payloads)
    |>.mapError fun detail => .stageFailure direction stage.name detail
  validate chain.limits direction stage.name transformed
  pure transformed

/-- Encode in declaration order. -/
def encode (chain : Chain) (payloads : Payloads) : Except Error Payloads := do
  validate chain.limits .encode "input" payloads.payloads
  let encoded ← chain.stages.foldlM
    (fun current stage => chain.applyStage .encode stage current)
    payloads.payloads
  pure { payloads with payloads := encoded }

/-- Decode in reverse declaration order. -/
def decode (chain : Chain) (payloads : Payloads) : Except Error Payloads := do
  validate chain.limits .decode "input" payloads.payloads
  let decoded ← chain.stages.reverse.foldlM
    (fun current stage => chain.applyStage .decode stage current)
    payloads.payloads
  pure { payloads with payloads := decoded }

end Chain

/--
A typed payload converter followed by a fallible raw codec chain. Existing
typed codecs lift without behavioral change through `ofCodec`.
-/
structure DataConverter (α : Type) where
  payloadConverter : Temporal.Payloads.Codec α
  payloadCodecs : Chain := .empty

namespace DataConverter

def ofCodec (codec : Temporal.Payloads.Codec α) : DataConverter α := {
  payloadConverter := codec
}

def withPayloadCodecs
    (codec : Temporal.Payloads.Codec α) (payloadCodecs : Chain) :
    DataConverter α := {
  payloadConverter := codec
  payloadCodecs
}

def encode (converter : DataConverter α) (value : α) : Except Error Payloads :=
  converter.payloadCodecs.encode (converter.payloadConverter.encode value)

def decode
    (converter : DataConverter α) (payloads : Payloads) : Except Error α := do
  let decoded ← converter.payloadCodecs.decode payloads
  converter.payloadConverter.decode decoded
    |>.mapError Error.payloadConversion

end DataConverter

/--
An application converter with asynchronous external claim-check storage.
Conversion remains ordered: encode converts and codecs before storage, while
decode retrieves before reversing codecs and converting the application value.
-/
structure StoredDataConverter (α : Type) where
  dataConverter : DataConverter α
  externalStorage : Temporal.ExternalStorage.Config

namespace StoredDataConverter

def encode
    (converter : StoredDataConverter α)
    (context : Temporal.ExternalStorage.StoreContext) (value : α) :
    IO (Except Error Payloads) := do
  let encoded ← match converter.dataConverter.encode value with
    | .ok encoded => pure encoded
    | .error error => return .error error
  match ← Temporal.ExternalStorage.store converter.externalStorage context encoded with
  | .ok stored => pure (.ok stored)
  | .error error => pure (.error (.externalStorage error))

def decode
    (converter : StoredDataConverter α) (payloads : Payloads) :
    IO (Except Error α) := do
  let restored ← match ←
      Temporal.ExternalStorage.retrieve converter.externalStorage payloads with
    | .ok restored => pure restored
    | .error error => return .error (.externalStorage error)
  pure (converter.dataConverter.decode restored)

def driverTypes (converter : StoredDataConverter α) : Array String :=
  converter.externalStorage.driverTypes

end StoredDataConverter

end Temporal.PayloadCodec
