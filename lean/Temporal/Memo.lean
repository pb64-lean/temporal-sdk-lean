module

public import Temporal.Identifiers
public import Temporal.Payloads

public section

/-!
# Typed Workflow Memo values

Memo is a generated map from names to individual Payload messages. This module
binds each name to an application codec, requires the codec's singular Memo
value contract, and retains Temporal's default-Payload deletion convention.
-/

namespace Temporal.Memo

abbrev Wire := _root_.temporal.api.common.v1.Memo
abbrev Payload := _root_.temporal.api.common.v1.Payload

inductive Error where
  | invalidKey (name : String)
  | payloadCount (name : String) (actual : Nat)
  | reservedUnsetPayload (name : String)
  | decode (name : String) (error : Temporal.Payloads.Error)
deriving BEq, DecidableEq, Repr

/-- A Memo name paired with its application value codec. -/
structure Key (α : Type) where
  private mk ::
  name : String
  codec : Temporal.Payloads.Codec α

/-- One typed Memo value suitable for Start-like requests. -/
structure Value where
  private mk ::
  name : String
  payload : Payload

/-- One typed Memo set or delete operation. -/
structure Update where
  private mk ::
  name : String
  payload : Payload

/-- Temporal uses the protobuf-default Payload to delete one Memo field. -/
def isUnsetPayload (payload : Payload) : Bool :=
  payload.metadata.isEmpty && payload.data.isEmpty

/-- Validate a Memo name and bind it to one typed codec. -/
def key
    (name : String) (codec : Temporal.Payloads.Codec α) :
    Except Error (Key α) := do
  unless Temporal.Identifiers.isSafeNonBlank name do
    throw (.invalidKey name)
  pure { name, codec }

/-- Encode exactly one nondefault Payload for this Memo key. -/
def Key.value (key : Key α) (value : α) : Except Error Value := do
  let payloads := key.codec.encode value
  unless payloads.payloads.size == 1 do
    throw (.payloadCount key.name payloads.payloads.size)
  let some payload := payloads.payloads[0]?
    | throw (.payloadCount key.name 0)
  if isUnsetPayload payload then throw (.reservedUnsetPayload key.name)
  pure { name := key.name, payload }

/-- Turn a typed initial value into a Memo set update. -/
def Value.update (value : Value) : Update :=
  { name := value.name, payload := value.payload }

/-- Delete this key during a Workflow Memo upsert. -/
def Key.unset (key : Key α) : Update :=
  { name := key.name, payload := {} }

/-- Decode this key from canonical Memo; absent and deleted fields are `none`. -/
def Key.get (key : Key α) (memo : Wire) : Except Error (Option α) := do
  let some payload := memo.fields.get? key.name
    | pure none
  if isUnsetPayload payload then pure none
  else
    match key.codec.decode { payloads := #[payload] } with
    | .ok value => pure (some value)
    | .error error => throw (.decode key.name error)

/-- Build generated initial Memo fields; later duplicate names replace earlier ones. -/
def ofValues (values : Array Value) : Wire := {
  fields := values.foldl
    (fun fields value => fields.insert value.name value.payload) {}
}

/-- Build generated Memo updates, including default-Payload deletion entries. -/
def ofUpdates (updates : Array Update) : Wire := {
  fields := updates.foldl
    (fun fields update => fields.insert update.name update.payload) {}
}

end Temporal.Memo
