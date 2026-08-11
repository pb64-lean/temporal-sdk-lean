import Temporal.Identifiers
import Temporal.Proto.Wire

/-!
# Context propagation

Context propagation uses Temporal's canonical Header message. Propagators own
the conversion between an application context and a set of payload-valued
fields; this module supplies validation and explicit collision semantics.
No process-local state is consulted, so extraction is safe during replay.
-/

namespace Temporal.ContextPropagation

abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev Header := _root_.temporal.api.common.v1.Header
abbrev Fields := Std.HashMap String Payload

inductive CollisionPolicy where
  /-- Keep a caller-supplied field when the propagator emits the same key. -/
  | preserve
  /-- Replace a caller-supplied field with the propagated value. -/
  | overwrite
  /-- Fail rather than silently choosing one value. -/
  | reject
deriving BEq, DecidableEq, Repr

inductive Error where
  | unsafeKey (key : String)
  | collision (key : String)
  | encode (detail : String)
  | decode (detail : String)
deriving BEq, Repr

/-- A typed, replay-safe conversion between application context and Headers. -/
structure Propagator (Context : Type) where
  encode : Context → Except String Fields
  decode : Fields → Except String Context

private def validateFields (fields : Fields) : Except Error Unit := do
  for (key, _) in fields.toList do
    unless Temporal.Identifiers.isSafeNonBlank key do
      throw (.unsafeKey key)

/-- Inject context into an optional Header under an explicit collision policy. -/
def Propagator.inject
    (propagator : Propagator Context)
    (context : Context)
    (header : Option Header := none)
    (collisionPolicy : CollisionPolicy := .reject) :
    Except Error Header := do
  let propagated ← propagator.encode context |>.mapError Error.encode
  validateFields propagated
  let initial := header.map (·.fields) |>.getD {}
  let fields ← propagated.toList.foldlM (fun fields (key, value) => do
    if fields.contains key then
      match collisionPolicy with
      | .preserve => pure fields
      | .overwrite => pure (fields.insert key value)
      | .reject => throw (.collision key)
    else
      pure (fields.insert key value)) initial
  pure { fields }

/-- Extract typed context from an absent or present canonical Header. -/
def Propagator.extract
    (propagator : Propagator Context)
    (header : Option Header) : Except Error Context := do
  let fields := header.map (·.fields) |>.getD {}
  validateFields fields
  propagator.decode fields |>.mapError Error.decode

end Temporal.ContextPropagation
