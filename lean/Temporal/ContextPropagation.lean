module

public import Temporal.Identifiers
public import Temporal.Proto.Wire
public import Temporal.Workflow.API

public section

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

private def injectFields
    (propagator : Propagator Context) (context : Context)
    (fields : Fields) (collisionPolicy : CollisionPolicy) :
    Except String Fields := do
  let header ← propagator.inject context (some { fields }) collisionPolicy
    |>.mapError fun error => s!"{repr error}"
  pure header.fields

/--
Create a pure deterministic Workflow interceptor which propagates one typed
context across every outbound operation with a canonical Header field. The
interceptor is replay-safe because context conversion and collision handling
are both pure and run in the registered deterministic chain.
-/
def Propagator.workflowInterceptor
    (propagator : Propagator Context)
    (context : Context)
    (collisionPolicy : CollisionPolicy := .reject) :
    Temporal.Workflow.Interceptor := {
  outbound := fun action => match action with
    | .createActivity seq policy attributes scope => do
        let header ← propagator.inject context attributes.header collisionPolicy
          |>.mapError fun error => s!"{repr error}"
        pure (.createActivity seq policy { attributes with
          header := some header
        } scope)
    | .createLocalActivity seq request scope => do
        let headers ← injectFields propagator context request.headers
          collisionPolicy
        pure (.createLocalActivity seq { request with headers } scope)
    | .createChild seq attributes scope cancellationType => do
        let header ← propagator.inject context attributes.header collisionPolicy
          |>.mapError fun error => s!"{repr error}"
        pure (.createChild seq { attributes with header := some header }
          scope cancellationType)
    | .createChildPreservingControl seq attributes scope cancellationType => do
        let header ← propagator.inject context attributes.header collisionPolicy
          |>.mapError fun error => s!"{repr error}"
        pure (.createChildPreservingControl seq {
          attributes with header := some header
        } scope cancellationType)
    | .createExternalSignal seq attributes scope => do
        let header ← propagator.inject context attributes.header collisionPolicy
          |>.mapError fun error => s!"{repr error}"
        pure (.createExternalSignal seq { attributes with header := some header }
          scope)
    | action => pure action
  terminal := fun intent => match intent with
    | .continueAsNew attributes => do
        let header ← propagator.inject context attributes.header collisionPolicy
          |>.mapError fun error => s!"{repr error}"
        pure (.continueAsNew { attributes with header := some header })
    | .continueAsNewRequest request => do
        let headers ← injectFields propagator context request.headers
          collisionPolicy
        pure (.continueAsNewRequest { request with headers })
    | intent => pure intent
}

end Temporal.ContextPropagation
