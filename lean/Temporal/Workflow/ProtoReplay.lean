module

public import Temporal.Api.History.V1.message
public import Temporal.Workflow.Engine

public section

/-!
# Bounded protobuf ingestion for closed Workflow replay

This boundary accepts only the canonical binary encoding of
`temporal.api.history.v1.History`. It does not interpret Temporal JSON exports
or a serialized WorkflowService response. Decoded histories run through the
production closed-history engine without a second replay implementation.
-/

namespace Temporal.Workflow.Engine

/-- Explicit resource ceilings for one serialized closed History. -/
structure ClosedProtoLimits where
  maxMessageBytes : Nat
  maxRecursionDepth : Nat
deriving Repr

/-- Keep protobuf decoding failures distinct from deterministic replay failures. -/
inductive ClosedProtoError (FrontendError : Type) where
  | decode (error : Protobuf.Encoding.ProtoError)
  | replay (error : Error FrontendError)
deriving Repr

/--
Decode and replay one canonical binary `temporal.api.history.v1.History`.

The execution and Workflow type remain canonical Temporal messages supplied
outside the serialized History, matching `replayClosed`. Both protobuf limits
are mandatory; callers choose a bound appropriate for their saved-history
corpus rather than falling back to the generated decoder's unbounded defaults.
-/
def replayClosedProto
    (temporalNamespace : String)
    (frontend : Frontend State FrontendError)
    (execution : Activation.WorkflowExecution)
    (workflowType : WireWorkflowType)
    (encodedHistory : ByteArray)
    (limits : ClosedProtoLimits) :
    Except (ClosedProtoError FrontendError) (ClosedResult State) := do
  let options := Protobuf.Encoding.DecodeOptions.withLimits
    limits.maxMessageBytes limits.maxRecursionDepth
  let history ← match
      _root_.temporal.api.history.v1.History.decodeWithOptions
        options encodedHistory with
    | .ok history => pure history
    | .error error => throw (.decode error)
  match replayClosed temporalNamespace frontend {
      execution
      workflowType
      history
    } with
  | .ok result => pure result
  | .error error => throw (.replay error)

end Temporal.Workflow.Engine
