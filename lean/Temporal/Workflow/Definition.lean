import Temporal.Payloads

/-!
# Typed Workflow definition

A Workflow definition is the shared, transport-independent contract used by
clients to start an execution and by workers to register its implementation.
The name and codecs therefore have one authoritative declaration even when the
client and worker are built in different applications.
-/

namespace Temporal.Workflow

/-- A Workflow type name together with its input and result payload codecs. -/
structure Definition (Input Result : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  resultCodec : Temporal.Payloads.Codec Result

end Temporal.Workflow
