import Temporal.PayloadCodec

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
  /-- Shared envelope pipeline applied to arguments and successful results. -/
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

namespace Definition

def inputConverter (definition : Definition Input Result) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

def resultConverter (definition : Definition Input Result) :
    Temporal.PayloadCodec.DataConverter Result :=
  .withPayloadCodecs definition.resultCodec definition.payloadCodecs

end Definition

end Temporal.Workflow
