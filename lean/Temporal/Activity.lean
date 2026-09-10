module

public import Temporal.PayloadCodec

public section

/-!
# Typed Activity contract

An Activity definition is the shared, language-level identity and payload
contract used by Workflow callers and Worker registration.  Execution policy
and task ownership remain outside this value.
-/

namespace Temporal.Activity

/--
Stable Activity name and the codecs for its input and successful output. The
name is durable Workflow History identity and must remain safe and nonblank;
the Workflow and Worker boundaries validate it before use.
-/
structure Definition (Input Output : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output
  /-- Shared envelope pipeline applied to both arguments and successful results. -/
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

namespace Definition

def inputConverter (definition : Definition Input Output) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

def outputConverter (definition : Definition Input Output) :
    Temporal.PayloadCodec.DataConverter Output :=
  .withPayloadCodecs definition.outputCodec definition.payloadCodecs

end Definition

end Temporal.Activity
