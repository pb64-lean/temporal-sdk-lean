module

public import Temporal.PayloadCodec

public section

/-!
# Typed Nexus operation contracts

A definition is the stable Nexus service/operation identity and the converters
shared by callers and Workers. Task polling, cancellation, and settlement stay
with the Worker runtime.
-/

namespace Temporal.Nexus

/-- Shared typed contract for one Nexus operation. -/
structure Definition (Input Output : Type) where
  service : String
  operation : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

namespace Definition

def inputConverter (definition : Definition Input Output) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

def outputConverter (definition : Definition Input Output) :
    Temporal.PayloadCodec.DataConverter Output :=
  .withPayloadCodecs definition.outputCodec definition.payloadCodecs

end Definition

end Temporal.Nexus
