module

public import Temporal.PayloadCodec

public section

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

/-- Shared typed contract for one Workflow Signal. -/
structure SignalDefinition (Input : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

def SignalDefinition.inputConverter (definition : SignalDefinition Input) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

/-- Shared typed contract for one Workflow Query. -/
structure QueryDefinition (Input Output : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

def QueryDefinition.inputConverter (definition : QueryDefinition Input Output) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

def QueryDefinition.outputConverter (definition : QueryDefinition Input Output) :
    Temporal.PayloadCodec.DataConverter Output :=
  .withPayloadCodecs definition.outputCodec definition.payloadCodecs

/-- Shared typed contract for one Workflow Update. -/
structure UpdateDefinition (Input Output : Type) where
  name : String
  inputCodec : Temporal.Payloads.Codec Input
  outputCodec : Temporal.Payloads.Codec Output
  payloadCodecs : Temporal.PayloadCodec.Chain := .empty

def UpdateDefinition.inputConverter (definition : UpdateDefinition Input Output) :
    Temporal.PayloadCodec.DataConverter Input :=
  .withPayloadCodecs definition.inputCodec definition.payloadCodecs

def UpdateDefinition.outputConverter (definition : UpdateDefinition Input Output) :
    Temporal.PayloadCodec.DataConverter Output :=
  .withPayloadCodecs definition.outputCodec definition.payloadCodecs

end Temporal.Workflow
