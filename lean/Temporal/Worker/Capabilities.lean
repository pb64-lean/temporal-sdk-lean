import Temporal.Proto.WorkerWire

/-!
# Worker protocol capability advertisement

The generated protobuf schema is intentionally wider than the protocol surface
implemented by this SDK.  This module is the single source of truth for the
metadata sent with Workflow Task completions.  Empty feature-flag arrays are
significant: the Worker must not claim Core or language features merely because
their fields exist in the generated messages.
-/

namespace Temporal.Worker.Capabilities

abbrev CompletionMetadata :=
  _root_.temporal.api.sdk.v1.WorkflowTaskCompletedMetadata

/-- Stable SDK name recorded by the Temporal service. -/
def sdkName : String := "temporal-sdk-lean"

/-- SDK release identifier advertised on Workflow Task completions. -/
def sdkVersion : String := "0.1.0"

/--
Metadata for the currently implemented protocol surface.  Used-feature flags
are added only alongside the engine behavior they denote; an empty collection
is the correct compatibility claim for the baseline non-sticky engine.
-/
def workflowTaskCompletedMetadata : CompletionMetadata := {
  core_used_flags := #[]
  lang_used_flags := #[]
  sdk_name := sdkName
  sdk_version := sdkVersion
}

end Temporal.Worker.Capabilities
