import Temporal.Proto.WorkerWire

/-!
# Worker protocol capability advertisement

The generated protobuf schema is intentionally wider than the protocol surface
implemented by this SDK.  This module is the single source of truth for the
metadata sent with Workflow Task completions. Feature flags are emitted only
when the corresponding behavior is first used; otherwise the arrays remain
empty.
-/

namespace Temporal.Worker.Capabilities

abbrev CompletionMetadata :=
  _root_.temporal.api.sdk.v1.WorkflowTaskCompletedMetadata

/-- Stable SDK name recorded by the Temporal service. -/
def sdkName : String := "temporal-sdk-lean"

/-- SDK release identifier advertised on Workflow Task completions. -/
def sdkVersion : String := "0.1.0"

/--
Metadata for the currently implemented protocol surface and the Core flags
first used by this Workflow Task.
-/
def workflowTaskCompletedMetadataWithCoreFlags
    (coreUsedFlags : Array UInt32) : CompletionMetadata := {
  core_used_flags := coreUsedFlags
  lang_used_flags := #[]
  sdk_name := sdkName
  sdk_version := sdkVersion
}

def workflowTaskCompletedMetadata : CompletionMetadata :=
  workflowTaskCompletedMetadataWithCoreFlags #[]

end Temporal.Worker.Capabilities
