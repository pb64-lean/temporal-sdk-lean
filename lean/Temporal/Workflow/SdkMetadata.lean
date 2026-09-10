module

public import Temporal.Workflow.History

public section

/-!
# Workflow replay SDK-metadata compatibility

Temporal records compatibility flags on the exact successful Workflow Task
completion which first used them. Replay accumulates those flags in event
order: a flag becomes available at its recorded completion and remains
available for the rest of the run.

This SDK implements Core's ID/type determinism checks and patch visibility
upserts. Language flags are producer-specific: only an identified SDK behavior
whose semantics this engine also implements is accepted. A History which
requires any wider behavior fails closed before Workflow code handles the next
activation.
-/

namespace Temporal.Workflow.SdkMetadata

abbrev Event := Temporal.Workflow.History.Event
abbrev CompletionMetadata :=
  _root_.temporal.api.sdk.v1.WorkflowTaskCompletedMetadata

/-- Stable public identity recorded in Workflow Task completion metadata. -/
def sdkName := "temporal-sdk-lean"

/-- Version of this SDK recorded in Workflow Task completion metadata. -/
def sdkVersion := "0.1.0"

/-- Core compatibility flag for operation ID and type determinism checks. -/
def coreIdAndTypeChecks : UInt32 := 1

/-- Core compatibility flag for patch Search Attribute upserts. -/
def corePatchUpsert : UInt32 := 2

/-- Go SDK producer identity recorded in Workflow Task metadata. -/
def temporalGoSdkName : String := "temporal-go"

/-- Go's command-ordered protocol-message behavior. -/
def temporalGoProtocolMessageCommand : UInt32 := 3

/-- Go's user-data-converter-first Memo encoding behavior. -/
def temporalGoMemoUserDataConverter : UInt32 := 7

/-- A recorded replay feature which this SDK cannot implement safely. -/
inductive Error where
  | unsupportedCoreFlag
      (workflowTaskCompletedEventId : Int64) (flag : UInt32)
  | unsupportedLangFlag
      (workflowTaskCompletedEventId : Int64) (flag : UInt32)
deriving BEq, DecidableEq, Repr

/-- Compatibility flags observed through the current History frontier. -/
structure Ledger where
  private mk ::
  coreUsedFlags : Array UInt32 := #[]
  langUsedFlags : Array UInt32 := #[]
  recordedSdkName : Option String := none
  recordedSdkVersion : Option String := none
deriving BEq, DecidableEq, Repr

/-- The empty beginning-of-run compatibility ledger. -/
def Ledger.empty : Ledger := {}

/-- Whether a supported Core behavior is active at this replay frontier. -/
def Ledger.hasCoreFlag (ledger : Ledger) (flag : UInt32) : Bool :=
  ledger.coreUsedFlags.contains flag

/-- Whether a producer-specific language behavior is active. -/
def Ledger.hasLangFlag (ledger : Ledger) (flag : UInt32) : Bool :=
  ledger.langUsedFlags.contains flag

/-- Whether this engine implements the Core behavior identified by `flag`. -/
def isSupportedCoreFlag (flag : UInt32) : Bool :=
  flag == coreIdAndTypeChecks || flag == corePatchUpsert

/--
Language flag numbers have meaning only within the SDK named by the same
metadata stream. Lean implements Go's command-ordered protocol messages at its
Update boundary. Its Workflow API also consumes already-canonical Memo
payloads, preserving the result of Go's user-converter-first encoding without
rerunning either converter during replay.
-/
def isSupportedLangFlag (producer : Option String) (flag : UInt32) : Bool :=
  producer == some temporalGoSdkName &&
    (flag == temporalGoProtocolMessageCommand ||
      flag == temporalGoMemoUserDataConverter)

private def insertFlag (flags : Array UInt32) (flag : UInt32) : Array UInt32 :=
  if flags.contains flag then flags else flags.push flag

private def Ledger.observeMetadata
    (ledger : Ledger)
    (workflowTaskCompletedEventId : Int64)
    (metadata : CompletionMetadata) : Except Error Ledger := do
  let recordedSdkName :=
    if metadata.sdk_name.isEmpty then ledger.recordedSdkName
    else some metadata.sdk_name
  let recordedSdkVersion :=
    if metadata.sdk_version.isEmpty then ledger.recordedSdkVersion
    else some metadata.sdk_version
  let coreUsedFlags ← metadata.core_used_flags.foldlM (fun flags flag => do
    unless isSupportedCoreFlag flag do
      throw (.unsupportedCoreFlag workflowTaskCompletedEventId flag)
    pure (insertFlag flags flag)) ledger.coreUsedFlags
  let langUsedFlags ← metadata.lang_used_flags.foldlM (fun flags flag => do
    unless isSupportedLangFlag recordedSdkName flag do
      throw (.unsupportedLangFlag workflowTaskCompletedEventId flag)
    pure (insertFlag flags flag))
      ledger.langUsedFlags
  pure { coreUsedFlags, langUsedFlags, recordedSdkName, recordedSdkVersion }

/-- Metadata for the next successful completion, omitting unchanged identity. -/
def Ledger.nextCompletionMetadata
    (ledger : Ledger) (coreUsedFlags : Array UInt32) : CompletionMetadata := {
  core_used_flags := coreUsedFlags
  lang_used_flags := #[]
  sdk_name := if ledger.recordedSdkName == some sdkName then "" else sdkName
  sdk_version :=
    if ledger.recordedSdkVersion == some sdkVersion then "" else sdkVersion
}

/--
Observe one History event. Only a successful Workflow Task completion changes
the ledger; every flag on that exact completion is validated atomically.
-/
def Ledger.observeEvent
    (ledger : Ledger) (event : Event) : Except Error Ledger := do
  if event.event_type != Temporal.Proto.eventWorkflowTaskCompleted then
    pure ledger
  else
    match event.attributes with
    | some (.workflow_task_completed_event_attributes attributes) =>
        match attributes.sdk_metadata with
        | some metadata =>
            ledger.observeMetadata event.event_id metadata
        | none => pure ledger
    | _ => pure ledger

/-- Observe replayed completion metadata cumulatively in History order. -/
def Ledger.observeEvents
    (ledger : Ledger) (events : Array Event) : Except Error Ledger :=
  events.foldlM Ledger.observeEvent ledger

/-- Validate every completion in an event window without advancing a ledger. -/
def validateEvents (events : Array Event) : Except Error Unit := do
  let _ ← Ledger.empty.observeEvents events
  pure ()

/--
Observe the metadata on one exact Workflow Task completion. Other completions
in the supplied event window do not affect the returned ledger.
-/
def Ledger.observeCompletionAt
    (ledger : Ledger)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error Ledger :=
  events.foldlM (fun ledger event =>
    if event.event_id == workflowTaskCompletedEventId then
      ledger.observeEvent event
    else
      pure ledger) ledger

/--
Whether a supported Core flag was recorded on one exact completion. Invalid
metadata on that completion is returned as a typed compatibility error.
-/
def coreFlagAt
    (flag : UInt32)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error Bool := do
  let ledger ← Ledger.empty.observeCompletionAt
    workflowTaskCompletedEventId events
  pure (ledger.hasCoreFlag flag)

end Temporal.Workflow.SdkMetadata
