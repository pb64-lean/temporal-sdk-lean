module

public import Temporal.Payloads
public import Temporal.Proto.WorkerWire
public import Temporal.Workflow.Activation
public import Temporal.Workflow.History

public section

/-!
# Workflow code-evolution markers

Temporal patch decisions are persisted as `core_patch` markers.  The current
format stores a JSON-encoded patch record under `patch-data`; replay also
accepts the earlier two-detail `patch_id` / `deprecated` representation.  A
marker belongs to the Workflow Task completion whose command created it.
-/

namespace Temporal.Workflow.Patch

open Temporal.Workflow

abbrev Event := History.Event
abbrev RecordMarkerAttributes :=
  _root_.temporal.api.command.v1.RecordMarkerCommandAttributes
abbrev UpsertSearchAttributes :=
  _root_.temporal.api.command.v1.UpsertWorkflowSearchAttributesCommandAttributes

def markerName : String :=
  "core_patch"

def dataKey : String :=
  "patch-data"

def legacyIdKey : String :=
  "patch_id"

def legacyDeprecatedKey : String :=
  "deprecated"

/-- Reserved visibility field emitted by Core when its patch-upsert flag is active. -/
def versionSearchAttributeKey : String :=
  "TemporalChangeVersion"

/-- The durable decision metadata carried by one patch marker. -/
structure Marker where
  id : String
  deprecated : Bool
deriving BEq, DecidableEq, Repr

private def markerJson (id : String) (deprecated : Bool) : String :=
  "{\"id\":" ++ Payloads.jsonString id ++
    ",\"deprecated\":" ++ (if deprecated then "true" else "false") ++ "}"

/-- Build the canonical marker command used by current Temporal SDKs. -/
def markerAttributes
    (id : String) (deprecated : Bool) : RecordMarkerAttributes := {
  marker_name := markerName
  details := (Std.HashMap.emptyWithCapacity 1).insert dataKey {
    payloads := #[Payloads.jsonPayload (markerJson id deprecated)]
  }
}

def hasVersionSearchAttribute (attributes : UpsertSearchAttributes) : Bool :=
  attributes.search_attributes.any fun searchAttributes =>
    searchAttributes.indexed_fields.contains versionSearchAttributeKey

/--
Core preserves an application upsert's command position after flag 2 is active,
but strips a direct write to its reserved patch-visibility field.
-/
def sanitizeVersionSearchAttribute
    (attributes : UpsertSearchAttributes) : UpsertSearchAttributes :=
  if hasVersionSearchAttribute attributes then
    { attributes with search_attributes := some { indexed_fields := {} } }
  else
    attributes

private def sortedPatchIds (ids : Array String) : Array String :=
  (ids.toList.eraseDups.mergeSort fun left right =>
    compare left right == Ordering.lt).toArray

/-- Core-compatible cumulative patch visibility data, bounded below 2 KiB. -/
def visibilityAttributes?
    (ids : Array String) : Option UpsertSearchAttributes :=
  let payload := Payloads.stringArrayPayload (sortedPatchIds ids)
  if payload.data.size >= 2048 then
    none
  else
    let payload := { payload with
      metadata := payload.metadata.insert "type" "KeywordList".toUTF8
    }
    some {
      search_attributes := some {
        indexed_fields := (Std.HashMap.emptyWithCapacity 1).insert
          versionSearchAttributeKey payload
      }
    }

private def decodeCanonical
    (payloads : Activation.Payloads) : Except Unit Marker := do
  let some payload := payloads.payloads[0]?
    | throw ()
  let document ← match Payloads.documentOfPayload payload with
    | .ok document => pure document
    | .error _ => throw ()
  let value ← match Temporal.Json.parseValue document with
    | .ok value => pure value
    | .error _ => throw ()
  let some id := Payloads.objectString? value "id"
    | throw ()
  let deprecated ← match Payloads.objectField? value "deprecated" with
    | some (.boolean value) => pure value
    | _ => throw ()
  pure { id, deprecated }

private def decodeLegacy
    (details : Std.HashMap String Activation.Payloads) : Option Marker := do
  let idPayloads ← details.get? legacyIdKey
  let idPayload ← idPayloads.payloads[0]?
  let id ← String.fromUTF8? idPayload.data
  let deprecatedPayloads ← details.get? legacyDeprecatedKey
  let deprecatedPayload ← deprecatedPayloads.payloads[0]?
  let first : UInt8 ← deprecatedPayload.data[0]?
  some { id, deprecated := first != 0 }

/-- Decode either the canonical or historical patch marker detail format. -/
def decodeDetails?
    (details : Std.HashMap String Activation.Payloads) : Option Marker :=
  match details.get? dataKey with
  | some payloads => (decodeCanonical payloads).toOption
  | none => decodeLegacy details

inductive Error where
  | missingAttributes (eventId : Int64)
  | wrongWorkflowTaskCompletion
      (eventId expected actual : Int64)
  | malformedDetails (eventId : Int64)
deriving BEq, DecidableEq, Repr

private def indexEvent
    (workflowTaskCompletedEventId : Int64)
    (markers : Array Activation.PatchMarker)
    (event : Event) : Except Error (Array Activation.PatchMarker) := do
  if event.event_type != Temporal.Proto.eventMarkerRecorded then
    pure markers
  else
    let some (.marker_recorded_event_attributes attributes) := event.attributes
      | throw (.missingAttributes event.event_id)
    if attributes.marker_name != markerName then
      pure markers
    else
      unless attributes.workflow_task_completed_event_id ==
          workflowTaskCompletedEventId do
        throw (.wrongWorkflowTaskCompletion event.event_id
          workflowTaskCompletedEventId
          attributes.workflow_task_completed_event_id)
      let some marker := decodeDetails? attributes.details
        | throw (.malformedDetails event.event_id)
      pure (markers.push {
        id := marker.id
        deprecated := marker.deprecated
      })

/--
Index only patch markers produced by one replayed Workflow Task completion.
Other SDK-owned marker families remain in their own ledgers.
-/
def index
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Except Error (Array Activation.PatchMarker) :=
  events.foldlM (indexEvent workflowTaskCompletedEventId) #[]

end Temporal.Workflow.Patch
