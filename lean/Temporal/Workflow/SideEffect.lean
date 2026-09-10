module

public import Temporal.Payloads
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command
public import Temporal.Workflow.History

public section

/-!
# Deterministic side-effect marker format

Side-effect results use Temporal's established `SideEffect` marker name. Lean
emits the encoded result as the sole `data` detail and accepts additional
details on replay for SDK interoperability. Only the validated `data`
projection is exposed to the deterministic frontend; its call sequence is
assigned from durable marker order rather than persisted as another field.
-/

namespace Temporal.Workflow.SideEffect

open Temporal.Workflow

abbrev Event := History.Event

def markerName : String :=
  "SideEffect"

def valueKey : String :=
  "data"

def markerAttributes
    (value : Activation.Payloads) :
    Command.RecordMarkerAttributes := {
  marker_name := markerName
  details := (Std.HashMap.emptyWithCapacity 1).insert valueKey value
}

/--
A pure live-capture seam. The default provider evaluates the encoded snapshot
once. Alternative live adapters may inject precomputed payloads; replay never
calls this provider.
-/
structure Provider where
  capture : Nat → (Unit → Activation.Payloads) →
    Except String Activation.Payloads

namespace Provider

def pure : Provider := {
  capture := fun _sequence snapshot => Except.ok (snapshot ())
}

end Provider

inductive Error where
  | missingAttributes (eventId : Int64)
  | wrongWorkflowTaskCompletion
      (eventId expected actual : Int64)
  | malformedDetails (eventId : Int64)
deriving BEq, DecidableEq, Repr

private structure Cursor where
  nextSequence : Nat
  markers : Array Activation.SideEffectMarker := #[]

private def indexEvent
    (workflowTaskCompletedEventId : Int64)
    (cursor : Cursor) (event : Event) : Except Error Cursor := do
  if event.event_type != Temporal.Proto.eventMarkerRecorded then
    pure cursor
  else
    let some (.marker_recorded_event_attributes attributes) := event.attributes
      | throw (.missingAttributes event.event_id)
    if attributes.marker_name != markerName then
      pure cursor
    else
      unless attributes.workflow_task_completed_event_id ==
          workflowTaskCompletedEventId do
        throw (.wrongWorkflowTaskCompletion event.event_id
          workflowTaskCompletedEventId
          attributes.workflow_task_completed_event_id)
      let some value := attributes.details.get? valueKey
        | throw (.malformedDetails event.event_id)
      pure {
        nextSequence := cursor.nextSequence + 1
        markers := cursor.markers.push {
          sequence := cursor.nextSequence
          value
          userMetadata := event.user_metadata
        }
      }

/--
Index only SDK-owned side-effect markers belonging to one replayed Workflow
Task completion. Other marker families remain ordinary command history.
-/
structure Indexed where
  markers : Array Activation.SideEffectMarker
  nextSequence : Nat

def index
    (firstSequence : Nat)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) :
    Except Error Indexed := do
  let cursor ← events.foldlM
    (indexEvent workflowTaskCompletedEventId) {
      nextSequence := firstSequence
    }
  pure {
    markers := cursor.markers
    nextSequence := cursor.nextSequence
  }

end Temporal.Workflow.SideEffect
