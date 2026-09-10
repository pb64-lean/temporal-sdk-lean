module

public import Temporal.Identifiers
public import Temporal.Payloads
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command
public import Temporal.Workflow.History

public section

/-!
# Mutable Side Effect marker format

Mutable Side Effects retain one value per application ID and only append a
marker when that value changes. The marker shape follows Temporal's established
`MutableSideEffect` contract: `id`, `data`, and the number of calls skipped
since the preceding marker for that ID.
-/

namespace Temporal.Workflow.MutableSideEffect

open Temporal.Workflow

abbrev Event := History.Event

def markerName : String := "MutableSideEffect"
def idKey : String := "id"
def valueKey : String := "data"
def skipCountKey : String := "skipCount"

def markerAttributes
    (id : String) (skipCount : Nat) (value : Activation.Payloads) :
    Command.RecordMarkerAttributes := {
  marker_name := markerName
  details := (Std.HashMap.emptyWithCapacity 3)
    |>.insert idKey { payloads := #[Payloads.stringPayload id] }
    |>.insert valueKey value
    |>.insert skipCountKey {
      payloads := #[Payloads.integerPayload (Int.ofNat skipCount)]
    }
}

/-- Pure live-capture seam; replay never invokes it. -/
structure Provider where
  capture : String → (Unit → Activation.Payloads) →
    Except String Activation.Payloads

namespace Provider

def pure : Provider := {
  capture := fun _id snapshot => Except.ok (snapshot ())
}

end Provider

inductive Error where
  | missingAttributes (eventId : Int64)
  | wrongWorkflowTaskCompletion (eventId expected actual : Int64)
  | malformedId (eventId : Int64)
  | malformedValue (eventId : Int64)
  | malformedSkipCount (eventId : Int64)
deriving BEq, DecidableEq, Repr

private def decodeId
    (eventId : Int64) (details : Std.HashMap String Activation.Payloads) :
    Except Error String := do
  let some payloads := details.get? idKey
    | throw (.malformedId eventId)
  unless payloads.payloads.size == 1 do throw (.malformedId eventId)
  let id ← match Payloads.stringAt payloads.payloads 0 "MutableSideEffect id" with
    | .ok value => pure value
    | .error _ => throw (.malformedId eventId)
  unless Temporal.Identifiers.isSafeNonBlank id do
    throw (.malformedId eventId)
  pure id

private def decodeSkipCount
    (eventId : Int64) (details : Std.HashMap String Activation.Payloads) :
    Except Error Nat := do
  let some payloads := details.get? skipCountKey
    | throw (.malformedSkipCount eventId)
  unless payloads.payloads.size == 1 do throw (.malformedSkipCount eventId)
  let value ← match Payloads.integerAt payloads.payloads 0
      "MutableSideEffect skipCount" with
    | .ok value => pure value
    | .error _ => throw (.malformedSkipCount eventId)
  if value < 0 || Payloads.signedInt32Maximum < value then
    throw (.malformedSkipCount eventId)
  pure value.toNat

private def indexEvent
    (workflowTaskCompletedEventId : Int64)
    (markers : Array Activation.MutableSideEffectMarker)
    (event : Event) : Except Error (Array Activation.MutableSideEffectMarker) := do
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
      let id ← decodeId event.event_id attributes.details
      let some value := attributes.details.get? valueKey
        | throw (.malformedValue event.event_id)
      let skipCount ← decodeSkipCount event.event_id attributes.details
      pure (markers.push {
        sequence := markers.size + 1
        id
        skipCount
        value
        userMetadata := event.user_metadata
      })

/-- Index SDK-owned Mutable Side Effect markers for one Workflow Task. -/
def index
    (workflowTaskCompletedEventId : Int64) (events : Array Event) :
    Except Error (Array Activation.MutableSideEffectMarker) :=
  events.foldlM (indexEvent workflowTaskCompletedEventId) #[]

end Temporal.Workflow.MutableSideEffect
