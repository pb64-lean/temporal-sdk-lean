module

public import Temporal.Identifiers
public import Temporal.Payloads
public import Temporal.Workflow.Activation
public import Temporal.Workflow.Command

public section

/-!
# Workflow Update protocol boundary

Temporal carries Workflow Update requests and responses as canonical protocol
messages whose bodies are protobuf `Any` values.  This module is the only
place where the deterministic engine interprets those envelopes.  It retains
the original request for acceptance/rejection echoing, validates every
correlation identifier, and constructs the paired protocol command for durable
acceptance and completion transitions.

Rejected requests are message-only and do not create a History event.  During
non-sticky replay an accepted History event reconstructs the request that was
originally delivered with the preceding Workflow Task.
-/

namespace Temporal.Workflow.UpdateBoundary

open Temporal.Workflow

abbrev PollResponse :=
  _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse
abbrev Event := _root_.temporal.api.history.v1.HistoryEvent
abbrev ProtocolMessage := _root_.temporal.api.protocol.v1.Message
abbrev UpdateRequest := _root_.temporal.api.update.v1.Request
abbrev Acceptance := _root_.temporal.api.update.v1.Acceptance
abbrev Rejection := _root_.temporal.api.update.v1.Rejection
abbrev Response := _root_.temporal.api.update.v1.Response
abbrev Outcome := _root_.temporal.api.update.v1.Outcome
abbrev AnyMessage := _root_.google.protobuf.Any

def requestTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Request"

def acceptanceTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Acceptance"

def rejectionTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Rejection"

def responseTypeUrl : String :=
  "type.googleapis.com/temporal.api.update.v1.Response"

/-- Ordered Update work delivered to one logical Workflow activation. -/
structure Delivery where
  jobs : Array Activation.Job := #[]
  updates : Array Activation.WorkflowUpdate := #[]

/-- Wire effects emitted by one deterministic Update lifecycle transition. -/
structure Encoded where
  effects : Array Command.ProtocolEffect := #[]

inductive Error where
  | invalidMessageId (value : String)
  | duplicateMessageId (value : String)
  | invalidProtocolInstanceId (value : String)
  | duplicateProtocolInstanceId (value : String)
  | missingSequencingEventId (messageId : String)
  | unsupportedCommandSequencing (messageId : String) (commandIndex : Int64)
  | invalidSequencingEventId (messageId : String) (eventId : Int64)
  | sequencingAfterWorkflowTaskStart
      (messageId : String) (eventId startedEventId : Int64)
  | missingBody (messageId : String)
  | unsupportedBodyType (messageId typeUrl : String)
  | malformedRequest (messageId : String)
  | missingMeta (messageId : String)
  | missingInput (messageId : String)
  | invalidUpdateId (messageId updateId : String)
  | protocolInstanceMismatch
      (messageId protocolInstanceId updateId : String)
  | invalidUpdateName (messageId name : String)
  | malformedAcceptedEvent (eventId : Int64)
  | malformedAdmittedEvent (eventId : Int64)
  | unsolicitedResult (protocolInstanceId : String)
  | resultCorrelationMismatch (protocolInstanceId : String)
  | duplicateResponse (protocolInstanceId : String)
  | responseBeforeAcceptance (protocolInstanceId : String)
  | rejectionAfterAcceptance (protocolInstanceId : String)
  | replayRejection (protocolInstanceId : String)
  | replayLifecycleMismatch (protocolInstanceId : String)
  | missingAdmissionResponse (protocolInstanceId : String)
  | acceptedWithoutCompletion (protocolInstanceId : String)
  | wireEncoding (protocolInstanceId : String)
deriving BEq, DecidableEq, Repr

private def safe (value : String) : Bool :=
  Temporal.Identifiers.isSafeNonBlank value

private def validateRequest
    (messageId protocolInstanceId : String)
    (request : UpdateRequest) : Except Error Unit := do
  let some metadata := request.«meta»
    | throw (.missingMeta messageId)
  let some input := request.input
    | throw (.missingInput messageId)
  unless safe metadata.update_id do
    throw (.invalidUpdateId messageId metadata.update_id)
  unless metadata.update_id == protocolInstanceId do
    throw (.protocolInstanceMismatch messageId protocolInstanceId metadata.update_id)
  unless safe input.name do
    throw (.invalidUpdateName messageId input.name)

private def decodeRequest
    (messageId : String) (body : AnyMessage) : Except Error UpdateRequest := do
  unless body.type_url == requestTypeUrl do
    throw (.unsupportedBodyType messageId body.type_url)
  match _root_.temporal.api.update.v1.Request.decode body.value with
  | .ok request => pure request
  | .error _ => throw (.malformedRequest messageId)

private def fromMessage
    (startedEventId : Int64) (envelope : ProtocolMessage) :
    Except Error Activation.WorkflowUpdate := do
  unless safe envelope.id do
    throw (.invalidMessageId envelope.id)
  unless safe envelope.protocol_instance_id do
    throw (.invalidProtocolInstanceId envelope.protocol_instance_id)
  let sequencingEventId ← match envelope.sequencing_id with
    | some (.event_id eventId) =>
        match Activation.EventId.ofInt64? eventId with
        | some refined => pure refined
        | none => throw (.invalidSequencingEventId envelope.id eventId)
    | some (.command_index commandIndex) =>
        throw (.unsupportedCommandSequencing envelope.id commandIndex)
    | none => throw (.missingSequencingEventId envelope.id)
  if startedEventId > 0 && sequencingEventId.toInt64 > startedEventId then
    throw (.sequencingAfterWorkflowTaskStart envelope.id
      sequencingEventId.toInt64 startedEventId)
  let some body := envelope.body
    | throw (.missingBody envelope.id)
  let request ← decodeRequest envelope.id body
  validateRequest envelope.id envelope.protocol_instance_id request
  pure {
    requestMessageId := envelope.id
    protocolInstanceId := envelope.protocol_instance_id
    sequencingEventId
    request
  }

private def updateLess
    (left right : Activation.WorkflowUpdate) : Bool :=
  left.sequencingEventId.toInt64 <= right.sequencingEventId.toInt64

private def deliveryOfUpdates
    (updates : Array Activation.WorkflowUpdate) : Delivery :=
  let updates := updates.toList.mergeSort updateLess |>.toArray
  {
    updates
    jobs := updates.map fun update => {
      sourceEventId := some update.sequencingEventId
      variant := .updateWorkflow update
    }
  }

private def containsMessageId
    (updates : Array Activation.WorkflowUpdate) (value : String) : Bool :=
  updates.any (·.requestMessageId == value)

private def containsProtocolInstanceId
    (updates : Array Activation.WorkflowUpdate) (value : String) : Bool :=
  updates.any (·.protocolInstanceId == value)

private def pushUnique
    (updates : Array Activation.WorkflowUpdate)
    (update : Activation.WorkflowUpdate) :
    Except Error (Array Activation.WorkflowUpdate) := do
  if containsMessageId updates update.requestMessageId then
    throw (.duplicateMessageId update.requestMessageId)
  if containsProtocolInstanceId updates update.protocolInstanceId then
    throw (.duplicateProtocolInstanceId update.protocolInstanceId)
  pure (updates.push update)

private def admittedUpdate
    (startedEventId : Int64) (event : Event) :
    Except Error Activation.WorkflowUpdate := do
  let some (.workflow_execution_update_admitted_event_attributes attributes) :=
      event.attributes
    | throw (.malformedAdmittedEvent event.event_id)
  let some request := attributes.request
    | throw (.malformedAdmittedEvent event.event_id)
  let some metadata := request.«meta»
    | throw (.malformedAdmittedEvent event.event_id)
  let some sequencingEventId := Activation.EventId.ofInt64? event.event_id
    | throw (.malformedAdmittedEvent event.event_id)
  if startedEventId > 0 && sequencingEventId.toInt64 > startedEventId then
    throw (.sequencingAfterWorkflowTaskStart
      s!"{metadata.update_id}/request" sequencingEventId.toInt64 startedEventId)
  let requestMessageId := s!"{metadata.update_id}/request"
  validateRequest requestMessageId metadata.update_id request
  pure {
    requestMessageId
    protocolInstanceId := metadata.update_id
    sequencingEventId
    request
  }

/--
Decode and deterministically order live protocol messages and durable Update
admission events in the current logical Workflow Task.
-/
def extract
    (task : PollResponse) (events : Array Event := #[]) :
    Except Error Delivery := do
  let mut updates : Array Activation.WorkflowUpdate := #[]
  for envelope in task.messages do
    let update ← fromMessage task.started_event_id envelope
    updates ← pushUnique updates update
  for event in events do
    if event.event_type ==
        .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED then
      let update ← admittedUpdate task.started_event_id event
      updates ← pushUnique updates update
  pure (deliveryOfUpdates updates)

private def acceptedUpdate
    (event : Event) : Except Error Activation.WorkflowUpdate := do
  let some (.workflow_execution_update_accepted_event_attributes attributes) :=
      event.attributes
    | throw (.malformedAcceptedEvent event.event_id)
  unless safe attributes.accepted_request_message_id &&
      safe attributes.protocol_instance_id do
    throw (.malformedAcceptedEvent event.event_id)
  let some sequencingEventId :=
      Activation.EventId.ofInt64? attributes.accepted_request_sequencing_event_id
    | throw (.malformedAcceptedEvent event.event_id)
  let some request := attributes.accepted_request
    | throw (.malformedAcceptedEvent event.event_id)
  validateRequest attributes.accepted_request_message_id
    attributes.protocol_instance_id request
  pure {
    requestMessageId := attributes.accepted_request_message_id
    protocolInstanceId := attributes.protocol_instance_id
    sequencingEventId
    request
    replayAccepted := true
  }

/--
Reconstruct Update requests accepted by the completion of a preceding replay
activation. The caller supplies exactly the following logical chunk, so every
returned request belongs to that preceding command set. Durable admissions in
the replayed activation are decoded for structural validation even when no
accepted event exists and Core therefore does not redeliver them.
-/
def fromFollowingEvents
    (events : Array Event) (replayedEvents : Array Event := #[]) :
    Except Error Delivery := do
  for event in replayedEvents do
    if event.event_type ==
        .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED then
      let _ ← admittedUpdate 0 event
  let mut updates : Array Activation.WorkflowUpdate := #[]
  for event in events do
    if event.event_type ==
        .EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED then
      let update ← acceptedUpdate event
      updates ← pushUnique updates update
  pure (deliveryOfUpdates updates)

private def packAcceptance
    (protocolInstanceId : String) (value : Acceptance) : Except Error AnyMessage :=
  match _root_.temporal.api.update.v1.Acceptance.encode value with
  | .ok bytes => pure { type_url := acceptanceTypeUrl, value := bytes }
  | .error _ => throw (.wireEncoding protocolInstanceId)

private def packRejection
    (protocolInstanceId : String) (value : Rejection) : Except Error AnyMessage :=
  match _root_.temporal.api.update.v1.Rejection.encode value with
  | .ok bytes => pure { type_url := rejectionTypeUrl, value := bytes }
  | .error _ => throw (.wireEncoding protocolInstanceId)

private def packResponse
    (protocolInstanceId : String) (value : Response) : Except Error AnyMessage :=
  match _root_.temporal.api.update.v1.Response.encode value with
  | .ok bytes => pure { type_url := responseTypeUrl, value := bytes }
  | .error _ => throw (.wireEncoding protocolInstanceId)

private def updateMeta
    (update : Activation.WorkflowUpdate) :
    Except Error _root_.temporal.api.update.v1.Meta := do
  let some metadata := update.request.«meta»
    | throw (.missingMeta update.requestMessageId)
  pure metadata

private def protocolMessage
    (update : Activation.WorkflowUpdate) (suffix : String)
    (body : AnyMessage) : ProtocolMessage := {
  id := s!"{update.requestMessageId}/{suffix}"
  protocol_instance_id := update.protocolInstanceId
  body := some body
}

private def commandEffect
    (envelope : ProtocolMessage)
    (expectedEvent : Command.ProtocolEvent) : Command.ProtocolEffect := {
  envelope
  intent := some {
    attributes := { message_id := envelope.id }
    expectedEvent
  }
}

/-- Encode one already-validated lifecycle response. -/
private def encodeOne
    (result : Activation.UpdateResult) :
    Except Error Command.ProtocolEffect := do
  let update := result.update
  match result.response with
  | .accept =>
      let body ← packAcceptance update.protocolInstanceId {
        accepted_request_message_id := update.requestMessageId
        accepted_request_sequencing_event_id :=
          update.sequencingEventId.toInt64
        accepted_request := some update.request
      }
      let envelope := protocolMessage update "accept" body
      pure (commandEffect envelope
        (.updateAccepted update.protocolInstanceId update.requestMessageId
          update.sequencingEventId.toInt64))
  | .reject failure =>
      let body ← packRejection update.protocolInstanceId {
        rejected_request_message_id := update.requestMessageId
        rejected_request_sequencing_event_id :=
          update.sequencingEventId.toInt64
        rejected_request := some update.request
        failure := some failure
      }
      pure { envelope := protocolMessage update "reject" body }
  | .completeSuccess result =>
      let metadata ← updateMeta update
      let body ← packResponse update.protocolInstanceId {
        «meta» := some metadata
        outcome := some {
          value := some (.success result)
        }
      }
      let envelope := protocolMessage update "complete" body
      pure (commandEffect envelope
        (.updateCompleted metadata.update_id))
  | .completeFailure failure =>
      let metadata ← updateMeta update
      let body ← packResponse update.protocolInstanceId {
        «meta» := some metadata
        outcome := some {
          value := some (.failure failure)
        }
      }
      let envelope := protocolMessage update "complete" body
      pure (commandEffect envelope
        (.updateCompleted metadata.update_id))

private def sameRequest (left right : UpdateRequest) : Bool :=
  match _root_.temporal.api.update.v1.Request.encode left,
      _root_.temporal.api.update.v1.Request.encode right with
  | .ok leftBytes, .ok rightBytes => leftBytes == rightBytes
  | _, _ => false

private def correlated
    (expected actual : Activation.WorkflowUpdate) : Bool :=
  expected.requestMessageId == actual.requestMessageId &&
    expected.protocolInstanceId == actual.protocolInstanceId &&
    expected.sequencingEventId == actual.sequencingEventId &&
    sameRequest expected.request actual.request

private def lifecycleError
    (update : Activation.WorkflowUpdate) (current : Error) : Error :=
  if update.replayAccepted then
    .replayLifecycleMismatch update.protocolInstanceId
  else
    current

/-- Durable lifecycle phase retained between logical Workflow activations. -/
inductive Lifecycle where
  | requested
  | accepted
  | rejected
  | completed
deriving BEq, DecidableEq, Repr

private structure RetainedEntry where
  update : Activation.WorkflowUpdate
  lifecycle : Lifecycle := .requested

/--
Pure retained Update protocol state. Its private representation preserves the
canonical request used for admission and keeps terminal entries as tombstones,
so a later duplicate delivery or response cannot silently begin a new
lifecycle.
-/
structure State where
  private mk ::
  private entries : Array RetainedEntry

namespace State

/-- An Update boundary with no admitted protocol instances. -/
def empty : State :=
  .mk #[]

/-- Number of protocol instances retained, including terminal tombstones. -/
def size (state : State) : Nat :=
  state.entries.size

/-- Retrieve the exact canonical request retained for a protocol instance. -/
def update?
    (state : State) (protocolInstanceId : String) :
    Option Activation.WorkflowUpdate :=
  state.entries.find? (·.update.protocolInstanceId == protocolInstanceId)
    |>.map (·.update)

/-- Inspect the retained lifecycle phase for a protocol instance. -/
def lifecycle?
    (state : State) (protocolInstanceId : String) : Option Lifecycle :=
  state.entries.find? (·.update.protocolInstanceId == protocolInstanceId)
    |>.map (·.lifecycle)

/-- Number of accepted Updates which have not yet completed. -/
def openCount (state : State) : Nat :=
  state.entries.foldl (fun count entry =>
    if entry.lifecycle == .accepted then count + 1 else count) 0

end State

private def findRetainedEntry?
    (entries : Array RetainedEntry) (protocolInstanceId : String) : Option Nat :=
  entries.findIdx? (·.update.protocolInstanceId == protocolInstanceId)

private def containsRetainedMessageId
    (entries : Array RetainedEntry) (messageId : String) : Bool :=
  entries.any (·.update.requestMessageId == messageId)

private def validateDeliveredUpdate
    (update : Activation.WorkflowUpdate) : Except Error Unit := do
  unless safe update.requestMessageId do
    throw (.invalidMessageId update.requestMessageId)
  unless safe update.protocolInstanceId do
    throw (.invalidProtocolInstanceId update.protocolInstanceId)
  validateRequest update.requestMessageId update.protocolInstanceId update.request

private def retainDelivery
    (entries : Array RetainedEntry) (delivery : Delivery) :
    Except Error (Array RetainedEntry) := do
  let mut entries := entries
  for update in delivery.updates do
    validateDeliveredUpdate update
    if (findRetainedEntry? entries update.protocolInstanceId).isSome then
      throw (.duplicateProtocolInstanceId update.protocolInstanceId)
    if containsRetainedMessageId entries update.requestMessageId then
      throw (.duplicateMessageId update.requestMessageId)
    entries := entries.push { update }
  pure entries

/--
Advance the retained lifecycle by one logical Workflow activation.

Every newly delivered request must be rejected or accepted in this call.
Acceptance may be followed immediately by completion, or it may remain open
and complete in a later call whose `Delivery` is empty. Accepted entries may
also remain idle while unrelated activations run. Terminal entries are
retained so duplicate admissions and responses remain deterministic errors.
-/
def advance
    (state : State) (delivery : Delivery)
    (results : Array Activation.UpdateResult) :
    Except Error (State × Encoded) := do
  let mut entries ← retainDelivery state.entries delivery
  let mut effects : Array Command.ProtocolEffect := #[]
  for result in results do
    let some index := findRetainedEntry? entries result.update.protocolInstanceId
      | throw (.unsolicitedResult result.update.protocolInstanceId)
    let some entry := entries[index]?
      | throw (.unsolicitedResult result.update.protocolInstanceId)
    unless correlated entry.update result.update do
      throw (lifecycleError entry.update
        (.resultCorrelationMismatch result.update.protocolInstanceId))
    let nextLifecycle ← match entry.lifecycle, result.response with
      | .requested, .accept => pure Lifecycle.accepted
      | .requested, .reject _ =>
          if entry.update.replayAccepted then
            throw (.replayRejection result.update.protocolInstanceId)
          else
            pure Lifecycle.rejected
      | .requested, .completeSuccess _
      | .requested, .completeFailure _ =>
          throw (lifecycleError entry.update
            (.responseBeforeAcceptance result.update.protocolInstanceId))
      | .accepted, .completeSuccess _
      | .accepted, .completeFailure _ => pure Lifecycle.completed
      | .accepted, .reject _ =>
          throw (lifecycleError entry.update
            (.rejectionAfterAcceptance result.update.protocolInstanceId))
      | .accepted, .accept
      | .rejected, _
      | .completed, _ =>
          throw (lifecycleError entry.update
            (.duplicateResponse result.update.protocolInstanceId))
    let effect ← encodeOne result
    effects := effects.push effect
    entries := entries.set! index { entry with lifecycle := nextLifecycle }
  for entry in entries do
    if entry.lifecycle == .requested then
      throw (lifecycleError entry.update
        (.missingAdmissionResponse entry.update.protocolInstanceId))
  pure (.mk entries, { effects })

/--
Validate and encode all lifecycle responses for the exact delivered requests.
Every request must reject or reach acceptance and completion in this
activation. This compatibility wrapper preserves the original stateless
contract; retained callers use `advance` and thread its returned `State`.
-/
def encodeCompletion
    (delivery : Delivery) (results : Array Activation.UpdateResult) :
    Except Error Encoded := do
  let (state, encoded) ← advance State.empty delivery results
  for entry in state.entries do
    if entry.lifecycle == .accepted then
      throw (lifecycleError entry.update
        (.acceptedWithoutCompletion entry.update.protocolInstanceId))
  pure encoded

end Temporal.Workflow.UpdateBoundary
