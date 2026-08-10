import Temporal.Identifiers
import Temporal.Proto.WorkerWire
import Temporal.Workflow.Patch

/-!
# Typed Workflow command intents

Workflow code emits typed intents rather than mutable protobuf `Command`
records.  Each intent owns exactly one attribute message, so conversion cannot
produce a command-type/attribute mismatch or populate multiple alternatives.

The validation boundary rejects missing or unsafe identities which Temporal
uses to correlate a command with later History Events.  Optional routing and
run identities may be absent, but are validated when supplied.  All other
attribute fields are preserved byte-for-byte for replay matching.
-/

namespace Temporal.Workflow.Command

abbrev WireCommand := _root_.temporal.api.command.v1.Command
abbrev ScheduleActivityAttributes :=
  _root_.temporal.api.command.v1.ScheduleActivityTaskCommandAttributes
abbrev RequestCancelActivityAttributes :=
  _root_.temporal.api.command.v1.RequestCancelActivityTaskCommandAttributes
abbrev StartTimerAttributes :=
  _root_.temporal.api.command.v1.StartTimerCommandAttributes
abbrev CancelTimerAttributes :=
  _root_.temporal.api.command.v1.CancelTimerCommandAttributes
abbrev CompleteWorkflowAttributes :=
  _root_.temporal.api.command.v1.CompleteWorkflowExecutionCommandAttributes
abbrev FailWorkflowAttributes :=
  _root_.temporal.api.command.v1.FailWorkflowExecutionCommandAttributes
abbrev CancelWorkflowAttributes :=
  _root_.temporal.api.command.v1.CancelWorkflowExecutionCommandAttributes
abbrev ContinueAsNewAttributes :=
  _root_.temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes
abbrev StartChildWorkflowAttributes :=
  _root_.temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes
abbrev SignalExternalWorkflowAttributes :=
  _root_.temporal.api.command.v1.SignalExternalWorkflowExecutionCommandAttributes
abbrev RequestCancelExternalWorkflowAttributes :=
  _root_.temporal.api.command.v1.RequestCancelExternalWorkflowExecutionCommandAttributes
abbrev RecordMarkerAttributes :=
  _root_.temporal.api.command.v1.RecordMarkerCommandAttributes
abbrev UpsertSearchAttributes :=
  _root_.temporal.api.command.v1.UpsertWorkflowSearchAttributesCommandAttributes
abbrev ModifyWorkflowPropertiesAttributes :=
  _root_.temporal.api.command.v1.ModifyWorkflowPropertiesCommandAttributes
abbrev ProtocolMessageCommandAttributes :=
  _root_.temporal.api.command.v1.ProtocolMessageCommandAttributes
abbrev ScheduleNexusOperationAttributes :=
  _root_.temporal.api.command.v1.ScheduleNexusOperationCommandAttributes
abbrev RequestCancelNexusOperationAttributes :=
  _root_.temporal.api.command.v1.RequestCancelNexusOperationCommandAttributes
abbrev ProtocolMessage := _root_.temporal.api.protocol.v1.Message

/-- The durable event expected from one outbound protocol-message command. -/
inductive ProtocolEvent where
  | updateAccepted
      (protocolInstanceId requestMessageId : String) (sequencingEventId : Int64)
  | updateCompleted (updateId : String)
deriving BEq, DecidableEq, Repr

/-- A protocol command plus the semantic event it must match during replay. -/
structure ProtocolIntent where
  attributes : ProtocolMessageCommandAttributes
  expectedEvent : ProtocolEvent

/--
One outbound protocol message. Rejections are message-only; acceptance and
completion also carry a command that makes their lifecycle transition durable.
-/
structure ProtocolEffect where
  envelope : ProtocolMessage
  intent : Option ProtocolIntent := none

/-- Semantic patch metadata encoded as a `RECORD_MARKER` wire command. -/
structure SetPatchMarkerAttributes where
  id : String
  deprecated : Bool
deriving BEq, DecidableEq, Repr

/-- An identity whose exact value participates in command/event correlation. -/
inductive Identity where
  | activityId
  | activityType
  | taskQueue
  | timerId
  | workflowId
  | workflowType
  | signalName
  | temporalNamespace
  | runId
  | markerName
  | protocolMessageId
  | protocolInstanceId
  | nexusEndpoint
  | nexusService
  | nexusOperation
deriving BEq, DecidableEq, Repr

inductive Error where
  | missingIdentity (identity : Identity)
  | invalidIdentity (identity : Identity) (value : String)
  | invalidScheduledEventId (value : Int64)
  | invalidProtocolSequencingEventId (value : Int64)
  | missingFailure
  | wireEncoding
deriving BEq, DecidableEq, Repr

/--
The deterministic command vocabulary for the initial non-sticky Workflow
engine.  Attribute records are retained exactly so replay compares the same
values which are serialized to the service.
-/
inductive Intent where
  | scheduleActivity (attributes : ScheduleActivityAttributes)
  | requestCancelActivity (attributes : RequestCancelActivityAttributes)
  | startTimer (attributes : StartTimerAttributes)
  | cancelTimer (attributes : CancelTimerAttributes)
  | completeWorkflow (attributes : CompleteWorkflowAttributes)
  | failWorkflow (attributes : FailWorkflowAttributes)
  | cancelWorkflow (attributes : CancelWorkflowAttributes)
  | continueAsNew (attributes : ContinueAsNewAttributes)
  | startChildWorkflow (attributes : StartChildWorkflowAttributes)
  | signalExternalWorkflow (attributes : SignalExternalWorkflowAttributes)
  | requestCancelExternalWorkflow
      (attributes : RequestCancelExternalWorkflowAttributes)
  | recordMarker (attributes : RecordMarkerAttributes)
  | setPatchMarker (attributes : SetPatchMarkerAttributes)
  | upsertSearchAttributes (attributes : UpsertSearchAttributes)
  | modifyWorkflowProperties (attributes : ModifyWorkflowPropertiesAttributes)
  | protocolMessage (intent : ProtocolIntent)
  | scheduleNexusOperation (attributes : ScheduleNexusOperationAttributes)
  | requestCancelNexusOperation
      (attributes : RequestCancelNexusOperationAttributes)

private def requireIdentity
    (identity : Identity) (value : String) : Except Error Unit := do
  if value.isEmpty then
    throw (.missingIdentity identity)
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidIdentity identity value)

private def optionalIdentity
    (identity : Identity) (value : String) : Except Error Unit := do
  unless value.isEmpty do
    requireIdentity identity value

private def requireNamed {α : Type}
    (identity : Identity) (value : Option α) (nameOf : α → String) :
    Except Error Unit := do
  let some named := value
    | throw (.missingIdentity identity)
  requireIdentity identity (nameOf named)

private def optionalNamed {α : Type}
    (identity : Identity) (value : Option α) (nameOf : α → String) :
    Except Error Unit := do
  if let some named := value then
    requireIdentity identity (nameOf named)

private def validateScheduleActivity
    (attributes : ScheduleActivityAttributes) : Except Error Unit := do
  requireIdentity .activityId attributes.activity_id
  requireNamed .activityType attributes.activity_type (·.name)
  optionalNamed .taskQueue attributes.task_queue (·.name)

private def validateRequestCancelActivity
    (attributes : RequestCancelActivityAttributes) : Except Error Unit := do
  unless attributes.scheduled_event_id > 0 do
    throw (.invalidScheduledEventId attributes.scheduled_event_id)

private def validateStartTimer
    (attributes : StartTimerAttributes) : Except Error Unit :=
  requireIdentity .timerId attributes.timer_id

private def validateCancelTimer
    (attributes : CancelTimerAttributes) : Except Error Unit :=
  requireIdentity .timerId attributes.timer_id

private def validateContinueAsNew
    (attributes : ContinueAsNewAttributes) : Except Error Unit := do
  optionalNamed .workflowType attributes.workflow_type (·.name)
  optionalNamed .taskQueue attributes.task_queue (·.name)

private def validateStartChildWorkflow
    (attributes : StartChildWorkflowAttributes) : Except Error Unit := do
  optionalIdentity .temporalNamespace attributes.«namespace»
  requireIdentity .workflowId attributes.workflow_id
  requireNamed .workflowType attributes.workflow_type (·.name)
  optionalNamed .taskQueue attributes.task_queue (·.name)

private def validateExternalExecution
    (execution : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Except Error Unit := do
  let some execution := execution
    | throw (.missingIdentity .workflowId)
  requireIdentity .workflowId execution.workflow_id
  optionalIdentity .runId execution.run_id

private def validateSignalExternalWorkflow
    (attributes : SignalExternalWorkflowAttributes) : Except Error Unit := do
  optionalIdentity .temporalNamespace attributes.«namespace»
  validateExternalExecution attributes.execution
  requireIdentity .signalName attributes.signal_name

private def validateRequestCancelExternalWorkflow
    (attributes : RequestCancelExternalWorkflowAttributes) :
    Except Error Unit := do
  optionalIdentity .temporalNamespace attributes.«namespace»
  requireIdentity .workflowId attributes.workflow_id
  optionalIdentity .runId attributes.run_id

private def validateScheduleNexusOperation
    (attributes : ScheduleNexusOperationAttributes) : Except Error Unit := do
  requireIdentity .nexusEndpoint attributes.endpoint
  requireIdentity .nexusService attributes.service
  requireIdentity .nexusOperation attributes.operation

private def validateRequestCancelNexusOperation
    (attributes : RequestCancelNexusOperationAttributes) : Except Error Unit := do
  unless attributes.scheduled_event_id > 0 do
    throw (.invalidScheduledEventId attributes.scheduled_event_id)

/-- Validate the stable identities carried by an intent. -/
def validate : Intent → Except Error Unit
  | .scheduleActivity attributes => validateScheduleActivity attributes
  | .requestCancelActivity attributes =>
      validateRequestCancelActivity attributes
  | .startTimer attributes => validateStartTimer attributes
  | .cancelTimer attributes => validateCancelTimer attributes
  | .completeWorkflow _ => pure ()
  | .failWorkflow attributes =>
      if attributes.failure.isSome then pure () else throw .missingFailure
  | .cancelWorkflow _ => pure ()
  | .continueAsNew attributes => validateContinueAsNew attributes
  | .startChildWorkflow attributes =>
      validateStartChildWorkflow attributes
  | .signalExternalWorkflow attributes =>
      validateSignalExternalWorkflow attributes
  | .requestCancelExternalWorkflow attributes =>
      validateRequestCancelExternalWorkflow attributes
  | .recordMarker attributes => do
      requireIdentity .markerName attributes.marker_name
      if attributes.marker_name == Patch.markerName then
        throw (.invalidIdentity .markerName attributes.marker_name)
  | .setPatchMarker _ => pure ()
  | .upsertSearchAttributes _ => pure ()
  | .modifyWorkflowProperties _ => pure ()
  | .protocolMessage intent => do
      requireIdentity .protocolMessageId intent.attributes.message_id
      match intent.expectedEvent with
      | .updateAccepted protocolInstanceId requestMessageId sequencingEventId =>
          requireIdentity .protocolInstanceId protocolInstanceId
          requireIdentity .protocolMessageId requestMessageId
          unless sequencingEventId > 0 do
            throw (.invalidProtocolSequencingEventId sequencingEventId)
      | .updateCompleted updateId =>
          requireIdentity .protocolInstanceId updateId
  | .scheduleNexusOperation attributes =>
      validateScheduleNexusOperation attributes
  | .requestCancelNexusOperation attributes =>
      validateRequestCancelNexusOperation attributes

/--
Validate and convert one intent to its exact protobuf command envelope.  Every
result has the matching `command_type` and exactly one populated attribute.
-/
def toProto (intent : Intent) : Except Error WireCommand := do
  validate intent
  pure <| match intent with
    | .scheduleActivity attributes => {
        command_type := Temporal.Proto.commandScheduleActivityTask
        attributes := some (.schedule_activity_task_command_attributes attributes)
      }
    | .requestCancelActivity attributes => {
        command_type := Temporal.Proto.commandRequestCancelActivityTask
        attributes := some
          (.request_cancel_activity_task_command_attributes attributes)
      }
    | .startTimer attributes => {
        command_type := Temporal.Proto.commandStartTimer
        attributes := some (.start_timer_command_attributes attributes)
      }
    | .cancelTimer attributes => {
        command_type := Temporal.Proto.commandCancelTimer
        attributes := some (.cancel_timer_command_attributes attributes)
      }
    | .completeWorkflow attributes => {
        command_type := Temporal.Proto.commandCompleteWorkflowExecution
        attributes := some
          (.complete_workflow_execution_command_attributes attributes)
      }
    | .failWorkflow attributes => {
        command_type := Temporal.Proto.commandFailWorkflowExecution
        attributes := some (.fail_workflow_execution_command_attributes attributes)
      }
    | .cancelWorkflow attributes => {
        command_type := Temporal.Proto.commandCancelWorkflowExecution
        attributes := some
          (.cancel_workflow_execution_command_attributes attributes)
      }
    | .continueAsNew attributes => {
        command_type := Temporal.Proto.commandContinueAsNewWorkflowExecution
        attributes := some
          (.continue_as_new_workflow_execution_command_attributes attributes)
      }
    | .startChildWorkflow attributes => {
        command_type := Temporal.Proto.commandStartChildWorkflowExecution
        attributes := some
          (.start_child_workflow_execution_command_attributes attributes)
      }
    | .signalExternalWorkflow attributes => {
        command_type := Temporal.Proto.commandSignalExternalWorkflowExecution
        attributes := some
          (.signal_external_workflow_execution_command_attributes attributes)
      }
    | .requestCancelExternalWorkflow attributes => {
        command_type :=
          Temporal.Proto.commandRequestCancelExternalWorkflowExecution
        attributes := some
          (.request_cancel_external_workflow_execution_command_attributes
            attributes)
      }
    | .recordMarker attributes => {
        command_type := Temporal.Proto.commandRecordMarker
        attributes := some (.record_marker_command_attributes attributes)
      }
    | .setPatchMarker attributes => {
        command_type := Temporal.Proto.commandRecordMarker
        attributes := some (.record_marker_command_attributes
          (Patch.markerAttributes attributes.id attributes.deprecated))
      }
    | .upsertSearchAttributes attributes => {
        command_type := Temporal.Proto.commandUpsertWorkflowSearchAttributes
        attributes := some
          (.upsert_workflow_search_attributes_command_attributes {
            attributes with
            search_attributes := some (attributes.search_attributes.getD {})
          })
      }
    | .modifyWorkflowProperties attributes => {
        command_type := Temporal.Proto.commandModifyWorkflowProperties
        attributes := some
          (.modify_workflow_properties_command_attributes attributes)
      }
    | .protocolMessage intent => {
        command_type := Temporal.Proto.commandProtocolMessage
        attributes := some
          (.protocol_message_command_attributes intent.attributes)
      }
    | .scheduleNexusOperation attributes => {
        command_type :=
          .COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION
        attributes := some
          (.schedule_nexus_operation_command_attributes attributes)
      }
    | .requestCancelNexusOperation attributes => {
        command_type :=
          .COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION
        attributes := some
          (.request_cancel_nexus_operation_command_attributes attributes)
      }

/-- Validate and serialize one intent using the pinned protobuf encoder. -/
def encode (intent : Intent) : Except Error ByteArray := do
  let command ← toProto intent
  match _root_.temporal.api.command.v1.Command.encode command with
  | Except.ok encoded => pure encoded
  | Except.error _ => throw .wireEncoding

/-- Convert an activation's ordered intent list without changing its order. -/
def toProtoArray (intents : Array Intent) : Except Error (Array WireCommand) :=
  intents.mapM toProto

end Temporal.Workflow.Command
