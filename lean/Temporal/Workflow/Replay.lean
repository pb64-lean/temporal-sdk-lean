module

public import Temporal.Workflow.Command
public import Temporal.Workflow.LocalActivity
public import Temporal.Workflow.Patch
public import Temporal.Workflow.SdkMetadata

public section

/-!
# Recorded command matching

During replay, commands returned by the deterministic frontend are not sent to
the service. They are matched, in order, against the command-origin events
recorded after that Workflow Task completed. Matching uses durable operation
identity rather than protobuf equality: payloads, durations, retry policies,
and server-normalized options do not accidentally become nondeterminism.
-/

namespace Temporal.Workflow.Replay

open Temporal.Workflow.Command

abbrev Event := _root_.temporal.api.history.v1.HistoryEvent

inductive CommandKind where
  | scheduleActivity
  | requestCancelActivity
  | startTimer
  | cancelTimer
  | completeWorkflow
  | failWorkflow
  | cancelWorkflow
  | continueAsNew
  | startChildWorkflow
  | signalExternalWorkflow
  | requestCancelExternalWorkflow
  | recordMarker
  | upsertSearchAttributes
  | modifyWorkflowProperties
  | protocolMessage
  | scheduleNexusOperation
  | requestCancelNexusOperation
deriving BEq, DecidableEq, Repr

def kindOfIntent : Intent → CommandKind
  | .withUserMetadata _ intent => kindOfIntent intent
  | .scheduleActivity _ => .scheduleActivity
  | .requestCancelActivity _ => .requestCancelActivity
  | .startTimer _ => .startTimer
  | .cancelTimer _ => .cancelTimer
  | .completeWorkflow _ => .completeWorkflow
  | .failWorkflow _ => .failWorkflow
  | .cancelWorkflow _ => .cancelWorkflow
  | .continueAsNew _ => .continueAsNew
  | .continueAsNewRequest _ => .continueAsNew
  | .startChildWorkflow _ => .startChildWorkflow
  | .signalExternalWorkflow _ => .signalExternalWorkflow
  | .requestCancelExternalWorkflow _ => .requestCancelExternalWorkflow
  | .recordMarker _ => .recordMarker
  | .setPatchMarker _ => .recordMarker
  | .upsertSearchAttributes _ => .upsertSearchAttributes
  | .modifyWorkflowProperties _ => .modifyWorkflowProperties
  | .protocolMessage _ => .protocolMessage
  | .scheduleNexusOperation _ => .scheduleNexusOperation
  | .requestCancelNexusOperation _ => .requestCancelNexusOperation

def kindOfEvent? (eventType : Int32) : Option CommandKind :=
  if eventType == Temporal.Proto.eventActivityTaskScheduled.toInt32 then
    some .scheduleActivity
  else if eventType == Temporal.Proto.eventActivityTaskCancelRequested.toInt32 then
    some .requestCancelActivity
  else if eventType == Temporal.Proto.eventTimerStarted.toInt32 then
    some .startTimer
  else if eventType == Temporal.Proto.eventTimerCanceled.toInt32 then
    some .cancelTimer
  else if eventType == Temporal.Proto.eventWorkflowExecutionCompleted.toInt32 then
    some .completeWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionFailed.toInt32 then
    some .failWorkflow
  else if eventType == Temporal.Proto.eventWorkflowExecutionCanceled.toInt32 then
    some .cancelWorkflow
  else if eventType ==
      Temporal.Proto.eventWorkflowExecutionContinuedAsNew.toInt32 then
    some .continueAsNew
  else if eventType ==
      Temporal.Proto.eventStartChildWorkflowExecutionInitiated.toInt32 then
    some .startChildWorkflow
  else if eventType ==
      Temporal.Proto.eventSignalExternalWorkflowExecutionInitiated.toInt32 then
    some .signalExternalWorkflow
  else if eventType ==
      Temporal.Proto.eventRequestCancelExternalWorkflowExecutionInitiated.toInt32 then
    some .requestCancelExternalWorkflow
  else if eventType == Temporal.Proto.eventMarkerRecorded.toInt32 then
    some .recordMarker
  else if eventType ==
      Temporal.Proto.eventUpsertWorkflowSearchAttributes.toInt32 then
    some .upsertSearchAttributes
  else if eventType == Temporal.Proto.eventWorkflowPropertiesModified.toInt32 then
    some .modifyWorkflowProperties
  else if eventType ==
      _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED.toInt32 ||
      eventType ==
        _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED.toInt32 then
    some .protocolMessage
  else if eventType ==
      _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_SCHEDULED.toInt32 then
    some .scheduleNexusOperation
  else if eventType ==
      _root_.temporal.api.enums.v1.EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED.toInt32 then
    some .requestCancelNexusOperation
  else
    none

inductive Error where
  | sdkMetadata (error : SdkMetadata.Error)
  | invalidCommand (commandIndex : Nat) (error : Command.Error)
  | unexpectedRecordedCommand
      (eventId : Int64) (actual : CommandKind) (commandIndex : Nat)
  | missingRecordedCommand (commandIndex : Nat) (expected : CommandKind)
  | commandKindMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : CommandKind)
  | operationIdentityMismatch
      (eventId : Int64) (commandIndex : Nat)
      (kind : CommandKind) (field : String)
  | workflowTaskCompletionMismatch
      (eventId : Int64) (commandIndex : Nat)
      (expected actual : Int64)
  | malformedRecordedCommand (eventId : Int64) (kind : CommandKind)
  | unsupportedRecordedCommand (eventId : Int64) (eventType : Int32)
deriving BEq, DecidableEq, Repr

structure Match where
  commandIndex : Nat
  eventId : Int64
  kind : CommandKind
deriving BEq, DecidableEq, Repr

/-- One durable Update acceptance awaiting its completion event. -/
structure AcceptedUpdate where
  protocolInstanceId : String
  requestMessageId : String
  acceptedEventId : Int64
deriving BEq, DecidableEq, Repr

/--
Update protocol correlation retained while replay advances across Workflow
Tasks. An acceptance is removed only after its completion event matches the
recorded acceptance event ID. Completed protocol-instance and request-message
IDs remain as tombstones so History cannot reuse either Update identity.
-/
structure UpdateLedger where
  accepted : Array AcceptedUpdate := #[]
  completedProtocolInstanceIds : Array String := #[]
  completedRequestMessageIds : Array String := #[]
deriving BEq, DecidableEq, Repr

/-- Command matches together with the Update ledger for the next replay task. -/
structure MatchResult where
  matched : Array Match
  updateLedger : UpdateLedger
deriving BEq, DecidableEq, Repr

private def activityTypeName
    (value : Option _root_.temporal.api.common.v1.ActivityType) : String :=
  value.map (·.name) |>.getD ""

private def workflowTypeName
    (value : Option _root_.temporal.api.common.v1.WorkflowType) : String :=
  value.map (·.name) |>.getD ""

private def executionMatches
    (expected actual : Option _root_.temporal.api.common.v1.WorkflowExecution) :
    Bool :=
  match expected, actual with
  | some expected, some actual =>
      expected.workflow_id == actual.workflow_id &&
        (expected.run_id.isEmpty || expected.run_id == actual.run_id)
  | _, _ => false

private def optionalTextMatches (expected actual : String) : Bool :=
  expected.isEmpty || expected == actual

private def userMetadataMatches
    (expected : Command.UserMetadata)
    (actual : Option Command.UserMetadata) : Bool :=
  match actual with
  | none => false
  | some actual =>
      match _root_.temporal.api.sdk.v1.UserMetadata.encode expected,
          _root_.temporal.api.sdk.v1.UserMetadata.encode actual with
      | .ok expected, .ok actual => expected == actual
      | _, _ => false

private def intentMetadataMatches
    (intent : Intent) (actual : Option Command.UserMetadata) : Bool :=
  match intent with
  | .withUserMetadata expected _ => userMetadataMatches expected actual
  | _ => actual.isNone

private def patchFromIntent? : Intent → Option Patch.Marker
  | .withUserMetadata _ intent => patchFromIntent? intent
  | .setPatchMarker attributes => some {
      id := attributes.id
      deprecated := attributes.deprecated
    }
  | _ => none

private def patchFromEvent?
    (event : Event) : Except Error (Option Patch.Marker) :=
  match event.attributes with
  | some (.marker_recorded_event_attributes attributes) =>
      if attributes.marker_name != Patch.markerName then
        pure none
      else do
        let some marker := Patch.decodeDetails? attributes.details
          | throw (.malformedRecordedCommand event.event_id .recordMarker)
        pure (some marker)
  | _ => pure none

private def identityFieldMismatch?
    (intent : Intent) (event : Event)
    (checkIdAndTypeIdentity : Bool) : Option String :=
  match intent with
  | .withUserMetadata _ intent =>
      identityFieldMismatch? intent event checkIdAndTypeIdentity
  | .scheduleActivity expected =>
      match event.attributes with
      | some (.activity_task_scheduled_event_attributes actual) =>
          if checkIdAndTypeIdentity &&
              expected.activity_id != actual.activity_id then
            some "activity_id"
          else if checkIdAndTypeIdentity &&
              activityTypeName expected.activity_type !=
              activityTypeName actual.activity_type then
            some "activity_type"
          else none
      | _ => some "attributes"
  | .requestCancelActivity expected =>
      match event.attributes with
      | some (.activity_task_cancel_requested_event_attributes actual) =>
          if expected.scheduled_event_id != actual.scheduled_event_id then
            some "scheduled_event_id"
          else none
      | _ => some "attributes"
  | .startTimer expected =>
      match event.attributes with
      | some (.timer_started_event_attributes actual) =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
      | _ => some "attributes"
  | .cancelTimer expected =>
      match event.attributes with
      | some (.timer_canceled_event_attributes actual) =>
          if expected.timer_id != actual.timer_id then some "timer_id" else none
      | _ => some "attributes"
  | .completeWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_completed_event_attributes _) => none
      | _ => some "attributes"
  | .failWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_failed_event_attributes _) => none
      | _ => some "attributes"
  | .cancelWorkflow _ =>
      match event.attributes with
      | some (.workflow_execution_canceled_event_attributes _) => none
      | _ => some "attributes"
  | .continueAsNew _ | .continueAsNewRequest _ =>
      match event.attributes with
      | some (.workflow_execution_continued_as_new_event_attributes _) => none
      | _ => some "attributes"
  | .startChildWorkflow expected =>
      match event.attributes with
      | some (.start_child_workflow_execution_initiated_event_attributes actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else if checkIdAndTypeIdentity &&
              expected.workflow_id != actual.workflow_id then
            some "workflow_id"
          else if checkIdAndTypeIdentity &&
              workflowTypeName expected.workflow_type !=
              workflowTypeName actual.workflow_type then
            some "workflow_type"
          else if !optionalTextMatches expected.control actual.control then
            some "control"
          else none
      | _ => some "attributes"
  | .signalExternalWorkflow expected =>
      match event.attributes with
      | some (.signal_external_workflow_execution_initiated_event_attributes
          actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else if !executionMatches expected.execution actual.workflow_execution then
            some "workflow_execution"
          else if expected.signal_name != actual.signal_name then some "signal_name"
          else if !optionalTextMatches expected.control actual.control then
            some "control"
          else if expected.child_workflow_only != actual.child_workflow_only then
            some "child_workflow_only"
          else none
      | _ => some "attributes"
  | .requestCancelExternalWorkflow expected =>
      match event.attributes with
      | some (.request_cancel_external_workflow_execution_initiated_event_attributes
          actual) =>
          if !optionalTextMatches expected.«namespace» actual.«namespace» then
            some "namespace"
          else
            match actual.workflow_execution with
            | none => some "workflow_execution"
            | some execution =>
                if expected.workflow_id != execution.workflow_id then
                  some "workflow_id"
                else if !optionalTextMatches expected.run_id execution.run_id then
                  some "run_id"
                else if !optionalTextMatches expected.control actual.control then
                  some "control"
                else if expected.child_workflow_only !=
                    actual.child_workflow_only then
                  some "child_workflow_only"
                else none
      | _ => some "attributes"
  | .recordMarker expected =>
      match event.attributes with
      | some (.marker_recorded_event_attributes actual) =>
          if expected.marker_name != actual.marker_name then some "marker_name"
          else if expected.marker_name == Patch.markerName then
            some "marker_name"
          else none
      | _ => some "attributes"
  | .setPatchMarker expected =>
      match event.attributes with
      | some (.marker_recorded_event_attributes actual) =>
          if actual.marker_name != Patch.markerName then some "marker_name"
          else
            match Patch.decodeDetails? actual.details with
            | some actualPatch =>
                if expected.id != actualPatch.id then some "patch_id" else none
            | none => some "attributes"
      | _ => some "attributes"
  | .upsertSearchAttributes _ =>
      match event.attributes with
      | some (.upsert_workflow_search_attributes_event_attributes _) => none
      | _ => some "attributes"
  | .modifyWorkflowProperties _ =>
      match event.attributes with
      | some (.workflow_properties_modified_event_attributes _) => none
      | _ => some "attributes"
  | .protocolMessage expected =>
      match expected.expectedEvent, event.attributes with
      | .updateAccepted protocolInstanceId requestMessageId sequencingEventId,
          some (.workflow_execution_update_accepted_event_attributes actual) =>
          if protocolInstanceId != actual.protocol_instance_id then
            some "protocol_instance_id"
          else if requestMessageId != actual.accepted_request_message_id then
            some "accepted_request_message_id"
          else if sequencingEventId !=
              actual.accepted_request_sequencing_event_id then
            some "accepted_request_sequencing_event_id"
          else
            none
      | .updateCompleted updateId,
          some (.workflow_execution_update_completed_event_attributes actual) => do
          match actual.«meta» with
          | some metadata =>
              if updateId != metadata.update_id then
                some "update_id"
              else if !(actual.outcome.bind (·.value)).isSome then
                some "outcome"
              else
                none
          | none => some "meta"
      | _, _ => some "attributes"
  | .scheduleNexusOperation expected =>
      match event.attributes with
      | some (.nexus_operation_scheduled_event_attributes actual) =>
          if expected.endpoint != actual.endpoint then some "endpoint"
          else if expected.service != actual.service then some "service"
          else if expected.operation != actual.operation then some "operation"
          else none
      | _ => some "attributes"
  | .requestCancelNexusOperation expected =>
      match event.attributes with
      | some (.nexus_operation_cancel_requested_event_attributes actual) =>
          if expected.scheduled_event_id != actual.scheduled_event_id then
            some "scheduled_event_id"
          else none
      | _ => some "attributes"

private def originatingCompletionId?
    (kind : CommandKind) (event : Event) : Option Int64 :=
  match kind, event.attributes with
  | .scheduleActivity, some (.activity_task_scheduled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .requestCancelActivity,
      some (.activity_task_cancel_requested_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .startTimer, some (.timer_started_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .cancelTimer, some (.timer_canceled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .completeWorkflow,
      some (.workflow_execution_completed_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .failWorkflow, some (.workflow_execution_failed_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .cancelWorkflow,
      some (.workflow_execution_canceled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .continueAsNew,
      some (.workflow_execution_continued_as_new_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .startChildWorkflow,
      some (.start_child_workflow_execution_initiated_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .signalExternalWorkflow,
      some (.signal_external_workflow_execution_initiated_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .requestCancelExternalWorkflow,
      some
        (.request_cancel_external_workflow_execution_initiated_event_attributes
          value) =>
      some value.workflow_task_completed_event_id
  | .recordMarker, some (.marker_recorded_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .upsertSearchAttributes,
      some (.upsert_workflow_search_attributes_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .modifyWorkflowProperties,
      some (.workflow_properties_modified_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .protocolMessage, _ => none
  | .scheduleNexusOperation,
      some (.nexus_operation_scheduled_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | .requestCancelNexusOperation,
      some (.nexus_operation_cancel_requested_event_attributes value) =>
      some value.workflow_task_completed_event_id
  | _, _ => none

private structure Cursor where
  commandIndex : Nat := 0
  matched : Array Match := #[]
  updateLedger : UpdateLedger := {}
  maySkipPatchUpsert : Bool := false

private def observeCoreFlag
    (flag : UInt32)
    (workflowTaskCompletedEventId : Option Int64)
    (events : Array Event) : Bool :=
  events.any fun event =>
    let selected := match workflowTaskCompletedEventId with
      | some expected => event.event_id == expected
      | none => true
    selected &&
      match event.attributes with
      | some (.workflow_task_completed_event_attributes attributes) =>
          attributes.sdk_metadata.any fun metadata =>
            metadata.core_used_flags.contains flag
      | _ => false

/--
Observe one Core compatibility flag on the exact `WorkflowTaskCompleted`
event identified by `workflowTaskCompletedEventId`. This is an inspection-only
compatibility helper and does not validate other recorded flags; replay entry
points use `SdkMetadata`'s typed ledger.
-/
def observesCoreFlagAt
    (flag : UInt32)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Bool :=
  observeCoreFlag flag (some workflowTaskCompletedEventId) events

private def usesPatchUpsertFlag
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event) : Bool :=
  observesCoreFlagAt SdkMetadata.corePatchUpsert
    workflowTaskCompletedEventId events

/--
Inspect one Core flag across completions without validating other metadata.
Full replay entry points use `SdkMetadata.Ledger.observeEvents` instead.
-/
def observesCoreFlag (flag : UInt32) (events : Array Event) : Bool :=
  observeCoreFlag flag none events

/--
Inspect Core's cumulative patch-visibility flag without validating metadata.
Use only after typed SDK-metadata preflight.
-/
def observesPatchUpsertFlag (events : Array Event) : Bool :=
  observesCoreFlag SdkMetadata.corePatchUpsert events

private def isLocalActivityMarker (event : Event) : Bool :=
  match event.attributes with
  | some (.marker_recorded_event_attributes attributes) =>
      attributes.marker_name == Workflow.LocalActivity.markerName
  | _ => false

private def isPatchVisibilityUpsert (event : Event) : Bool :=
  match event.attributes with
  | some (.upsert_workflow_search_attributes_event_attributes attributes) =>
      attributes.search_attributes.any fun searchAttributes =>
        searchAttributes.indexed_fields.contains Patch.versionSearchAttributeKey
  | _ => false

private def advanceUpdateProtocol
    (cursor : Cursor) (event : Event) (expected : Intent) :
    Except Error UpdateLedger :=
  match expected.withoutUserMetadata with
  | .protocolMessage protocol =>
      match protocol.expectedEvent, event.attributes with
      | .updateAccepted updateId requestMessageId _,
          some (.workflow_execution_update_accepted_event_attributes _) =>
          if cursor.updateLedger.accepted.any
                (fun entry => entry.protocolInstanceId == updateId) ||
              cursor.updateLedger.completedProtocolInstanceIds.contains
                updateId then
            throw (.operationIdentityMismatch event.event_id
              cursor.commandIndex .protocolMessage "protocol_instance_id")
          else if cursor.updateLedger.accepted.any
                (fun entry => entry.requestMessageId == requestMessageId) ||
              cursor.updateLedger.completedRequestMessageIds.contains
                requestMessageId then
            throw (.operationIdentityMismatch event.event_id
              cursor.commandIndex .protocolMessage
                "accepted_request_message_id")
          else
            pure { cursor.updateLedger with
              accepted := cursor.updateLedger.accepted.push {
                protocolInstanceId := updateId
                requestMessageId
                acceptedEventId := event.event_id
              }
            }
      | .updateCompleted updateId,
          some (.workflow_execution_update_completed_event_attributes actual) =>
          let accepted? := cursor.updateLedger.accepted.find?
            (fun entry => entry.protocolInstanceId == updateId)
          match accepted? with
          | none =>
              throw (.operationIdentityMismatch event.event_id
                cursor.commandIndex .protocolMessage "accepted_event_id")
          | some accepted =>
              if actual.accepted_event_id != accepted.acceptedEventId then
                throw (Error.operationIdentityMismatch event.event_id
                  cursor.commandIndex .protocolMessage "accepted_event_id")
              else
                pure { cursor.updateLedger with
                  accepted := cursor.updateLedger.accepted.filter fun entry =>
                    entry.protocolInstanceId != updateId
                  completedProtocolInstanceIds :=
                    cursor.updateLedger.completedProtocolInstanceIds.push
                      updateId
                  completedRequestMessageIds :=
                    cursor.updateLedger.completedRequestMessageIds.push
                      accepted.requestMessageId
                }
      | _, _ => pure cursor.updateLedger
  | _ => pure cursor.updateLedger

private partial def consumeEvent
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (allowPatchUpserts : Bool)
    (ledgerOwnedLocalActivityMarkerEventIds : Array Int64)
    (checkIdAndTypeIdentity : Bool)
    (cursor : Cursor) (event : Event) : Except Error Cursor := do
  let maySkipPatchUpsert := cursor.maySkipPatchUpsert
  let cursor := {
    cursor with
    maySkipPatchUpsert := false
  }
  if maySkipPatchUpsert && isPatchVisibilityUpsert event then
    let some actualCompletionId := originatingCompletionId?
        .upsertSearchAttributes event
      | throw (.malformedRecordedCommand event.event_id .upsertSearchAttributes)
    unless actualCompletionId == workflowTaskCompletedEventId do
      throw (.workflowTaskCompletionMismatch event.event_id
        cursor.commandIndex workflowTaskCompletedEventId actualCompletionId)
    pure cursor
  else if isLocalActivityMarker event &&
      ledgerOwnedLocalActivityMarkerEventIds.contains event.event_id then
    -- A lookahead-resolved replay machine owns this marker without issuing a
    -- command. A live-issued marker remains in `commands` and follows normal
    -- command/event matching below.
    pure cursor
  else do
    let some actualKind := kindOfEvent? event.event_type.toInt32
      | pure cursor
    let patch ← patchFromEvent? event
    let expected? := commands[cursor.commandIndex]?
    if expected?.any (fun expected => patchFromIntent? expected |>.isSome) &&
        patch.isNone then
      consumeEvent commands workflowTaskCompletedEventId allowPatchUpserts
        ledgerOwnedLocalActivityMarkerEventIds checkIdAndTypeIdentity
        { cursor with commandIndex := cursor.commandIndex + 1 } event
    else
      let ignoreDeprecatedPatch := match patch with
        | some actualPatch =>
            let expectedMatches := match expected? with
              | some expected => match patchFromIntent? expected with
                | some expectedPatch => expectedPatch.id == actualPatch.id
                | none => false
              | none => false
            actualPatch.deprecated && !expectedMatches
        | none => false
      if ignoreDeprecatedPatch then
        let some actualCompletionId := originatingCompletionId? actualKind event
          | throw (.malformedRecordedCommand event.event_id actualKind)
        unless actualCompletionId == workflowTaskCompletedEventId do
          throw (.workflowTaskCompletionMismatch event.event_id cursor.commandIndex
            workflowTaskCompletedEventId actualCompletionId)
        pure { cursor with
          maySkipPatchUpsert := allowPatchUpserts && patch.isSome
        }
      else do
        let some expected := expected?
          | throw (.unexpectedRecordedCommand event.event_id actualKind
              cursor.commandIndex)
        let expectedKind := kindOfIntent expected
        unless expectedKind == actualKind do
          throw (.commandKindMismatch event.event_id cursor.commandIndex
            expectedKind actualKind)
        unless intentMetadataMatches expected event.user_metadata do
          throw (.operationIdentityMismatch event.event_id cursor.commandIndex
            actualKind "user_metadata")
        if let some field := identityFieldMismatch? expected event
            checkIdAndTypeIdentity then
          if field == "attributes" then
            throw (.malformedRecordedCommand event.event_id actualKind)
          else
            throw (.operationIdentityMismatch event.event_id cursor.commandIndex
              actualKind field)
        if actualKind != .protocolMessage then
          let some actualCompletionId := originatingCompletionId? actualKind event
            | throw (.malformedRecordedCommand event.event_id actualKind)
          unless actualCompletionId == workflowTaskCompletedEventId do
            throw (.workflowTaskCompletionMismatch event.event_id cursor.commandIndex
              workflowTaskCompletedEventId actualCompletionId)
        let updateLedger ← advanceUpdateProtocol cursor event expected
        pure {
          commandIndex := cursor.commandIndex + 1
          matched := cursor.matched.push {
            commandIndex := cursor.commandIndex
            eventId := event.event_id
            kind := actualKind
          }
          updateLedger
          maySkipPatchUpsert := allowPatchUpserts && patch.isSome
        }

private partial def firstRequiredCommand?
    (commands : Array Intent) (index : Nat) : Option (Nat × Intent) :=
  match commands[index]? with
  | some intent =>
      if (patchFromIntent? intent).isSome then
        firstRequiredCommand? commands (index + 1)
      else some (index, intent)
  | none => none

/--
Match a completed activation's effective commands against every recorded
command event in the following logical chunk while retaining Update protocol
correlation from preceding Workflow Tasks. Non-command lifecycle and input
events are ignored here and routed by operation machines instead.

`idAndTypeChecksAlreadyEnabled` is trusted cumulative state from completions
which precede this event window. The flag recorded on the exact producing
completion is observed here; callers must not pre-enable it for later
completions in `events`.
-/
def matchRecordedCommandsWithLedger
    (updateLedger : UpdateLedger)
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event)
    (patchUpsertsAlreadyEnabled : Bool := false)
    (ledgerOwnedLocalActivityMarkerEventIds : Array Int64 := #[])
    (idAndTypeChecksAlreadyEnabled : Bool := false) :
    Except Error MatchResult := do
  -- Optional commands can be skipped without visiting any event.
  for h : index in [:commands.size] do
    if let .error error := Command.validate commands[index] then
      throw (.invalidCommand index error)
  match SdkMetadata.validateEvents events with
  | .ok () => pure ()
  | .error error => throw (.sdkMetadata error)
  let exactIdAndTypeChecks ← match SdkMetadata.coreFlagAt
      SdkMetadata.coreIdAndTypeChecks workflowTaskCompletedEventId events with
    | .ok enabled => pure enabled
    | .error error => throw (.sdkMetadata error)
  let checkIdAndTypeIdentity := idAndTypeChecksAlreadyEnabled ||
    exactIdAndTypeChecks
  let allowPatchUpserts := patchUpsertsAlreadyEnabled ||
    usesPatchUpsertFlag workflowTaskCompletedEventId events
  let cursor ← events.foldlM
    (consumeEvent commands workflowTaskCompletedEventId allowPatchUpserts
      ledgerOwnedLocalActivityMarkerEventIds checkIdAndTypeIdentity)
    { updateLedger := updateLedger }
  if let some (index, missing) :=
      firstRequiredCommand? commands cursor.commandIndex then
    throw (.missingRecordedCommand index (kindOfIntent missing))
  pure {
    matched := cursor.matched
    updateLedger := cursor.updateLedger
  }

/--
Match one self-contained command/event sequence. Stateful replay engines should
use `matchRecordedCommandsWithLedger` and retain its returned Update ledger.
-/
def matchRecordedCommands
    (commands : Array Intent)
    (workflowTaskCompletedEventId : Int64)
    (events : Array Event)
    (patchUpsertsAlreadyEnabled : Bool := false)
    (ledgerOwnedLocalActivityMarkerEventIds : Array Int64 := #[])
    (idAndTypeChecksAlreadyEnabled : Bool := false) :
    Except Error (Array Match) := do
  pure (← matchRecordedCommandsWithLedger {} commands
      workflowTaskCompletedEventId events patchUpsertsAlreadyEnabled
      ledgerOwnedLocalActivityMarkerEventIds
        idAndTypeChecksAlreadyEnabled).matched

end Temporal.Workflow.Replay
