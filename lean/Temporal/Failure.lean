module

public import Temporal.Identifiers
public import Temporal.Proto.Wire

public section

/-!
# Typed Temporal failures

The wire `Failure` record represents its mutually-exclusive failure-info
families with the canonical protobuf oneof. This module exposes a closed typed
sum and validates the identities and History references carried by provenance
records.

Conversion from untrusted wire values is bounded by cause depth and by the
size of the complete protobuf encoding.  The latter includes payloads and
unknown fields, rather than counting only visible strings.  Supported values
round-trip without dropping known fields, nested causes, or protobuf unknown
fields retained by the pinned codec.
-/

namespace Temporal.Failure

abbrev WireFailure := _root_.temporal.api.failure.v1.Failure
abbrev Payload := _root_.temporal.api.common.v1.Payload
abbrev Payloads := _root_.temporal.api.common.v1.Payloads
abbrev Duration := _root_.google.protobuf.Duration
abbrev WireActivityType := _root_.temporal.api.common.v1.ActivityType
abbrev WireWorkflowExecution :=
  _root_.temporal.api.common.v1.WorkflowExecution
abbrev WireWorkflowType := _root_.temporal.api.common.v1.WorkflowType
abbrev ApplicationErrorCategory :=
  _root_.temporal.api.enums.v1.ApplicationErrorCategory
abbrev TimeoutType := _root_.temporal.api.enums.v1.TimeoutType
abbrev RetryState := _root_.temporal.api.enums.v1.RetryState
abbrev NexusHandlerRetryBehavior :=
  _root_.temporal.api.enums.v1.NexusHandlerErrorRetryBehavior
abbrev UnknownFields :=
  Std.HashMap Nat (Array Protobuf.Encoding.ProtoVal)

/-- Resource limits applied before accepting or producing a recursive value. -/
structure Limits where
  /-- The root failure has depth one. -/
  maxDepth : Nat := 32
  /-- Maximum encoded bytes across the root, all causes, and all payloads. -/
  maxAggregateBytes : Nat := 1_048_576
deriving BEq, DecidableEq, Repr

def defaultLimits : Limits := {}

structure Application where
  typeName : String
  nonRetryable : Bool
  details : Option Payloads
  nextRetryDelay : Option Duration
  category : ApplicationErrorCategory
  unknownFields : UnknownFields := {}

structure Timeout where
  timeoutType : TimeoutType
  lastHeartbeatDetails : Option Payloads
  unknownFields : UnknownFields := {}

structure Canceled where
  details : Option Payloads
  identity : String := ""
  unknownFields : UnknownFields := {}

structure Terminated where
  identity : String := ""
  unknownFields : UnknownFields := {}

structure Server where
  nonRetryable : Bool
  unknownFields : UnknownFields := {}

structure Reset where
  lastHeartbeatDetails : Option Payloads
  unknownFields : UnknownFields := {}

structure Activity where
  scheduledEventId : Int64
  startedEventId : Int64
  identity : String
  activityType : WireActivityType
  activityId : String
  retryState : RetryState
  unknownFields : UnknownFields := {}

structure ChildWorkflow where
  temporalNamespace : String
  workflowExecution : WireWorkflowExecution
  workflowType : WireWorkflowType
  initiatedEventId : Int64
  startedEventId : Int64
  retryState : RetryState
  unknownFields : UnknownFields := {}

structure NexusOperation where
  scheduledEventId : Int64
  endpoint : String
  service : String
  operation : String
  operationId : String
  operationToken : String
  unknownFields : UnknownFields := {}

structure NexusHandler where
  typeName : String
  retryBehavior : NexusHandlerRetryBehavior
  unknownFields : UnknownFields := {}

/-- Exactly one semantic failure-info family. -/
inductive Info where
  | unspecified
  | application (value : Application)
  | timeout (value : Timeout)
  | canceled (value : Canceled)
  | terminated (value : Terminated)
  | server (value : Server)
  | reset (value : Reset)
  | activity (value : Activity)
  | childWorkflow (value : ChildWorkflow)
  | nexusOperation (value : NexusOperation)
  | nexusHandler (value : NexusHandler)

instance : Inhabited Info := ⟨.unspecified⟩

/-- A recursive, language-facing view of the pinned Temporal failure schema. -/
structure View where
  «message» : String := ""
  source : String := ""
  stackTrace : String := ""
  cause : Option View := none
  encodedAttributes : Option Payload := none
  info : Info := .unspecified
  unknownFields : UnknownFields := {}
deriving Inhabited

inductive IdentityField where
  | applicationType
  | activityId
  | activityType
  | childNamespace
  | childWorkflowExecution
  | childWorkflowId
  | childRunId
  | childWorkflowType
deriving BEq, DecidableEq, Repr

inductive ReferenceField where
  | activityScheduledEventId
  | activityStartedEventId
  | childInitiatedEventId
  | childStartedEventId
deriving BEq, DecidableEq, Repr

inductive Error where
  | missingIdentity (field : IdentityField)
  | invalidIdentity (field : IdentityField) (value : String)
  | nonpositiveReference (field : ReferenceField) (value : Int64)
  | negativeReference (field : ReferenceField) (value : Int64)
  | referenceOutOfOrder
      (earlierField : ReferenceField) (earlier : Int64)
      (laterField : ReferenceField) (later : Int64)
  | recursionDepthExceeded (limit actual : Nat)
  | aggregateSizeExceeded (limit actual : Nat)
  | wireEncoding
deriving BEq, DecidableEq, Repr

private def requireIdentity
    (field : IdentityField) (value : String) : Except Error Unit := do
  if value.isEmpty then
    throw (.missingIdentity field)
  unless Temporal.Identifiers.isSafeNonBlank value do
    throw (.invalidIdentity field value)

private def optionalIdentity
    (field : IdentityField) (value : String) : Except Error Unit := do
  unless value.isEmpty do
    requireIdentity field value

private def requireReference
    (field : ReferenceField) (value : Int64) : Except Error Unit := do
  unless value > 0 do
    throw (.nonpositiveReference field value)

private def requireReferenceOrder
    (earlierField : ReferenceField) (earlier : Int64)
    (laterField : ReferenceField) (later : Int64) : Except Error Unit := do
  unless earlier < later do
    throw (.referenceOutOfOrder earlierField earlier laterField later)

private def validateApplication (value : Application) : Except Error Unit :=
  optionalIdentity .applicationType value.typeName

private def validateActivity (value : Activity) : Except Error Unit := do
  requireReference .activityScheduledEventId value.scheduledEventId
  if value.startedEventId < 0 then
    throw (.negativeReference .activityStartedEventId value.startedEventId)
  if value.startedEventId > 0 then
    requireReferenceOrder .activityScheduledEventId value.scheduledEventId
      .activityStartedEventId value.startedEventId
  requireIdentity .activityId value.activityId
  requireIdentity .activityType value.activityType.name

private def validateChildWorkflow
    (value : ChildWorkflow) : Except Error Unit := do
  requireReference .childInitiatedEventId value.initiatedEventId
  if value.startedEventId < 0 then
    throw (.negativeReference .childStartedEventId value.startedEventId)
  if value.startedEventId > 0 then
    requireReferenceOrder .childInitiatedEventId value.initiatedEventId
      .childStartedEventId value.startedEventId
  optionalIdentity .childNamespace value.temporalNamespace
  requireIdentity .childWorkflowId value.workflowExecution.workflow_id
  if value.startedEventId > 0 then
    requireIdentity .childRunId value.workflowExecution.run_id
  else
    optionalIdentity .childRunId value.workflowExecution.run_id
  requireIdentity .childWorkflowType value.workflowType.name

private def validateInfo : Info → Except Error Unit
  | .unspecified => pure ()
  | .application value => validateApplication value
  | .timeout _ => pure ()
  | .activity value => validateActivity value
  | .childWorkflow value => validateChildWorkflow value
  | .canceled _ | .terminated _ | .server _ | .reset _ |
      .nexusOperation _ | .nexusHandler _ => pure ()

private def infoFromWire (wire : WireFailure) : Except Error Info :=
  match wire.failure_info with
  | none => pure .unspecified
  | some (.application_failure_info value) => do
      let typed : Application := {
        typeName := value.«type»
        nonRetryable := value.non_retryable
        details := value.details
        nextRetryDelay := value.next_retry_delay
        category := value.category
        unknownFields := value.«Unknown.Fields»
      }
      validateApplication typed
      pure (.application typed)
  | some (.timeout_failure_info value) =>
      pure (.timeout {
        timeoutType := value.timeout_type
        lastHeartbeatDetails := value.last_heartbeat_details
        unknownFields := value.«Unknown.Fields»
      })
  | some (.canceled_failure_info value) =>
      pure (.canceled {
        details := value.details
        identity := value.identity
        unknownFields := value.«Unknown.Fields»
      })
  | some (.terminated_failure_info value) =>
      pure (.terminated {
        identity := value.identity
        unknownFields := value.«Unknown.Fields»
      })
  | some (.server_failure_info value) =>
      pure (.server {
        nonRetryable := value.non_retryable
        unknownFields := value.«Unknown.Fields»
      })
  | some (.reset_workflow_failure_info value) =>
      pure (.reset {
        lastHeartbeatDetails := value.last_heartbeat_details
        unknownFields := value.«Unknown.Fields»
      })
  | some (.activity_failure_info value) => do
      let some activityType := value.activity_type
        | throw (.missingIdentity .activityType)
      let typed : Activity := {
        scheduledEventId := value.scheduled_event_id
        startedEventId := value.started_event_id
        identity := value.identity
        activityType
        activityId := value.activity_id
        retryState := value.retry_state
        unknownFields := value.«Unknown.Fields»
      }
      validateActivity typed
      pure (.activity typed)
  | some (.child_workflow_execution_failure_info value) => do
      let some workflowExecution := value.workflow_execution
        | throw (.missingIdentity .childWorkflowExecution)
      let some workflowType := value.workflow_type
        | throw (.missingIdentity .childWorkflowType)
      let typed : ChildWorkflow := {
        temporalNamespace := value.«namespace»
        workflowExecution
        workflowType
        initiatedEventId := value.initiated_event_id
        startedEventId := value.started_event_id
        retryState := value.retry_state
        unknownFields := value.«Unknown.Fields»
      }
      validateChildWorkflow typed
      pure (.childWorkflow typed)
  | some (.nexus_operation_execution_failure_info value) =>
      pure (.nexusOperation {
        scheduledEventId := value.scheduled_event_id
        endpoint := value.endpoint
        service := value.service
        operation := value.operation
        operationId := value.operation_id
        operationToken := value.operation_token
        unknownFields := value.«Unknown.Fields»
      })
  | some (.nexus_handler_failure_info value) =>
      pure (.nexusHandler {
        typeName := value.«type»
        retryBehavior := value.retry_behavior
        unknownFields := value.«Unknown.Fields»
      })

private partial def checkWireDepth
    (limits : Limits) (depth : Nat) (wire : WireFailure) : Except Error Unit := do
  if depth > limits.maxDepth then
    throw (.recursionDepthExceeded limits.maxDepth depth)
  if let some cause := wire.cause then
    checkWireDepth limits (depth + 1) cause

private def checkWireSize
    (limits : Limits) (wire : WireFailure) : Except Error Unit := do
  let encoded ← match _root_.temporal.api.failure.v1.Failure.encode wire with
    | .ok encoded => pure encoded
    | .error _ => throw .wireEncoding
  if encoded.size > limits.maxAggregateBytes then
    throw (.aggregateSizeExceeded limits.maxAggregateBytes encoded.size)

private partial def fromWireUnchecked
    (wire : WireFailure) : Except Error View := do
  let info ← infoFromWire wire
  let cause ← wire.cause.mapM fromWireUnchecked
  pure {
    «message» := wire.«message»
    source := wire.source
    stackTrace := wire.stack_trace
    cause
    encodedAttributes := wire.encoded_attributes
    info
    unknownFields := wire.«Unknown.Fields»
  }

/-- Validate and convert an untrusted protobuf failure into its typed view. -/
def fromWire
    (wire : WireFailure) (limits : Limits := defaultLimits) :
    Except Error View := do
  checkWireDepth limits 1 wire
  checkWireSize limits wire
  fromWireUnchecked wire

private def setInfo (wire : WireFailure) : Info → Except Error WireFailure
  | .unspecified => pure wire
  | .application value => do
      validateApplication value
      pure { wire with failure_info := some (.application_failure_info {
        «type» := value.typeName
        non_retryable := value.nonRetryable
        details := value.details
        next_retry_delay := value.nextRetryDelay
        category := value.category
        «Unknown.Fields» := value.unknownFields
      }) }
  | .timeout value => do
      pure { wire with failure_info := some (.timeout_failure_info {
        timeout_type := value.timeoutType
        last_heartbeat_details := value.lastHeartbeatDetails
        «Unknown.Fields» := value.unknownFields
      }) }
  | .canceled value =>
      pure { wire with failure_info := some (.canceled_failure_info {
        details := value.details
        identity := value.identity
        «Unknown.Fields» := value.unknownFields
      }) }
  | .terminated value =>
      pure { wire with failure_info := some (.terminated_failure_info {
        identity := value.identity
        «Unknown.Fields» := value.unknownFields
      }) }
  | .server value =>
      pure { wire with failure_info := some (.server_failure_info {
        non_retryable := value.nonRetryable
        «Unknown.Fields» := value.unknownFields
      }) }
  | .reset value =>
      pure { wire with failure_info := some (.reset_workflow_failure_info {
        last_heartbeat_details := value.lastHeartbeatDetails
        «Unknown.Fields» := value.unknownFields
      }) }
  | .activity value => do
      validateActivity value
      pure { wire with failure_info := some (.activity_failure_info {
        scheduled_event_id := value.scheduledEventId
        started_event_id := value.startedEventId
        identity := value.identity
        activity_type := some value.activityType
        activity_id := value.activityId
        retry_state := value.retryState
        «Unknown.Fields» := value.unknownFields
      }) }
  | .childWorkflow value => do
      validateChildWorkflow value
      pure { wire with failure_info := some (.child_workflow_execution_failure_info {
        «namespace» := value.temporalNamespace
        workflow_execution := some value.workflowExecution
        workflow_type := some value.workflowType
        initiated_event_id := value.initiatedEventId
        started_event_id := value.startedEventId
        retry_state := value.retryState
        «Unknown.Fields» := value.unknownFields
      }) }
  | .nexusOperation value =>
      pure { wire with failure_info := some (.nexus_operation_execution_failure_info {
        scheduled_event_id := value.scheduledEventId
        endpoint := value.endpoint
        service := value.service
        operation := value.operation
        operation_id := value.operationId
        operation_token := value.operationToken
        «Unknown.Fields» := value.unknownFields
      }) }
  | .nexusHandler value =>
      pure { wire with failure_info := some (.nexus_handler_failure_info {
        «type» := value.typeName
        retry_behavior := value.retryBehavior
        «Unknown.Fields» := value.unknownFields
      }) }

private partial def toWireAt
    (limits : Limits) (depth : Nat) (value : View) : Except Error WireFailure := do
  if depth > limits.maxDepth then
    throw (.recursionDepthExceeded limits.maxDepth depth)
  validateInfo value.info
  let cause ← value.cause.mapM (toWireAt limits (depth + 1))
  let wire : WireFailure := {
    «message» := value.«message»
    source := value.source
    stack_trace := value.stackTrace
    cause
    encoded_attributes := value.encodedAttributes
    «Unknown.Fields» := value.unknownFields
  }
  setInfo wire value.info

/-- Validate and convert a typed failure to the pinned protobuf record. -/
def toWire
    (value : View) (limits : Limits := defaultLimits) :
    Except Error WireFailure := do
  let wire ← toWireAt limits 1 value
  checkWireSize limits wire
  pure wire

private def bounded
    (value : View) (limits : Limits) : Except Error View := do
  let _ ← toWire value limits
  pure value

/-- Construct a bounded structured application failure. -/
def application
    (messageText typeName : String)
    (cause : Option View := none)
    (source : String := "")
    (stackTrace : String := "")
    (encodedAttributes : Option Payload := none)
    (details : Option Payloads := none)
    (nonRetryable : Bool := false)
    (nextRetryDelay : Option Duration := none)
    (category : ApplicationErrorCategory :=
      .APPLICATION_ERROR_CATEGORY_UNSPECIFIED)
    (limits : Limits := defaultLimits) : Except Error View := do
  requireIdentity .applicationType typeName
  bounded {
    «message» := messageText
    source
    stackTrace
    cause
    encodedAttributes
    info := .application {
      typeName
      nonRetryable
      details
      nextRetryDelay
      category
    }
  } limits

def handlerFailureType : String := "HandlerError"

def nondeterminismFailureType : String := "NondeterminismError"

/-- Construct a bounded, non-retryable Workflow handler failure. -/
def handler
    (messageText : String)
    (cause : Option View := none)
    (source : String := "temporal-sdk-lean")
    (stackTrace : String := "")
    (encodedAttributes : Option Payload := none)
    (details : Option Payloads := none)
    (limits : Limits := defaultLimits) : Except Error View :=
  application messageText handlerFailureType cause source stackTrace
    encodedAttributes details true none
      .APPLICATION_ERROR_CATEGORY_UNSPECIFIED limits

/-- Construct a bounded, non-retryable replay nondeterminism failure. -/
def nondeterminism
    (messageText : String)
    (cause : Option View := none)
    (source : String := "temporal-sdk-lean")
    (stackTrace : String := "")
    (encodedAttributes : Option Payload := none)
    (details : Option Payloads := none)
    (limits : Limits := defaultLimits) : Except Error View :=
  application messageText nondeterminismFailureType cause source stackTrace
    encodedAttributes details true none
      .APPLICATION_ERROR_CATEGORY_UNSPECIFIED limits

end Temporal.Failure
