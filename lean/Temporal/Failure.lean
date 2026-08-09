import Temporal.Identifiers
import Temporal.Proto.Wire

/-!
# Typed Temporal failures

The wire `Failure` record represents its mutually-exclusive failure-info
families as independent optional fields.  This module exposes a closed typed
sum, validates the identities and History references carried by provenance
records, and rejects wire values which populate more than one known family.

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
  category : Int32
  unknownFields : UnknownFields := {}

structure Timeout where
  timeoutType : Int32
  lastHeartbeatDetails : Option Payloads
  unknownFields : UnknownFields := {}

structure Canceled where
  details : Option Payloads
  unknownFields : UnknownFields := {}

structure Terminated where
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
  retryState : Int32
  unknownFields : UnknownFields := {}

structure ChildWorkflow where
  temporalNamespace : String
  workflowExecution : WireWorkflowExecution
  workflowType : WireWorkflowType
  initiatedEventId : Int64
  startedEventId : Int64
  retryState : Int32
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

inductive InfoKind where
  | application
  | timeout
  | canceled
  | terminated
  | server
  | reset
  | activity
  | childWorkflow
deriving BEq, DecidableEq, Repr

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
  | conflictingInfoVariants (variants : Array InfoKind)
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
  | .canceled _ | .terminated _ | .server _ | .reset _ => pure ()

private def populatedInfoKinds (wire : WireFailure) : Array InfoKind := Id.run do
  let mut result : Array InfoKind := #[]
  if wire.application_failure_info.isSome then
    result := result.push .application
  if wire.timeout_failure_info.isSome then
    result := result.push .timeout
  if wire.canceled_failure_info.isSome then
    result := result.push .canceled
  if wire.terminated_failure_info.isSome then
    result := result.push .terminated
  if wire.server_failure_info.isSome then
    result := result.push .server
  if wire.reset_workflow_failure_info.isSome then
    result := result.push .reset
  if wire.activity_failure_info.isSome then
    result := result.push .activity
  if wire.child_workflow_execution_failure_info.isSome then
    result := result.push .childWorkflow
  return result

private def infoFromWire (wire : WireFailure) : Except Error Info := do
  let variants := populatedInfoKinds wire
  if variants.size > 1 then
    throw (.conflictingInfoVariants variants)
  if let some value := wire.application_failure_info then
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
  else if let some value := wire.timeout_failure_info then
    let typed : Timeout := {
      timeoutType := value.timeout_type
      lastHeartbeatDetails := value.last_heartbeat_details
      unknownFields := value.«Unknown.Fields»
    }
    pure (.timeout typed)
  else if let some value := wire.canceled_failure_info then
    pure (.canceled {
      details := value.details
      unknownFields := value.«Unknown.Fields»
    })
  else if let some value := wire.terminated_failure_info then
    pure (.terminated { unknownFields := value.«Unknown.Fields» })
  else if let some value := wire.server_failure_info then
    pure (.server {
      nonRetryable := value.non_retryable
      unknownFields := value.«Unknown.Fields»
    })
  else if let some value := wire.reset_workflow_failure_info then
    pure (.reset {
      lastHeartbeatDetails := value.last_heartbeat_details
      unknownFields := value.«Unknown.Fields»
    })
  else if let some value := wire.activity_failure_info then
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
  else if let some value :=
      wire.child_workflow_execution_failure_info then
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
  else
    pure .unspecified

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
      pure { wire with application_failure_info := some {
        «type» := value.typeName
        non_retryable := value.nonRetryable
        details := value.details
        next_retry_delay := value.nextRetryDelay
        category := value.category
        «Unknown.Fields» := value.unknownFields
      } }
  | .timeout value => do
      pure { wire with timeout_failure_info := some {
        timeout_type := value.timeoutType
        last_heartbeat_details := value.lastHeartbeatDetails
        «Unknown.Fields» := value.unknownFields
      } }
  | .canceled value =>
      pure { wire with canceled_failure_info := some {
        details := value.details
        «Unknown.Fields» := value.unknownFields
      } }
  | .terminated value =>
      pure { wire with terminated_failure_info := some {
        «Unknown.Fields» := value.unknownFields
      } }
  | .server value =>
      pure { wire with server_failure_info := some {
        non_retryable := value.nonRetryable
        «Unknown.Fields» := value.unknownFields
      } }
  | .reset value =>
      pure { wire with reset_workflow_failure_info := some {
        last_heartbeat_details := value.lastHeartbeatDetails
        «Unknown.Fields» := value.unknownFields
      } }
  | .activity value => do
      validateActivity value
      pure { wire with activity_failure_info := some {
        scheduled_event_id := value.scheduledEventId
        started_event_id := value.startedEventId
        identity := value.identity
        activity_type := some value.activityType
        activity_id := value.activityId
        retry_state := value.retryState
        «Unknown.Fields» := value.unknownFields
      } }
  | .childWorkflow value => do
      validateChildWorkflow value
      pure { wire with child_workflow_execution_failure_info := some {
        «namespace» := value.temporalNamespace
        workflow_execution := some value.workflowExecution
        workflow_type := some value.workflowType
        initiated_event_id := value.initiatedEventId
        started_event_id := value.startedEventId
        retry_state := value.retryState
        «Unknown.Fields» := value.unknownFields
      } }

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
    (category : Int32 := 0)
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
    encodedAttributes details true none 0 limits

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
    encodedAttributes details true none 0 limits

end Temporal.Failure
