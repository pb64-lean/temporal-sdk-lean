module

public import Temporal.Failure
public import Temporal.Proto.WorkerWire
public import Temporal.Workflow.Deterministic
public import Temporal.Workflow.Engine
public import Temporal.Workflow.Replayer

public section

/-!
# Workflow Task processing failures

Workflow application failure is a successful Workflow Task completion carrying
`FAIL_WORKFLOW_EXECUTION`. This module instead classifies failures of the SDK's
attempt to process one Workflow Task and supplies the exact service failure
cause used when failing that task lease.
-/

namespace Temporal.Workflow.TaskFailure

abbrev WireFailure := _root_.temporal.api.failure.v1.Failure
abbrev WireCause := _root_.temporal.api.enums.v1.WorkflowTaskFailedCause

inductive Kind where
  | nondeterminism
  | handler
  /-- Deterministic execution exhausted an explicit progress budget. -/
  | cooperativeStall
  | malformedHistory
  | unsupportedFeature
deriving BEq, DecidableEq, Repr

/-- Optional classification supplied by a deterministic language frontend. -/
class FrontendErrorClassification (FrontendError : Type) where
  kind? : FrontendError → Option Kind

instance (priority := low) : FrontendErrorClassification FrontendError where
  kind? := fun _ => none

instance : FrontendErrorClassification
    (Temporal.Workflow.Deterministic.Error DefinitionError) where
  kind?
    | .scheduler (.driverAbort (.nondeterminism _)) => some .nondeterminism
    | .scheduler (.driverAbort (.malformedData _)) => some .malformedHistory
    | .scheduler (.driverAbort (.handlerFailure _)) => some .handler
    | .scheduler (.stepLimitExceeded _) => some .cooperativeStall
    | .signalHandlerFailed _ _ => some .handler
    | .scheduler (.invalidChildOperationSequence _)
    | .scheduler (.invalidChildStartSuccess _)
    | .scheduler (.invalidChildStartFailure _)
    | .scheduler (.missingChildStartCancellationFailure _)
    | .scheduler (.missingChildStartResolutionStatus _)
    | .scheduler (.missingChildWorkflowResult _)
    | .scheduler (.missingChildWorkflowResultStatus _)
    | .scheduler (.missingChildWorkflowFailure _)
    | .scheduler (.childResultBeforeSuccessfulStart _ _) =>
        some .malformedHistory
    | .localTurnLimitExceeded _ => some .cooperativeStall
    | .action (.store (.localActivity (.replayMismatch _))) =>
        some .nondeterminism
    | .sideEffectLedgerSequenceMismatch _ _ => some .nondeterminism
    | .sideEffectLedgerConsumptionMismatch _ _ => some .nondeterminism
    | .mutableSideEffectLedgerConsumptionMismatch _ _ => some .nondeterminism
    | _ => none

structure TaskFailure where
  kind : Kind
  detail : String
  failure : WireFailure

/-- The Temporal `WORKFLOW_TASK_FAILED_CAUSE` for this processing failure. -/
def TaskFailure.cause (failure : TaskFailure) : WireCause :=
  match failure.kind with
  | .nondeterminism => Temporal.Proto.workflowTaskFailedCauseNonDeterministic
  | .handler | .cooperativeStall | .malformedHistory | .unsupportedFeature =>
      Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure

def maximumDetailBytes : Nat := 16 * 1024

private def boundedDetail (detail : String) : String :=
  let bytes := detail.toUTF8
  if bytes.size <= maximumDetailBytes then
    detail
  else
    let suffix := "… [Workflow Task detail truncated]"
    let room := maximumDetailBytes - suffix.toUTF8.size
    let truncated := bytes.extract 0 room
    (String.fromUTF8? truncated).getD "Workflow Task processing failed" ++
      suffix

private def application
    (kind : Kind) (typeName detail : String)
    (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure := do
  let detail := boundedDetail detail
  let view ← Temporal.Failure.application detail typeName cause
    "temporal-sdk-lean" "" none none true
  let failure ← Temporal.Failure.toWire view
  pure { kind, detail, failure }

def handler
    (detail : String) (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure := do
  let detail := boundedDetail detail
  let view ← Temporal.Failure.handler detail cause
  let failure ← Temporal.Failure.toWire view
  pure { kind := .handler, detail, failure }

def nondeterminism
    (detail : String) (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure := do
  let detail := boundedDetail detail
  let view ← Temporal.Failure.nondeterminism detail cause
  let failure ← Temporal.Failure.toWire view
  pure { kind := .nondeterminism, detail, failure }

def malformedHistory
    (detail : String) (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure :=
  application .malformedHistory "MalformedWorkflowHistoryError" detail cause

def unsupportedFeature
    (detail : String) (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure :=
  application .unsupportedFeature "UnsupportedWorkflowFeatureError" detail cause

/--
Classify exhaustion of a deterministic scheduler progress budget. This is a
cooperative instruction/local-turn bound, not wall-clock deadlock detection or
preemption of arbitrary Lean code.
-/
def cooperativeStall
    (detail : String) (cause : Option Temporal.Failure.View := none) :
    Except Temporal.Failure.Error TaskFailure :=
  application .cooperativeStall "WorkflowCooperativeStallError" detail cause

private def classified
    (kind : Kind) (detail : String) :
    Except Temporal.Failure.Error TaskFailure :=
  match kind with
  | .nondeterminism => nondeterminism detail
  | .handler => handler detail
  | .cooperativeStall => cooperativeStall detail
  | .malformedHistory => malformedHistory detail
  | .unsupportedFeature => unsupportedFeature detail

private def fromCommandReplayError
    (error : Temporal.Workflow.Replay.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow command replay failed: {repr error}"
  match error with
  | .invalidCommand _ _ => handler detail
  | .sdkMetadata _ => unsupportedFeature detail
  | .unsupportedRecordedCommand _ _ => unsupportedFeature detail
  | .malformedRecordedCommand _ _
  | .workflowTaskCompletionMismatch _ _ _ _ => malformedHistory detail
  | .unexpectedRecordedCommand _ _ _
  | .missingRecordedCommand _ _
  | .commandKindMismatch _ _ _ _
  | .operationIdentityMismatch _ _ _ _ => nondeterminism detail

/-- Classify the offline/live replay orchestrator's typed failure. -/
def ofReplayerError
    (error : Temporal.Workflow.Replayer.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  match error with
  | .commandReplay replayError => fromCommandReplayError replayError
  | .sdkMetadata metadataError =>
      unsupportedFeature
        s!"Unsupported Workflow SDK metadata: {repr metadataError}"
  | .frontendFailure _ detail => handler detail
  | .semanticHistory semanticError =>
      malformedHistory s!"Malformed Workflow History: {repr semanticError}"
  | .taskChunk chunkError =>
      malformedHistory s!"Invalid logical Workflow Task sequence: {repr chunkError}"
  | .noncontiguousEventId expected actual =>
      malformedHistory
        s!"Noncontiguous Workflow History Event ID: expected {expected}, got {actual}"
  | .missingWorkflowTaskCompletion eventId =>
      malformedHistory
        s!"Workflow Task completion is missing after Event {eventId}"
  | .historyStillOpen eventId =>
      malformedHistory s!"Expected closed History after Event {eventId}"
  | .historyAlreadyClosed eventId =>
      malformedHistory s!"Expected open History but execution closed at Event {eventId}"
  | .invalidOpenFrontier previous current =>
      malformedHistory
        s!"Invalid Workflow Task frontier: previous {previous}, current {current}"

private def fromMachineHistoryError
    (error : Temporal.Workflow.Machine.Store.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow machine History routing failed: {repr error}"
  match error with
  | .unsupportedSemanticEvent _ _ => unsupportedFeature detail
  | .invalidHistoryEventId _
  | .historyEventOutOfOrder _ _
  | .missingWorkflowTaskCompletion _
  | .eventJobs _ => malformedHistory detail
  | .activity (.invalidEventId _ _)
  | .activity (.missingFailure _ _)
  | .timer (.malformedEvent _ _)
  | .timer (.malformedReference _)
  | .child (.malformedEvent _ _ _)
  | .child (.malformedReference _)
  | .nexus (.malformedEvent _ _ _)
  | .nexus (.malformedReference _)
  | .external (.malformedEvent _ _ _)
  | .external (.malformedReference _) => malformedHistory detail
  | _ => nondeterminism detail

private def fromUpdateCompletionError
    (error : Temporal.Workflow.UpdateBoundary.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow Update completion failed: {repr error}"
  match error with
  | .replayRejection _
  | .replayLifecycleMismatch _ => nondeterminism detail
  | _ => handler detail

private def fromUpdateDeliveryError
    (error : Temporal.Workflow.UpdateBoundary.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow Update delivery failed: {repr error}"
  match error with
  | .unsupportedBodyType _ _
  | .unsupportedCommandSequencing _ _ => unsupportedFeature detail
  | _ => malformedHistory detail

private def fromMachineFinalizationError
    (error : Temporal.Workflow.Machine.Store.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow machine finalization failed: {repr error}"
  match error with
  | .localActivityReplayMarkerMissing _
  | .localActivityReplayMarkersRemaining _
  | .localActivity (.replayMismatch _) => nondeterminism detail
  | _ => handler detail

/-- Classify the pure live Engine's typed failure for Worker settlement. -/
def ofEngineError [Repr FrontendError]
    [FrontendErrorClassification FrontendError]
    (error : Temporal.Workflow.Engine.Error FrontendError) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow Engine failed: {repr error}"
  match error with
  | .commandReplay replayError => fromCommandReplayError replayError
  | .sdkMetadata metadataError =>
      unsupportedFeature
        s!"Unsupported Workflow SDK metadata: {repr metadataError}"
  | .machineHistory machineError => fromMachineHistoryError machineError
  | .sideEffectLedger _
  | .mutableSideEffectLedger _
  | .patchLedger _
  | .localActivityLedger _
  | .missingReplayLookahead _ => malformedHistory detail
  | .incompleteHistory _
  | .semanticHistory _
  | .history _
  | .replayWorkflowTypeMismatch _ _
  | .taskChunk _
  | .missingCurrentChunk
  | .terminalChunk _ _
  | .replayClassificationMismatch _ _ _
  | .invalidLogicalFrontier _ _ _ _
  | .missingWorkflowTaskCompletion _ _
  | .activationBuilder _
  | .queryDelivery _
  | .duplicateWorkflowStartLedger
  | .missingWorkflowStartLedger => malformedHistory detail
  | .retainedLegacyQuery => unsupportedFeature detail
  | .updateDelivery updateError => fromUpdateDeliveryError updateError
  | .frontendFailure _ frontendError =>
      match FrontendErrorClassification.kind? frontendError with
      | some kind => classified kind detail
      | none => handler detail
  | .replayQueryResults _ _
  | .missingLocalActivityResumer _
  | .localActivityResumeQueryResults _ _
  | .localActivitiesRequireDriving _
  | .sessionNamespaceMismatch _ _
  | .sessionWorkflowIdMismatch _ _
  | .sessionRunIdMismatch _ _
  | .sessionWorkflowTypeMismatch _ _
  | .missingSessionContinuation
  | .missingRetainedLegacyQuery
  | .undrainedFrontendJobs _ _
  | .jobsAfterFinalization _ _
  | .querySnapshotMutation _ _
  | .queryCompletion _
  | .commandEncoding _ => handler detail
  | .machineFinalization machineError =>
      fromMachineFinalizationError machineError
  | .updateCompletion updateError =>
      fromUpdateCompletionError updateError

end Temporal.Workflow.TaskFailure
