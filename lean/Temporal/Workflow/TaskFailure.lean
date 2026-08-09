import Temporal.Failure
import Temporal.Proto.WorkerWire
import Temporal.Workflow.Replayer

/-!
# Workflow Task processing failures

Workflow application failure is a successful Workflow Task completion carrying
`FAIL_WORKFLOW_EXECUTION`. This module instead classifies failures of the SDK's
attempt to process one Workflow Task and supplies the exact service failure
cause used when failing that task lease.
-/

namespace Temporal.Workflow.TaskFailure

abbrev WireFailure := _root_.temporal.api.failure.v1.Failure

inductive Kind where
  | nondeterminism
  | handler
  | malformedHistory
  | unsupportedFeature
deriving BEq, DecidableEq, Repr

structure TaskFailure where
  kind : Kind
  detail : String
  failure : WireFailure

/-- The Temporal `WORKFLOW_TASK_FAILED_CAUSE` for this processing failure. -/
def TaskFailure.cause (failure : TaskFailure) : Int32 :=
  match failure.kind with
  | .nondeterminism => Temporal.Proto.workflowTaskFailedCauseNonDeterministic
  | .handler | .malformedHistory | .unsupportedFeature =>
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

private def fromCommandReplayError
    (error : Temporal.Workflow.Replay.Error) :
    Except Temporal.Failure.Error TaskFailure :=
  let detail := s!"Workflow command replay failed: {repr error}"
  match error with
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

end Temporal.Workflow.TaskFailure
