import Temporal.Workflow.TaskFailure

namespace Temporal.Test.TaskFailure

open Temporal.Workflow.TaskFailure

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def applicationInfo?
    (failure : _root_.temporal.api.failure.v1.Failure) :
    Option _root_.temporal.api.failure.v1.ApplicationFailureInfo :=
  match failure.failure_info with
  | some (.application_failure_info info) => some info
  | _ => none

private def expectTask
    (actual : Except Temporal.Failure.Error TaskFailure)
    (kind : Kind) (cause : WireCause) (typeName : String) : IO TaskFailure := do
  let task ← match actual with
    | .ok task => pure task
    | .error error => fail s!"Task failure construction failed: {repr error}"
  expectEq task.kind kind "Task failure kind changed"
  expectEq task.cause.toInt32 cause.toInt32
    "Workflow Task failure cause changed"
  expectEq (applicationInfo? task.failure |>.map (·.«type»))
    (some typeName) "structured Task failure type changed"
  pure task

private def testKindsAndCauses : IO Unit := do
  let _ ← expectTask (handler "handler failed") .handler
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType
  let _ ← expectTask (nondeterminism "command mismatch") .nondeterminism
    Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType
  let _ ← expectTask (cooperativeStall "instruction budget exhausted")
    .cooperativeStall
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "WorkflowCooperativeStallError"
  let _ ← expectTask (malformedHistory "bad references") .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"
  let _ ← expectTask (unsupportedFeature "new marker") .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"

private def testReplayClassification : IO Unit := do
  let mismatch ← expectTask (ofReplayerError (.commandReplay
      (.commandKindMismatch 5 0 .startTimer .scheduleActivity)))
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType
  expectEq (applicationInfo? mismatch.failure |>.map
      (fun info => info.non_retryable))
    (some true) "nondeterminism became retryable"
  let _ ← expectTask (ofReplayerError (.commandReplay
      (.unsupportedRecordedCommand 8
        Temporal.Proto.eventMarkerRecorded.toInt32)))
    .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"
  let _ ← expectTask (ofReplayerError (.commandReplay
      (.malformedRecordedCommand 5 .startTimer)))
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"
  let _ ← expectTask (ofReplayerError (.sdkMetadata
      (.unsupportedCoreFlag 4 99)))
    .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"
  let _ ← expectTask (ofReplayerError (.frontendFailure 3 "panic"))
    .handler Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType

private def testDetailBound : IO Unit := do
  let detail := String.ofList (List.replicate
    (maximumDetailBytes + 128) 'x')
  let task ← expectTask (handler detail) .handler
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType
  if task.detail.toUTF8.size > maximumDetailBytes then
    fail "Task failure detail exceeded its bound"
  unless task.detail.contains "truncated" do
    fail "Task failure truncation was not explicit"

private def testEngineClassification : IO Unit := do
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.commandReplay (.operationIdentityMismatch 5 0
        .startTimer "timer_id")))
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.machineHistory (.unsupportedSemanticEvent 7
        Temporal.Proto.eventMarkerRecorded.toInt32)))
    .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.history .emptyHistory))
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"
  let _ ← expectTask (ofEngineError
      (.frontendFailure 3 "frontend invariant"))
    .handler Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.updateCompletion (.replayLifecycleMismatch "update-1")))
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.sessionRunIdMismatch "cached-run" "polled-run"))
    .handler Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType
  let _ ← expectTask (ofEngineError (FrontendError := String)
      .retainedLegacyQuery)
    .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"
  let _ ← expectTask (ofEngineError (FrontendError := String)
      (.sdkMetadata (.unsupportedLangFlag 7 1)))
    .unsupportedFeature
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "UnsupportedWorkflowFeatureError"

  let nondeterministicAbort : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.scheduler (.driverAbort
      (.nondeterminism "missing SideEffect marker")))
  let _ ← expectTask (ofEngineError nondeterministicAbort)
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType

  let malformedAbort : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.scheduler (.driverAbort
      (.malformedData "invalid SideEffect data")))
  let _ ← expectTask (ofEngineError malformedAbort)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let malformedChildResolution : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.scheduler
      (.missingChildWorkflowResult (.ofNat 1)))
  let _ ← expectTask (ofEngineError malformedChildResolution)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let providerAbort : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.scheduler (.driverAbort
      (.handlerFailure "capture provider failed")))
  let _ ← expectTask (ofEngineError providerAbort)
    .handler Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType

  let signalHandlerFailure : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.signalHandlerFailed "ready" "handler failed")
  let signalTask ← expectTask (ofEngineError signalHandlerFailure)
    .handler Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    Temporal.Failure.handlerFailureType
  unless signalTask.detail.contains "ready" &&
      signalTask.detail.contains "handler failed" do
    fail "Signal-handler task failure lost delivery provenance"

  let schedulerStall : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.scheduler (.stepLimitExceeded 4))
  let schedulerTask ← expectTask (ofEngineError schedulerStall)
    .cooperativeStall
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "WorkflowCooperativeStallError"
  unless schedulerTask.detail.contains "stepLimitExceeded" do
    fail "scheduler stall classification lost its exact progress-limit evidence"

  let localTurnStall : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.localTurnLimitExceeded 2)
  let localTurnTask ← expectTask (ofEngineError localTurnStall)
    .cooperativeStall
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "WorkflowCooperativeStallError"
  unless localTurnTask.detail.contains "localTurnLimitExceeded" do
    fail "local-turn stall classification lost its exact progress-limit evidence"

  let malformedLedger : Temporal.Workflow.Engine.Error String :=
    .sideEffectLedger (.malformedDetails 5)
  let _ ← expectTask (ofEngineError malformedLedger)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let malformedPatch : Temporal.Workflow.Engine.Error String :=
    .patchLedger (.malformedDetails 6)
  let _ ← expectTask (ofEngineError malformedPatch)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let localIdentityMismatch : Temporal.Workflow.Engine.Error
      (Temporal.Workflow.Deterministic.Error String) :=
    .frontendFailure 3 (.action (.store (.localActivity (.replayMismatch
      (.activityIdMismatch 5 "expected" "actual")))))
  let _ ← expectTask (ofEngineError localIdentityMismatch)
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType

  let missingLocalMarker : Temporal.Workflow.Engine.Error String :=
    .machineFinalization (.localActivityReplayMarkerMissing (.ofNat 1))
  let _ ← expectTask (ofEngineError missingLocalMarker)
    .nondeterminism Temporal.Proto.workflowTaskFailedCauseNonDeterministic
    Temporal.Failure.nondeterminismFailureType

  let malformedLocalMarker : Temporal.Workflow.Engine.Error String :=
    .localActivityLedger (.malformedData 7)
  let _ ← expectTask (ofEngineError malformedLocalMarker)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let malformedNexus : Temporal.Workflow.Engine.Error String :=
    .machineHistory (.nexus (.malformedReference
      (.nonpositive 7 .scheduledEventId 0)))
  let _ ← expectTask (ofEngineError malformedNexus)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

  let corruptNexusRequestId : Temporal.Workflow.Engine.Error String :=
    .machineHistory (.nexus (.malformedReference
      (.stringMismatch 8 .requestId "expected" "actual")))
  let _ ← expectTask (ofEngineError corruptNexusRequestId)
    .malformedHistory
    Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure
    "MalformedWorkflowHistoryError"

def run : IO Unit := do
  testKindsAndCauses
  testReplayClassification
  testDetailBound
  testEngineClassification
  IO.println "Temporal Workflow Task failure tests passed"

end Temporal.Test.TaskFailure

def main : IO Unit :=
  Temporal.Test.TaskFailure.run
