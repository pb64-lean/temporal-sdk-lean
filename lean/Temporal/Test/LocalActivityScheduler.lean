import Temporal.Workflow.Scheduler

namespace Temporal.Test.LocalActivityScheduler

open Temporal.Workflow
open Temporal.Workflow.Scheduler

abbrev LocalResolution := Activation.LocalActivityResolution

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def getOk (detail : String) : Except Error α → IO α
  | .ok value => pure value
  | .error error => fail s!"{detail}: {repr error}"

private def expectError
    (actual : Except Error α) (expected : Error) (detail : String) : IO Unit :=
  match actual with
  | .error error =>
      unless error == expected do
        fail s!"{detail}: expected {repr expected}, got {repr error}"
  | .ok _ => fail s!"{detail}: operation unexpectedly succeeded"

private def seq (value : Nat) : Activation.OperationSeq :=
  Activation.OperationSeq.ofNat value

private def timestamp (seconds : Int64) : Activation.WorkflowTimestamp :=
  (Activation.WorkflowTimestamp.ofParts? seconds 0).getD
    (panic! "invalid test timestamp")

private def completed : LocalResolution := {
  status := some (.completed {})
}

private def failed : LocalResolution := {
  status := some (.failed {})
}

private def cancelled : LocalResolution := {
  status := some (.cancelled {})
}

private def backoff : LocalResolution := {
  status := some (.backoff {
    attempt := 2
    backoff_duration := some { seconds := 5, nanos := 0 }
  })
}

private def resolutionKind (resolution : LocalResolution) : String :=
  match resolution.status with
  | some (.completed _) => "completed"
  | some (.failed _) => "failed"
  | some (.cancelled _) => "cancelled"
  | some (.backoff _) => "backoff"
  | none => "missing"

private inductive Program where
  | allocate (resume : Activation.OperationSeq → Program)
  | spawn (child : Program) (resume : FiberId → Program)
  | local
      (operationSeq : Activation.OperationSeq)
      (resume : LocalResolution → Program)
  | report (label : String) (resolution : LocalResolution)
  | quiesce (next : Program)
  | complete (result : String)

private def driver
    (_ : FiberId) (workflowTime : Option Activation.WorkflowTimestamp) :
    Program → Step Program String String
  | .allocate resume => .allocateOperation .localActivity resume
  | .spawn child resume => .spawn child resume
  | .local operationSeq resume =>
      .waitLocalActivity operationSeq resume
  | .report label resolution =>
      let seconds := workflowTime.map (toString ·.seconds) |>.getD "none"
      .emit s!"{label}:{resolutionKind resolution}@{seconds}"
        (.complete label)
  | .quiesce next => .quiesce next
  | .complete result => .complete result

private def runOk
    (detail : String) (scheduler : Scheduler Program String) :
    IO (RunResult Program String String) :=
  getOk detail (scheduler.run driver)

private def localJob
    (operationSeq : Activation.OperationSeq)
    (resolution : LocalResolution) : Activation.Job := {
  sourceEventId := none
  variant := .resolveLocalActivity { seq := operationSeq, resolution }
}

private def timeJob (value : Int64) : Activation.Job := {
  sourceEventId := none
  variant := .advanceWorkflowTime (timestamp value)
}

private def localRoot (label : String := "local") : Program :=
  .allocate fun operationSeq =>
    .local operationSeq fun resolution => .report label resolution

private def blockedLocal
    (label : String := "local") :
    IO (RunResult Program String String) := do
  let result ← runOk "Local Activity did not reach its wait"
    (Scheduler.create (localRoot label))
  match result.outcome with
  | .blocked => pure result
  | _ => fail "Local Activity wait reported the wrong scheduler outcome"

private def testStepConversions : IO Unit := do
  let resume : LocalResolution → Program := fun _ => .complete "converted"
  let stateless : Step Program String String :=
    .waitLocalActivity (seq 7) resume
  match (stateless.toStateful : StatefulStep Program String String Unit) with
  | .waitLocalActivity operationSeq _ =>
      expect (operationSeq == seq 7)
        "stateless Local Activity wait changed while being lifted"
  | _ => fail "stateless Local Activity wait lifted to the wrong instruction"
  let stateful : StatefulStep Program String String Unit :=
    .waitLocalActivity (seq 8) resume
  match stateful.toStateless with
  | .waitLocalActivity operationSeq _ =>
      expect (operationSeq == seq 8)
        "stateful Local Activity wait changed while being erased"
  | _ => fail "stateful Local Activity wait erased to the wrong instruction"

private def testGeneratedResolutionRouting : IO Unit := do
  let cases : Array (String × LocalResolution) := #[
    ("completed", completed),
    ("failed", failed),
    ("cancelled", cancelled),
    ("backoff", backoff)
  ]
  for (expected, resolution) in cases do
    let blocked ← blockedLocal expected
    let resumed ← getOk s!"{expected} resolution ingestion failed" <|
      blocked.scheduler.ingestAt (timestamp 10) #[
        timeJob 12,
        localJob (seq 1) resolution
      ]
    let result ← runOk s!"{expected} resolution did not resume" resumed
    expect (result.actions == #[s!"{expected}:{expected}@12"])
      s!"{expected} Local Activity resolution routed incorrectly"
    match result.outcome with
    | .completed (.completed actual) =>
        expect (actual == expected)
          s!"{expected} Local Activity returned the wrong result"
    | _ => fail s!"{expected} Local Activity did not complete"

private def testResolutionAndTimeOrdering : IO Unit := do
  let root : Program :=
    .allocate fun firstSeq =>
    .allocate fun secondSeq =>
    .spawn
      (.local firstSeq fun resolution => .report "first" resolution)
      (fun _ =>
        .local secondSeq fun resolution => .report "second" resolution)
  let blocked ← runOk "ordered Local Activity waits failed"
    (Scheduler.create root)
  match blocked.outcome with
  | .blocked => pure ()
  | _ => fail "ordered Local Activity waits did not block"
  let resumed ← getOk "ordered Local Activity ingestion failed" <|
    blocked.scheduler.ingestAt (timestamp 18) #[
      timeJob 20,
      localJob (seq 2) completed,
      timeJob 19,
      localJob (seq 1) completed,
      timeJob 21
    ]
  let result ← runOk "ordered Local Activity wakeup failed" resumed
  expect (result.actions == #["second:completed@21", "first:completed@21"])
    "Local Activity jobs did not preserve resolution order and maximum time"

private def testDuplicateConflictAndMalformed : IO Unit := do
  let blocked ← blockedLocal
  let resolved ← getOk "initial Local Activity resolution failed" <|
    blocked.scheduler.ingestAt (timestamp 30) #[localJob (seq 1) completed]
  expectError
    (resolved.ingestActivationJobs #[localJob (seq 1) completed])
    (.duplicateResolution (seq 1) .localActivityCompleted)
    "duplicate Local Activity resolution"
  expectError
    (resolved.ingestActivationJobs #[localJob (seq 1) failed])
    (.conflictingResolution (seq 1)
      .localActivityCompleted .localActivityFailed)
    "conflicting Local Activity resolution"

  let malformed ← blockedLocal
  expectError
    (malformed.scheduler.ingestAt (timestamp 30) #[localJob (seq 1) {}])
    (.missingLocalActivityResolutionStatus (seq 1))
    "missing Local Activity resolution status"

  let unknownSeq := seq 99
  expectError
    ((Scheduler.create (.complete "unused") : Scheduler Program String)
      |>.ingestAt (timestamp 30) #[localJob unknownSeq backoff])
    (.unknownOperationResolution unknownSeq .localActivityBackoff)
    "unknown Local Activity resolution"

private def testMaxTimeDoesNotWakeQuiescence : IO Unit := do
  let quiescent ← runOk "explicit quiescence failed" <|
    Scheduler.create (.quiesce (.complete "woke"))
  match quiescent.outcome with
  | .quiescent => pure ()
  | _ => fail "explicit quiescence reported the wrong outcome"

  let atTen := quiescent.scheduler.advanceWorkflowTimeMax (timestamp 10)
  let stillTen := atTen.advanceWorkflowTimeMax (timestamp 9)
  expect (stillTen.workflowTime == some (timestamp 10))
    "max-only Workflow time regressed"
  expect (stillTen.readyCount == 0 && stillTen.quiescent.length == 1)
    "max-only Workflow time woke an explicitly quiescent fiber"

  let atTwelve ← getOk "time-only local job ingestion failed" <|
    stillTen.ingestActivationJobs #[timeJob 12]
  expect (atTwelve.workflowTime == some (timestamp 12))
    "time-only local job did not advance Workflow time"
  expect (atTwelve.readyCount == 0 && atTwelve.quiescent.length == 1)
    "time-only local job woke an explicitly quiescent fiber"
  let settled ← runOk "time-only scheduler run failed" atTwelve
  match settled.outcome with
  | .quiescent => pure ()
  | _ => fail "time-only advancement resumed explicit quiescence"

  expectError
    (atTwelve.beginActivationAt (timestamp 11))
    (.workflowTimeRegression (timestamp 12) (timestamp 11))
    "activation time after a Local Activity completion"

def run : IO Unit := do
  testStepConversions
  testGeneratedResolutionRouting
  testResolutionAndTimeOrdering
  testDuplicateConflictAndMalformed
  testMaxTimeDoesNotWakeQuiescence
  IO.println "Temporal Local Activity scheduler tests passed"

end Temporal.Test.LocalActivityScheduler

def main : IO Unit :=
  Temporal.Test.LocalActivityScheduler.run
