import Temporal.Workflow.Machine.Store

namespace Temporal.Test.LocalActivityStore

open Temporal.Workflow
open Temporal.Workflow.Machine.Store

abbrev Request := Workflow.LocalActivity.Request
abbrev Completion := Workflow.LocalActivity.Completion
abbrev Recorded := Workflow.LocalActivity.Recorded
abbrev Payload := Workflow.LocalActivity.Payload
abbrev ExecutionResult := Workflow.LocalActivity.ActivityExecutionResult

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
  | .ok _ => fail s!"{detail}: store operation unexpectedly succeeded"

private def arrayValue
    (values : Array α) (index : Nat) (detail : String) : IO α :=
  match values[index]? with
  | some value => pure value
  | none => fail s!"{detail}: missing array element {index}"

private def timestamp (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Timestamp := {
  seconds
  nanos
}

private def duration (seconds : Int64) : Workflow.LocalActivity.Duration := {
  seconds
}

private def payload (value : String) : Payload :=
  Temporal.Payloads.stringPayload value

private def request (number : Nat) : Request := {
  activity_id := s!"activity-{number}"
  activity_type := "example.Local"
  arguments := #[payload s!"input-{number}"]
  schedule_to_close_timeout := some (duration 30)
  start_to_close_timeout := some (duration 10)
}

private def requestWithPolicy
    (number : Nat) (policy : Workflow.LocalActivity.CancellationType) : Request :=
  { request number with cancellation_type := policy }

private def executionRequest
    (work : Workflow.LocalActivity.Work) (detail : String) : IO Request :=
  match work with
  | .execute request => pure request
  | .cancelBeforeStart _ => fail s!"{detail}: expected body-execution work"

private def completedResult (value : String) : ExecutionResult := {
  status := some (.completed { result := some (payload value) })
}

private def canceledResult : ExecutionResult := {
  status := some (.cancelled {
    failure := some {
      «message» := "Activity cancelled"
      failure_info := some (.canceled_failure_info {})
    }
  })
}

private def completion
    (request : Request) (value : String) (completeSeconds : Int64) :
    Completion := {
  data := {
    seq := request.seq
    attempt := request.attempt
    activity_id := request.activity_id
    activity_type := request.activity_type
    complete_time := some (timestamp completeSeconds)
    original_schedule_time := some (timestamp 1_700_000_000)
  }
  result := completedResult value
}

private def cancellationCompletion
    (request : Request) (completeTime : Option Workflow.LocalActivity.Timestamp) :
    Completion := {
  data := {
    seq := request.seq
    attempt := request.attempt
    activity_id := request.activity_id
    activity_type := request.activity_type
    complete_time := completeTime
    original_schedule_time := some (timestamp 1_700_000_000)
  }
  result := canceledResult
}

private def markerEvent
    (eventId workflowTaskCompletedEventId : Int64)
    (attributes : Workflow.LocalActivity.RecordMarkerAttributes) :
    Workflow.LocalActivity.Event := {
  event_id := eventId
  event_type := Temporal.Proto.eventMarkerRecorded
  attributes := some (.marker_recorded_event_attributes {
    marker_name := attributes.marker_name
    details := attributes.details
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    header := attributes.header
    failure := attributes.failure
  })
}

private def markerSeq
    (eventId : Int64)
    (attributes : Workflow.LocalActivity.RecordMarkerAttributes) : IO UInt32 := do
  let recorded ← match Workflow.LocalActivity.index 10
      #[markerEvent eventId 10 attributes] with
    | .ok value => pure value
    | .error error => fail s!"canonical marker did not index: {repr error}"
  let some marker := recorded[0]?
    | fail "canonical marker index was empty"
  pure marker.data.seq

private def markerAttributes
    (command : Command.Intent) : IO Workflow.LocalActivity.RecordMarkerAttributes :=
  match command with
  | .recordMarker attributes => pure attributes
  | _ => fail "Local Activity completion emitted a non-marker command"

private def expectAdvance
    (job : Activation.Job) (seconds : Int64)
    (sourceEventId : Option Int64) (detail : String) : IO Unit := do
  expect (job.sourceEventId.map (·.toInt64) == sourceEventId)
    s!"{detail}: wrong source event"
  match job.variant with
  | .advanceWorkflowTime value =>
      expect (value.seconds == seconds)
        s!"{detail}: wrong Workflow timestamp"
  | _ => fail s!"{detail}: expected Workflow-time advancement"

private def expectResolution
    (job : Activation.Job) (seq : Nat) (value : String)
    (sourceEventId : Option Int64) (detail : String) : IO Unit := do
  expect (job.sourceEventId.map (·.toInt64) == sourceEventId)
    s!"{detail}: wrong source event"
  match job.variant with
  | .resolveLocalActivity resolution =>
      expect (resolution.seq == .ofNat seq)
        s!"{detail}: wrong operation sequence"
      match resolution.resolution.status with
      | some (.completed success) =>
          expect (success.result.map (·.data) == some (payload value).data)
            s!"{detail}: wrong result payload"
      | _ => fail s!"{detail}: wrong generated resolution status"
  | _ => fail s!"{detail}: expected Local Activity resolution"

private def createTwo
    (store : Store) : IO (Store × Activation.OperationSeq ×
      Activation.OperationSeq) := do
  let first ← getOk "first Local Activity allocation" <|
    createLocalActivity store (request 1)
  let second ← getOk "second Local Activity allocation" <|
    createLocalActivity first.store (request 2)
  pure (second.store, first.seq, second.seq)

private def testLiveCanonicalCompletionOrder : IO Unit := do
  let store ← getOk "begin live Local Activity activation" <|
    beginLocalActivityActivation empty false
  let (store, firstSeq, secondSeq) ← createTwo store
  expect (firstSeq == .ofNat 1 && secondSeq == .ofNat 2)
    "Local Activities did not use the global operation sequence"
  let drained ← getOk "drain live Local Activities" <|
    drainLocalActivityWork store
  expect (drained.work.size == 2)
    "live drain returned the wrong work count"
  let firstRequest ← executionRequest drained.work[0]!
    "first live drain"
  let secondRequest ← executionRequest drained.work[1]!
    "second live drain"
  expect (firstRequest.seq == 1 && secondRequest.seq == 2)
    "live drain changed scheduling order"

  let first := completion firstRequest "one" 1_700_000_011
  let second := completion secondRequest "two" 1_700_000_022
  expectError
    (completeLocalActivities drained.store #[second])
    (.localActivityOutstanding 2)
    "partial live completion batch"
  expectError
    (completeLocalActivitiesPartial drained.store #[second, second])
    (.duplicateLocalActivityCompletion second.data.seq)
    "duplicate partial completion delivery"
  let partialStore ← getOk "partial Local Activity completion" <|
    completeLocalActivitiesPartial drained.store #[second]
  expect (outstandingLocalActivityCount partialStore == 1)
    "partial completion did not retain the unmentioned execution"
  let partialJobs := drainJobs partialStore
  expect (partialJobs.jobs.size == 2)
    "partial completion did not deliver exactly one resolution pair"
  let partialDone ← getOk "remaining partial Local Activity completion" <|
    completeLocalActivitiesPartial partialJobs.store #[first]
  expect (outstandingLocalActivityCount partialDone == 0)
    "streamed completions did not settle the retained execution"
  let completed ← getOk "reverse-order live completion batch" <|
    completeLocalActivities drained.store #[second, first]
  expect (outstandingLocalActivityCount completed == 0)
    "live completion left an outstanding execution"
  let jobs := drainJobs completed
  expect (jobs.jobs.size == 4)
    "live completion did not emit two ordered job pairs"
  let liveJob0 ← arrayValue jobs.jobs 0 "live completion jobs"
  let liveJob1 ← arrayValue jobs.jobs 1 "live completion jobs"
  let liveJob2 ← arrayValue jobs.jobs 2 "live completion jobs"
  let liveJob3 ← arrayValue jobs.jobs 3 "live completion jobs"
  expectAdvance liveJob0 1_700_000_022 none "live second advance"
  expectResolution liveJob1 2 "two" none "live second resolution"
  expectAdvance liveJob2 1_700_000_011 none "live first advance"
  expectResolution liveJob3 1 "one" none "live first resolution"

  let finished ← getOk "finish live Local Activity activation" <|
    finishLocalActivityActivation jobs.store
  expect (finished.created && finished.replayedEventIds.isEmpty)
    "live activation returned invalid replay evidence"
  let finalized ← getOk "finalize live Local Activity markers" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 2)
    "live completion did not emit exactly two markers"
  let secondCommand ← arrayValue finalized.commands 0 "live marker commands"
  let firstCommand ← arrayValue finalized.commands 1 "live marker commands"
  let secondMarker ← markerAttributes secondCommand
  let firstMarker ← markerAttributes firstCommand
  expect (secondMarker.marker_name == Workflow.LocalActivity.markerName &&
      firstMarker.marker_name == Workflow.LocalActivity.markerName)
    "live marker family changed"
  expect ((← markerSeq 11 secondMarker) == 2 &&
      (← markerSeq 12 firstMarker) == 1)
    "live markers did not preserve observed completion order"
  let some result := secondMarker.details.get? Workflow.LocalActivity.resultKey
    | fail "canonical live marker omitted its result"
  expect (result.payloads.back?.map (·.data) == some (payload "two").data)
    "canonical live marker changed its result payload"

private def replayCompletion
    (seq : UInt32) (number : Nat) (value : String)
    (completeSeconds : Int64) (activityId : String := "") : Completion :=
  let identity := if activityId.isEmpty then s!"activity-{number}" else activityId
  {
    data := {
      seq
      attempt := 1
      activity_id := identity
      activity_type := "example.Local"
      complete_time := some (timestamp completeSeconds)
      original_schedule_time := some (timestamp 1_700_000_000)
    }
    result := completedResult value
  }

private def testHeartbeatActivationRollover : IO Unit := do
  let store ← getOk "begin markerless replay activation" <|
    beginLocalActivityActivation empty true
  let allocation ← getOk "create markerless replay Local Activity" <|
    createLocalActivity store (request 1)
  let checkpoint ← getOk "checkpoint markerless replay activation" <|
    checkpointLocalActivityActivation allocation.store
  expect (outstandingLocalActivityCount checkpoint.store == 1)
    "heartbeat checkpoint discarded its replay waiter"

  let recorded : Array Recorded := #[
    (81, replayCompletion 1 1 "replayed" 1_700_000_081)
  ]
  let projected ← getOk "begin replay replacement activation" <|
    beginLocalActivityActivation checkpoint.store true recorded
  expect (outstandingLocalActivityCount projected == 0)
    "replacement replay activation did not project an existing waiter"
  let projectedJobs := drainJobs projected
  expect (projectedJobs.jobs.size == 2)
    "replacement replay projection omitted its time/result jobs"
  let finished ← getOk "finish projected replacement activation" <|
    finishLocalActivityActivation projectedJobs.store
  expect (finished.replayedEventIds == #[81])
    "replacement replay projection lost marker ownership"

  let store ← getOk "begin crash replay activation" <|
    beginLocalActivityActivation empty true
  let allocation ← getOk "create crash replay Local Activity" <|
    createLocalActivity store (request 2)
  let checkpoint ← getOk "checkpoint crash replay activation" <|
    checkpointLocalActivityActivation allocation.store
  let live ← getOk "begin live redispatch activation" <|
    beginLocalActivityActivation checkpoint.store false
  let redispatched ← getOk "drain crash redispatch" <|
    drainLocalActivityWork live
  expect (redispatched.work.size == 1)
    "live frontier did not redispatch the unresolved replay waiter"
  let request ← executionRequest redispatched.work[0]!
    "crash redispatch"
  expect (request.seq == 1 && request.activity_id == "activity-2")
    "crash redispatch changed deterministic Local Activity identity"

private def testReverseOrderReplay : IO Unit := do
  let second := replayCompletion 2 2 "two" 1_700_000_022
  let first := replayCompletion 1 1 "one" 1_700_000_011
  let recorded : Array Recorded := #[(22, second), (21, first)]
  let store ← getOk "begin reverse-order replay" <|
    beginLocalActivityActivation empty true recorded
  let firstAllocation ← getOk "recreate first replay Local Activity" <|
    createLocalActivity store (request 1)
  expect (outstandingLocalActivityCount firstAllocation.store == 1)
    "head marker skipped a not-yet-created request"
  let beforeHead := drainJobs firstAllocation.store
  expect beforeHead.jobs.isEmpty
    "replay projected a marker past an unavailable ledger head"
  expectError
    (finishLocalActivityActivation beforeHead.store)
    (.localActivityReplayMarkersRemaining 2)
    "unfinished reverse-order replay ledger"

  let secondAllocation ← getOk "recreate second replay Local Activity" <|
    createLocalActivity beforeHead.store (request 2)
  let replayCanceled ← getOk "cancel resolved replay Local Activity" <|
    cancelLocalActivity secondAllocation.store firstAllocation.seq
  expect (outstandingLocalActivityCount replayCanceled == 0)
    "reverse-order markers did not settle both waiting machines"
  let drainedRequests ← getOk "drain resolved replay Local Activities" <|
    drainLocalActivityWork replayCanceled
  expect drainedRequests.work.isEmpty
    "replay dispatched a Local Activity body"
  let jobs := drainJobs drainedRequests.store
  expect (jobs.jobs.size == 4)
    "reverse-order replay did not emit two job pairs"
  let replayJob0 ← arrayValue jobs.jobs 0 "replay jobs"
  let replayJob1 ← arrayValue jobs.jobs 1 "replay jobs"
  let replayJob2 ← arrayValue jobs.jobs 2 "replay jobs"
  let replayJob3 ← arrayValue jobs.jobs 3 "replay jobs"
  expectAdvance replayJob0 1_700_000_022 (some 22)
    "replay second advance"
  expectResolution replayJob1 2 "two" (some 22)
    "replay second resolution"
  expectAdvance replayJob2 1_700_000_011 (some 21)
    "replay first advance"
  expectResolution replayJob3 1 "one" (some 21)
    "replay first resolution"

  let finished ← getOk "finish reverse-order replay" <|
    finishLocalActivityActivation jobs.store
  expect (finished.created && finished.replayedEventIds == #[22, 21])
    "replay activation lost its ordered marker ownership evidence"
  let finalized ← getOk "finalize replay command plan" <|
    finalizeCommands finished.store
  expect finalized.commands.isEmpty
    "replay leaked ledger-owned Local Activity markers into command matching"

private def testReplayLeftoverAndMismatch : IO Unit := do
  let unavailable : Array Recorded := #[
    (31, replayCompletion 2 2 "two" 1_700_000_031)
  ]
  let store ← getOk "begin replay with unavailable head" <|
    beginLocalActivityActivation empty true unavailable
  let allocation ← getOk "create request before unavailable head" <|
    createLocalActivity store (request 1)
  expectError
    (finishLocalActivityActivation allocation.store)
    (.localActivityReplayMarkersRemaining 1)
    "leftover replay marker"

  let store ← getOk "begin replay missing its marker" <|
    beginLocalActivityActivation empty true
  let allocation ← getOk "create replay request missing its marker" <|
    createLocalActivity store (request 1)
  expectError
    (finishLocalActivityActivation allocation.store)
    (.localActivityReplayMarkerMissing (.ofNat 1))
    "missing replay marker"

  let mismatched : Array Recorded := #[
    (41, replayCompletion 1 1 "one" 1_700_000_041 "wrong-activity")
  ]
  let store ← getOk "begin mismatched replay" <|
    beginLocalActivityActivation empty true mismatched
  expectError
    (createLocalActivity store (request 1))
    (.localActivity (.replayMismatch
      (.activityIdMismatch 41 "activity-1" "wrong-activity")))
    "replay marker identity mismatch"

private def testCompletionMarkerPrecedesTerminal : IO Unit := do
  let store ← getOk "begin terminal-order activation" <|
    beginLocalActivityActivation empty false
  let allocation ← getOk "create terminal-order Local Activity" <|
    createLocalActivity store (request 1)
  let drained ← getOk "drain terminal-order Local Activity" <|
    drainLocalActivityWork allocation.store
  let store ← getOk "select terminal before local completion" <|
    selectTerminal drained.store (.completeWorkflow {})
  let localWork ← arrayValue drained.work 0 "terminal-order work"
  let localRequest ← executionRequest localWork "terminal-order work"
  let store ← getOk "complete Local Activity after terminal selection" <|
    completeLocalActivities store #[
      completion localRequest "done" 1_700_000_050
    ]
  let jobs := drainJobs store
  let finished ← getOk "finish terminal-order activation" <|
    finishLocalActivityActivation jobs.store
  let finalized ← getOk "finalize terminal-order commands" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 2)
    "terminal-order completion emitted the wrong command count"
  let marker ← arrayValue finalized.commands 0 "terminal-order commands"
  let terminal ← arrayValue finalized.commands 1 "terminal-order commands"
  let marker ← markerAttributes marker
  expect (marker.marker_name == Workflow.LocalActivity.markerName)
    "late Local Activity marker was not placed before the terminal command"
  match terminal with
  | .completeWorkflow _ => pure ()
  | _ => fail "Local Activity completion moved the terminal command from last"

private def testCancellationActionOrderAndPolicies : IO Unit := do
  let store ← getOk "begin cancellation-order activation" <|
    beginLocalActivityActivation empty false
  let first ← getOk "create try-cancel Local Activity" <|
    createLocalActivity store (requestWithPolicy 1 .TRY_CANCEL)
  let second ← getOk "create wait-cancel Local Activity" <|
    createLocalActivity first.store
      (requestWithPolicy 2 .WAIT_CANCELLATION_COMPLETED)
  let third ← getOk "create abandon Local Activity" <|
    createLocalActivity second.store (requestWithPolicy 3 .ABANDON)
  let fourth ← getOk "create uncancelled Local Activity" <|
    createLocalActivity third.store (request 4)

  let store ← getOk "cancel second Local Activity" <|
    cancelLocalActivity fourth.store second.seq
  let store ← getOk "cancel first Local Activity" <|
    cancelLocalActivity store first.seq
  let store ← getOk "cancel third Local Activity" <|
    cancelLocalActivity store third.seq
  let store ← getOk "repeat second Local Activity cancellation" <|
    cancelLocalActivity store second.seq
  let drained ← getOk "drain cancellation-order work" <|
    drainLocalActivityWork store
  expect (drained.work.size == 4)
    "cancellation-order drain returned the wrong work count"
  let expected : Array (UInt32 × Workflow.LocalActivity.CancellationType) := #[
    (2, .WAIT_CANCELLATION_COMPLETED),
    (1, .TRY_CANCEL),
    (3, .ABANDON)
  ]
  for index in [:expected.size] do
    let item ← arrayValue drained.work index "cancellation-order work"
    let (expectedSeq, expectedPolicy) := expected[index]!
    match item with
    | .cancelBeforeStart canceledRequest =>
        expect (canceledRequest.seq == expectedSeq &&
            canceledRequest.cancellation_type == expectedPolicy)
          "cancellation work changed action order or Core policy"
    | .execute _ =>
        fail "cancellation work was converted into body execution"
  let finalItem ← arrayValue drained.work 3 "uncancelled work"
  match finalItem with
  | .execute request =>
      expect (request.seq == 4)
        "ordinary execution did not follow cancellation work"
  | .cancelBeforeStart _ =>
      fail "uncancelled Local Activity became cancellation work"

  let repeated ← getOk "repeat work drain" <|
    drainLocalActivityWork drained.store
  expect repeated.work.isEmpty
    "duplicate cancellation or body work escaped a repeated drain"

  expectError
    (cancelLocalActivity empty (.ofNat 99))
    (.missingOperation .localActivity (.ofNat 99))
    "unknown Local Activity cancellation"

private def testCancellationMarkerKeepsActionPosition : IO Unit := do
  let store ← getOk "begin cancellation command-order activation" <|
    beginLocalActivityActivation empty false
  let allocation ← getOk "create command-order Local Activity" <|
    createLocalActivity store (requestWithPolicy 1 .TRY_CANCEL)
  let store ← getOk "cancel command-order Local Activity" <|
    cancelLocalActivity allocation.store allocation.seq
  expectError
    (finalizeCommands store)
    (.unresolvedLocalActivityCancellationReservation allocation.seq)
    "unmaterialized Local Activity cancellation reservation"
  let timer ← getOk "create command after Local Activity cancellation" <|
    createTimer store {
      timer_id := "after-local-cancellation"
      start_to_fire_timeout := some (duration 5)
    }
  let drained ← getOk "drain command-order cancellation" <|
    drainLocalActivityWork timer.store
  let item ← arrayValue drained.work 0 "command-order cancellation work"
  let canceledRequest ← match item with
    | .cancelBeforeStart request => pure request
    | .execute _ => fail "command-order cancellation became body execution"
  let completed ← getOk "complete command-order cancellation" <|
    completeLocalActivities drained.store #[
      cancellationCompletion canceledRequest none
    ]
  let jobs := drainJobs completed
  let finished ← getOk "finish command-order cancellation" <|
    finishLocalActivityActivation jobs.store
  let finalized ← getOk "finalize command-order cancellation" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 2)
    "cancellation command-order test emitted the wrong command count"
  let first ← arrayValue finalized.commands 0
    "cancellation command-order commands"
  let second ← arrayValue finalized.commands 1
    "cancellation command-order commands"
  let marker ← markerAttributes first
  expect ((← markerSeq 71 marker) == 1)
    "cancellation marker lost its reserved action position"
  match second with
  | .startTimer attributes =>
      expect (attributes.timer_id == "after-local-cancellation")
        "later Timer command changed identity"
  | _ => fail "later Timer moved ahead of the cancellation marker"

def main : IO Unit := do
  testLiveCanonicalCompletionOrder
  testHeartbeatActivationRollover
  testReverseOrderReplay
  testReplayLeftoverAndMismatch
  testCompletionMarkerPrecedesTerminal
  testCancellationActionOrderAndPolicies
  testCancellationMarkerKeepsActionPosition
  IO.println "Local Activity Store tests passed"

end Temporal.Test.LocalActivityStore

def main : IO Unit :=
  Temporal.Test.LocalActivityStore.main
