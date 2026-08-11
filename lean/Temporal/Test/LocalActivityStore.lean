import Temporal.Workflow.Machine.Store

namespace Temporal.Test.LocalActivityStore

open Temporal.Workflow
open Temporal.Workflow.Machine.Store

abbrev Request := Workflow.LocalActivity.Request
abbrev Completion := Workflow.LocalActivity.Completion
abbrev Recorded := Workflow.LocalActivity.Recorded
abbrev Payload := Workflow.LocalActivity.Payload
abbrev ExecutionResult := Workflow.LocalActivity.ActivityExecutionResult

private def recorded (eventId : Int64) (completion : Completion) : Recorded := {
  eventId
  completion
}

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
  | .cancelBeforeStart _ | .cancelAfterStart _ =>
      fail s!"{detail}: expected body-execution work"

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
    recorded 81 (replayCompletion 1 1 "replayed" 1_700_000_081)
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
  let recorded : Array Recorded := #[recorded 22 second, recorded 21 first]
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
    recorded 31 (replayCompletion 2 2 "two" 1_700_000_031)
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
    recorded 41
      (replayCompletion 1 1 "one" 1_700_000_041 "wrong-activity")
  ]
  let store ← getOk "begin mismatched replay" <|
    beginLocalActivityActivation empty true mismatched
  expectError
    (createLocalActivity store (request 1))
    (.localActivity (.replayMismatch
      (.activityIdMismatch 41 "activity-1" "wrong-activity")))
    "replay marker identity mismatch"

private def testReservedCancellationMarkerPrecedesTerminal : IO Unit := do
  let store ← getOk "begin terminal-order activation" <|
    beginLocalActivityActivation empty false
  let allocation ← getOk "create terminal-order Local Activity" <|
    createLocalActivity store (request 1)
  let canceled ← getOk "cancel terminal-order Local Activity" <|
    cancelLocalActivity allocation.store allocation.seq
  let store ← getOk "select terminal before local completion" <|
    selectTerminal canceled (.completeWorkflow {})
  expect (isTerminating store && outstandingLocalActivityCount store == 1)
    "terminal selection discarded its reserved cancellation marker"
  let drained ← getOk "drain terminal-order cancellation" <|
    drainLocalActivityWork store
  let localWork ← arrayValue drained.work 0 "terminal-order work"
  let localRequest ← match localWork with
    | .cancelBeforeStart request => pure request
    | _ => fail "terminal-order reservation did not produce synthetic cancellation"
  let store ← getOk "complete reserved cancellation after terminal selection" <|
    completeLocalActivities drained.store #[
      cancellationCompletion localRequest none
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
    "reserved Local Activity marker was not placed before the terminal command"
  match terminal with
  | .completeWorkflow _ => pure ()
  | _ => fail "Local Activity completion moved the terminal command from last"

private def testTerminalSuppressesOrdinaryWork : IO Unit := do
  let store ← getOk "begin terminal suppression activation" <|
    beginLocalActivityActivation empty false
  let accepted ← getOk "create accepted terminal Local Activity" <|
    createLocalActivity store
      (requestWithPolicy 1 .WAIT_CANCELLATION_COMPLETED)
  let executing ← getOk "create ordinary executing terminal Local Activity" <|
    createLocalActivity accepted.store (request 2)
  let transferred ← getOk "transfer accepted terminal Local Activity" <|
    drainLocalActivityWork executing.store
  expect (transferred.work.size == 2)
    "terminal suppression fixture did not transfer its executions"
  let queued ← getOk "create queued terminal Local Activity" <|
    createLocalActivity transferred.store (request 3)
  let canceled ← getOk "queue unreserved WAIT cancellation" <|
    cancelLocalActivity queued.store accepted.seq
  let terminating ← getOk "select terminal over ordinary Local Activities" <|
    selectTerminal canceled (.completeWorkflow {})
  expect (isTerminating terminating &&
      outstandingLocalActivityCount terminating == 0)
    "terminal selection retained ordinary Local Activity blockers"
  let drained ← getOk "drain terminating Local Activity store" <|
    drainLocalActivityWork terminating
  expect drained.work.isEmpty
    "termination dispatched a queued body or unreserved WAIT control"
  let finished ← getOk "finish terminal suppression activation" <|
    finishLocalActivityActivation drained.store
  let finalized ← getOk "finalize terminal suppression commands" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 1 &&
      outstandingLocalActivityCount finalized.store == 0)
    "terminal suppression retained work or emitted extra commands"
  match finalized.commands[0]? with
  | some (Command.Intent.completeWorkflow _) => pure ()
  | _ => fail "terminal suppression lost Workflow completion"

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
    | .cancelAfterStart _ =>
        fail "pre-dispatch cancellation became post-handoff control"
  let finalItem ← arrayValue drained.work 3 "uncancelled work"
  match finalItem with
  | .execute request =>
      expect (request.seq == 4)
        "ordinary execution did not follow cancellation work"
  | .cancelBeforeStart _ =>
      fail "uncancelled Local Activity became cancellation work"
  | .cancelAfterStart _ =>
      fail "uncancelled Local Activity became post-handoff cancellation"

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
    | .cancelAfterStart _ =>
        fail "pre-dispatch command-order cancellation became post-handoff control"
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

private def testPostHandoffNoWaitCancellationOrdering : IO Unit := do
  let policies : Array Workflow.LocalActivity.CancellationType := #[
    .TRY_CANCEL,
    .ABANDON
  ]
  for policy in policies do
    let store ← getOk "begin post-handoff no-wait activation" <|
      beginLocalActivityActivation empty false
    let allocation ← getOk "create post-handoff no-wait Local Activity" <|
      createLocalActivity store (requestWithPolicy 1 policy)
    let started ← getOk "transfer post-handoff no-wait execution" <|
      drainLocalActivityWork allocation.store
    let startedRequest ← executionRequest started.work[0]!
      "post-handoff no-wait execution"
    let canceled ← getOk "request post-handoff no-wait cancellation" <|
      cancelLocalActivity started.store allocation.seq
    let timer ← getOk "create command after post-handoff no-wait cancellation" <|
      createTimer canceled {
        timer_id := "after-post-handoff-no-wait"
        start_to_fire_timeout := some (duration 5)
      }
    expectError
      (finalizeCommands timer.store)
      (.unresolvedLocalActivityCancellationReservation allocation.seq)
      "post-handoff no-wait cancellation omitted its reservation"
    let control ← getOk "drain post-handoff no-wait cancellation" <|
      drainLocalActivityWork timer.store
    expect (control.work.size == 1)
      "post-handoff no-wait cancellation emitted duplicate control"
    let controlItem ← arrayValue control.work 0
      "post-handoff no-wait cancellation control"
    let canceledRequest ← match controlItem with
      | .cancelAfterStart request => pure request
      | .execute _ =>
          fail "post-handoff no-wait cancellation redispatched execution"
      | .cancelBeforeStart _ =>
          fail "post-handoff no-wait cancellation lost Worker ownership"
    expect (canceledRequest.seq == startedRequest.seq &&
        canceledRequest.cancellation_type == policy)
      "post-handoff no-wait cancellation changed identity or policy"
    let duplicate ← getOk "repeat post-handoff no-wait cancellation" <|
      cancelLocalActivity control.store allocation.seq
    let duplicateDrain ← getOk "repeat post-handoff no-wait drain" <|
      drainLocalActivityWork duplicate
    expect duplicateDrain.work.isEmpty
      "duplicate post-handoff no-wait cancellation escaped the Store"
    let completed ← getOk "complete post-handoff no-wait cancellation" <|
      completeLocalActivities duplicateDrain.store #[
        cancellationCompletion canceledRequest none
      ]
    let jobs := drainJobs completed
    let finished ← getOk "finish post-handoff no-wait cancellation" <|
      finishLocalActivityActivation jobs.store
    let finalized ← getOk "finalize post-handoff no-wait cancellation" <|
      finalizeCommands finished.store
    expect (finalized.commands.size == 2)
      "post-handoff no-wait cancellation emitted the wrong command count"
    let firstCommand ← arrayValue finalized.commands 0
      "post-handoff no-wait commands"
    let secondCommand ← arrayValue finalized.commands 1
      "post-handoff no-wait commands"
    let marker ← markerAttributes firstCommand
    expect ((← markerSeq 72 marker) == canceledRequest.seq)
      "post-handoff no-wait marker lost its reserved action position"
    match secondCommand with
    | .startTimer attributes =>
        expect (attributes.timer_id == "after-post-handoff-no-wait")
          "post-handoff no-wait marker reordered a later command"
    | _ => fail "post-handoff no-wait cancellation lost its later Timer"

private def testPostHandoffWaitCancellationHeartbeats : IO Unit := do
  let store ← getOk "begin post-handoff wait activation" <|
    beginLocalActivityActivation empty false
  let allocation ← getOk "create post-handoff wait Local Activity" <|
    createLocalActivity store
      (requestWithPolicy 1 .WAIT_CANCELLATION_COMPLETED)
  let started ← getOk "transfer post-handoff wait execution" <|
    drainLocalActivityWork allocation.store
  let startedRequest ← executionRequest started.work[0]!
    "post-handoff wait execution"
  let canceled ← getOk "request post-handoff wait cancellation" <|
    cancelLocalActivity started.store allocation.seq
  let timer ← getOk "create command after post-handoff wait cancellation" <|
    createTimer canceled {
      timer_id := "while-waiting-for-cancellation"
      start_to_fire_timeout := some (duration 5)
    }
  let control ← getOk "drain post-handoff wait cancellation" <|
    drainLocalActivityWork timer.store
  let controlItem ← arrayValue control.work 0
    "post-handoff wait cancellation control"
  let canceledRequest ← match controlItem with
    | .cancelAfterStart request => pure request
    | _ => fail "post-handoff wait cancellation did not target accepted work"
  expect (canceledRequest.seq == startedRequest.seq)
    "post-handoff wait cancellation changed sequence"
  let checkpoint ← getOk "checkpoint post-handoff wait cancellation" <|
    checkpointLocalActivityActivation control.store
  let heartbeat ← getOk "finalize post-handoff wait heartbeat" <|
    finalizeCommands checkpoint.store
  expect (heartbeat.commands.size == 1)
    "post-handoff wait cancellation blocked or polluted its heartbeat"
  let heartbeatCommand ← arrayValue heartbeat.commands 0
    "post-handoff wait heartbeat commands"
  match heartbeatCommand with
  | .startTimer attributes =>
      expect (attributes.timer_id == "while-waiting-for-cancellation")
        "post-handoff wait heartbeat changed its later command"
  | _ => fail "post-handoff wait heartbeat omitted its Timer"

  let replacement ← getOk "begin post-handoff wait replacement" <|
    beginLocalActivityActivation heartbeat.store false
  let duplicate ← getOk "repeat wait cancellation after heartbeat" <|
    cancelLocalActivity replacement allocation.seq
  let noControl ← getOk "drain repeated wait cancellation" <|
    drainLocalActivityWork duplicate
  expect noControl.work.isEmpty
    "wait cancellation was transferred twice across heartbeat"
  let completed ← getOk "complete post-handoff wait with actual result" <|
    completeLocalActivities noControl.store #[
      completion canceledRequest "completed-during-cancel" 1_700_000_090
    ]
  let jobs := drainJobs completed
  let finished ← getOk "finish post-handoff wait replacement" <|
    finishLocalActivityActivation jobs.store
  let finalized ← getOk "finalize post-handoff wait marker" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 1)
    "post-handoff wait completion did not emit exactly one deferred marker"
  let markerCommand ← arrayValue finalized.commands 0
    "post-handoff wait marker commands"
  let marker ← markerAttributes markerCommand
  expect ((← markerSeq 73 marker) == canceledRequest.seq)
    "post-handoff wait marker changed sequence"

private def testReplayCancellationOrderSurvivesCrash : IO Unit := do
  let store ← getOk "begin replay cancellation-order activation" <|
    beginLocalActivityActivation empty true
  let first ← getOk "create first replay-canceled Local Activity" <|
    createLocalActivity store (requestWithPolicy 1 .TRY_CANCEL)
  let second ← getOk "create second replay-canceled Local Activity" <|
    createLocalActivity first.store
      (requestWithPolicy 2 .WAIT_CANCELLATION_COMPLETED)
  let store ← getOk "remember second replay cancellation" <|
    cancelLocalActivity second.store second.seq
  let store ← getOk "remember first replay cancellation" <|
    cancelLocalActivity store first.seq
  let store ← getOk "repeat second replay cancellation" <|
    cancelLocalActivity store second.seq
  let checkpoint ← getOk "checkpoint remembered replay cancellations" <|
    checkpointLocalActivityActivation store
  let replayed ← getOk "finalize markerless replay cancellation task" <|
    finalizeCommands checkpoint.store
  expect replayed.commands.isEmpty
    "replay cancellation created a live marker reservation"

  let live ← getOk "reach live frontier with remembered cancellations" <|
    beginLocalActivityActivation replayed.store false
  let timer ← getOk "create command after crash cancellation recovery" <|
    createTimer live {
      timer_id := "after-crash-cancellation"
      start_to_fire_timeout := some (duration 5)
    }
  let drained ← getOk "drain remembered crash cancellations" <|
    drainLocalActivityWork timer.store
  expect (drained.work.size == 2)
    "crash cancellation recovery emitted the wrong control count"
  let secondItem ← arrayValue drained.work 0
    "crash-recovered cancellation controls"
  let firstItem ← arrayValue drained.work 1
    "crash-recovered cancellation controls"
  let secondRequest ← match secondItem with
    | .cancelBeforeStart request => pure request
    | _ => fail "second replay cancellation did not lead crash recovery"
  let firstRequest ← match firstItem with
    | .cancelBeforeStart request => pure request
    | _ => fail "first replay cancellation lost its action order"
  expect (secondRequest.seq == 2 && firstRequest.seq == 1)
    "replay cancellation action order changed at the live frontier"

  let completed ← getOk "complete crash-recovered cancellations" <|
    completeLocalActivities drained.store #[
      cancellationCompletion firstRequest none,
      cancellationCompletion secondRequest (some (timestamp 1_700_000_100))
    ]
  let jobs := drainJobs completed
  let finished ← getOk "finish crash-recovered cancellations" <|
    finishLocalActivityActivation jobs.store
  let finalized ← getOk "finalize crash-recovered cancellation order" <|
    finalizeCommands finished.store
  expect (finalized.commands.size == 3)
    "crash-recovered cancellations emitted the wrong command count"
  let secondCommand ← arrayValue finalized.commands 0
    "crash-recovered cancellation commands"
  let firstCommand ← arrayValue finalized.commands 1
    "crash-recovered cancellation commands"
  let timerCommand ← arrayValue finalized.commands 2
    "crash-recovered cancellation commands"
  let secondMarker ← markerAttributes secondCommand
  let firstMarker ← markerAttributes firstCommand
  expect ((← markerSeq 74 secondMarker) == 2 &&
      (← markerSeq 75 firstMarker) == 1)
    "opposite completion order changed replay cancellation action order"
  match timerCommand with
  | .startTimer attributes =>
      expect (attributes.timer_id == "after-crash-cancellation")
        "crash-recovered cancellation markers reordered the current command"
  | _ => fail "crash-recovered cancellations lost the current Timer"

private def testReplayMarkerWinsRememberedCancellation : IO Unit := do
  let store ← getOk "begin remembered-cancellation replay activation" <|
    beginLocalActivityActivation empty true
  let allocation ← getOk "create remembered-cancellation replay request" <|
    createLocalActivity store (requestWithPolicy 1 .TRY_CANCEL)
  let store ← getOk "remember replay cancellation before marker" <|
    cancelLocalActivity allocation.store allocation.seq
  let checkpoint ← getOk "checkpoint replay cancellation before marker" <|
    checkpointLocalActivityActivation store
  let replayed ← getOk "finalize replay cancellation before marker" <|
    finalizeCommands checkpoint.store

  let recorded : Array Recorded := #[
    recorded 91 (replayCompletion 1 1 "marker-won" 1_700_000_091)
  ]
  let projected ← getOk "project marker over remembered cancellation" <|
    beginLocalActivityActivation replayed.store true recorded
  expect (outstandingLocalActivityCount projected == 0)
    "recorded marker did not resolve remembered replay cancellation"
  let jobs := drainJobs projected
  expect (jobs.jobs.size == 2)
    "recorded marker over cancellation omitted its time/result jobs"
  let finished ← getOk "finish marker-wins replay activation" <|
    finishLocalActivityActivation jobs.store
  expect (finished.replayedEventIds == #[91])
    "marker-wins replay lost recorded-event ownership"
  let finalized ← getOk "finalize marker-wins replay activation" <|
    finalizeCommands finished.store
  expect finalized.commands.isEmpty
    "marker-wins replay manufactured a live cancellation marker"

  let live ← getOk "reach live frontier after marker won" <|
    beginLocalActivityActivation finalized.store false
  let drained ← getOk "drain work after marker won" <|
    drainLocalActivityWork live
  expect drained.work.isEmpty
    "stale replay cancellation escaped after its marker resolved"

private def testLocalActivityUserMetadata : IO Unit := do
  let metadata : Command.UserMetadata := {
    summary := some (Payloads.stringPayload "local calculation")
  }
  let store ← getOk "begin metadata Local Activity" <|
    beginLocalActivityActivation empty false
  let allocation ← getOk "create metadata Local Activity" <|
    createLocalActivity store (request 1) .inherit (some metadata)
  let drained ← getOk "drain metadata Local Activity" <|
    drainLocalActivityWork allocation.store
  let liveRequest ← executionRequest drained.work[0]!
    "metadata Local Activity"
  let completed ← getOk "complete metadata Local Activity" <|
    completeLocalActivities drained.store #[
      completion liveRequest "done" 1_700_000_101
    ]
  let jobs := drainJobs completed
  let finished ← getOk "finish metadata Local Activity" <|
    finishLocalActivityActivation jobs.store
  let finalized ← getOk "finalize metadata Local Activity" <|
    finalizeCommands finished.store
  match finalized.commands with
  | #[.withUserMetadata actual (.recordMarker _)] =>
      expect actual.summary.isSome
        "Local Activity marker omitted its summary"
  | _ => fail "Local Activity metadata changed its marker command"

  let replayCompletion := replayCompletion 1 1 "done" 1_700_000_101
  let replayRecorded : Recorded := {
    eventId := 101
    completion := replayCompletion
    userMetadata := some metadata
  }
  let replayStore ← getOk "begin matching metadata replay" <|
    beginLocalActivityActivation empty true #[replayRecorded]
  let replayed ← getOk "match Local Activity metadata replay" <|
    createLocalActivity replayStore (request 1) .inherit (some metadata)
  expect (outstandingLocalActivityCount replayed.store == 0)
    "matching Local Activity metadata did not replay"
  let mismatchStore ← getOk "begin mismatched metadata replay" <|
    beginLocalActivityActivation empty true #[replayRecorded]
  expectError
    (createLocalActivity mismatchStore (request 1))
    (.localActivity (.replayMismatch (.userMetadataMismatch 101)))
    "removing Local Activity summary during replay was accepted"

def main : IO Unit := do
  testLiveCanonicalCompletionOrder
  testHeartbeatActivationRollover
  testReverseOrderReplay
  testReplayLeftoverAndMismatch
  testReservedCancellationMarkerPrecedesTerminal
  testTerminalSuppressesOrdinaryWork
  testCancellationActionOrderAndPolicies
  testCancellationMarkerKeepsActionPosition
  testPostHandoffNoWaitCancellationOrdering
  testPostHandoffWaitCancellationHeartbeats
  testReplayCancellationOrderSurvivesCrash
  testReplayMarkerWinsRememberedCancellation
  testLocalActivityUserMetadata
  IO.println "Local Activity Store tests passed"

end Temporal.Test.LocalActivityStore

def main : IO Unit :=
  Temporal.Test.LocalActivityStore.main
