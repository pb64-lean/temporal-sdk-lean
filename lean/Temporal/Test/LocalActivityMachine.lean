import Temporal.Workflow.Machine.LocalActivity

namespace Temporal.Test.LocalActivityMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.LocalActivity

abbrev Payload := Workflow.LocalActivity.Payload
abbrev Failure := Workflow.LocalActivity.Failure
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
  | .ok _ => fail s!"{detail}: transition unexpectedly succeeded"

private def timestamp (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Timestamp := {
  seconds
  nanos
}

private def duration (seconds : Int64) (nanos : Int32 := 0) :
    Workflow.LocalActivity.Duration := {
  seconds
  nanos
}

private def payload (value : String) : Payload :=
  Temporal.Payloads.stringPayload value

private def request : Request := {
  seq := 7
  activity_id := "activity-7"
  activity_type := "example.Local"
  attempt := 1
  original_schedule_time := some (timestamp 1_700_000_000 42)
  arguments := #[payload "input"]
  schedule_to_close_timeout := some (duration 30)
  start_to_close_timeout := some (duration 10)
}

private def applicationFailure : Failure := {
  «message» := "retry"
  failure_info := some (.application_failure_info {
    «type» := "Retryable"
  })
}

private def completedResult (value : String) : ExecutionResult := {
  status := some (.completed { result := some (payload value) })
}

private def failedResult : ExecutionResult := {
  status := some (.failed { failure := some applicationFailure })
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
    (result : ExecutionResult := completedResult "done")
    (attempt : UInt32 := 1)
    (completeTime : Option Workflow.LocalActivity.Timestamp :=
      some (timestamp 1_700_000_005 123))
    (backoff : Option Workflow.LocalActivity.Duration := none)
    (activityId : String := request.activity_id)
    (activityType : String := request.activity_type) : Completion := {
  data := {
    seq := request.seq
    attempt
    activity_id := activityId
    activity_type := activityType
    complete_time := completeTime
    backoff
    original_schedule_time := request.original_schedule_time
  }
  result
}

private def markerAttributes?
    (transition : Transition) :
    Option Workflow.LocalActivity.RecordMarkerAttributes :=
  transition.markerAttributes

private def testLiveCompletion : IO Unit := do
  let machine ← getOk "live machine creation" (createLive request)
  expect (machine.state == .queued) "live machine did not begin queued"
  let admitted ← getOk "live drain" (drain machine)
  expect (admitted.machine.state == .executing)
    "drain did not enter executing"
  match admitted.work with
  | some (.execute admittedRequest) =>
      expect (admittedRequest.seq == request.seq)
        "drain did not return the retained request"
  | _ => fail "live drain did not return body-execution work"
  expect (admitted.markerAttributes.isNone && admitted.resolution.isNone)
    "drain emitted completion effects"

  let finished ← getOk "live completion" <|
    complete admitted.machine (completion (completedResult "value"))
  expect (finished.machine.state == .resolved && isResolved finished.machine)
    "completion did not become resolved"
  expect (!finished.cancellationMarkerReserved)
    "ordinary completion claimed a cancellation marker reservation"
  expect (finished.recordedEventId.isNone)
    "live completion claimed a replay event"
  expect (finished.advanceTime.map (·.seconds) == some 1_700_000_005)
    "live completion did not expose its completion time"
  let some attributes := markerAttributes? finished
    | fail "live completion omitted its marker intent"
  expect (attributes.marker_name == Workflow.LocalActivity.markerName)
    "live completion emitted the wrong marker family"
  let some result := attributes.details.get? Workflow.LocalActivity.resultKey
    | fail "live marker omitted the successful result"
  expect (result.payloads.back?.map (·.data) == some (payload "value").data)
    "live marker changed the result payload"
  match finished.resolution.bind (·.status) with
  | some (.completed value) =>
      expect (value.result.map (·.data) == some (payload "value").data)
        "live completion changed the generated resolution"
  | _ => fail "live completion did not resolve as completed"

  let originless ← getOk "originless live machine creation" <|
    createLive { request with original_schedule_time := none }
  let originlessAdmitted ← getOk "originless live drain" (drain originless)
  let originAssigned ← getOk "executor origin adoption" <|
    complete originlessAdmitted.machine completion
  expect (originAssigned.machine.request.original_schedule_time.map
      (·.seconds) == request.original_schedule_time.map (·.seconds))
    "completion did not retain the executor-assigned original schedule time"
  expect (markerAttributes? originAssigned).isSome
    "executor-assigned origin did not produce canonical marker attributes"

private def testReplay : IO Unit := do
  let machine ← getOk "replay machine creation" (createReplay request)
  expect (machine.state == .replayWaiting)
    "replay machine did not wait for a marker"
  let recorded : Recorded := { eventId := 41, completion }
  let finished ← getOk "replay marker" (replay machine recorded)
  expect (finished.machine.state == .resolved)
    "replay did not become resolved"
  expect finished.work.isNone
    "replay dispatched a live execution"
  expect (finished.recordedEventId == some 41)
    "replay did not retain the consumed marker event"
  expect (finished.advanceTime.map (·.nanos) == some 123)
    "replay did not expose canonical marker time"
  expect finished.markerAttributes.isNone
    "replay reconstructed a ledger-owned marker intent"
  match finished.resolution.bind (·.status) with
  | some (.completed value) =>
      expect (value.result.map (·.data) == some (payload "done").data)
        "replay changed the marker result"
  | _ => fail "replay did not resolve as completed"

private def testReplayReachesLive : IO Unit := do
  let machine ← getOk "live-frontier replay creation" (createReplay request)
  let queued ← getOk "live-frontier transition" (reachLive machine)
  expect (queued.machine.state == .queued && queued.work.isNone)
    "replay waiter did not queue without crossing worker ownership"
  let admitted ← getOk "live-frontier drain" (drain queued.machine)
  expect (admitted.machine.state == .executing)
    "redispatched replay waiter did not become worker-owned"
  expectError
    (reachLive admitted.machine)
    (.illegalTransition .reachLive .executing)
    "duplicate live-frontier transition"

private def testReplayIdentity : IO Unit := do
  let machine ← getOk "identity replay creation" (createReplay request)
  let mismatched : Recorded :=
    { eventId := 51, completion := completion (activityId := "other-activity") }
  expectError
    (replay machine mismatched)
    (.replayMismatch (.activityIdMismatch 51 request.activity_id
      "other-activity"))
    "replay identity mismatch"

  let compatible ← getOk "legacy identity compatibility" <|
    replay machine mismatched false
  expect (compatible.machine.state == .resolved &&
      compatible.recordedEventId == some 51)
    "legacy replay identity mode did not consume the exact marker"

private def testDuplicateTransitions : IO Unit := do
  let machine ← getOk "duplicate machine creation" (createLive request)
  let admitted ← getOk "first drain" (drain machine)
  expectError
    (drain admitted.machine)
    (.illegalTransition .drain .executing)
    "duplicate drain"
  let finished ← getOk "first completion" (complete admitted.machine completion)
  expectError
    (complete finished.machine completion)
    (.illegalTransition .complete .resolved)
    "duplicate completion"
  expectError
    (drain finished.machine)
    (.illegalTransition .drain .resolved)
    "drain after completion"

  let replaying ← getOk "duplicate replay creation" (createReplay request)
  let replayed ← getOk "first replay"
    (replay replaying { eventId := 61, completion })
  expectError
    (replay replayed.machine { eventId := 61, completion })
    (.illegalTransition .replay .resolved)
    "duplicate replay"

private def testCancellationBeforeStart : IO Unit := do
  let policies : Array Workflow.LocalActivity.CancellationType := #[
    .TRY_CANCEL,
    .WAIT_CANCELLATION_COMPLETED,
    .ABANDON
  ]
  for policy in policies do
    let policyRequest := { request with cancellation_type := policy }
    let machine ← getOk "cancellation machine creation" <|
      createLive policyRequest
    let requested ← getOk "cancellation before start" (cancel machine)
    expect (requested.machine.state == .cancellationQueued &&
        requested.cancellationQueued && requested.cancellationMarkerReserved)
      "pre-dispatch cancellation was not queued"
    expect requested.work.isNone
      "cancellation transition crossed the execution boundary"

    let duplicate ← getOk "duplicate cancellation" <|
      cancel requested.machine
    expect (duplicate.machine.state == .cancellationQueued &&
        !duplicate.cancellationQueued &&
        !duplicate.cancellationMarkerReserved)
      "duplicate cancellation queued duplicate work"

    let drained ← getOk "drain queued cancellation" <|
      drain duplicate.machine
    expect (drained.machine.state == .cancellationExecuting)
      "queued cancellation did not become execution-owned"
    match drained.work with
    | some (.cancelBeforeStart canceledRequest) =>
        expect (canceledRequest.seq == policyRequest.seq &&
            canceledRequest.cancellation_type == policy)
          "cancellation work changed the Core request or policy"
    | _ => fail "queued cancellation did not drain as cancellation work"
    let duplicate ← getOk "duplicate executing cancellation" <|
      cancel drained.machine
    expect (duplicate.machine.state == .cancellationExecuting &&
        !duplicate.cancellationQueued && duplicate.work.isNone)
      "duplicate executing cancellation was not idempotent"
    expectError
      (drain drained.machine)
      (.illegalTransition .drain .cancellationExecuting)
      "duplicate cancellation drain"
    let completeTime :=
      if policy == .WAIT_CANCELLATION_COMPLETED then
        some (timestamp 1_700_000_005 123)
      else
        none
    expectError
      (complete drained.machine (completion (completedResult "wrong")))
      .cancellationDidNotCancel
      "queued cancellation accepted a successful completion"
    expectError
      (complete drained.machine (completion {
        status := some (.cancelled { failure := some applicationFailure })
      } (completeTime := completeTime)))
      (.invalidCompletion .cancellationFailureMissingCanceledInfo)
      "queued cancellation accepted a non-cancellation Failure"
    let wrongCompleteTime :=
      if policy == .WAIT_CANCELLATION_COMPLETED then
        none
      else
        some (timestamp 1_700_000_005 123)
    expectError
      (complete drained.machine (completion canceledResult
        (completeTime := wrongCompleteTime)))
      .cancellationCompleteTimeMismatch
      "queued cancellation accepted the wrong completion-time policy"
    let finished ← getOk "complete queued cancellation" <|
      complete drained.machine (completion canceledResult
        (completeTime := completeTime))
    expect (finished.machine.state == .resolved &&
        finished.cancellationMarkerReserved)
      "queued cancellation did not fill its marker reservation"

  let replaying ← getOk "replay cancellation creation" <|
    createReplay request
  let replayCanceled ← getOk "replay cancellation" (cancel replaying)
  expect (replayCanceled.machine.state == .replayCancellationWaiting &&
      replayCanceled.replayCancellationRemembered &&
      !replayCanceled.cancellationQueued && replayCanceled.work.isNone)
    "replay cancellation was not remembered without live work"
  let replayDuplicate ← getOk "duplicate replay cancellation" <|
    cancel replayCanceled.machine
  expect (replayDuplicate.machine.state == .replayCancellationWaiting &&
      !replayDuplicate.replayCancellationRemembered)
    "duplicate replay cancellation was remembered twice"
  let replayed ← getOk "replay after cancellation" <|
    replay replayDuplicate.machine { eventId := 62, completion }
  let resolvedCanceled ← getOk "resolved cancellation" <|
    cancel replayed.machine
  expect (resolvedCanceled.machine.state == .resolved &&
      !resolvedCanceled.cancellationQueued && resolvedCanceled.work.isNone)
    "resolved cancellation was not an idempotent no-op"

  let redispatchedReplay ← getOk "replay cancellation redispatch creation" <|
    createReplay request
  let redispatchedReplay ← getOk "remember redispatch cancellation" <|
    cancel redispatchedReplay
  let live ← getOk "canceled replay reaches live frontier" <|
    reachLive redispatchedReplay.machine
  expect (live.machine.state == .cancellationQueued &&
      live.cancellationQueued && live.cancellationMarkerReserved)
    "markerless replay cancellation did not become reserved live work"
  let live ← getOk "drain canceled replay at live frontier" <|
    drain live.machine
  match live.work with
  | some (.cancelBeforeStart canceledRequest) =>
      expect (canceledRequest.seq == request.seq)
        "canceled replay redispatch changed its sequence"
  | _ => fail "canceled replay redispatch attempted body execution"

private def testCancellationAfterStart : IO Unit := do
  let policies : Array Workflow.LocalActivity.CancellationType := #[
    .TRY_CANCEL,
    .WAIT_CANCELLATION_COMPLETED,
    .ABANDON
  ]
  for policy in policies do
    let policyRequest := { request with cancellation_type := policy }
    let machine ← getOk "post-handoff cancellation machine creation" <|
      createLive policyRequest
    let admitted ← getOk "post-handoff execution drain" <| drain machine
    let requested ← getOk "post-handoff cancellation request" <|
      cancel admitted.machine
    let reservesMarker := policy != .WAIT_CANCELLATION_COMPLETED
    expect (requested.machine.state == .cancellationRequested &&
        requested.cancellationQueued &&
        requested.cancellationMarkerReserved == reservesMarker)
      "post-handoff cancellation did not retain its policy reservation"

    let duplicate ← getOk "duplicate post-handoff cancellation" <|
      cancel requested.machine
    expect (duplicate.machine.state == .cancellationRequested &&
        !duplicate.cancellationQueued &&
        !duplicate.cancellationMarkerReserved)
      "duplicate post-handoff cancellation queued duplicate control"

    let transferred ← getOk "post-handoff cancellation control drain" <|
      drain duplicate.machine
    expect (transferred.machine.state == .cancellationWaiting)
      "post-handoff cancellation did not cross the control boundary"
    match transferred.work with
    | some (.cancelAfterStart canceledRequest) =>
        expect (canceledRequest.seq == policyRequest.seq &&
            canceledRequest.cancellation_type == policy)
          "post-handoff cancellation changed request identity or policy"
    | _ => fail "post-handoff cancellation did not emit exact-sequence control"
    let waitingDuplicate ← getOk "duplicate waiting cancellation" <|
      cancel transferred.machine
    expect (waitingDuplicate.machine.state == .cancellationWaiting &&
        waitingDuplicate.work.isNone && !waitingDuplicate.cancellationQueued)
      "duplicate waiting cancellation was not idempotent"
    expectError
      (drain waitingDuplicate.machine)
      (.illegalTransition .drain .cancellationWaiting)
      "duplicate post-handoff cancellation control drain"

    if policy == .WAIT_CANCELLATION_COMPLETED then
      expectError
        (complete waitingDuplicate.machine
          (completion (completedResult "missing-time") (completeTime := none)))
        .cancellationCompleteTimeMismatch
        "wait cancellation accepted a completion without completion time"
      let finished ← getOk "wait-cancellation actual completion" <|
        complete waitingDuplicate.machine (completion (completedResult "won-race"))
      expect (finished.machine.state == .resolved &&
          !finished.cancellationMarkerReserved)
        "wait cancellation did not accept an actual terminal result"
      match finished.resolution.bind (·.status) with
      | some (.completed value) =>
          expect (value.result.map (·.data) == some (payload "won-race").data)
            "wait cancellation changed the actual terminal result"
      | _ => fail "wait cancellation did not preserve successful completion"
    else
      expectError
        (complete waitingDuplicate.machine (completion (completedResult "wrong")))
        .cancellationDidNotCancel
        "no-wait post-handoff cancellation accepted ordinary completion"
      expectError
        (complete waitingDuplicate.machine (completion canceledResult))
        .cancellationCompleteTimeMismatch
        "no-wait post-handoff cancellation accepted a completion time"
      let finished ← getOk "no-wait post-handoff cancellation completion" <|
        complete waitingDuplicate.machine
          (completion canceledResult (completeTime := none))
      expect (finished.machine.state == .resolved &&
          finished.cancellationMarkerReserved)
        "no-wait cancellation did not fill its marker reservation"

private def testDurableBackoff : IO Unit := do
  let machine ← getOk "backoff machine creation" (createLive request)
  let admitted ← getOk "backoff drain" (drain machine)
  let retry := completion failedResult 3
    (backoff := some (duration 17 250_000_000))
  let finished ← getOk "backoff completion" (complete admitted.machine retry)
  let some attributes := markerAttributes? finished
    | fail "backoff completion omitted its marker"
  expect (attributes.failure.map (·.«message») == some "retry")
    "backoff marker did not preserve the raw failure"
  expect (!attributes.details.contains Workflow.LocalActivity.resultKey)
    "backoff marker emitted a success result"
  match finished.resolution.bind (·.status) with
  | some (.backoff value) =>
      expect (value.attempt == 4 &&
          value.backoff_duration.map (·.seconds) == some 17 &&
          value.backoff_duration.map (·.nanos) == some 250_000_000 &&
          value.original_schedule_time.map (·.seconds) ==
            request.original_schedule_time.map (·.seconds))
        "durable backoff was not preserved in the generated resolution"
  | _ => fail "retry completion did not produce durable backoff"

private def testValidation : IO Unit := do
  expectError
    (createLive { request with seq := 0 })
    .nonPositiveSequence
    "zero sequence"
  expectError
    (createLive { request with attempt := 0 })
    .nonPositiveAttempt
    "zero attempt"
  expectError
    (createLive { request with activity_id := " " })
    (.invalidActivityId " ")
    "unsafe activity ID"
  expectError
    (createLive { request with activity_type := "" })
    (.invalidActivityType "")
    "empty activity type"

def main : IO Unit := do
  testLiveCompletion
  testReplay
  testReplayReachesLive
  testReplayIdentity
  testDuplicateTransitions
  testCancellationBeforeStart
  testCancellationAfterStart
  testDurableBackoff
  testValidation
  IO.println "Local Activity machine tests passed"

end Temporal.Test.LocalActivityMachine

def main : IO Unit :=
  Temporal.Test.LocalActivityMachine.main
