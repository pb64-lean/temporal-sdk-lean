import Temporal.Workflow.Machine.Nexus

namespace Temporal.Test.NexusMachine

open Temporal.Workflow
open Temporal.Workflow.Machine.Nexus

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
  | .ok _ => fail s!"{detail}: invalid transition was accepted"

private def operationSeq : Activation.OperationSeq :=
  .ofNat 17

private def inputPayload : Payload := {
  data := "request-body".toUTF8
}

private def resultPayload : Payload := {
  data := "result-body".toUTF8
}

private def scheduleAttributes
    (endpoint : String := "payments-endpoint")
    (service : String := "payments.Service")
    (operation : String := "charge") : ScheduleAttributes := {
  endpoint
  service
  operation
  input := some inputPayload
}

private def failedFailure : Failure := {
  «message» := "Nexus operation failed"
  source := "nexus-handler"
  failure_info := some (.application_failure_info {
    «type» := "PaymentFailure"
    non_retryable := true
  })
}

private def canceledFailure : Failure := {
  «message» := "Nexus operation canceled"
  source := "temporal-server"
  failure_info := some (.canceled_failure_info {})
}

private def timedOutFailure : Failure := {
  «message» := "Nexus operation timed out"
  source := "temporal-server"
  failure_info := some (.timeout_failure_info {
    timeout_type := .TIMEOUT_TYPE_START_TO_CLOSE
  })
}

private def requestFailure : Failure := {
  «message» := "Nexus cancellation handler failed"
  source := "nexus-handler"
  failure_info := some (.application_failure_info {
    «type» := "CancellationFailure"
    non_retryable := true
  })
}

private def baseEvent
    (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def scheduledEvent
    (eventId : Int64 := 5)
    (workflowTaskCompletedEventId : Int64 := 4)
    (endpoint : String := "payments-endpoint")
    (service : String := "payments.Service")
    (operation : String := "charge")
    (requestId : String := "request-1") : Event := {
  baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_SCHEDULED with
  attributes := some (.nexus_operation_scheduled_event_attributes {
    endpoint
    service
    operation
    input := some inputPayload
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    request_id := requestId
    endpoint_id := "endpoint-id-1"
  })
}

private def startedEvent
    (eventId : Int64 := 6) (scheduledEventId : Int64 := 5)
    (requestId : String := "request-1")
    (operationToken : String := "operation-token-1") : Event := {
  baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_STARTED with
  attributes := some (.nexus_operation_started_event_attributes {
    scheduled_event_id := scheduledEventId
    request_id := requestId
    operation_token := operationToken
  })
}

private def terminalEvent
    (kind : TerminalKind) (eventId : Int64 := 7)
    (scheduledEventId : Int64 := 5)
    (requestId : String := "request-1") : Event :=
  match kind with
  | .completed => {
      baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_COMPLETED with
      attributes := some (.nexus_operation_completed_event_attributes {
        scheduled_event_id := scheduledEventId
        request_id := requestId
        result := some resultPayload
      })
    }
  | .failed => {
      baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_FAILED with
      attributes := some (.nexus_operation_failed_event_attributes {
        scheduled_event_id := scheduledEventId
        request_id := requestId
        failure := some failedFailure
      })
    }
  | .canceled => {
      baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_CANCELED with
      attributes := some (.nexus_operation_canceled_event_attributes {
        scheduled_event_id := scheduledEventId
        request_id := requestId
        failure := some canceledFailure
      })
    }
  | .timedOut => {
      baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT with
      attributes := some (.nexus_operation_timed_out_event_attributes {
        scheduled_event_id := scheduledEventId
        request_id := requestId
        failure := some timedOutFailure
      })
    }

private def cancelRequestedEvent
    (eventId : Int64 := 10) (scheduledEventId : Int64 := 5)
    (workflowTaskCompletedEventId : Int64 := 9) : Event := {
  baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED with
  attributes := some (.nexus_operation_cancel_requested_event_attributes {
    scheduled_event_id := scheduledEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
  })
}

private def cancelRequestCompletedEvent
    (eventId : Int64 := 11) (requestedEventId : Int64 := 10)
    (workflowTaskCompletedEventId : Int64 := 9)
    (scheduledEventId : Int64 := 5) : Event := {
  baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED with
  attributes := some
    (.nexus_operation_cancel_request_completed_event_attributes {
      requested_event_id := requestedEventId
      workflow_task_completed_event_id := workflowTaskCompletedEventId
      scheduled_event_id := scheduledEventId
    })
}

private def cancelRequestFailedEvent
    (eventId : Int64 := 11) (requestedEventId : Int64 := 10)
    (workflowTaskCompletedEventId : Int64 := 9)
    (scheduledEventId : Int64 := 5)
    (failure : Option Failure := some requestFailure) : Event := {
  baseEvent eventId .EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED with
  attributes := some (.nexus_operation_cancel_request_failed_event_attributes {
    requested_event_id := requestedEventId
    workflow_task_completed_event_id := workflowTaskCompletedEventId
    scheduled_event_id := scheduledEventId
    failure
  })
}

private def policies : Array CancellationType := #[
  .WAIT_CANCELLATION_COMPLETED,
  .WAIT_CANCELLATION_REQUESTED,
  .TRY_CANCEL,
  .ABANDON
]

private def terminalKinds : Array TerminalKind := #[
  .completed, .failed, .canceled, .timedOut
]

private def fresh
    (policy : CancellationType := .WAIT_CANCELLATION_COMPLETED) : IO Machine :=
  getOk "creating Nexus machine" (create operationSeq scheduleAttributes policy)

private def pending
    (policy : CancellationType := .WAIT_CANCELLATION_COMPLETED) : IO Machine := do
  let machine ← fresh policy
  let transition ← getOk "preparing Nexus schedule" (prepareSchedule machine)
  pure transition.machine

private def scheduled
    (policy : CancellationType := .WAIT_CANCELLATION_COMPLETED) : IO Machine := do
  let machine ← pending policy
  let transition ← getOk "recording Nexus schedule"
    (applyEvent machine scheduledEvent)
  pure transition.machine

private def started
    (policy : CancellationType := .WAIT_CANCELLATION_COMPLETED) : IO Machine := do
  let machine ← scheduled policy
  let transition ← getOk "recording Nexus start" (applyEvent machine startedEvent)
  pure transition.machine

private def expectSource
    (job : Activation.Job) (expected : Option Int64) (detail : String) : IO Unit :=
  expect (job.sourceEventId.map (·.toInt64) == expected)
    s!"{detail}: wrong source event"

private def expectTokenStartJob
    (job : Activation.Job) (sourceEventId : Option Int64)
    (token : String := "operation-token-1") : IO Unit := do
  expectSource job sourceEventId "Nexus async start"
  match job.variant with
  | .resolveNexusStart resolution =>
      expect (resolution.seq == UInt32.ofNat operationSeq.value)
        "Nexus async start used the wrong sequence"
      match resolution.status with
      | some (.operation_token actual) =>
          expect (actual == token) "Nexus async start changed the operation token"
      | _ => fail "Nexus async start used the wrong status"
  | _ => fail "Nexus async start used the wrong activation job"

private def expectSyncStartJob
    (job : Activation.Job) (sourceEventId : Int64) : IO Unit := do
  expectSource job (some sourceEventId) "Nexus synchronous start"
  match job.variant with
  | .resolveNexusStart resolution =>
      expect (resolution.seq == UInt32.ofNat operationSeq.value)
        "Nexus synchronous start used the wrong sequence"
      match resolution.status with
      | some (.started_sync true) => pure ()
      | _ => fail "Nexus synchronous start did not report started_sync=true"
  | _ => fail "Nexus synchronous start used the wrong activation job"

private def expectFailedStartJob
    (job : Activation.Job) (sourceEventId : Option Int64)
    (expectedMessage : String) : IO Unit := do
  expectSource job sourceEventId "Nexus failed start"
  match job.variant with
  | .resolveNexusStart resolution =>
      expect (resolution.seq == UInt32.ofNat operationSeq.value)
        "Nexus failed start used the wrong sequence"
      match resolution.status with
      | some (.failed failure) =>
          expect (failure.«message» == expectedMessage)
            "Nexus failed start changed the failure"
      | _ => fail "Nexus failed start used the wrong status"
  | _ => fail "Nexus failed start used the wrong activation job"

private def expectResultJob
    (job : Activation.Job) (kind : TerminalKind)
    (sourceEventId : Option Int64) : IO Unit := do
  expectSource job sourceEventId s!"Nexus {repr kind} result"
  match job.variant with
  | .resolveNexus resolution =>
      expect (resolution.seq == UInt32.ofNat operationSeq.value)
        s!"Nexus {repr kind} result used the wrong sequence"
      let some result := resolution.result
        | fail s!"Nexus {repr kind} result omitted the result envelope"
      match kind, result.status with
      | .completed, some (.completed payload) =>
          expect (payload.data == resultPayload.data)
            "Nexus completion changed the payload"
      | .failed, some (.failed failure) =>
          expect (failure.«message» == failedFailure.«message» &&
              failure.source == failedFailure.source)
            "Nexus failure changed the recorded failure"
      | .canceled, some (.cancelled failure) =>
          expect (failure.«message» == canceledFailure.«message» &&
              failure.source == canceledFailure.source)
            "Nexus cancellation changed the recorded failure"
      | .timedOut, some (.timed_out failure) =>
          expect (failure.«message» == timedOutFailure.«message» &&
              failure.source == timedOutFailure.source)
            "Nexus timeout changed the recorded failure"
      | _, _ => fail s!"Nexus {repr kind} result used the wrong status"
  | _ => fail s!"Nexus {repr kind} result used the wrong activation job"

private def expectSyntheticCancellation
    (job : Activation.Job) (isStart : Bool) (sourceEventId : Option Int64)
    (scheduledEventId : Int64) (token : String := "") : IO Unit := do
  expectSource job sourceEventId "synthetic Nexus cancellation"
  let failure ←
    if isStart then
      match job.variant with
      | .resolveNexusStart resolution =>
          match resolution.status with
          | some (.failed failure) => pure failure
          | _ => fail "pre-schedule Nexus cancellation used the wrong status"
      | _ => fail "pre-schedule Nexus cancellation used the wrong job"
    else
      match job.variant with
      | .resolveNexus resolution =>
          let some result := resolution.result
            | fail "Nexus cancellation omitted its result envelope"
          match result.status with
          | some (.cancelled failure) => pure failure
          | _ => fail "Nexus cancellation used the wrong result status"
      | _ => fail "Nexus cancellation used the wrong job"
  let some (.nexus_operation_execution_failure_info info) :=
      failure.failure_info
    | fail "synthetic Nexus cancellation omitted Nexus failure identity"
  expect (info.scheduled_event_id == scheduledEventId &&
      info.endpoint == "payments-endpoint" &&
      info.service == "payments.Service" &&
      info.operation == "charge" && info.operation_token == token)
    "synthetic Nexus cancellation changed operation identity"
  let some cause := failure.cause
    | fail "synthetic Nexus cancellation omitted its cause"
  match cause.failure_info with
  | some (.canceled_failure_info _) => pure ()
  | _ => fail "synthetic Nexus cancellation omitted CanceledFailureInfo"

private def testLifecycleAndBounds : IO Unit := do
  expectError
    (create (.ofNat 0) scheduleAttributes)
    (.invalidSequence 0)
    "zero Nexus sequence"
  expectError
    (create (.ofNat 4_294_967_296) scheduleAttributes)
    (.invalidSequence 4_294_967_296)
    "overflowing Nexus sequence"
  expectError
    (create operationSeq scheduleAttributes (.«Unknown.Value» 99))
    (.invalidCancellationType 99)
    "unknown Nexus cancellation policy"
  expectError
    (create operationSeq (scheduleAttributes (endpoint := " ")))
    (.invalidCommand (.invalidIdentity .nexusEndpoint " "))
    "unsafe Nexus endpoint"

  let machine ← fresh
  expect (machine.state == .created &&
      machine.cancellationType == .WAIT_CANCELLATION_COMPLETED)
    "Nexus machine did not begin with the canonical default policy"
  let prepared ← getOk "preparing Nexus schedule" (prepareSchedule machine)
  expect (prepared.machine.state == .scheduleCommandPending &&
      prepared.commands.size == 1 && prepared.jobs.isEmpty)
    "preparing Nexus operation did not emit exactly one schedule command"
  match (prepared.commands[0]? : Option Command.Intent) with
  | some (.scheduleNexusOperation attributes) =>
      expect (attributes.endpoint == "payments-endpoint" &&
          attributes.service == "payments.Service" &&
          attributes.operation == "charge" &&
          attributes.input.map (·.data) == some inputPayload.data)
        "Nexus schedule command changed its deterministic attributes"
  | _ => fail "preparing Nexus operation emitted the wrong command"
  expectError
    (prepareSchedule prepared.machine)
    (.nondeterminism (.illegalAction .scheduleCommandPending .prepareSchedule))
    "duplicate Nexus schedule preparation"

  let acknowledged ← getOk "recording Nexus schedule"
    (applyEvent prepared.machine scheduledEvent)
  expect (acknowledged.machine.state == .scheduled &&
      acknowledged.machine.scheduledEventId.map (·.toInt64) == some 5 &&
      acknowledged.machine.originatingWorkflowTaskCompletedEventId.map
        (·.toInt64) == some 4 &&
      acknowledged.machine.requestId == "request-1" &&
      acknowledged.jobs.isEmpty)
    "Nexus schedule did not retain its exact History identity"

  let begun ← getOk "recording Nexus start"
    (applyEvent acknowledged.machine startedEvent)
  expect (begun.machine.state == .started &&
      begun.machine.operationToken == "operation-token-1" &&
      begun.machine.startResolutionSettled && begun.jobs.size == 1)
    "Nexus start did not retain its token and settle once"
  match begun.jobs[0]? with
  | some job => expectTokenStartJob job (some 6)
  | none => fail "Nexus start omitted its activation job"

  let maximum ← getOk "maximum Nexus sequence was rejected"
    (create (.ofNat 4_294_967_295) scheduleAttributes)
  let maximumPrepared ← getOk "maximum sequence schedule failed"
    (prepareSchedule maximum)
  let maximumScheduled ← getOk "maximum sequence schedule event failed"
    (applyEvent maximumPrepared.machine scheduledEvent)
  let maximumStarted ← getOk "maximum sequence start event failed"
    (applyEvent maximumScheduled.machine startedEvent)
  match maximumStarted.jobs[0]? with
  | some job =>
      match job.variant with
      | .resolveNexusStart resolution =>
          expect (resolution.seq == UInt32.ofNat 4_294_967_295)
            "maximum Nexus sequence was narrowed incorrectly"
      | _ => fail "maximum Nexus sequence emitted the wrong start job"
  | _ => fail "maximum Nexus sequence emitted the wrong start job"

  let validPolicyMachine ← fresh
  expectError
    (cancel { validPolicyMachine with
      cancellationType := .«Unknown.Value» 100 })
    (.invalidCancellationType 100)
    "mutated unknown Nexus cancellation policy"

private def testTerminalFamilies : IO Unit := do
  for kind in terminalKinds do
    let machine ← started
    let transition ← getOk s!"recording async Nexus {repr kind}"
      (applyEvent machine (terminalEvent kind))
    expect (transition.machine.state == .closed kind &&
        isEventTerminal transition.machine &&
        transition.machine.startResolutionSettled &&
        transition.machine.resultResolutionSettled &&
        transition.jobs.size == 1)
      s!"async Nexus {repr kind} did not close and resolve once"
    match transition.jobs[0]? with
    | some job => expectResultJob job kind (some 7)
    | none => fail s!"async Nexus {repr kind} omitted its result"

  for kind in terminalKinds do
    let machine ← scheduled
    let transition ← getOk s!"recording synchronous Nexus {repr kind}"
      (applyEvent machine (terminalEvent kind (eventId := 6)))
    expect (transition.machine.state == .closed kind &&
        transition.machine.startResolutionSettled &&
        transition.machine.resultResolutionSettled)
      s!"synchronous Nexus {repr kind} did not settle both waiters"
    if kind == .completed then
      expect (transition.jobs.size == 2)
        "synchronous Nexus completion did not emit two ordered jobs"
      match transition.jobs[0]?, transition.jobs[1]? with
      | some startJob, some resultJob =>
          expectSyncStartJob startJob 6
          expectResultJob resultJob .completed (some 6)
      | _, _ => fail "synchronous Nexus completion omitted an activation job"
    else
      expect (transition.jobs.size == 1)
        s!"synchronous Nexus {repr kind} emitted a result after start failure"
      let expectedMessage := match kind with
        | .failed => failedFailure.«message»
        | .canceled => canceledFailure.«message»
        | .timedOut => timedOutFailure.«message»
        | .completed => ""
      match transition.jobs[0]? with
      | some job => expectFailedStartJob job (some 6) expectedMessage
      | none => fail s!"synchronous Nexus {repr kind} omitted start failure"

private def testIdentityAndReferences : IO Unit := do
  let machine ← pending
  expectError
    (applyEvent machine (scheduledEvent (eventId := 0)))
    (.malformedReference (.nonpositive 0 .eventId 0))
    "nonpositive Nexus scheduled event ID"
  expectError
    (applyEvent machine
      (scheduledEvent (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive 5 .workflowTaskCompletedEventId 0))
    "nonpositive Nexus schedule Workflow Task reference"
  expectError
    (applyEvent machine (scheduledEvent (endpoint := "other-endpoint")))
    (.nondeterminism (.endpointMismatch 5
      "payments-endpoint" "other-endpoint"))
    "Nexus endpoint mismatch"
  expectError
    (applyEvent machine (scheduledEvent (service := "other.Service")))
    (.nondeterminism (.serviceMismatch 5
      "payments.Service" "other.Service"))
    "Nexus service mismatch"
  expectError
    (applyEvent machine (scheduledEvent (operation := "refund")))
    (.nondeterminism (.operationMismatch 5 "charge" "refund"))
    "Nexus operation mismatch"
  expectError
    (applyEvent machine (scheduledEvent (requestId := "")))
    (.malformedEvent 5 .scheduled .requestId)
    "missing Nexus request ID"

  let durable ← scheduled
  expectError
    (applyEvent durable (startedEvent (scheduledEventId := 99)))
    (.malformedReference (.mismatch 6 .scheduledEventId 5 99))
    "Nexus start scheduled-event mismatch"
  expectError
    (applyEvent durable (startedEvent (requestId := "other-request")))
    (.malformedReference (.stringMismatch 6 .requestId
      "request-1" "other-request"))
    "Nexus start request-ID mismatch"
  expectError
    (applyEvent durable
      (terminalEvent .completed (eventId := 6) (scheduledEventId := 0)))
    (.malformedReference (.nonpositive 6 .scheduledEventId 0))
    "Nexus terminal nonpositive scheduled-event reference"
  expectError
    (applyEvent durable
      (terminalEvent .completed (eventId := 6) (requestId := "")))
    (.malformedEvent 6 .completed .requestId)
    "Nexus terminal missing request ID"

private def testCancelBeforeSchedule : IO Unit := do
  for policy in policies do
    let machine ← pending policy
    let transition ← getOk s!"canceling pending Nexus operation ({policy.toInt32})"
      (cancel machine)
    expect (transition.machine.state == .canceledBeforeSchedule &&
        isEventTerminal transition.machine &&
        transition.machine.cancellationRequested &&
        transition.machine.startResolutionSettled &&
        !transition.machine.resultResolutionSettled &&
        transition.elidePendingSchedule &&
        transition.commands.isEmpty && transition.jobs.size == 1)
      s!"pending Nexus cancellation had wrong effects ({policy.toInt32})"
    match transition.jobs[0]? with
    | some job => expectSyntheticCancellation job true none 0
    | none => fail "pending Nexus cancellation omitted start failure"
    let repeated ← getOk "repeating pending Nexus cancellation"
      (cancel transition.machine)
    expect (repeated.commands.isEmpty && repeated.jobs.isEmpty)
      "repeated pre-schedule Nexus cancellation was not idempotent"

private def testCancellationPolicies : IO Unit := do
  for policy in policies do
    let machine ← started policy
    let cancellation ← getOk s!"canceling started Nexus operation ({policy.toInt32})"
      (cancel machine)
    let sendsRequest := policy != .ABANDON
    let resolvesImmediately := policy == .ABANDON || policy == .TRY_CANCEL
    expect (cancellation.machine.cancellationRequested &&
        cancellation.machine.cancelCommandIssued == sendsRequest &&
        cancellation.machine.resultResolutionSettled == resolvesImmediately)
      s!"Nexus policy bookkeeping was wrong ({policy.toInt32})"
    expect (cancellation.commands.size == if sendsRequest then 1 else 0)
      s!"Nexus policy emitted the wrong cancel command count ({policy.toInt32})"
    if sendsRequest then
      match (cancellation.commands[0]? : Option Command.Intent) with
      | some (.requestCancelNexusOperation attributes) =>
          expect (attributes.scheduled_event_id == 5)
            "Nexus cancel command used the wrong scheduled event ID"
      | _ => fail "Nexus cancellation emitted the wrong command"
    expect (cancellation.jobs.size == if resolvesImmediately then 1 else 0)
      s!"Nexus policy resolved at the wrong time ({policy.toInt32})"
    if resolvesImmediately then
      match cancellation.jobs[0]? with
      | some job =>
          expectSyntheticCancellation job false none 5 "operation-token-1"
      | none => fail "immediate Nexus cancellation omitted its result"

    let duplicate ← getOk "repeating started Nexus cancellation"
      (cancel cancellation.machine)
    expect (duplicate.commands.isEmpty && duplicate.jobs.isEmpty)
      "repeated started Nexus cancellation was not idempotent"

    if policy == .ABANDON then
      expectError
        (applyEvent cancellation.machine cancelRequestedEvent)
        (.nondeterminism (.illegalEvent .started 10 .cancelRequested))
        "ABANDON accepted a cancellation-request History event"
      let terminal ← getOk "recording late ABANDON completion"
        (applyEvent cancellation.machine
          (terminalEvent .completed (eventId := 12)))
      expect (terminal.machine.state == .closed .completed &&
          terminal.jobs.isEmpty)
        "ABANDON delivered a duplicate result from its physical terminal"
    else
      let requested ← getOk "recording Nexus cancellation request"
        (applyEvent cancellation.machine cancelRequestedEvent)
      expect (requested.machine.cancelRequestedEventId.map (·.toInt64) ==
          some 10 &&
          requested.machine.cancelWorkflowTaskCompletedEventId.map
            (·.toInt64) == some 9 && requested.jobs.isEmpty)
        "Nexus cancellation request lost exact History references"
      let acknowledged ← getOk "recording Nexus cancellation acknowledgment"
        (applyEvent requested.machine cancelRequestCompletedEvent)
      let resolvesOnAck := policy == .WAIT_CANCELLATION_REQUESTED
      expect (acknowledged.jobs.size == if resolvesOnAck then 1 else 0)
        s!"Nexus policy handled cancellation acknowledgment incorrectly ({policy.toInt32})"
      if resolvesOnAck then
        match acknowledged.jobs[0]? with
        | some job =>
            expectSyntheticCancellation job false (some 11) 5
              "operation-token-1"
        | none => fail "wait-requested Nexus cancellation omitted its result"
      let terminal ← getOk "recording post-cancellation Nexus terminal"
        (applyEvent acknowledged.machine
          (terminalEvent .canceled (eventId := 12)))
      if policy == .WAIT_CANCELLATION_COMPLETED then
        expect (terminal.jobs.size == 1)
          "wait-completed Nexus cancellation did not await physical terminal"
        match terminal.jobs[0]? with
        | some job => expectResultJob job .canceled (some 12)
        | none => fail "wait-completed Nexus cancellation omitted result"
      else
        expect terminal.jobs.isEmpty
          s!"Nexus cancellation delivered a duplicate result ({policy.toInt32})"

private def testCancellationRaces : IO Unit := do
  let earlyTry ← scheduled .TRY_CANCEL
  let earlyTryCancel ← getOk "canceling TRY_CANCEL before Nexus start"
    (cancel earlyTry)
  match earlyTryCancel.jobs[0]? with
  | some job => expectSyntheticCancellation job false none 5
  | none => fail "early TRY_CANCEL omitted its immediate result"
  let earlyTryStarted ← getOk "recording Nexus start after TRY_CANCEL result"
    (applyEvent earlyTryCancel.machine startedEvent)
  expect (earlyTryStarted.jobs.size == 1)
    "Nexus start was lost when cancellation result arrived first"
  match earlyTryStarted.jobs[0]? with
  | some job => expectTokenStartJob job (some 6)
  | none => fail "Nexus start-after-cancel omitted its start job"
  let earlyTryTerminal ← getOk "recording Nexus terminal after TRY_CANCEL"
    (applyEvent earlyTryStarted.machine (terminalEvent .completed))
  expect earlyTryTerminal.jobs.isEmpty
    "Nexus terminal repeated an immediate TRY_CANCEL result"

  let earlyWait ← scheduled .WAIT_CANCELLATION_REQUESTED
  let earlyWaitCancel ← getOk "canceling wait-requested before Nexus start"
    (cancel earlyWait)
  let earlyWaitRequested ← getOk "recording early cancellation request"
    (applyEvent earlyWaitCancel.machine cancelRequestedEvent)
  let earlyWaitAck ← getOk "recording early cancellation acknowledgment"
    (applyEvent earlyWaitRequested.machine cancelRequestCompletedEvent)
  expect (earlyWaitAck.jobs.size == 1 &&
      earlyWaitAck.machine.resultResolutionSettled &&
      !earlyWaitAck.machine.startResolutionSettled)
    "wait-requested cancellation did not allow result-before-start"
  let earlyWaitStarted ← getOk "recording start after cancellation acknowledgment"
    (applyEvent earlyWaitAck.machine (startedEvent (eventId := 12)))
  match earlyWaitStarted.jobs[0]? with
  | some job => expectTokenStartJob job (some 12)
  | none => fail "result-before-start Nexus race omitted later start"
  let earlyWaitTerminal ← getOk "recording terminal after early acknowledgment"
    (applyEvent earlyWaitStarted.machine
      (terminalEvent .completed (eventId := 13)))
  expect earlyWaitTerminal.jobs.isEmpty
    "result-before-start Nexus race resolved its result twice"

  let failedRequestMachine ← started .WAIT_CANCELLATION_REQUESTED
  let failedRequestCancel ← getOk "canceling Nexus operation for failed request"
    (cancel failedRequestMachine)
  let failedRequestRecorded ← getOk "recording failed-request cancellation"
    (applyEvent failedRequestCancel.machine cancelRequestedEvent)
  let failedRequest ← getOk "recording Nexus cancel-request failure"
    (applyEvent failedRequestRecorded.machine cancelRequestFailedEvent)
  expect (failedRequest.jobs.size == 1 &&
      failedRequest.machine.resultResolutionSettled)
    "failed wait-requested cancellation did not settle exactly once"
  match failedRequest.jobs[0]? with
  | some job =>
      expectSource job (some 11) "failed Nexus cancellation request"
      match job.variant with
      | .resolveNexus resolution =>
          let some result := resolution.result
            | fail "failed cancel request omitted result envelope"
          match result.status with
          | some (.failed failure) =>
              let some cause := failure.cause
                | fail "failed cancel request omitted its cause"
              expect (cause.«message» == requestFailure.«message» &&
                  cause.source == requestFailure.source)
                "failed cancel request changed the recorded cause"
          | _ => fail "failed cancel request used the wrong result status"
      | _ => fail "failed cancel request used the wrong activation job"
  | none => fail "failed cancel request omitted its activation job"
  let afterFailureTerminal ← getOk "recording terminal after cancel failure"
    (applyEvent failedRequest.machine
      (terminalEvent .completed (eventId := 12)))
  expect afterFailureTerminal.jobs.isEmpty
    "terminal repeated a failed cancellation-request result"

  let terminalWinnerMachine ← started .WAIT_CANCELLATION_REQUESTED
  let terminalWinnerCancel ← getOk "canceling Nexus terminal-winner race"
    (cancel terminalWinnerMachine)
  let terminalWinnerRequested ← getOk "recording terminal-winner request"
    (applyEvent terminalWinnerCancel.machine cancelRequestedEvent)
  let terminalWinner ← getOk "recording terminal before cancel acknowledgment"
    (applyEvent terminalWinnerRequested.machine
      (terminalEvent .completed (eventId := 11)))
  expect (terminalWinner.jobs.size == 1)
    "physical Nexus terminal did not win acknowledgment race"
  match terminalWinner.jobs[0]? with
  | some job => expectResultJob job .completed (some 11)
  | none => fail "terminal-winner race omitted result"
  let lateAck ← getOk "recording late Nexus cancellation acknowledgment"
    (applyEvent terminalWinner.machine
      (cancelRequestCompletedEvent (eventId := 12)))
  expect lateAck.jobs.isEmpty
    "late Nexus cancellation acknowledgment resolved a second time"

private def testCancellationReferences : IO Unit := do
  let machine ← started .WAIT_CANCELLATION_REQUESTED
  let cancellation ← getOk "canceling Nexus reference fixture" (cancel machine)
  expectError
    (applyEvent cancellation.machine
      (cancelRequestedEvent (scheduledEventId := 99)))
    (.malformedReference (.mismatch 10 .scheduledEventId 5 99))
    "Nexus cancel-request scheduled reference mismatch"
  expectError
    (applyEvent cancellation.machine
      (cancelRequestedEvent (workflowTaskCompletedEventId := 0)))
    (.malformedReference (.nonpositive 10 .workflowTaskCompletedEventId 0))
    "Nexus cancel-request Workflow Task reference"
  let requested ← getOk "recording valid Nexus cancellation request"
    (applyEvent cancellation.machine cancelRequestedEvent)
  expectError
    (applyEvent requested.machine
      (cancelRequestCompletedEvent (requestedEventId := 99)))
    (.malformedReference (.mismatch 11 .requestedEventId 10 99))
    "Nexus cancellation acknowledgment request reference"
  expectError
    (applyEvent requested.machine
      (cancelRequestCompletedEvent (workflowTaskCompletedEventId := 8)))
    (.malformedReference (.mismatch 11 .workflowTaskCompletedEventId 9 8))
    "Nexus cancellation acknowledgment Workflow Task reference"
  expectError
    (applyEvent requested.machine
      (cancelRequestCompletedEvent (scheduledEventId := 99)))
    (.malformedReference (.mismatch 11 .scheduledEventId 5 99))
    "Nexus cancellation acknowledgment scheduled reference"

def run : IO Unit := do
  testLifecycleAndBounds
  testTerminalFamilies
  testIdentityAndReferences
  testCancelBeforeSchedule
  testCancellationPolicies
  testCancellationRaces
  testCancellationReferences
  IO.println "Temporal Nexus operation machine tests passed"

end Temporal.Test.NexusMachine

def main : IO Unit :=
  Temporal.Test.NexusMachine.run
