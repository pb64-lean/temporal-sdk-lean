import Temporal.Workflow.API

namespace Temporal.Test.TypedLocalActivity

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => do
    if payloads.payloads.size != 1 then
      throw (.payloadCount "string" 1 payloads.payloads.size)
    Payloads.stringAt payloads.payloads 0 "string"
}

private def rejectingCodec : Payloads.Codec String := {
  encode := stringCodec.encode
  decode := fun _ => throw (.invalidResult "rejected typed Local Activity output")
}

private def definition :
    _root_.Temporal.Activity.Definition String String := {
  name := "TypedLocalActivity"
  inputCodec := stringCodec
  outputCodec := stringCodec
}

private def rejectingDefinition :
    _root_.Temporal.Activity.Definition String String := {
  definition with outputCodec := rejectingCodec
}

private def envelopeStage : _root_.Temporal.PayloadCodec.Stage := {
  name := "typed-local-envelope"
  encode := fun payloads => pure <| payloads.map fun payload =>
    { payload with data := "T".toUTF8 ++ payload.data }
  decode := fun payloads => payloads.mapM fun payload => do
    unless payload.data.extract 0 1 == "T".toUTF8 do
      throw "typed Local Activity envelope is absent"
    pure { payload with data := payload.data.extract 1 payload.data.size }
}

private def encodedDefinition :
    _root_.Temporal.Activity.Definition String String := {
  definition with
  payloadCodecs := match
      _root_.Temporal.PayloadCodec.Chain.create #[envelopeStage] with
    | .ok chain => chain
    | .error _ => .empty
}

private def duration
    (seconds : Int64) (nanos : Int32 := 0) :
    _root_.google.protobuf.Duration := {
  seconds
  nanos
}

private def timestamp
    (seconds : Int64) (nanos : Int32 := 0) :
    _root_.google.protobuf.Timestamp := {
  seconds
  nanos
}

private def workflowTimestamp (seconds : Int64) : Activation.WorkflowTimestamp :=
  (Activation.WorkflowTimestamp.ofParts? seconds 0).getD
    (panic! "invalid test Workflow timestamp")

private def header : Activation.Header := {
  fields := (Std.HashMap.emptyWithCapacity 1).insert
    "trace" (Payloads.stringPayload "trace-value")
}

private def retryPolicy : LocalActivity.RetryPolicy := {
  initial_interval := some (duration 3 4)
  backoff_coefficient := 0.0
  maximum_interval := some (duration 2 5)
  maximum_attempts := 0
  non_retryable_error_types := #["Fatal"]
}

private def defaultOptions : LocalActivity.Options := {
  closeTimeouts := .startToClose (duration 30)
}

private def durationValue
    (value : Option _root_.google.protobuf.Duration) :
    Option (Int64 × Int32) :=
  value.map fun current => (current.seconds, current.nanos)

private def timestampValue
    (value : Option _root_.google.protobuf.Timestamp) :
    Option (Int64 × Int32) :=
  value.map fun current => (current.seconds, current.nanos)

private def decodeArguments
    (request : LocalActivity.Request) (detail : String) : IO String :=
  match stringCodec.decode { payloads := request.arguments } with
  | .ok value => pure value
  | .error error => fail s!"{detail}: arguments are invalid: {repr error}"

private def completedString
    (outcome : Scheduler.Outcome Internal.ResultEnvelope)
    (detail : String) : IO String := do
  match outcome with
  | .completed (.completed (.value payloads)) =>
      match stringCodec.decode payloads with
      | .ok value => pure value
      | .error error => fail s!"{detail}: result is invalid: {repr error}"
  | _ => fail s!"{detail}: Workflow did not complete successfully"

private def projectionWorkflow : Workflow Unit := do
  let _ ← LocalActivity.startTyped definition "configured-input" {
    closeTimeouts := .both (duration 10 1) (duration 12 2)
    summary := "local projection"
    activityId := "configured-id"
    header := some header
    scheduleToStartTimeout := some (duration 11 3)
    retryPolicy := some retryPolicy
    localRetryThreshold := some (duration 0)
    cancellationType := .ABANDON
    cancellationScope := .detached
  }
  let _ ← Timer.start {
    timer_id := "interleaved"
    start_to_fire_timeout := some (duration 1)
  }
  let _ ← LocalActivity.startTyped definition "default-input" {
    closeTimeouts := .scheduleToClose (duration 20 6)
  }
  let _ ← LocalActivity.start {
    activity_id := "raw-default"
    activity_type := "RawLocalActivity"
    start_to_close_timeout := some (duration 5)
  }
  Workflow.quiesce

private def testRequestProjectionAndDefaults : IO Unit := do
  let root := projectionWorkflow.run fun _ =>
    .done (.value {})
  let result ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"request projection failed: {repr error}"
  expect (result.actions.size == 4)
    "typed Local Activity projection emitted the wrong action count"

  let configured ← match
      (result.actions[0]? : Option Action.Action) with
    | some (.createLocalActivityWithMetadata seq request metadata
        cancellationScope) => do
        expect (seq.value == 1 && cancellationScope == .detached)
          "configured Local Activity changed sequence or scope"
        expect (metadata.summary.map (fun payload => payload.data) ==
            some (Payloads.stringPayload "local projection").data)
          "configured Local Activity changed its summary"
        pure request
    | _ => fail "configured typed Local Activity action is missing"
  expect (configured.seq == 0 && configured.attempt == 0 &&
      configured.original_schedule_time.isNone &&
      configured.activity_id == "configured-id" &&
      configured.activity_type == definition.name &&
      configured.cancellation_type == .ABANDON)
    "configured typed Local Activity changed its Core identity fields"
  expect ((← decodeArguments configured "configured typed Local Activity") ==
      "configured-input")
    "configured typed Local Activity changed its input codec"
  let some trace := configured.headers.get? "trace"
    | fail "configured typed Local Activity omitted its Header"
  expect (configured.headers.size == 1 &&
      trace.data == (Payloads.stringPayload "trace-value").data)
    "configured typed Local Activity changed its Header"
  expect (durationValue configured.schedule_to_close_timeout == some (10, 1) &&
      durationValue configured.schedule_to_start_timeout == some (10, 1) &&
      durationValue configured.start_to_close_timeout == some (10, 1) &&
      durationValue configured.local_retry_threshold == some (0, 0))
    "typed Local Activity timeout normalization changed"
  let some normalizedRetry := configured.retry_policy
    | fail "configured typed Local Activity omitted its RetryPolicy"
  expect (durationValue normalizedRetry.initial_interval == some (3, 4) &&
      normalizedRetry.backoff_coefficient == 2.0 &&
      durationValue normalizedRetry.maximum_interval == some (3, 4) &&
      normalizedRetry.maximum_attempts == 0 &&
      normalizedRetry.non_retryable_error_types == #["Fatal"])
    "typed Local Activity RetryPolicy normalization changed"

  match (result.actions[1]? : Option Action.Action) with
  | some (.createTimer seq _ _) =>
      expect (seq.value == 2)
        "interleaved Timer did not share the global operation sequence"
  | _ => fail "interleaved Timer action is missing"

  let defaults ← match
      (result.actions[2]? : Option Action.Action) with
    | some (.createLocalActivity seq request cancellationScope) => do
        expect (seq.value == 3 && cancellationScope == .inherit)
          "default typed Local Activity changed sequence or scope"
        pure request
    | _ => fail "default typed Local Activity action is missing"
  expect (defaults.activity_id == "3" &&
      defaults.activity_type == definition.name &&
      defaults.cancellation_type == .WAIT_CANCELLATION_COMPLETED &&
      defaults.headers.isEmpty && defaults.retry_policy.isNone &&
      durationValue defaults.schedule_to_close_timeout == some (20, 6) &&
      durationValue defaults.schedule_to_start_timeout == some (20, 6) &&
      defaults.start_to_close_timeout.isNone &&
      durationValue defaults.local_retry_threshold == some (60, 0))
    "typed Local Activity defaults changed"
  expect ((← decodeArguments defaults "default typed Local Activity") ==
      "default-input")
    "default typed Local Activity changed its input codec"

  match (result.actions[3]? : Option Action.Action) with
  | some (.createLocalActivity seq request _) =>
      expect (seq.value == 4 && request.cancellation_type == .TRY_CANCEL)
        "raw Local Activity compatibility default changed"
  | _ => fail "raw Local Activity default action is missing"

  let store ← match Machine.Store.beginLocalActivityActivation
      Machine.Store.empty false with
    | .ok store => pure store
    | .error error =>
        fail s!"typed Local Activity Store activation failed: {repr error}"
  let store ← match Action.applyAll store result.actions with
    | .ok store => pure store
    | .error error =>
        fail s!"typed Local Activity actions failed Store binding: {repr error}"
  let some configuredEntry := store.localActivities[0]?
    | fail "Store omitted the configured typed Local Activity"
  let some defaultEntry := store.localActivities[1]?
    | fail "Store omitted the default typed Local Activity"
  expect (configuredEntry.seq.value == 1 &&
      configuredEntry.machine.request.seq == 1 &&
      configuredEntry.machine.request.attempt == 1 &&
      configuredEntry.machine.request.activity_id == "configured-id" &&
      defaultEntry.seq.value == 3 &&
      defaultEntry.machine.request.seq == 3 &&
      defaultEntry.machine.request.attempt == 1 &&
      defaultEntry.machine.request.activity_id == "3")
    "Store did not bind typed Local Activity sequence and initial attempt"

private def attemptWorkflow
    (activityDefinition : _root_.Temporal.Activity.Definition String String) :
    Workflow String := do
  match ← LocalActivity.executeOnceTyped activityDefinition "request"
      defaultOptions with
  | .completed value => pure s!"completed:{value}"
  | .failed failure => pure s!"failed:{failure.«message»}"
  | .canceled failure => pure s!"canceled:{failure.«message»}"
  | .backoff backoff => pure s!"backoff:{backoff.attempt}"

private def expectAttemptResult
    (label expected : String)
    (resolution : LocalActivity.ActivityResolution) : IO Unit := do
  let root := (attemptWorkflow definition).run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"{label}: initial wait failed: {repr error}"
  let resumed ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"{label}: resolution was rejected: {repr error}"
  let final ← match resumed.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"{label}: result mapping failed: {repr error}"
  let actual ← completedString final.outcome label
  expect (actual == expected)
    s!"{label}: expected '{expected}', got '{actual}'"

private def testAttemptResultFamilies : IO Unit := do
  expectAttemptResult "completed attempt" "completed:response" {
    status := some (.completed {
      result := some (Payloads.stringPayload "response")
    })
  }
  expectAttemptResult "failed attempt" "failed:attempt failed" {
    status := some (.failed { failure := some { «message» := "attempt failed" } })
  }
  expectAttemptResult "timeout attempt" "failed:Activity timed out" {
    status := some (.failed {
      failure := some { «message» := "Activity timed out" }
    })
  }
  expectAttemptResult "canceled attempt" "canceled:Activity cancelled" {
    status := some (.cancelled {
      failure := some (Payloads.failureOfError (.canceled none))
    })
  }
  expectAttemptResult "backoff attempt" "backoff:2" {
    status := some (.backoff {
      attempt := 2
      backoff_duration := some (duration 5)
      original_schedule_time := some (timestamp 100 7)
    })
  }

private def testPayloadCodecChain : IO Unit := do
  let root := (attemptWorkflow encodedDefinition).run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"payload-codec Activity start failed: {repr error}"
  match (first.actions[0]? : Option Action.Action) with
  | some (.createLocalActivity _ request _) =>
      expect (request.arguments.all fun payload =>
          payload.data.extract 0 1 == "T".toUTF8)
        "typed Local Activity input bypassed its payload-codec chain"
  | _ => fail "payload-codec Activity did not emit its Local Activity request"
  let encodedOutput ← match encodedDefinition.outputConverter.encode "response" with
    | .ok payloads => pure payloads
    | .error error => fail s!"payload-codec result encoding failed: {repr error}"
  let some output := encodedOutput.payloads[0]?
    | fail "payload-codec result omitted its payload"
  let resumed ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution := { status := some (.completed { result := some output }) }
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"payload-codec result ingestion failed: {repr error}"
  let final ← match resumed.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"payload-codec result decode failed: {repr error}"
  expect ((← completedString final.outcome "payload-codec Activity") ==
      "completed:response")
    "typed Local Activity result bypassed reverse payload-codec decoding"

private def durableWorkflowWithScope
    (cancellationScope : CancellationScope) : Workflow String := do
  match ← LocalActivity.executeTyped definition "durable-input" {
      closeTimeouts := .scheduleToClose (duration 30)
      header := some header
      retryPolicy := some retryPolicy
      cancellationScope
    } with
  | .completed value => pure s!"completed:{value}"
  | .failed failure => pure s!"failed:{failure.«message»}"
  | .canceled failure => pure s!"canceled:{failure.«message»}"

private def durableWorkflow : Workflow String :=
  durableWorkflowWithScope .detached

private def testDurableBackoff : IO Unit := do
  let root := durableWorkflow.run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"durable Local Activity start failed: {repr error}"
  let initialRequest ← match
      (first.actions[0]? : Option Action.Action) with
    | some (.createLocalActivity seq request scope) => do
        expect (seq.value == 1 && scope == .detached &&
            request.activity_id == "1" && request.attempt == 0 &&
            request.cancellation_type == .WAIT_CANCELLATION_COMPLETED)
          "durable Local Activity initial request changed"
        pure request
    | _ => fail "durable Local Activity initial request is missing"

  let originalScheduleTime := timestamp 100 9
  let afterBackoff ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution := {
          status := some (.backoff {
            attempt := 2
            backoff_duration := some (duration 5 6)
            original_schedule_time := some originalScheduleTime
          })
        }
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"durable backoff was rejected: {repr error}"
  let waitingTimer ← match afterBackoff.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"durable backoff Timer failed: {repr error}"
  match (waitingTimer.actions[0]? : Option Action.Action) with
  | some (.createTimer seq attributes scope) =>
      expect (seq.value == 2 && scope == .detached &&
          durationValue attributes.start_to_fire_timeout == some (5, 6))
        "durable backoff Timer changed sequence, scope, or duration"
  | _ => fail "durable backoff Timer action is missing"

  let afterTimer ← match waitingTimer.scheduler.ingestAt
      (workflowTimestamp 11) #[{
        sourceEventId := none
        variant := .resolveTimer {
          seq := .ofNat 2
          resolution := .fired
        }
      }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"durable backoff Timer result failed: {repr error}"
  let waitingRetry ← match afterTimer.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"durable retry scheduling failed: {repr error}"
  let retryRequest ← match
      (waitingRetry.actions[0]? : Option Action.Action) with
    | some (.createLocalActivity seq request scope) => do
        expect (seq.value == 3 && scope == .detached)
          "durable retry changed sequence or scope"
        pure request
    | _ => fail "durable retry Local Activity action is missing"
  let some initialTrace := initialRequest.headers.get? "trace"
    | fail "durable initial request omitted its Header"
  let some retryTrace := retryRequest.headers.get? "trace"
    | fail "durable retry omitted its Header"
  let some initialRetry := initialRequest.retry_policy
    | fail "durable initial request omitted its RetryPolicy"
  let some retriedPolicy := retryRequest.retry_policy
    | fail "durable retry omitted its RetryPolicy"
  expect (retryRequest.seq == 0 && retryRequest.attempt == 2 &&
      timestampValue retryRequest.original_schedule_time == some (100, 9) &&
      retryRequest.activity_id == initialRequest.activity_id &&
      retryRequest.activity_type == initialRequest.activity_type &&
      retryRequest.arguments.size == initialRequest.arguments.size &&
      retryRequest.headers.size == initialRequest.headers.size &&
      retryTrace.data == initialTrace.data &&
      durationValue retryRequest.schedule_to_close_timeout ==
        durationValue initialRequest.schedule_to_close_timeout &&
      durationValue retryRequest.schedule_to_start_timeout ==
        durationValue initialRequest.schedule_to_start_timeout &&
      durationValue retryRequest.start_to_close_timeout ==
        durationValue initialRequest.start_to_close_timeout &&
      durationValue retriedPolicy.initial_interval ==
        durationValue initialRetry.initial_interval &&
      retriedPolicy.backoff_coefficient == initialRetry.backoff_coefficient &&
      durationValue retriedPolicy.maximum_interval ==
        durationValue initialRetry.maximum_interval &&
      retriedPolicy.maximum_attempts == initialRetry.maximum_attempts &&
      retriedPolicy.non_retryable_error_types ==
        initialRetry.non_retryable_error_types &&
      durationValue retryRequest.local_retry_threshold ==
        durationValue initialRequest.local_retry_threshold &&
      retryRequest.cancellation_type == initialRequest.cancellation_type)
    "durable retry did not preserve the exact frozen request"
  expect ((← decodeArguments retryRequest "durable retry") == "durable-input")
    "durable retry changed its typed input"

  let completed ← match waitingRetry.scheduler.ingestAt
      (workflowTimestamp 12) #[{
        sourceEventId := none
        variant := .resolveLocalActivity {
          seq := .ofNat 3
          resolution := {
            status := some (.completed {
              result := some (Payloads.stringPayload "durable-output")
            })
          }
        }
      }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"durable retry result failed: {repr error}"
  let final ← match completed.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"durable typed decode failed: {repr error}"
  expect ((← completedString final.outcome "durable Local Activity") ==
      "completed:durable-output")
    "durable Local Activity returned the wrong typed result"

private def testTypedBackoffTimerCancellation : IO Unit := do
  let root := (durableWorkflowWithScope .inherit).run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error =>
        fail s!"typed cancellation start failed: {repr error}"
  let afterBackoff ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution := {
          status := some (.backoff {
            attempt := 2
            backoff_duration := some (duration 5)
            original_schedule_time := some (timestamp 100)
          })
        }
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error =>
        fail s!"typed cancellation backoff failed: {repr error}"
  let waitingTimer ← match afterBackoff.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error =>
        fail s!"typed cancellation Timer failed: {repr error}"
  match (waitingTimer.actions[0]? : Option Action.Action) with
  | some (.createTimer seq _ scope) =>
      expect (seq.value == 2 && scope == .inherit)
        "typed cancellation backoff changed Timer sequence or scope"
  | _ => fail "typed cancellation omitted its backoff Timer"
  let canceled ← match waitingTimer.scheduler.ingestAt
      (workflowTimestamp 11) #[{
        sourceEventId := none
        variant := .resolveTimer {
          seq := .ofNat 2
          resolution := .canceled
        }
      }] with
    | .ok scheduler => pure scheduler
    | .error error =>
        fail s!"typed cancellation Timer result failed: {repr error}"
  let final ← match canceled.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error =>
        fail s!"typed cancellation result failed: {repr error}"
  expect (final.actions.isEmpty &&
      (← completedString final.outcome "typed backoff cancellation") ==
        "canceled:Activity cancelled")
    "typed backoff cancellation retried or changed its canonical Failure"

private def expectMalformed
    (label expectedDetail : String)
    (activityDefinition : _root_.Temporal.Activity.Definition String String)
    (resolution : LocalActivity.ActivityResolution) : IO Unit := do
  let root := (attemptWorkflow activityDefinition).run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"{label}: initial wait failed: {repr error}"
  let resumed ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"{label}: resolution ingestion failed: {repr error}"
  match resumed.run (Internal.driver {}) with
  | .error (.driverAbort (.malformedData detail)) =>
      expect (detail.contains definition.name &&
          detail.contains expectedDetail)
        s!"{label}: malformed-data diagnostic changed: {detail}"
  | .error error => fail s!"{label}: error family changed: {repr error}"
  | .ok _ => fail s!"{label}: malformed resolution became a Workflow value"

private def testMalformedResults : IO Unit := do
  expectMalformed "missing result" "payload is missing" definition {
    status := some (.completed {})
  }
  expectMalformed "codec rejection" "cannot be decoded" rejectingDefinition {
    status := some (.completed {
      result := some (Payloads.stringPayload "response")
    })
  }
  expectMalformed "missing failure" "failure is missing" definition {
    status := some (.failed {})
  }
  expectMalformed "missing cancellation failure"
      "cancellation failure is missing" definition {
    status := some (.cancelled {})
  }
  expectMalformed "zero backoff attempt" "omitted its next attempt" definition {
    status := some (.backoff {
      backoff_duration := some (duration 1)
      original_schedule_time := some (timestamp 100)
    })
  }
  expectMalformed "missing backoff duration" "omitted its duration" definition {
    status := some (.backoff {
      attempt := 2
      original_schedule_time := some (timestamp 100)
    })
  }
  expectMalformed "invalid backoff duration"
      "duration is not canonical" definition {
    status := some (.backoff {
      attempt := 2
      backoff_duration := some (duration (-1))
      original_schedule_time := some (timestamp 100)
    })
  }
  expectMalformed "missing original schedule time"
      "omitted its original schedule time" definition {
    status := some (.backoff {
      attempt := 2
      backoff_duration := some (duration 1)
    })
  }
  expectMalformed "invalid original schedule time"
      "original schedule time is not canonical" definition {
    status := some (.backoff {
      attempt := 2
      backoff_duration := some (duration 1)
      original_schedule_time := some (timestamp 253_402_300_800)
    })
  }

private def invalidWorkflow
    (activityDefinition : _root_.Temporal.Activity.Definition String String)
    (options : LocalActivity.Options) : Workflow Unit := do
  let _ ← LocalActivity.startTyped activityDefinition "request" options
  Workflow.quiesce

private def expectInvalid
    (label expectedDetail : String)
    (activityDefinition : _root_.Temporal.Activity.Definition String String)
    (options : LocalActivity.Options) : IO Unit := do
  let root := (invalidWorkflow activityDefinition options).run fun _ =>
    .done (.value {})
  match (Scheduler.Scheduler.create root).run (Internal.driver {}) with
  | .error (.driverAbort (.handlerFailure detail)) =>
      expect (detail.contains expectedDetail)
        s!"{label}: validation diagnostic changed: {detail}"
  | .error error => fail s!"{label}: error family changed: {repr error}"
  | .ok _ => fail s!"{label}: invalid options allocated an operation"

private def testInvalidOptions : IO Unit := do
  expectInvalid "blank Activity type" "invalidActivityType"
    { definition with name := " " } defaultOptions
  expectInvalid "blank Activity ID" "invalidActivityId"
    definition { defaultOptions with activityId := " " }
  expectInvalid "zero close timeout" "scheduleToClose"
    definition { closeTimeouts := .scheduleToClose (duration 0) }
  expectInvalid "zero schedule-to-start timeout" "scheduleToStart"
    definition {
      closeTimeouts := .startToClose (duration 1)
      scheduleToStartTimeout := some (duration 0)
    }
  expectInvalid "negative local retry threshold" "localRetryThreshold"
    definition {
      defaultOptions with localRetryThreshold := some (duration (-1))
    }
  expectInvalid "small RetryPolicy coefficient"
    "invalidRetryBackoffCoefficient" definition {
      defaultOptions with
      retryPolicy := some { backoff_coefficient := 0.5 }
    }
  expectInvalid "negative RetryPolicy attempts"
    "invalidRetryMaximumAttempts" definition {
      defaultOptions with retryPolicy := some { maximum_attempts := -1 }
    }
  expectInvalid "unknown cancellation type" "unknownCancellationType"
    definition {
      defaultOptions with cancellationType := .«Unknown.Value» 99
    }

private def orFailWorkflow : Workflow String :=
  LocalActivity.executeTypedOrFail definition "request" defaultOptions

private def testOrFailPropagation : IO Unit := do
  let root := orFailWorkflow.run fun value =>
    .done (.value (stringCodec.encode value))
  let first ← match
      (Scheduler.Scheduler.create root).run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"OrFail initial wait failed: {repr error}"
  let resumed ← match first.scheduler.ingestAt (workflowTimestamp 10) #[{
      sourceEventId := none
      variant := .resolveLocalActivity {
        seq := .ofNat 1
        resolution := {
          status := some (.failed {
            failure := some { «message» := "exact Local Activity failure" }
          })
        }
      }
    }] with
    | .ok scheduler => pure scheduler
    | .error error => fail s!"OrFail resolution failed: {repr error}"
  let final ← match resumed.run (Internal.driver {}) with
    | .ok result => pure result
    | .error error => fail s!"OrFail propagation failed: {repr error}"
  match final.outcome with
  | .completed (.failed failure) =>
      expect (failure.«message» == "exact Local Activity failure")
        "executeTypedOrFail changed the terminal Failure"
  | _ => fail "executeTypedOrFail did not fail the Workflow"

def run : IO Unit := do
  testRequestProjectionAndDefaults
  testAttemptResultFamilies
  testPayloadCodecChain
  testDurableBackoff
  testTypedBackoffTimerCancellation
  testMalformedResults
  testInvalidOptions
  testOrFailPropagation
  IO.println "Temporal typed Local Activity API tests passed"

end Temporal.Test.TypedLocalActivity

def main : IO Unit :=
  Temporal.Test.TypedLocalActivity.run
