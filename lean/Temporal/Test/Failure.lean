import Temporal.Failure

namespace Temporal.Test.Failure

open Temporal.Failure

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
  | .ok _ => fail s!"{detail}: malformed failure was accepted"

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private def payload (value : UInt8) : Payload := {
  metadata := Std.HashMap.ofList [("encoding", bytes #[0x72, 0x61, 0x77])]
  data := bytes #[value]
}

private def payloads (value : UInt8) : Payloads := {
  payloads := #[payload value]
}

private def firstData (value : Option Payloads) : Option ByteArray :=
  value.bind fun payloads => payloads.payloads[0]?.map (·.data)

private def unknownFields (value : UInt8) : UnknownFields :=
  (Std.HashMap.emptyWithCapacity 1).insert 99
    #[Protobuf.Encoding.ProtoVal.LEN (bytes #[value])]

private def encodeWire (wire : WireFailure) (detail : String) : IO ByteArray :=
  match _root_.temporal.api.failure.v1.Failure.encode wire with
  | .ok encoded => pure encoded
  | .error _ => fail s!"{detail}: protobuf encoding failed"

private def roundTrip (label : String) (wire : WireFailure) : IO View := do
  let typed ← getOk s!"{label} wire-to-typed conversion failed"
    (fromWire wire)
  let returned ← getOk s!"{label} typed-to-wire conversion failed"
    (toWire typed)
  let before ← encodeWire wire label
  let after ← encodeWire returned label
  expect (after == before) s!"{label} did not round-trip byte-for-byte"
  pure typed

private def applicationWire : WireFailure := {
  «message» := "application failed"
  source := "activity-worker"
  stack_trace := "app:10"
  encoded_attributes := some (payload 0x10)
  application_failure_info := some {
    «type» := "InventoryError"
    non_retryable := true
    details := some (payloads 0x11)
    next_retry_delay := some { seconds := 7, nanos := 8 }
    category := 2
    «Unknown.Fields» := unknownFields 0xa1
  }
  «Unknown.Fields» := unknownFields 0xa0
}

private def timeoutWire : WireFailure := {
  «message» := "heartbeat timed out"
  timeout_failure_info := some {
    timeout_type := 4
    last_heartbeat_details := some (payloads 0x20)
  }
}

private def canceledWire : WireFailure := {
  «message» := "canceled"
  canceled_failure_info := some { details := some (payloads 0x30) }
}

private def terminatedWire : WireFailure := {
  «message» := "terminated"
  terminated_failure_info := some {}
}

private def serverWire : WireFailure := {
  «message» := "server failure"
  server_failure_info := some { non_retryable := true }
}

private def resetWire : WireFailure := {
  «message» := "reset"
  reset_workflow_failure_info := some {
    last_heartbeat_details := some (payloads 0x40)
  }
}

private def activityWire : WireFailure := {
  «message» := "Activity failed"
  activity_failure_info := some {
    scheduled_event_id := 10
    started_event_id := 11
    identity := "worker-1"
    activity_type := some { name := "ChargeCard" }
    activity_id := "activity-1"
    retry_state := 4
  }
}

private def neverStartedActivityWire : WireFailure := {
  «message» := "Activity schedule-to-start timeout"
  activity_failure_info := some {
    scheduled_event_id := 10
    started_event_id := 0
    activity_type := some { name := "ChargeCard" }
    activity_id := "activity-never-started"
    retry_state := 3
  }
}

private def childWire : WireFailure := {
  «message» := "Child Workflow failed"
  child_workflow_execution_failure_info := some {
    «namespace» := "payments"
    workflow_execution := some {
      workflow_id := "child-1"
      run_id := "run-1"
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := 20
    started_event_id := 21
    retry_state := 5
  }
}

private def neverStartedChildWire : WireFailure := {
  «message» := "Child Workflow start failed"
  child_workflow_execution_failure_info := some {
    «namespace» := ""
    workflow_execution := some {
      workflow_id := "child-never-started"
      run_id := ""
    }
    workflow_type := some { name := "ChildWorkflow" }
    initiated_event_id := 20
    started_event_id := 0
    retry_state := 2
  }
}

private def testEveryFailureFamily : IO Unit := do
  let unspecified ← roundTrip "unspecified" {
    «message» := "plain failure"
    source := "lean-sdk"
  }
  match unspecified.info with
  | .unspecified => pure ()
  | _ => fail "plain failure gained a semantic info family"

  let application ← roundTrip "application" applicationWire
  expect (application.«message» == "application failed" &&
      application.source == "activity-worker" &&
      application.stackTrace == "app:10" &&
      application.encodedAttributes.map (·.data) == some (bytes #[0x10]))
    "application failure lost common fields"
  expect (application.unknownFields.size == 1)
    "application failure lost top-level unknown fields"
  match application.info with
  | .application info =>
      expect (info.typeName == "InventoryError" && info.nonRetryable &&
          info.category == 2)
        "application provenance changed"
      expect (firstData info.details == some (bytes #[0x11]))
        "application details changed"
      expect (info.nextRetryDelay.map (·.seconds) == some 7 &&
          info.nextRetryDelay.map (·.nanos) == some 8)
        "application retry delay changed"
      expect (info.unknownFields.size == 1)
        "application info lost unknown fields"
  | _ => fail "application failure used the wrong typed family"

  let foreignApplication ← roundTrip "foreign empty application type" {
    «message» := "foreign application failure"
    application_failure_info := some {}
  }
  match foreignApplication.info with
  | .application info =>
      expect info.typeName.isEmpty
        "foreign empty application type was rewritten"
  | _ => fail "foreign application failure used the wrong typed family"

  let timeout ← roundTrip "timeout" timeoutWire
  match timeout.info with
  | .timeout info =>
      expect (info.timeoutType == 4 &&
          firstData info.lastHeartbeatDetails == some (bytes #[0x20]))
        "timeout provenance or heartbeat details changed"
  | _ => fail "timeout failure used the wrong typed family"
  let unspecifiedTimeout ← roundTrip "unspecified timeout provenance" {
    timeout_failure_info := some {}
  }
  match unspecifiedTimeout.info with
  | .timeout info =>
      expect (info.timeoutType == 0)
        "unspecified timeout provenance was rewritten"
  | _ => fail "unspecified timeout used the wrong typed family"

  let canceled ← roundTrip "canceled" canceledWire
  match canceled.info with
  | .canceled info =>
      expect (firstData info.details == some (bytes #[0x30]))
        "cancellation details changed"
  | _ => fail "canceled failure used the wrong typed family"

  let terminated ← roundTrip "terminated" terminatedWire
  match terminated.info with
  | .terminated _ => pure ()
  | _ => fail "terminated failure used the wrong typed family"

  let server ← roundTrip "server" serverWire
  match server.info with
  | .server info =>
      expect info.nonRetryable "server non-retryable provenance changed"
  | _ => fail "server failure used the wrong typed family"

  let reset ← roundTrip "reset" resetWire
  match reset.info with
  | .reset info =>
      expect (firstData info.lastHeartbeatDetails == some (bytes #[0x40]))
        "reset heartbeat details changed"
  | _ => fail "reset failure used the wrong typed family"

  let activity ← roundTrip "Activity" activityWire
  match activity.info with
  | .activity info =>
      expect (info.scheduledEventId == 10 && info.startedEventId == 11 &&
          info.identity == "worker-1" &&
          info.activityType.name == "ChargeCard" &&
          info.activityId == "activity-1" && info.retryState == 4)
        "Activity identity, references, or retry state changed"
  | _ => fail "Activity failure used the wrong typed family"

  let neverStartedActivity ← roundTrip
    "never-started Activity" neverStartedActivityWire
  match neverStartedActivity.info with
  | .activity info =>
      expect (info.scheduledEventId == 10 && info.startedEventId == 0 &&
          info.activityId == "activity-never-started")
        "never-started Activity provenance changed"
  | _ => fail "never-started Activity used the wrong typed family"

  let child ← roundTrip "Child Workflow" childWire
  match child.info with
  | .childWorkflow info =>
      expect (info.temporalNamespace == "payments" &&
          info.workflowExecution.workflow_id == "child-1" &&
          info.workflowExecution.run_id == "run-1" &&
          info.workflowType.name == "ChildWorkflow" &&
          info.initiatedEventId == 20 && info.startedEventId == 21 &&
          info.retryState == 5)
        "Child Workflow identity, references, or retry state changed"
  | _ => fail "Child Workflow failure used the wrong typed family"

  let neverStartedChild ← roundTrip
    "never-started Child Workflow" neverStartedChildWire
  match neverStartedChild.info with
  | .childWorkflow info =>
      expect (info.temporalNamespace.isEmpty &&
          info.workflowExecution.run_id.isEmpty &&
          info.initiatedEventId == 20 && info.startedEventId == 0)
        "never-started Child Workflow provenance changed"
  | _ => fail "never-started Child Workflow used the wrong typed family"

private def nestedWire : WireFailure := {
  «message» := "outer Activity"
  source := "workflow"
  stack_trace := "outer:1"
  encoded_attributes := some (payload 0x60)
  activity_failure_info := activityWire.activity_failure_info
  cause := some {
    «message» := "middle timeout"
    timeout_failure_info := timeoutWire.timeout_failure_info
    cause := some applicationWire
  }
}

private def testNestedRoundTrip : IO Unit := do
  let typed ← roundTrip "nested causes" nestedWire
  let some middle := typed.cause
    | fail "nested failure lost its first cause"
  let some inner := middle.cause
    | fail "nested failure lost its second cause"
  match typed.info, middle.info, inner.info with
  | .activity activity, .timeout timeout, .application application =>
      expect (activity.activityId == "activity-1" &&
          timeout.timeoutType == 4 &&
          application.typeName == "InventoryError")
        "nested causes lost their structured info families"
  | _, _, _ => fail "nested cause families changed"
  expect (inner.unknownFields.size == 1)
    "nested cause lost retained unknown fields"

private def testConflictingInfoVariants : IO Unit := do
  expectError
    (fromWire {
      application_failure_info := applicationWire.application_failure_info
      timeout_failure_info := timeoutWire.timeout_failure_info
    })
    (.conflictingInfoVariants #[.application, .timeout])
    "two populated failure-info variants"
  expectError
    (fromWire {
      canceled_failure_info := canceledWire.canceled_failure_info
      server_failure_info := serverWire.server_failure_info
      child_workflow_execution_failure_info :=
        childWire.child_workflow_execution_failure_info
    })
    (.conflictingInfoVariants #[.canceled, .server, .childWorkflow])
    "three populated failure-info variants"

private def testMalformedIdentitiesAndReferences : IO Unit := do
  expectError
    (fromWire {
      application_failure_info := some { «type» := "  " }
    })
    (.invalidIdentity .applicationType "  ")
    "blank application failure type"
  expectError
    (fromWire {
      activity_failure_info := some {
        scheduled_event_id := 10
        started_event_id := 11
        activity_id := "activity-1"
      }
    })
    (.missingIdentity .activityType)
    "missing Activity type"
  expectError
    (fromWire {
      activity_failure_info := some {
        scheduled_event_id := 0
        started_event_id := 11
        activity_type := some { name := "ChargeCard" }
        activity_id := "activity-1"
      }
    })
    (.nonpositiveReference .activityScheduledEventId 0)
    "nonpositive Activity schedule reference"
  expectError
    (fromWire {
      activity_failure_info := some {
        scheduled_event_id := 10
        started_event_id := -1
        activity_type := some { name := "ChargeCard" }
        activity_id := "activity-1"
      }
    })
    (.negativeReference .activityStartedEventId (-1))
    "negative Activity started reference"
  expectError
    (fromWire {
      activity_failure_info := some {
        scheduled_event_id := 11
        started_event_id := 10
        activity_type := some { name := "ChargeCard" }
        activity_id := "activity-1"
      }
    })
    (.referenceOutOfOrder .activityScheduledEventId 11
      .activityStartedEventId 10)
    "out-of-order Activity references"
  expectError
    (fromWire {
      activity_failure_info := some {
        scheduled_event_id := 10
        started_event_id := 11
        activity_type := some { name := "ChargeCard" }
      }
    })
    (.missingIdentity .activityId)
    "missing Activity ID"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_type := some { name := "ChildWorkflow" }
        initiated_event_id := 20
        started_event_id := 21
      }
    })
    (.missingIdentity .childWorkflowExecution)
    "missing Child Workflow execution"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_execution := some {
          workflow_id := "child-1"
          run_id := "\n"
        }
        workflow_type := some { name := "ChildWorkflow" }
        initiated_event_id := 20
        started_event_id := 21
      }
    })
    (.invalidIdentity .childRunId "\n")
    "unsafe Child Workflow run ID"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_execution := some {
          workflow_id := "child-1"
          run_id := "run-1"
        }
        initiated_event_id := 20
        started_event_id := 21
      }
    })
    (.missingIdentity .childWorkflowType)
    "missing Child Workflow type"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_execution := some {
          workflow_id := "child-1"
          run_id := ""
        }
        workflow_type := some { name := "ChildWorkflow" }
        initiated_event_id := 20
        started_event_id := 21
      }
    })
    (.missingIdentity .childRunId)
    "started Child Workflow without a run ID"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_execution := some {
          workflow_id := "child-1"
          run_id := ""
        }
        workflow_type := some { name := "ChildWorkflow" }
        initiated_event_id := 0
        started_event_id := 0
      }
    })
    (.nonpositiveReference .childInitiatedEventId 0)
    "nonpositive Child Workflow initiated reference"
  expectError
    (fromWire {
      child_workflow_execution_failure_info := some {
        «namespace» := "payments"
        workflow_execution := some {
          workflow_id := "child-1"
          run_id := "run-1"
        }
        workflow_type := some { name := "ChildWorkflow" }
        initiated_event_id := 21
        started_event_id := 21
      }
    })
    (.referenceOutOfOrder .childInitiatedEventId 21
      .childStartedEventId 21)
    "out-of-order Child Workflow references"

private def wireChain : Nat → WireFailure
  | 0 => { «message» := "leaf" }
  | depth + 1 => {
      «message» := s!"cause-{depth + 1}"
      cause := some (wireChain depth)
    }

private def largePayload : Payload := {
  data := ByteArray.mk (Array.replicate 256 0xaa)
}

private def expectAggregateLimit
    (actual : Except Error α) (limit : Nat) (detail : String) : IO Unit :=
  match actual with
  | .error (.aggregateSizeExceeded returnedLimit actualSize) =>
      expect (returnedLimit == limit && actualSize > limit)
        s!"{detail}: aggregate error reported the wrong bound"
  | .error error =>
      fail s!"{detail}: expected aggregate bound, got {repr error}"
  | .ok _ => fail s!"{detail}: oversized failure was accepted"

private def testResourceBounds : IO Unit := do
  expectError
    (fromWire (wireChain 2) {
      maxDepth := 2
      maxAggregateBytes := 10_000
    })
    (.recursionDepthExceeded 2 3)
    "wire cause depth"
  let typed ← getOk "nested fixture conversion failed" (fromWire (wireChain 2))
  expectError
    (toWire typed {
      maxDepth := 2
      maxAggregateBytes := 10_000
    })
    (.recursionDepthExceeded 2 3)
    "typed cause depth"
  expectAggregateLimit
    (fromWire {
      «message» := "large payload"
      encoded_attributes := some largePayload
    } {
      maxDepth := 8
      maxAggregateBytes := 64
    }) 64 "wire aggregate size"

private def testBoundedHelpersAndStructuredCauses : IO Unit := do
  expectError
    (Temporal.Failure.application "invalid helper" "")
    (.missingIdentity .applicationType)
    "application helper without a safe type"
  let canceled ← getOk "canceled fixture conversion failed"
    (fromWire canceledWire)
  let application ← getOk "application helper failed" <| application
    "outer application" "CustomApplicationError"
    (cause := some canceled)
    (source := "user-code")
    (stackTrace := "workflow:9")
    (encodedAttributes := some (payload 0x70))
    (details := some (payloads 0x71))
    (nonRetryable := true)
    (nextRetryDelay := some { seconds := 3 })
    (category := 2)
  let applicationWire ← getOk "application helper encoding failed"
    (toWire application)
  expect (applicationWire.cause.bind (·.canceled_failure_info) |>.isSome)
    "application helper erased its structured cancellation cause"

  let handler ← getOk "handler helper failed" <|
    Temporal.Failure.handler "query handler failed"
      (cause := some application)
      (details := some (payloads 0x72))
  match handler.info with
  | .application info =>
      expect (info.typeName == handlerFailureType && info.nonRetryable)
        "handler helper used the wrong structured application type"
  | _ => fail "handler helper did not produce ApplicationFailureInfo"
  let some handlerCause := handler.cause
    | fail "handler helper discarded its structured cause"
  match handlerCause.info with
  | .application info =>
      expect (info.typeName == "CustomApplicationError")
        "handler helper flattened its application cause"
  | _ => fail "handler helper changed its cause family"

  let nondeterminism ← getOk "nondeterminism helper failed" <|
    Temporal.Failure.nondeterminism "replay command mismatch"
      (cause := some handler)
  match nondeterminism.info with
  | .application info =>
      expect (info.typeName == nondeterminismFailureType &&
          info.nonRetryable)
        "nondeterminism helper used the wrong structured type"
  | _ => fail "nondeterminism helper did not produce ApplicationFailureInfo"
  let encoded ← getOk "nondeterminism helper encoding failed"
    (toWire nondeterminism)
  expect ((encoded.cause.bind (·.application_failure_info)).isSome &&
      (((encoded.cause.bind (·.cause)).bind (·.cause)).bind
        (·.canceled_failure_info)).isSome)
    "helper nesting erased a structured cause"

  expectError
    (Temporal.Failure.handler "too deeply nested"
      (cause := some nondeterminism)
      (limits := {
        maxDepth := 2
        maxAggregateBytes := 10_000
      }))
    (.recursionDepthExceeded 2 3)
    "handler helper cause-depth bound"
  expectAggregateLimit
    (Temporal.Failure.application
      "this message is deliberately larger than the configured bound"
      "ApplicationError"
      (limits := {
        maxDepth := 8
        maxAggregateBytes := 16
      })) 16 "application helper aggregate bound"

def main : IO Unit := do
  testEveryFailureFamily
  testNestedRoundTrip
  testConflictingInfoVariants
  testMalformedIdentitiesAndReferences
  testResourceBounds
  testBoundedHelpersAndStructuredCauses
  IO.println "Temporal Failure conversion tests passed"

end Temporal.Test.Failure

def main : IO Unit :=
  Temporal.Test.Failure.main
