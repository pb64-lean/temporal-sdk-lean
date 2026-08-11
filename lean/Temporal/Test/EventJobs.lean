import Temporal.Workflow.EventJobs

namespace Temporal.Test.EventJobs

open Temporal.Workflow.Activation
open Temporal.Workflow.EventJobs

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def expectEq [BEq α] [Repr α]
    (actual expected : α) (detail : String) : IO Unit :=
  unless actual == expected do
    fail s!"{detail}: expected {repr expected}, got {repr actual}"

private def event
    (eventId : Int64)
    (eventType : Temporal.Workflow.History.EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def start (eventId : Int64 := 1) (attempt : Int32 := 2) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    input := some { payloads := #[] }
    header := some {}
    original_execution_run_id := "original-run"
    first_execution_run_id := "first-run"
    continued_execution_run_id := "previous-run"
    attempt
  })
}

private def richMemo : Memo := {
  fields := ({} : Std.HashMap String
    _root_.temporal.api.common.v1.Payload).insert "memo-key" {
      data := "memo-value".toUTF8
    }
}

private def richRetryPolicy : RetryPolicy := {
  initial_interval := some { seconds := 2, nanos := 3 }
  backoff_coefficient := 2.5
  maximum_interval := some { seconds := 20, nanos := 30 }
  maximum_attempts := 7
  non_retryable_error_types := #["Fatal"]
}

private def richSearchAttributes : SearchAttributes := {
  indexed_fields := ({} : Std.HashMap String
    _root_.temporal.api.common.v1.Payload).insert "Tenant" {
      metadata := ({} : Std.HashMap String ByteArray).insert
        "type" "Keyword".toUTF8
      data := "tenant-a".toUTF8
    }
}

private def richStart : Event := {
  event 7 Temporal.Proto.eventWorkflowExecutionStarted with
  event_time := some { seconds := 1_700_100_200, nanos := 300 }
  attributes := some (.workflow_execution_started_event_attributes {
    original_execution_run_id := "rich-original-run"
    first_execution_run_id := "rich-first-run"
    attempt := 3
    workflow_execution_timeout := some { seconds := 3600 }
    workflow_run_timeout := some { seconds := 600 }
    workflow_task_timeout := some { seconds := 12 }
    cron_schedule := "0 * * * *"
    parent_workflow_namespace := "parent-namespace"
    parent_workflow_execution := some {
      workflow_id := "parent-workflow", run_id := "parent-run"
    }
    root_workflow_execution := some {
      workflow_id := "root-workflow", run_id := "root-run"
    }
    priority := some {
      priority_key := 2, fairness_key := "tenant-a", fairness_weight := 3.5
    }
    memo := some richMemo
    retry_policy := some richRetryPolicy
    search_attributes := some richSearchAttributes
    last_completion_result := some {
      payloads := #[{ data := "prior-result".toUTF8 }]
    }
    continued_failure := some { «message» := "prior failure" }
  })
}

private def signal (eventId : Int64 := 4) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
    input := some { payloads := #[] }
    header := some {}
    identity := "sender"
    external_workflow_execution := some {
      workflow_id := "source-workflow"
      run_id := "source-run"
    }
  })
}

private def cancelRequested (eventId : Int64 := 5) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionCancelRequested with
  attributes := some (.workflow_execution_cancel_requested_event_attributes {
    cause := "operator request"
    identity := "operator"
  })
}

private def workflowTaskFailed
    (eventId : Int64)
    (cause : _root_.temporal.api.enums.v1.WorkflowTaskFailedCause)
    (newRunId : String := "") : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskFailed with
  attributes := some (.workflow_task_failed_event_attributes {
    cause
    new_run_id := newRunId
  })
}

private def reset (eventId : Int64 := 4) (newRunId : String := "reset-run") :
    Event :=
  workflowTaskFailed eventId
    .WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW newRunId

private def testOrderedProjection : IO Unit := do
  let jobs ← match collect #[
      start,
      event 2 Temporal.Proto.eventWorkflowTaskScheduled,
      event 3 Temporal.Proto.eventWorkflowTaskStarted,
      reset,
      signal 5,
      cancelRequested 6
    ] with
    | .ok jobs => pure jobs
    | .error error => fail s!"valid direct jobs failed: {repr error}"
  expectEq jobs.size 4 "direct event projection changed its size"
  expectEq (jobs.map fun job => job.sourceEventId.map EventId.toInt64)
    #[some 1, some 4, some 5, some 6]
    "direct event projection changed History order"
  let some first := jobs[0]?
    | fail "direct jobs omitted Workflow start"
  match first.variant with
  | .startWorkflow value =>
      expectEq value.attempt 2 "start attempt was not copied"
      expectEq value.originalExecutionRunId "original-run"
        "original run ID was not copied"
      expectEq value.randomnessSeed
        (Temporal.Workflow.Random.seedOfRunId "original-run")
        "initial randomness seed was not derived from the original run ID"
      expectEq value.continuedExecutionRunId "previous-run"
        "continued run ID was not copied"
      expectEq value.properties.memo.isNone true
        "absent start memo became present"
      expectEq value.properties.retryPolicy.isNone true
        "absent start Retry Policy became present"
      expectEq value.properties.searchAttributes.isNone true
        "absent start Search Attributes became present"
  | _ => fail "Workflow start became another job family"
  let some second := jobs[1]?
    | fail "direct jobs omitted Workflow reset"
  match second.variant with
  | .updateRandomSeed randomnessSeed =>
      expectEq randomnessSeed
        (Temporal.Workflow.Random.seedOfRunId "reset-run")
        "Workflow reset seed was not derived from the new run ID"
  | _ => fail "Workflow reset became another job family"
  let some third := jobs[2]?
    | fail "direct jobs omitted Workflow signal"
  match third.variant with
  | .signalWorkflow value =>
      expectEq value.name "ready" "signal name was not copied"
      expectEq value.identity "sender" "signal identity was not copied"
  | _ => fail "Workflow signal became another job family"
  let some fourth := jobs[3]?
    | fail "direct jobs omitted Workflow cancellation"
  match fourth.variant with
  | .cancelWorkflow value =>
      expectEq value.reason "operator request"
        "cancellation cause was not copied"
  | _ => fail "Workflow cancellation became another job family"

private def testRichStartPropertiesProjection : IO Unit := do
  let job ← match fromEvent richStart with
    | .ok (some job) => pure job
    | .ok none => fail "rich Workflow start was ignored"
    | .error error => fail s!"rich Workflow start failed: {repr error}"
  match job.variant with
  | .startWorkflow value =>
      let some memo := value.properties.memo
        | fail "start memo was not preserved"
      let some memoValue := memo.fields.get? "memo-key"
        | fail "projected start memo omitted its field"
      expect (memoValue.data == "memo-value".toUTF8)
        "projected start memo changed its payload"
      let some retryPolicy := value.properties.retryPolicy
        | fail "start Retry Policy was not preserved"
      let some initialInterval := retryPolicy.initial_interval
        | fail "projected start Retry Policy omitted its initial interval"
      expectEq initialInterval.seconds 2
        "projected start Retry Policy changed its initial interval"
      expectEq initialInterval.nanos 3
        "projected start Retry Policy changed initial-interval nanoseconds"
      expectEq retryPolicy.backoff_coefficient 2.5
        "projected start Retry Policy changed its coefficient"
      expectEq retryPolicy.maximum_attempts 7
        "projected start Retry Policy changed its maximum attempts"
      expectEq retryPolicy.non_retryable_error_types #["Fatal"]
        "projected start Retry Policy changed non-retryable errors"
      let some searchAttributes := value.properties.searchAttributes
        | fail "start Search Attributes were not preserved"
      let some tenant := searchAttributes.indexed_fields.get? "Tenant"
        | fail "projected start Search Attributes omitted their field"
      expect (tenant.data == "tenant-a".toUTF8)
        "projected start Search Attributes changed their payload"
      expect (tenant.metadata.get? "type" == some "Keyword".toUTF8)
        "projected start Search Attributes changed payload metadata"
      let some completion := value.lastCompletionResult
        | fail "last completion result was not preserved"
      expect (completion.payloads[0]?.map (·.data) ==
          some "prior-result".toUTF8)
        "projected last completion result changed its payload"
      let some failure := value.continuedFailure
        | fail "continued failure was not preserved"
      expectEq failure.«message» "prior failure"
        "projected continued failure changed its message"
      expectEq (Option.map (fun timestamp : WorkflowTimestamp => timestamp.seconds)
          value.workflowStartTime)
        (some 1_700_100_200)
        "projected start changed the Workflow start time"
      expectEq (value.workflowExecutionTimeout.map fun duration => duration.seconds)
        (some 3600)
        "projected start changed the execution timeout"
      expectEq (value.workflowRunTimeout.map fun duration => duration.seconds) (some 600)
        "projected start changed the run timeout"
      expectEq (value.workflowTaskTimeout.map fun duration => duration.seconds) (some 12)
        "projected start changed the task timeout"
      expectEq value.cronSchedule "0 * * * *"
        "projected start changed the cron schedule"
      expectEq value.parentWorkflowNamespace "parent-namespace"
        "projected start changed the parent namespace"
      expectEq (value.parentWorkflowExecution.map fun execution => execution.workflow_id)
        (some "parent-workflow")
        "projected start changed the parent execution"
      expectEq (value.rootWorkflowExecution.map fun execution => execution.run_id)
        (some "root-run")
        "projected start changed the root execution"
      expectEq (value.priority.map fun priority : Priority => priority.priority_key)
        (some 2)
        "projected start changed the priority key"
      expectEq (value.priority.map fun priority : Priority => priority.fairness_key)
        (some "tenant-a") "projected start changed the fairness key"
  | _ => fail "rich Workflow start became another job family"

private def testMalformedDirectEvents : IO Unit := do
  match fromEvent (start 0) with
  | .error actual =>
      expectEq actual (.invalidEventId .workflowStarted 0)
        "nonpositive direct event ID produced the wrong error"
  | .ok _ => fail "nonpositive direct event ID was accepted"
  match fromEvent (start 1 0) with
  | .error actual =>
      expectEq actual (.invalidAttempt 1 0)
        "zero Workflow attempt produced the wrong error"
  | .ok _ => fail "zero Workflow attempt was accepted"
  match fromEvent (event 4 Temporal.Proto.eventWorkflowExecutionSignaled) with
  | .error actual =>
      expectEq actual (.missingAttributes .workflowSignaled 4)
        "missing signal attributes produced the wrong error"
  | .ok _ => fail "signal without attributes was accepted"
  match fromEvent (event 6 Temporal.Proto.eventWorkflowTaskFailed) with
  | .error actual =>
      expectEq actual (.missingAttributes .workflowTaskFailed 6)
        "reset-capable failure without attributes produced the wrong error"
  | .ok _ => fail "reset-capable failure without attributes was accepted"
  match fromEvent (reset 7 "") with
  | .error actual =>
      expectEq actual (.missingResetRunId 7)
        "Workflow reset without a new run ID produced the wrong error"
  | .ok _ => fail "Workflow reset without a new run ID was accepted"
  match fromEvent (workflowTaskFailed 8
      .WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
      "ignored-run") with
  | .ok none => pure ()
  | _ => fail "non-reset Workflow Task failure produced a direct job"
  match fromEvent (event 8 Temporal.Proto.eventTimerFired) with
  | .ok none => pure ()
  | _ => fail "machine-owned event was treated as a direct job"

def run : IO Unit := do
  testOrderedProjection
  testRichStartPropertiesProjection
  testMalformedDirectEvents
  IO.println "Temporal direct History job tests passed"

end Temporal.Test.EventJobs

def main : IO Unit :=
  Temporal.Test.EventJobs.run
