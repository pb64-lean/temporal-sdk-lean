import Temporal.Proto.WorkerWire

namespace Temporal.Test.ProtoTier3

open Temporal.Proto

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def bytes (values : Array UInt8) : ByteArray :=
  ByteArray.mk values

private abbrev Command :=
  _root_.temporal.api.command.v1.Command

private abbrev HistoryEvent :=
  _root_.temporal.api.history.v1.HistoryEvent

private def encodeCommand (command : Command) : IO ByteArray :=
  match _root_.temporal.api.command.v1.Command.encode command with
  | .ok encoded => pure encoded
  | .error _ => fail "command did not encode"

private def encodeEvent (event : HistoryEvent) : IO ByteArray :=
  match _root_.temporal.api.history.v1.HistoryEvent.encode event with
  | .ok encoded => pure encoded
  | .error _ => fail "history event did not encode"

private structure CommandCase where
  label : String
  command : Command
  expected : ByteArray

private def commandCases : Array CommandCase := #[
  {
    label := "schedule activity"
    command := {
      command_type := commandScheduleActivityTask
      attributes := some (.schedule_activity_task_command_attributes {})
    }
    expected := bytes #[0x08, 0x01, 0x12, 0x00]
  },
  {
    label := "request activity cancellation"
    command := {
      command_type := commandRequestCancelActivityTask
      attributes := some (.request_cancel_activity_task_command_attributes {})
    }
    expected := bytes #[0x08, 0x02, 0x32, 0x00]
  },
  {
    label := "start timer"
    command := {
      command_type := commandStartTimer
      attributes := some (.start_timer_command_attributes {})
    }
    expected := bytes #[0x08, 0x03, 0x1a, 0x00]
  },
  {
    label := "complete workflow"
    command := {
      command_type := commandCompleteWorkflowExecution
      attributes := some (.complete_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x04, 0x22, 0x00]
  },
  {
    label := "fail workflow"
    command := {
      command_type := commandFailWorkflowExecution
      attributes := some (.fail_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x05, 0x2a, 0x00]
  },
  {
    label := "cancel timer"
    command := {
      command_type := commandCancelTimer
      attributes := some (.cancel_timer_command_attributes {})
    }
    expected := bytes #[0x08, 0x06, 0x3a, 0x00]
  },
  {
    label := "cancel workflow"
    command := {
      command_type := commandCancelWorkflowExecution
      attributes := some (.cancel_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x07, 0x42, 0x00]
  },
  {
    label := "request external cancellation"
    command := {
      command_type := commandRequestCancelExternalWorkflowExecution
      attributes := some (.request_cancel_external_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x08, 0x4a, 0x00]
  },
  {
    label := "record marker"
    command := {
      command_type := commandRecordMarker
      attributes := some (.record_marker_command_attributes {})
    }
    expected := bytes #[0x08, 0x09, 0x52, 0x00]
  },
  {
    label := "continue as new"
    command := {
      command_type := commandContinueAsNewWorkflowExecution
      attributes := some (.continue_as_new_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x0a, 0x5a, 0x00]
  },
  {
    label := "start child workflow"
    command := {
      command_type := commandStartChildWorkflowExecution
      attributes := some (.start_child_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x0b, 0x62, 0x00]
  },
  {
    label := "signal external workflow"
    command := {
      command_type := commandSignalExternalWorkflowExecution
      attributes := some (.signal_external_workflow_execution_command_attributes {})
    }
    expected := bytes #[0x08, 0x0c, 0x6a, 0x00]
  },
  {
    label := "upsert search attributes"
    command := {
      command_type := commandUpsertWorkflowSearchAttributes
      attributes := some (.upsert_workflow_search_attributes_command_attributes {})
    }
    expected := bytes #[0x08, 0x0d, 0x72, 0x00]
  },
  {
    label := "protocol message"
    command := {
      command_type := commandProtocolMessage
      attributes := some (.protocol_message_command_attributes {})
    }
    expected := bytes #[0x08, 0x0e, 0x7a, 0x00]
  },
  {
    label := "modify workflow properties"
    command := {
      command_type := commandModifyWorkflowProperties
      attributes := some (.modify_workflow_properties_command_attributes {})
    }
    expected := bytes #[0x08, 0x10, 0x8a, 0x01, 0x00]
  }
]

private structure EventCase where
  label : String
  event : HistoryEvent
  expected : ByteArray

private def eventCases : Array EventCase := #[
  {
    label := "workflow task scheduled"
    event := {
      event_type := eventWorkflowTaskScheduled
      attributes := some (.workflow_task_scheduled_event_attributes {})
    }
    expected := bytes #[0x18, 0x05, 0x52, 0x00]
  },
  {
    label := "workflow task started"
    event := {
      event_type := eventWorkflowTaskStarted
      attributes := some (.workflow_task_started_event_attributes {})
    }
    expected := bytes #[0x18, 0x06, 0x5a, 0x00]
  },
  {
    label := "workflow task completed"
    event := {
      event_type := eventWorkflowTaskCompleted
      attributes := some (.workflow_task_completed_event_attributes {})
    }
    expected := bytes #[0x18, 0x07, 0x62, 0x00]
  },
  {
    label := "workflow task timed out"
    event := {
      event_type := eventWorkflowTaskTimedOut
      attributes := some (.workflow_task_timed_out_event_attributes {})
    }
    expected := bytes #[0x18, 0x08, 0x6a, 0x00]
  },
  {
    label := "workflow task failed"
    event := {
      event_type := eventWorkflowTaskFailed
      attributes := some (.workflow_task_failed_event_attributes {})
    }
    expected := bytes #[0x18, 0x09, 0x72, 0x00]
  },
  {
    label := "timer started"
    event := {
      event_type := eventTimerStarted
      attributes := some (.timer_started_event_attributes {})
    }
    expected := bytes #[0x18, 0x11, 0xa2, 0x01, 0x00]
  },
  {
    label := "timer fired"
    event := {
      event_type := eventTimerFired
      attributes := some (.timer_fired_event_attributes {})
    }
    expected := bytes #[0x18, 0x12, 0xaa, 0x01, 0x00]
  },
  {
    label := "timer canceled"
    event := {
      event_type := eventTimerCanceled
      attributes := some (.timer_canceled_event_attributes {})
    }
    expected := bytes #[0x18, 0x13, 0xc2, 0x01, 0x00]
  },
  {
    label := "external cancellation initiated"
    event := {
      event_type := eventRequestCancelExternalWorkflowExecutionInitiated
      attributes := some (.request_cancel_external_workflow_execution_initiated_event_attributes {})
    }
    expected := bytes #[0x18, 0x16, 0xf2, 0x01, 0x00]
  },
  {
    label := "external cancellation failed"
    event := {
      event_type := eventRequestCancelExternalWorkflowExecutionFailed
      attributes := some (.request_cancel_external_workflow_execution_failed_event_attributes {})
    }
    expected := bytes #[0x18, 0x17, 0xfa, 0x01, 0x00]
  },
  {
    label := "external cancellation requested"
    event := {
      event_type := eventExternalWorkflowExecutionCancelRequested
      attributes := some (.external_workflow_execution_cancel_requested_event_attributes {})
    }
    expected := bytes #[0x18, 0x18, 0x82, 0x02, 0x00]
  },
  {
    label := "marker recorded"
    event := {
      event_type := eventMarkerRecorded
      attributes := some (.marker_recorded_event_attributes {})
    }
    expected := bytes #[0x18, 0x19, 0xca, 0x01, 0x00]
  },
  {
    label := "continued as new"
    event := {
      event_type := eventWorkflowExecutionContinuedAsNew
      attributes := some (.workflow_execution_continued_as_new_event_attributes {})
    }
    expected := bytes #[0x18, 0x1c, 0x8a, 0x02, 0x00]
  },
  {
    label := "child start initiated"
    event := {
      event_type := eventStartChildWorkflowExecutionInitiated
      attributes := some (.start_child_workflow_execution_initiated_event_attributes {})
    }
    expected := bytes #[0x18, 0x1d, 0x92, 0x02, 0x00]
  },
  {
    label := "child start failed"
    event := {
      event_type := eventStartChildWorkflowExecutionFailed
      attributes := some (.start_child_workflow_execution_failed_event_attributes {})
    }
    expected := bytes #[0x18, 0x1e, 0x9a, 0x02, 0x00]
  },
  {
    label := "child started"
    event := {
      event_type := eventChildWorkflowExecutionStarted
      attributes := some (.child_workflow_execution_started_event_attributes {})
    }
    expected := bytes #[0x18, 0x1f, 0xa2, 0x02, 0x00]
  },
  {
    label := "child completed"
    event := {
      event_type := eventChildWorkflowExecutionCompleted
      attributes := some (.child_workflow_execution_completed_event_attributes {})
    }
    expected := bytes #[0x18, 0x20, 0xaa, 0x02, 0x00]
  },
  {
    label := "child failed"
    event := {
      event_type := eventChildWorkflowExecutionFailed
      attributes := some (.child_workflow_execution_failed_event_attributes {})
    }
    expected := bytes #[0x18, 0x21, 0xb2, 0x02, 0x00]
  },
  {
    label := "child canceled"
    event := {
      event_type := eventChildWorkflowExecutionCanceled
      attributes := some (.child_workflow_execution_canceled_event_attributes {})
    }
    expected := bytes #[0x18, 0x22, 0xba, 0x02, 0x00]
  },
  {
    label := "child timed out"
    event := {
      event_type := eventChildWorkflowExecutionTimedOut
      attributes := some (.child_workflow_execution_timed_out_event_attributes {})
    }
    expected := bytes #[0x18, 0x23, 0xc2, 0x02, 0x00]
  },
  {
    label := "child terminated"
    event := {
      event_type := eventChildWorkflowExecutionTerminated
      attributes := some (.child_workflow_execution_terminated_event_attributes {})
    }
    expected := bytes #[0x18, 0x24, 0xca, 0x02, 0x00]
  },
  {
    label := "external signal initiated"
    event := {
      event_type := eventSignalExternalWorkflowExecutionInitiated
      attributes := some (.signal_external_workflow_execution_initiated_event_attributes {})
    }
    expected := bytes #[0x18, 0x25, 0xd2, 0x02, 0x00]
  },
  {
    label := "external signal failed"
    event := {
      event_type := eventSignalExternalWorkflowExecutionFailed
      attributes := some (.signal_external_workflow_execution_failed_event_attributes {})
    }
    expected := bytes #[0x18, 0x26, 0xda, 0x02, 0x00]
  },
  {
    label := "external signal delivered"
    event := {
      event_type := eventExternalWorkflowExecutionSignaled
      attributes := some (.external_workflow_execution_signaled_event_attributes {})
    }
    expected := bytes #[0x18, 0x27, 0xe2, 0x02, 0x00]
  },
  {
    label := "search attributes upserted"
    event := {
      event_type := eventUpsertWorkflowSearchAttributes
      attributes := some (.upsert_workflow_search_attributes_event_attributes {})
    }
    expected := bytes #[0x18, 0x28, 0xea, 0x02, 0x00]
  },
  {
    label := "workflow properties modified"
    event := {
      event_type := eventWorkflowPropertiesModified
      attributes := some (.workflow_properties_modified_event_attributes {})
    }
    expected := bytes #[0x18, 0x2e, 0x9a, 0x03, 0x00]
  }
]

private def testCommandEnvelopeTags : IO Unit := do
  for test in commandCases do
    let actual ← encodeCommand test.command
    expect (actual == test.expected)
      s!"{test.label} command used the wrong command or attribute tag"

private def testHistoryEnvelopeTags : IO Unit := do
  for test in eventCases do
    let actual ← encodeEvent test.event
    expect (actual == test.expected)
      s!"{test.label} used the wrong event or attribute tag"

private def testDeterministicFields : IO Unit := do
  let workflowTask ← encodeEvent {
    event_id := 7
    event_time := some { seconds := 9 }
    event_type := eventWorkflowTaskStarted
    attributes := some (.workflow_task_started_event_attributes {
      scheduled_event_id := 5
      identity := "w"
    })
  }
  expect (workflowTask == bytes #[
    0x08, 0x07,
    0x12, 0x02, 0x08, 0x09,
    0x18, 0x06,
    0x5a, 0x05, 0x08, 0x05, 0x12, 0x01, 0x77
  ]) "workflow-task boundaries lost event time or correlation IDs"

  let timer ← encodeCommand {
    command_type := commandStartTimer
    attributes := some (.start_timer_command_attributes {
      timer_id := "t"
      start_to_fire_timeout := some { seconds := 5 }
    })
  }
  expect (timer == bytes #[
    0x08, 0x03,
    0x1a, 0x07, 0x0a, 0x01, 0x74, 0x12, 0x02, 0x08, 0x05
  ]) "timer command fields diverged from the Temporal wire schema"

  let child ← encodeCommand {
    command_type := commandStartChildWorkflowExecution
    attributes := some (.start_child_workflow_execution_command_attributes {
      «namespace» := "ns"
      workflow_id := "c"
      parent_close_policy :=
        _root_.temporal.api.enums.v1.ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE
      inherit_build_id := true
    })
  }
  expect (child == bytes #[
    0x08, 0x0b,
    0x62, 0x0c,
    0x0a, 0x02, 0x6e, 0x73,
    0x12, 0x01, 0x63,
    0x48, 0x01,
    0x88, 0x01, 0x01
  ]) "child-workflow command fields diverged from the Temporal wire schema"

  let externalCancel ← encodeCommand {
    command_type := commandRequestCancelExternalWorkflowExecution
    attributes := some
      (.request_cancel_external_workflow_execution_command_attributes {
      workflow_id := "w"
      child_workflow_only := true
      reason := "r"
    })
  }
  expect (externalCancel == bytes #[
    0x08, 0x08,
    0x4a, 0x08,
    0x12, 0x01, 0x77,
    0x28, 0x01,
    0x32, 0x01, 0x72
  ]) "external-cancellation command fields diverged from Temporal"

  let continued ← encodeEvent {
    event_type := eventWorkflowExecutionContinuedAsNew
    attributes := some (.workflow_execution_continued_as_new_event_attributes {
      new_execution_run_id := "r"
      workflow_task_completed_event_id := 9
    })
  }
  expect (continued == bytes #[
    0x18, 0x1c,
    0x8a, 0x02, 0x05, 0x0a, 0x01, 0x72, 0x38, 0x09
  ]) "continue-as-new event lost its new-run or workflow-task correlation"

  let childFailure ← match
      _root_.temporal.api.failure.v1.Failure.encode {
        failure_info := some (.child_workflow_execution_failure_info {
          «namespace» := "ns"
          initiated_event_id := 4
        })
      } with
    | .ok encoded => pure encoded
    | .error _ => fail "child-workflow failure did not encode"
  expect (childFailure == bytes #[
    0x62, 0x06, 0x0a, 0x02, 0x6e, 0x73, 0x20, 0x04
  ]) "child-workflow failure metadata used the wrong tags"

  let pollTimes ← match
      _root_.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse.encode {
        scheduled_time := some { seconds := 1 }
        started_time := some { seconds := 2 }
      } with
    | .ok encoded => pure encoded
    | .error _ => fail "workflow-task boundary times did not encode"
  expect (pollTimes == bytes #[
    0x62, 0x02, 0x08, 0x01,
    0x6a, 0x02, 0x08, 0x02
  ]) "workflow-task poll times used the wrong response fields"

  let sdkMetadata ← match
      _root_.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest.encode {
        sdk_metadata := some { sdk_name := "l" }
      } with
    | .ok encoded => pure encoded
    | .error _ => fail "workflow-task SDK metadata did not encode"
  expect (sdkMetadata == bytes #[
    0x62, 0x03, 0x1a, 0x01, 0x6c
  ]) "workflow-task SDK compatibility metadata used the wrong field"

  let queryCompletion ← match
      _root_.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest.encode {
        task_token := bytes #[0xaa, 0x00, 0xff]
        completed_type := queryResultTypeFailed
        query_result := some { payloads := #[] }
        error_message := "no"
        «namespace» := "ns"
        failure := some { «message» := "bad" }
        cause := workflowTaskFailedCauseNonDeterministic
        poller_group_id := "pg"
      } with
    | .ok encoded => pure encoded
    | .error _ => fail "query completion did not encode"
  expect (queryCompletion == bytes #[
    0x0a, 0x03, 0xaa, 0x00, 0xff,
    0x10, 0x02,
    0x1a, 0x00,
    0x22, 0x02, 0x6e, 0x6f,
    0x32, 0x02, 0x6e, 0x73,
    0x3a, 0x05, 0x0a, 0x03, 0x62, 0x61, 0x64,
    0x40, 0x18,
    0x4a, 0x02, 0x70, 0x67
  ]) "query completion fields diverged from the Temporal wire schema"
  expect (queryResultTypeUnspecified.toInt32 == 0 &&
      queryResultTypeAnswered.toInt32 == 1 &&
      queryResultTypeFailed.toInt32 == 2)
    "query result enum values diverged from the Temporal API"

def main : IO Unit := do
  testCommandEnvelopeTags
  testHistoryEnvelopeTags
  testDeterministicFields
  IO.println "Temporal Tier 3 protobuf tests passed"

end Temporal.Test.ProtoTier3

def main : IO Unit :=
  Temporal.Test.ProtoTier3.main
