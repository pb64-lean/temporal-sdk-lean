import Temporal.Logging.Interceptors
import Temporal.Workflow.API

namespace Temporal.Test.Logging

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private def expect (condition : Bool) (detail : String) : IO Unit :=
  unless condition do fail detail

private def unitCodec : Payloads.Codec Unit := {
  encode := fun _ => {}
  decode := fun _ => pure ()
}

private def stringCodec : Payloads.Codec String := {
  encode := fun value => { payloads := #[Payloads.stringPayload value] }
  decode := fun payloads => Payloads.stringAt payloads.payloads 0 "result"
}

private def testSinkIsolationAndContext : IO Unit := do
  let events ← IO.mkRef (#[] : Array Temporal.Logging.Event)
  let sink : Temporal.Logging.Sink := {
    emit := fun event => events.modify (·.push event)
  }
  let logger : Temporal.Logging.Logger := {
    sink
    minimumLevel := .info
    metadata := { temporalNamespace := "payments" }
    fields := #[{ key := "sdk", value := "lean" }]
  }
  logger.debug "filtered"
  logger.withContext .activity {
    activityId := "activity-1"
  } |>.info "accepted" #[{ key := "attempt", value := "1" }]
  let captured ← events.get
  expect (captured.size == 1) "logger severity filtering changed"
  let event := captured[0]!
  expect (event.source == .activity && event.«message» == "accepted" &&
      event.metadata.temporalNamespace == "payments" &&
      event.metadata.activityId == "activity-1" && event.fields.size == 2)
    "logger context enrichment changed"

  let throwing : Temporal.Logging.Logger := {
    sink := { emit := fun _ => throw (IO.userError "sink failed") }
  }
  throwing.info "isolated"

private def testInterceptorAdapters : IO Unit := do
  let events ← IO.mkRef (#[] : Array Temporal.Logging.Event)
  let logger : Temporal.Logging.Logger := {
    sink := { emit := fun event => events.modify (·.push event) }
    minimumLevel := .debug
  }
  let client := logger.clientInterceptor
  match ← client.before .startWorkflow with
  | .ok () => pure ()
  | .error detail => fail s!"logging Client interceptor rejected: {detail}"
  client.after .startWorkflow .succeeded
  let worker := logger.workerInterceptor
  match ← worker.before .activity with
  | .ok () => pure ()
  | .error detail => fail s!"logging Worker interceptor rejected: {detail}"
  worker.after .activity .failed
  let captured ← events.get
  expect (captured.size == 4 &&
      captured[0]!.source == .client &&
      captured[2]!.source == .worker &&
      captured[3]!.level == .error)
    "Client/Worker logging adapters changed their event sequence"

private def testActivityAndNexusContexts : IO Unit := do
  let events ← IO.mkRef (#[] : Array Temporal.Logging.Event)
  let logger : Temporal.Logging.Logger := {
    sink := { emit := fun event => events.modify (·.push event) }
    minimumLevel := .debug
  }
  let cancellation ← Temporal.Cancellation.create
  let activity : Temporal.Worker.Runtime.ActivityContext := {
    task := {}
    shutdown := cancellation
    cancellation
    cancellationInfo := pure none
    heartbeat := fun _ => pure (.ok ())
    logger := some (logger.withContext .activity {
      activityId := "activity-1"
    })
  }
  activity.log .info "activity body"
  let nexusStart : Temporal.Worker.Nexus.StartContext := {
    envelope := {}
    request := {}
    logger := some (logger.withContext .nexus {
      nexusService := "payments"
      nexusOperation := "charge"
    })
  }
  nexusStart.log .debug "nexus start"
  let nexusCancel : Temporal.Worker.Nexus.CancelContext := {
    envelope := {}
    request := {}
    logger := nexusStart.logger
  }
  nexusCancel.log .warn "nexus cancel"
  let captured ← events.get
  expect (captured.size == 3 &&
      captured[0]!.metadata.activityId == "activity-1" &&
      captured[1]!.metadata.nexusService == "payments" &&
      captured[2]!.source == .nexus)
    "Activity/Nexus execution-context logging lost metadata"

private abbrev Event := Temporal.Workflow.History.Event
private abbrev EventType := _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) : Event := {
  event_id := eventId
  event_type := eventType
}

private def workflowStarted : Event := {
  event 1 Temporal.Proto.eventWorkflowExecutionStarted with
  attributes := some (.workflow_execution_started_event_attributes {
    workflow_type := some { name := "LoggingWorkflow" }
    original_execution_run_id := "run-1"
    first_execution_run_id := "run-1"
    attempt := 1
  })
}

private def workflowTaskScheduled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskScheduled with
  attributes := some (.workflow_task_scheduled_event_attributes { attempt := 1 })
}

private def workflowTaskStarted
    (eventId scheduledEventId seconds : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskStarted with
  event_time := some { seconds }
  attributes := some (.workflow_task_started_event_attributes {
    scheduled_event_id := scheduledEventId
  })
}

private def workflowTaskCompleted
    (eventId scheduledEventId startedEventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowTaskCompleted with
  attributes := some (.workflow_task_completed_event_attributes {
    scheduled_event_id := scheduledEventId
    started_event_id := startedEventId
  })
}

private def workflowSignaled (eventId : Int64) : Event := {
  event eventId Temporal.Proto.eventWorkflowExecutionSignaled with
  attributes := some (.workflow_execution_signaled_event_attributes {
    signal_name := "ready"
    identity := "sender"
  })
}

private def replayTask : Engine.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "LoggingWorkflow" }
  previous_started_event_id := 3
  started_event_id := 7
  history := some { events := #[
    workflowStarted,
    workflowTaskScheduled 2,
    workflowTaskStarted 3 2 1_700_000_000,
    workflowTaskCompleted 4 2 3,
    workflowSignaled 5,
    workflowTaskScheduled 6,
    workflowTaskStarted 7 6 1_700_000_100
  ] }
}

private def loggingWorkflow (_ : Unit) : Workflow String := do
  Workflow.logInfo "before signal" #[{ key := "phase", value := "before" }]
  let _ ← Workflow.waitSignal "ready"
  Workflow.logInfo "after signal"
  pure "done"

private def registration (enableReplayLogging : Bool) : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := loggingWorkflow
  enableReplayLogging
}

private def commandBytes
    (commands : Array Engine.WireCommand) : IO (Array ByteArray) :=
  commands.mapM fun command =>
    match _root_.temporal.api.command.v1.Command.encode command with
    | .ok encoded => pure encoded
    | .error error => fail s!"could not encode command: {error}"

private def testWorkflowReplayLogging : IO Unit := do
  let ordinary ← match Engine.run "payments" (registration false).frontend replayTask with
    | .ok result => pure result
    | .error error => fail s!"ordinary logging replay failed: {repr error}"
  let diagnostic ← match Engine.run "payments" (registration true).frontend replayTask with
    | .ok result => pure result
    | .error error => fail s!"diagnostic logging replay failed: {repr error}"
  expect (ordinary.completion.logs.size == 1 &&
      ordinary.completion.logs[0]!.«message» == "after signal" &&
      !ordinary.completion.logs[0]!.replaying)
    s!"Workflow replay logs were not suppressed by default: ordinary={repr ordinary.completion.logs}, diagnostic={repr diagnostic.completion.logs}"
  expect (diagnostic.completion.logs.size == 2 &&
      diagnostic.completion.logs[0]!.«message» == "before signal" &&
      diagnostic.completion.logs[0]!.replaying &&
      diagnostic.completion.logs[1]!.«message» == "after signal" &&
      !diagnostic.completion.logs[1]!.replaying)
    "explicit Workflow replay logging did not retain provenance"
  let live := diagnostic.completion.logs[1]!
  expect (live.metadata.temporalNamespace == "payments" &&
      live.metadata.workflowId == "workflow-1" &&
      live.metadata.runId == "run-1" &&
      live.metadata.workflowType == "LoggingWorkflow" &&
      live.metadata.workflowAttempt == 1 &&
      live.timestamp.map (·.seconds) == some 1_700_000_100)
    "Workflow logging lost execution or deterministic-time metadata"
  expect ((← commandBytes ordinary.completion.commands) ==
      (← commandBytes diagnostic.completion.commands) &&
      ordinary.completion.intents.size == diagnostic.completion.intents.size)
    "replay logging changed Workflow History effects"

def main : IO Unit := do
  testSinkIsolationAndContext
  testInterceptorAdapters
  testActivityAndNexusContexts
  testWorkflowReplayLogging

end Temporal.Test.Logging

def main : IO Unit :=
  Temporal.Test.Logging.main
