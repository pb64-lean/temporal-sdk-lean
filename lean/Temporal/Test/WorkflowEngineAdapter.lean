import Temporal.Worker.WorkflowEngine

namespace Temporal.Test.WorkflowEngineAdapter

open Temporal.Workflow

private def fail (detail : String) : IO α :=
  throw (IO.userError detail)

private abbrev EventType :=
  _root_.temporal.api.enums.v1.EventType

private def event (eventId : Int64) (eventType : EventType) :
    History.Event := {
  event_id := eventId
  event_type := eventType
}

private def currentTask : History.WorkflowTask := {
  task_token := ByteArray.mk #[0x01]
  workflow_execution := some {
    workflow_id := "workflow-1"
    run_id := "run-1"
  }
  workflow_type := some { name := "AdapterWorkflow" }
  started_event_id := 3
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        attempt := 1
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def legacyTask : History.WorkflowTask := {
  currentTask with
  task_token := ByteArray.mk #[0xa1, 0x00, 0xff, 0xa2]
  started_event_id := 0
  previous_started_event_id := 3
  query := some { query_type := "status" }
  poller_group_id := "poller-group-1"
  history := some { events :=
    (currentTask.history.map (·.events) |>.getD #[]).push {
      event 4 Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := 2
        started_event_id := 3
      })
    }
  }
}

private def payloads (value : UInt8) : Activation.Payloads := {
  payloads := #[{ data := ByteArray.mk #[value] }]
}

private def unitCodec : Temporal.Payloads.Codec Unit := {
  encode := fun _ => { payloads := #[] }
  decode := fun payloads =>
    if payloads.payloads.isEmpty then pure ()
    else throw (.payloadCount "workflow input" 0 payloads.payloads.size)
}

private def stringCodec : Temporal.Payloads.Codec String := {
  encode := fun value => { payloads := #[Temporal.Payloads.stringPayload value] }
  decode := fun payloads => do
    unless payloads.payloads.size == 1 do
      throw (.payloadCount "workflow input" 1 payloads.payloads.size)
    Temporal.Payloads.stringAt payloads.payloads 0 "workflow input"
}

private def registeredTask
    (workflowType : String)
    (input : Option Activation.Payloads := none) : History.WorkflowTask := {
  currentTask with
  workflow_type := some { name := workflowType }
  history := some { events := #[
    {
      event 1 Temporal.Proto.eventWorkflowExecutionStarted with
      attributes := some (.workflow_execution_started_event_attributes {
        input
        attempt := 1
      })
    },
    {
      event 2 Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event 3 Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some { seconds := 1_700_000_000 }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := 2
      })
    }
  ] }
}

private def alphaRegistration : Registered Unit String := {
  inputCodec := unitCodec
  resultCodec := stringCodec
  workflow := fun _ => Workflow.pure "alpha-output"
}

private def betaRegistration : Registered String Unit := {
  inputCodec := stringCodec
  resultCodec := unitCodec
  workflow := fun input =>
    if input == "beta-input" then Workflow.pure ()
    else Workflow.failMessage "BetaWorkflow received the wrong input"
}

private def statefulRegistration : StatefulRegistered String Nat String := {
  inputCodec := stringCodec
  resultCodec := stringCodec
  workflow := fun input => {
    state := input.length
    workflow := do
      let state ← WorkflowState.get
      pure s!"{input}:{state}"
  }
}

private def updateRequest (updateId : String) :
    _root_.temporal.api.update.v1.Request := {
  «meta» := some {
    update_id := updateId
    identity := "client-1"
  }
  input := some {
    name := "set-status"
    args := some (payloads 0x31)
  }
  request_id := s!"{updateId}-request"
}

private def updateFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let mut update? : Option Activation.WorkflowUpdate := none
    for job in activation.jobs do
      match job.variant with
      | .updateWorkflow update => update? := some update
      | _ => pure ()
    let some update := update?
      | throw "Update activation omitted its protocol request"
    pure {
      state := ()
      store
      updateResults := #[
        { update, response := .accept },
        { update, response := .completeSuccess (payloads 0x42) }
      ]
    }
}

private def legacyFrontend
    (outcome : Activation.QueryOutcome) : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let queryOnly := activation.jobs.any fun job =>
      match job.variant with
      | .queryWorkflow _ => true
      | _ => false
    if queryOnly then
      unless activation.metadata.replaying do
        throw "legacy Query activation was not marked replaying"
      pure {
        state := ()
        store
        queryResults := #[{ id := .legacy, outcome }]
      }
    else
      pure { state := (), store }
}

private def legacyErrorFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store activation => do
    let queryOnly := activation.jobs.any fun job =>
      match job.variant with
      | .queryWorkflow _ => true
      | _ => false
    if queryOnly then
      unless activation.metadata.replaying do
        throw "legacy Query activation was not marked replaying"
      throw "legacy query handler failed"
    else
      pure { state := (), store }
}

private def frontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ => pure { state := (), store }
}

private def patchFrontend : Engine.Frontend Unit String := {
  initial := ()
  activate := fun _ store _ =>
    match Machine.Store.emitImmediate store (.setPatchMarker {
        id := "adapter-patch"
        deprecated := false
      }) with
    | .error error => throw s!"patch command failed: {repr error}"
    | .ok store =>
      match Machine.Store.emitImmediate store (.setPatchMarker {
          id := "adapter-patch"
          deprecated := true
        }) with
      | .ok store => pure { state := (), store }
      | .error error => throw s!"duplicate patch command failed: {repr error}"
}

private def testSuccessfulAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  match ← installed.handle currentTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty do
        fail "empty Engine completion changed at the Worker seam"
  | .error _ => fail "valid Engine task failed"

private def incrementalTask
    (completedId previousScheduledId previousStartedId
      scheduledId startedId : Int64) : History.WorkflowTask := {
  currentTask with
  previous_started_event_id := previousStartedId
  started_event_id := startedId
  history := some { events := #[
    {
      event completedId Temporal.Proto.eventWorkflowTaskCompleted with
      attributes := some (.workflow_task_completed_event_attributes {
        scheduled_event_id := previousScheduledId
        started_event_id := previousStartedId
      })
    },
    {
      event scheduledId Temporal.Proto.eventWorkflowTaskScheduled with
      attributes := some (.workflow_task_scheduled_event_attributes {
        attempt := 1
      })
    },
    {
      event startedId Temporal.Proto.eventWorkflowTaskStarted with
      event_time := some {
        seconds := 1_700_000_000 + startedId
        nanos := 123
      }
      attributes := some (.workflow_task_started_event_attributes {
        scheduled_event_id := scheduledId
      })
    }
  ] }
}

private def testRetainedAdaptationPublication : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let some start := installed.startRetained?
    | fail "typed Workflow Engine handler omitted its retained-session seam"
  let started ← match ← start currentTask with
    | .ok started => pure started
    | .error _ => fail "valid retained Workflow start failed"
  let firstDelta := incrementalTask 4 2 3 5 6
  let first ← match ← started.retained.advance firstDelta with
    | .ok first => pure first
    | .error _ => fail "valid retained Workflow advance failed"
  let secondDelta := incrementalTask 7 5 6 8 9
  match ← started.retained.advance secondDelta with
  | .error (.taskFailure _) => pure ()
  | .error _ => fail "unpublished retained candidate changed failure channel"
  | .ok _ => fail "unpublished retained candidate became cache-visible"
  first.publish
  match ← started.retained.advance secondDelta with
  | .ok _ => pure ()
  | .error _ => fail "published retained candidate was not cache-visible"

private def testProtocolMessageAdaptation : IO Unit := do
  let request := updateRequest "update-1"
  let body ← match _root_.temporal.api.update.v1.Request.encode request with
    | .ok body => pure body
    | .error _ => fail "Update request did not encode"
  let task := {
    currentTask with
    messages := #[{
      id := "request-1"
      protocol_instance_id := "update-1"
      sequencing_id := some (.event_id 1)
      body := some {
        type_url := "type.googleapis.com/temporal.api.update.v1.Request"
        value := body
      }
    }]
  }
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := updateFrontend
  }
  match ← installed.handle task with
  | .error _ =>
      fail "valid Update task failed at the Worker adapter"
  | .ok reply =>
      let expectedIds := #["request-1/accept", "request-1/complete"]
      unless reply.messages.map (·.id) == expectedIds do
        fail "Engine protocol messages changed at the Worker seam"
      let commandMessageIds := reply.commands.map fun command =>
        match command.attributes with
        | some (.protocol_message_command_attributes attributes) =>
            attributes.message_id
        | _ => ""
      unless commandMessageIds == expectedIds do
        fail "Engine protocol commands changed at the Worker seam"
      unless reply.queryResults.isEmpty && reply.legacyQueryResult.isNone do
        fail "Update output leaked into query reply fields"

private def testPatchCapabilityAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := patchFrontend
  }
  match ← installed.handle currentTask with
  | .error _ => fail "valid patch task failed at the Worker adapter"
  | .ok reply =>
      unless reply.coreUsedFlags == #[2] && reply.commands.size == 2 do
        fail "patch deduplication, visibility, or Core flag changed at the Worker seam"

private def testTypedFailureAdaptation : IO Unit := do
  let installed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend
  }
  let malformed := { currentTask with history := some { events := #[] } }
  match ← installed.handle malformed with
  | .error (.taskFailure failure) =>
      unless failure.kind == .malformedHistory &&
          failure.cause ==
            Temporal.Proto.workflowTaskFailedCauseWorkerUnhandledFailure do
        fail "Engine validation lost its typed Workflow Task classification"
  | .error _ => fail "Engine failure changed its Worker seam"
  | .ok _ => fail "malformed Engine task produced a completion"

private def testLegacyQueryAdaptation : IO Unit := do
  let answered := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.answered (payloads 0x41))
  }
  match ← answered.handle legacyTask with
  | .ok reply =>
      unless reply.commands.isEmpty && reply.messages.isEmpty &&
          reply.queryResults.isEmpty &&
          !reply.forceCreateNewWorkflowTask do
        fail "legacy query leaked into Workflow Task completion output"
      let some result := reply.legacyQueryResult
        | fail "answered legacy query omitted its direct-query result"
      unless result.result_type == Temporal.Proto.queryResultTypeAnswered &&
          (result.answer.bind (·.payloads[0]?) |>.map (·.data)) ==
            some (ByteArray.mk #[0x41]) do
        fail "answered legacy query changed at the Worker seam"
  | .error _ => fail "answered legacy query became a task failure"

  let failed := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyFrontend (.failed {
      «message» := "query failed"
      failure_info := some (.application_failure_info {
        «type» := "QueryError"
        non_retryable := true
      })
    })
  }
  match ← failed.handle legacyTask with
  | .ok reply =>
      let some result := reply.legacyQueryResult
        | fail "failed legacy query omitted its direct-query result"
      let some failure := result.failure
        | fail "failed legacy query omitted its structured Failure"
      unless result.result_type == Temporal.Proto.queryResultTypeFailed &&
          result.error_message == "query failed" &&
          failure.«message» == "query failed" do
        fail "failed legacy query changed at the Worker seam"
  | .error _ => fail "failed query outcome became a Workflow Task failure"

  let errored := Temporal.Worker.WorkflowEngine.handler {
    temporalNamespace := "default"
    frontend := legacyErrorFrontend
  }
  match ← errored.handle legacyTask with
  | .error (.taskFailure failure) =>
      unless failure.kind == .handler &&
          (failure.detail.splitOn "legacy query handler failed").length > 1 do
        fail "legacy Engine error lost its typed failure classification"
  | .error _ => fail "legacy Engine error changed its Worker failure seam"
  | .ok _ => fail "legacy Engine error produced a direct-query success"

private def completionResult?
    (reply : Temporal.Worker.Runtime.WorkflowReply) :
    Option Activation.Payloads := do
  let command ← reply.commands[0]?
  match command.attributes with
  | some (.complete_workflow_execution_command_attributes attributes) =>
      attributes.result
  | _ => none

private def testTypedWorkflowRegistry : IO Unit := do
  unless (Temporal.Worker.WorkflowEngine.Registry.create? "").isNone &&
      (Temporal.Worker.WorkflowEngine.Registry.create? "   ").isNone &&
      (Temporal.Worker.WorkflowEngine.Registry.create? "bad\nnamespace").isNone do
    fail "the Workflow registry admitted an unsafe namespace"
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe Workflow registry namespace was rejected"
  unless (empty.register? "" alphaRegistration).isNone &&
      (empty.register? "   " alphaRegistration).isNone &&
      (empty.register? "bad\nworkflow" alphaRegistration).isNone do
    fail "the Workflow registry admitted an unsafe type name"
  let some alpha := empty.register? "AlphaWorkflow" alphaRegistration
    | fail "the first typed Workflow registration was rejected"
  unless (alpha.register? "AlphaWorkflow" betaRegistration).isNone do
    fail "the Workflow registry admitted a duplicate type name"
  let some registry := alpha.register? "BetaWorkflow" betaRegistration
    | fail "the heterogeneous Workflow registration was rejected"
  unless registry.names == #["AlphaWorkflow", "BetaWorkflow"] do
    fail "the Workflow registry changed deterministic registration order"
  unless (empty.workflowOnlyHandlersForNamespace? "default").isNone do
    fail "an empty Workflow registry assembled a Workflow poller"
  unless (registry.workflowOnlyHandlersForNamespace? "other").isNone &&
      (registry.handlersForNamespace? "other"
        Temporal.Worker.Runtime.Registry.empty).isNone do
    fail "Workflow registry assembly admitted a different runtime namespace"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "the Workflow registry rejected its authoritative namespace"
  unless assembled.pollerMode == .workflowOnly &&
      assembled.supportedWorkflowTypes ==
        some #["AlphaWorkflow", "BetaWorkflow"] do
    fail "Workflow runtime admission was not derived from registry names"
  unless assembled.startRetained?.isSome do
    fail "typed Workflow registry omitted retained execution support"
  let some combined := registry.handlersForNamespace? "default"
      Temporal.Worker.Runtime.Registry.empty
    | fail "combined Workflow registry assembly was rejected"
  unless combined.pollerMode == .workflowAndActivity &&
      combined.supportedWorkflowTypes.isNone do
    fail "combined registration coupled Activity routing to Workflow types"

  match ← assembled.workflow
      (registeredTask "AlphaWorkflow") with
  | .error _ =>
      fail "AlphaWorkflow registry dispatch failed"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "AlphaWorkflow omitted its typed completion result"
      match stringCodec.decode result with
      | .ok "alpha-output" => pure ()
      | .ok other => fail s!"AlphaWorkflow produced '{other}'"
      | .error error =>
          fail s!"AlphaWorkflow result did not use its String codec: {repr error}"

  match ← assembled.workflow
      (registeredTask "BetaWorkflow" (some (stringCodec.encode "beta-input"))) with
  | .error _ =>
      fail "BetaWorkflow registry dispatch failed"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "BetaWorkflow omitted its typed completion result"
      match unitCodec.decode result with
      | .ok () => pure ()
      | .error error =>
          fail s!"BetaWorkflow result did not use its Unit codec: {repr error}"

private def testStatefulWorkflowRegistry : IO Unit := do
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe stateful Workflow registry namespace was rejected"
  let some stateless := empty.register? "AlphaWorkflow" alphaRegistration
    | fail "stateless registration failed beside a stateful definition"
  unless (stateless.registerStateful? "AlphaWorkflow"
      statefulRegistration).isNone do
    fail "stateful registration bypassed cross-kind duplicate detection"
  let some registry := stateless.registerStateful?
      "StatefulWorkflow" statefulRegistration
    | fail "typed-state Workflow registration was rejected"
  unless registry.names == #["AlphaWorkflow", "StatefulWorkflow"] do
    fail "stateful registration changed deterministic registry order"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "mixed stateless/stateful Workflow registry did not assemble"
  unless assembled.supportedWorkflowTypes ==
      some #["AlphaWorkflow", "StatefulWorkflow"] do
    fail "stateful Workflow type was omitted from Worker admission"
  match ← assembled.workflow
      (registeredTask "StatefulWorkflow"
        (some (stringCodec.encode "typed"))) with
  | .error _ => fail "stateful Workflow registry dispatch failed"
  | .ok reply =>
      let some result := completionResult? reply
        | fail "stateful Workflow omitted its typed completion result"
      match stringCodec.decode result with
      | .ok "typed:5" => pure ()
      | .ok other => fail s!"stateful Workflow produced '{other}'"
      | .error error =>
          fail s!"stateful Workflow result did not use its codec: {repr error}"

private def countingHandler
    (calls : IO.Ref Nat) : Temporal.Worker.Runtime.WorkflowTaskHandler := {
  handle := fun _ => do
    calls.modify (· + 1)
    pure (.ok { commands := #[] })
}

private def testWorkflowRegistryExactInvocation : IO Unit := do
  let alphaCalls ← IO.mkRef 0
  let betaCalls ← IO.mkRef 0
  let some empty := Temporal.Worker.WorkflowEngine.Registry.create? "default"
    | fail "a safe probe registry namespace was rejected"
  let some alpha := empty.registerOpaqueHandler? "AlphaWorkflow"
      (countingHandler alphaCalls)
    | fail "the first probe handler registration was rejected"
  let some registry := alpha.registerOpaqueHandler? "BetaWorkflow"
      (countingHandler betaCalls)
    | fail "the second probe handler registration was rejected"
  let some assembled :=
      registry.workflowOnlyHandlersForNamespace? "default"
    | fail "the probe registry rejected its authoritative namespace"
  unless assembled.startRetained?.isNone do
    fail "opaque Workflow handlers were advertised as retained sessions"

  for malformed in #[
      { currentTask with workflow_type := none },
      { currentTask with workflow_type := some { name := "" } },
      { currentTask with workflow_type := some { name := "   " } }
    ] do
    match ← assembled.workflow malformed with
    | .error (.message _) => pure ()
    | .error _ => fail "malformed Workflow type changed its failure channel"
    | .ok _ => fail "malformed Workflow type fabricated a completion"
  unless (← alphaCalls.get) == 0 && (← betaCalls.get) == 0 do
    fail "malformed Workflow dispatch invoked a registered handler"

  match ← assembled.workflow
      (registeredTask "UnknownWorkflow") with
  | .error (.message detail) =>
      unless detail.contains "UnknownWorkflow" do
        fail "unknown Workflow dispatch lost its safe type diagnostic"
  | .error _ => fail "unknown Workflow dispatch changed its failure channel"
  | .ok _ => fail "unknown Workflow dispatch fabricated a completion"
  unless (← alphaCalls.get) == 0 && (← betaCalls.get) == 0 do
    fail "unknown Workflow dispatch invoked a registered handler"

  match ← assembled.workflow
      (registeredTask "AlphaWorkflow") with
  | .ok _ => pure ()
  | .error _ => fail "exact AlphaWorkflow dispatch failed"
  unless (← alphaCalls.get) == 1 && (← betaCalls.get) == 0 do
    fail "AlphaWorkflow dispatch invoked the wrong handler"

  match ← assembled.workflow
      (registeredTask "BetaWorkflow") with
  | .ok _ => pure ()
  | .error _ => fail "exact BetaWorkflow dispatch failed"
  unless (← alphaCalls.get) == 1 && (← betaCalls.get) == 1 do
    fail "BetaWorkflow dispatch invoked the wrong handler"

def run : IO Unit := do
  testSuccessfulAdaptation
  testRetainedAdaptationPublication
  testProtocolMessageAdaptation
  testPatchCapabilityAdaptation
  testTypedFailureAdaptation
  testLegacyQueryAdaptation
  testTypedWorkflowRegistry
  testStatefulWorkflowRegistry
  testWorkflowRegistryExactInvocation
  IO.println "Temporal live Workflow Engine adapter tests passed"

end Temporal.Test.WorkflowEngineAdapter

def main : IO Unit :=
  Temporal.Test.WorkflowEngineAdapter.run
